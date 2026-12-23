//! `SyncCore` on its own: the protocol's server half, driven directly with
//! requests, no engine and no transport.
//!
//! These pin what PROTOCOL.md asks of any server: the generation fence,
//! receipt-based idempotency, per-op outcomes, compaction-friendly cursors,
//! and the invalidation events.

use async_trait::async_trait;
use conflux_core::hlc::{Hlc, MAX_STAMP};
use conflux_core::types::{
    OpKind, OpResult, Operation, PullRequest, PushRequest, PushResponse, Record, RemoteEvent,
};
use conflux_server::{
    BasicValidator, ChangePage, FnValidator, Lww, MaxClockSkew, MemoryServerStore, PushError,
    ServerStore, ServerStoreError, SyncCore, WorkspaceMeta,
};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

const WS: &str = "ws";

fn put(op_id: &str, id: &str, data: Value, updated_at: u64) -> Operation {
    Operation {
        op_id: op_id.into(),
        collection: "tasks".into(),
        id: id.into(),
        kind: OpKind::Put,
        data: Some(data),
        updated_at,
        generation: 1,
    }
}

fn delete(op_id: &str, id: &str, updated_at: u64) -> Operation {
    Operation {
        op_id: op_id.into(),
        collection: "tasks".into(),
        id: id.into(),
        kind: OpKind::Delete,
        data: None,
        updated_at,
        generation: 1,
    }
}

fn request(generation: u64, ops: Vec<Operation>) -> PushRequest {
    PushRequest {
        client_id: "test-client".into(),
        generation,
        ops,
    }
}

async fn push<S: ServerStore>(core: &SyncCore<S>, ops: Vec<Operation>) -> PushResponse {
    core.push(WS, request(1, ops)).await.expect("push accepted")
}

/// The outcomes as `(op_id, result)` pairs, for compact assertions.
fn outcomes(response: &PushResponse) -> Vec<(&str, &OpResult)> {
    response
        .outcomes
        .iter()
        .map(|o| (o.op_id.as_str(), &o.result))
        .collect()
}

async fn stored<S: ServerStore>(core: &SyncCore<S>, id: &str) -> Option<Record> {
    core.store().get(WS, "tasks", id).await.unwrap()
}

// ----- the generation fence -------------------------------------------------

#[tokio::test]
async fn a_push_from_another_generation_is_rejected_whole() {
    let core = SyncCore::new(MemoryServerStore::new());

    // Behind (a replica that missed a restore) and ahead (a replica of a
    // server that has since lost state) are both simply "not this one".
    for wrong in [0, 2, 99] {
        let result = core
            .push(WS, request(wrong, vec![put("op-1", "t1", json!({}), 10)]))
            .await;
        assert!(
            matches!(
                result,
                Err(PushError::Stale {
                    server_generation: 1
                })
            ),
            "generation {wrong}: {result:?}"
        );
    }

    // Nothing was applied, no seq consumed, no receipt written: the same
    // op goes through untouched once it is sent under the right generation.
    assert_eq!(stored(&core, "t1").await, None);
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 0);
    let response = push(&core, vec![put("op-1", "t1", json!({}), 10)]).await;
    assert_eq!(response.generation, 1);
    assert_eq!(response.outcomes[0].result, OpResult::Applied { seq: 1 });
}

#[tokio::test]
async fn even_an_empty_push_is_fenced() {
    // Clients may rely on this to probe the generation cheaply.
    let core = SyncCore::new(MemoryServerStore::new());
    assert!(matches!(
        core.push(WS, request(7, vec![])).await,
        Err(PushError::Stale { .. })
    ));
    let response = push(&core, vec![]).await;
    assert!(response.outcomes.is_empty());
}

// ----- idempotency ----------------------------------------------------------

#[tokio::test]
async fn a_retried_op_is_answered_from_its_receipt_without_being_reapplied() {
    let core = SyncCore::new(MemoryServerStore::new());
    let op = put("op-1", "t1", json!({ "v": 1 }), 10);
    let first = push(&core, vec![op.clone()]).await;
    assert_eq!(first.outcomes[0].result, OpResult::Applied { seq: 1 });

    let mut events = core.subscribe(WS);
    let retry = push(&core, vec![op.clone()]).await;
    assert_eq!(outcomes(&retry), outcomes(&first));

    // Not re-applied: the row kept its seq, no new seq was issued, and no
    // replica was woken. (The restore is a sentinel: it is the first event
    // the subscription sees, so the retry emitted none.)
    assert_eq!(stored(&core, "t1").await.unwrap().seq, 1);
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 1);
    core.restore(WS, vec![]).await.unwrap();
    assert_eq!(
        events.recv().await,
        Some(RemoteEvent::GenerationChanged { generation: 2 })
    );
}

#[tokio::test]
async fn a_receipt_answers_for_the_op_not_for_the_record() {
    // The record has moved on since the op was applied. A late retry must
    // neither undo the newer write nor be reported as skipped: the client
    // is owed the answer to the op it sent.
    let core = SyncCore::new(MemoryServerStore::new());
    let old = put("op-old", "t1", json!({ "v": "old" }), 10);
    push(&core, vec![old.clone()]).await;
    push(&core, vec![put("op-new", "t1", json!({ "v": "new" }), 20)]).await;

    let retry = push(&core, vec![old]).await;
    assert_eq!(retry.outcomes[0].result, OpResult::Applied { seq: 1 });
    let row = stored(&core, "t1").await.unwrap();
    assert_eq!((row.data, row.seq), (json!({ "v": "new" }), 2));
}

#[tokio::test]
async fn skipped_and_refused_ops_get_the_same_answer_when_retried() {
    // Only applied ops leave receipts; the other two outcomes are recomputed,
    // and must come out the same for a client retrying a lost response.
    let core = SyncCore::with(
        MemoryServerStore::new(),
        BasicValidator::with_collections(["tasks"]),
        Lww::default(),
    );
    push(&core, vec![put("op-1", "t1", json!({}), 50)]).await;

    let mut elsewhere = put("op-refused", "x", json!({}), 60);
    elsewhere.collection = "secrets".into();
    let batch = vec![put("op-skipped", "t1", json!({}), 40), elsewhere];

    let first = push(&core, batch.clone()).await;
    let second = push(&core, batch).await;
    assert!(matches!(first.outcomes[0].result, OpResult::Skipped { .. }));
    assert!(matches!(first.outcomes[1].result, OpResult::Refused { .. }));
    assert_eq!(outcomes(&first), outcomes(&second));
}

// ----- timestamps -----------------------------------------------------------

#[tokio::test]
async fn a_stamp_beyond_the_valid_range_is_refused_whatever_the_validator_says() {
    // A validator that lets everything through: the range is a rule of the
    // protocol, not a policy an application can forget to configure.
    let core = SyncCore::with(
        MemoryServerStore::new(),
        FnValidator(|_: &Operation| Ok(())),
        Lww::default(),
    );

    let response = push(
        &core,
        vec![
            put("too-far", "t1", json!({}), MAX_STAMP + 1),
            delete("absurd", "t2", u64::MAX),
            put("the-last-valid-stamp", "t3", json!({}), MAX_STAMP),
        ],
    )
    .await;

    for refused in &response.outcomes[..2] {
        let OpResult::Refused { reason } = &refused.result else {
            panic!("expected a refusal, got {refused:?}");
        };
        assert!(reason.contains("outside the valid range"), "{reason}");
    }
    assert_eq!(response.outcomes[2].result, OpResult::Applied { seq: 1 });
    // Nothing of the refused ops was stored: one such row would win every
    // later conflict and travel to every replica.
    assert_eq!(stored(&core, "t1").await, None);
    assert_eq!(stored(&core, "t2").await, None);
    assert_eq!(core.snapshot(WS).await.unwrap().records.len(), 1);
}

#[tokio::test]
async fn a_clock_skew_bound_refuses_writes_from_the_future_and_composes_with_other_rules() {
    // The server's clock reads 1 000 000 ms; clients may be a minute ahead.
    let core = SyncCore::with(
        MemoryServerStore::new(),
        (
            BasicValidator::with_collections(["tasks"]),
            MaxClockSkew::with_clock(Duration::from_secs(60), || 1_000_000),
        ),
        Lww::default(),
    );
    let at = |wall_ms: u64| Hlc::new().now_from_wall(wall_ms);
    let mut elsewhere = put("elsewhere", "x", json!({}), at(1_000_000));
    elsewhere.collection = "secrets".into();

    let response = push(
        &core,
        vec![
            put("on-time", "t1", json!({}), at(1_000_000)),
            put("a-little-fast", "t2", json!({}), at(1_060_000)),
            put("an-hour-fast", "t3", json!({}), at(4_600_000)),
            elsewhere,
        ],
    )
    .await;

    let results: Vec<(&str, bool)> = response
        .outcomes
        .iter()
        .map(|o| {
            (
                o.op_id.as_str(),
                matches!(o.result, OpResult::Applied { .. }),
            )
        })
        .collect();
    assert_eq!(
        results,
        [
            ("on-time", true),
            ("a-little-fast", true),
            ("an-hour-fast", false),
            ("elsewhere", false)
        ]
    );
    let OpResult::Refused { reason } = &response.outcomes[2].result else {
        panic!("expected a refusal, got {:?}", response.outcomes[2]);
    };
    assert!(reason.contains("ahead of the server clock"), "{reason}");
}

// ----- per-op outcomes ------------------------------------------------------

#[tokio::test]
async fn every_op_gets_one_outcome_in_request_order() {
    let core = SyncCore::with(
        MemoryServerStore::new(),
        BasicValidator::with_collections(["tasks"]),
        Lww::default(),
    );
    push(&core, vec![put("seed", "old", json!({}), 100)]).await;

    let mut refused = put("c", "elsewhere", json!({}), 10);
    refused.collection = "secrets".into();
    let response = push(
        &core,
        vec![
            put("a", "t1", json!({}), 10),
            put("b", "old", json!({}), 5), // older than what is stored
            refused,
            delete("d", "t2", 10),
        ],
    )
    .await;

    let got = outcomes(&response);
    assert_eq!(got.len(), 4);
    assert_eq!(got[0], ("a", &OpResult::Applied { seq: 2 }));
    assert!(matches!(got[1], ("b", OpResult::Skipped { .. })));
    assert!(matches!(got[2], ("c", OpResult::Refused { reason }) if reason.contains("secrets")));
    // A bad op does not hold up the ops behind it.
    assert_eq!(got[3], ("d", &OpResult::Applied { seq: 3 }));

    // A refused op leaves no trace: no row, no seq, no receipt.
    assert_eq!(
        core.store().get(WS, "secrets", "elsewhere").await.unwrap(),
        None
    );
    assert_eq!(core.store().op_receipt(WS, "c").await.unwrap(), None);
    assert_eq!(core.store().op_receipt(WS, "b").await.unwrap(), None);
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 3);
}

#[tokio::test]
async fn ops_in_one_batch_are_applied_in_order_and_see_each_other() {
    let core = SyncCore::new(MemoryServerStore::new());
    let response = push(
        &core,
        vec![
            put("a", "t1", json!({ "v": 1 }), 10),
            put("b", "t1", json!({ "v": 2 }), 11),
            delete("c", "t1", 12),
            // Judged against the tombstone the previous op just wrote.
            put("d", "t1", json!({ "v": 3 }), 13),
        ],
    )
    .await;

    let got = outcomes(&response);
    assert_eq!(got[0].1, &OpResult::Applied { seq: 1 });
    assert_eq!(got[1].1, &OpResult::Applied { seq: 2 });
    assert_eq!(got[2].1, &OpResult::Applied { seq: 3 });
    assert!(matches!(got[3].1, OpResult::Skipped { reason } if reason.contains("tombstone")));
    assert!(stored(&core, "t1").await.unwrap().deleted);
}

#[tokio::test]
async fn the_merge_policy_decides_what_is_stored() {
    let core = SyncCore::new(MemoryServerStore::new());
    push(&core, vec![put("a", "t1", json!({ "v": "newer" }), 20)]).await;
    push(&core, vec![put("b", "t1", json!({ "v": "older" }), 10)]).await;
    let row = stored(&core, "t1").await.unwrap();
    assert_eq!((row.data, row.updated_at), (json!({ "v": "newer" }), 20));

    // A tombstone takes the later of the two stamps and an empty payload.
    push(&core, vec![delete("c", "t1", 5)]).await;
    let row = stored(&core, "t1").await.unwrap();
    assert!(row.deleted);
    assert_eq!((row.data, row.updated_at), (Value::Null, 20));
}

// ----- events ---------------------------------------------------------------

#[tokio::test]
async fn one_changed_event_per_push_announces_its_highest_seq() {
    let core = SyncCore::new(MemoryServerStore::new());
    let mut events = core.subscribe(WS);

    push(
        &core,
        vec![
            put("a", "t1", json!({}), 10),
            put("b", "t2", json!({}), 10),
            put("c", "t3", json!({}), 10),
        ],
    )
    .await;
    // Pushes that change nothing wake nobody: an empty one, and one whose
    // only op is skipped.
    push(&core, vec![]).await;
    push(&core, vec![put("d", "t1", json!({}), 1)]).await;
    push(&core, vec![put("e", "t4", json!({}), 10)]).await;

    assert_eq!(events.recv().await, Some(RemoteEvent::Changed { seq: 3 }));
    assert_eq!(events.recv().await, Some(RemoteEvent::Changed { seq: 4 }));
}

#[tokio::test]
async fn events_reach_only_subscribers_of_their_workspace() {
    let core = SyncCore::new(MemoryServerStore::new());
    let mut ours = core.subscribe(WS);
    let mut theirs = core.subscribe("other");

    core.push("other", request(1, vec![put("a", "t1", json!({}), 10)]))
        .await
        .unwrap();
    core.restore("other", vec![]).await.unwrap();
    push(&core, vec![put("b", "t1", json!({}), 10)]).await;

    assert_eq!(theirs.recv().await, Some(RemoteEvent::Changed { seq: 1 }));
    assert_eq!(
        theirs.recv().await,
        Some(RemoteEvent::GenerationChanged { generation: 2 })
    );
    // The first thing `ours` hears is its own workspace's push.
    assert_eq!(ours.recv().await, Some(RemoteEvent::Changed { seq: 1 }));
}

#[tokio::test]
async fn a_subscription_ends_when_the_core_is_dropped() {
    let core = SyncCore::new(MemoryServerStore::new());
    let mut events = core.subscribe(WS);
    drop(core);
    assert_eq!(events.recv().await, None);
}

#[tokio::test]
async fn a_subscriber_that_falls_far_behind_still_gets_later_events() {
    // The event channel is bounded; a stalled subscriber loses the oldest
    // events rather than blocking pushes. That is safe because any one
    // event is enough to trigger a pull.
    let core = SyncCore::new(MemoryServerStore::new());
    let mut events = core.subscribe(WS);
    for n in 0..3_000u64 {
        push(&core, vec![put(&format!("op-{n}"), "t1", json!({}), n + 1)]).await;
    }
    let first_seen = events.recv().await.expect("still subscribed");
    assert!(
        matches!(first_seen, RemoteEvent::Changed { seq } if seq > 1),
        "expected the oldest events to have been dropped, got {first_seen:?}"
    );
    // Whatever was dropped, the newest event is still delivered: that is
    // the one a client needs in order to pull everything.
    let mut last_seen = first_seen;
    while let Ok(Some(event)) = tokio::time::timeout(Duration::from_millis(50), events.recv()).await
    {
        last_seen = event;
    }
    assert_eq!(last_seen, RemoteEvent::Changed { seq: 3_000 });
}

#[tokio::test]
async fn a_busy_workspace_does_not_crowd_out_another_workspaces_events() {
    // Each workspace has its own bounded channel: thousands of events in
    // one cannot push a single event out of another's.
    let core = SyncCore::new(MemoryServerStore::new());
    let mut quiet = core.subscribe("quiet");
    let _busy = core.subscribe(WS);

    core.push("quiet", request(1, vec![put("q", "t1", json!({}), 10)]))
        .await
        .unwrap();
    for n in 0..3_000u64 {
        push(&core, vec![put(&format!("op-{n}"), "t1", json!({}), n + 1)]).await;
    }
    assert_eq!(quiet.recv().await, Some(RemoteEvent::Changed { seq: 1 }));
}

// ----- pull and snapshot ----------------------------------------------------

#[tokio::test]
async fn pull_pages_through_the_changefeed() {
    let core = SyncCore::new(MemoryServerStore::new());
    for n in 1..=5u64 {
        push(
            &core,
            vec![put(&format!("op-{n}"), &format!("t{n}"), json!({}), n)],
        )
        .await;
    }

    let mut since = 0;
    let mut seen = Vec::new();
    let mut requests = 0;
    loop {
        let page = core
            .pull(WS, PullRequest { since, limit: 2 })
            .await
            .unwrap();
        assert_eq!(page.generation, 1);
        seen.extend(page.changes.iter().map(|r| r.seq));
        since = page.cursor;
        requests += 1;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(seen, [1, 2, 3, 4, 5]);
    assert_eq!((since, requests), (5, 3));
}

#[tokio::test]
async fn a_zero_limit_still_makes_progress() {
    let core = SyncCore::new(MemoryServerStore::new());
    push(
        &core,
        vec![put("a", "t1", json!({}), 1), put("b", "t2", json!({}), 1)],
    )
    .await;
    let page = core
        .pull(WS, PullRequest { since: 0, limit: 0 })
        .await
        .unwrap();
    assert_eq!(page.changes.len(), 1);
    assert!(page.has_more);
    assert_eq!(page.cursor, 1);
}

#[tokio::test]
async fn a_snapshot_is_the_live_records_plus_where_to_resume() {
    let core = SyncCore::new(MemoryServerStore::new());
    push(
        &core,
        vec![
            put("a", "kept", json!({ "v": 1 }), 1),
            put("b", "gone", json!({}), 1),
            delete("c", "gone", 2),
        ],
    )
    .await;

    let snapshot = core.snapshot(WS).await.unwrap();
    assert_eq!((snapshot.generation, snapshot.cursor), (1, 3));
    assert_eq!(snapshot.records.len(), 1);
    assert_eq!(snapshot.records[0].id, "kept");

    // Resuming from the snapshot's cursor yields nothing already covered.
    let page = core
        .pull(
            WS,
            PullRequest {
                since: snapshot.cursor,
                limit: 100,
            },
        )
        .await
        .unwrap();
    assert!(page.changes.is_empty());
}

// ----- restore --------------------------------------------------------------

#[tokio::test]
async fn a_restore_fences_old_clients_and_lets_their_work_be_replayed() {
    let core = SyncCore::new(MemoryServerStore::new());
    let op = put("op-1", "t1", json!({ "v": 1 }), 10);
    push(&core, vec![op.clone()]).await;
    let mut events = core.subscribe(WS);

    // Roll back to "before t1 existed".
    assert_eq!(core.restore(WS, vec![]).await.unwrap(), 2);
    assert_eq!(
        events.recv().await,
        Some(RemoteEvent::GenerationChanged { generation: 2 })
    );
    assert_eq!(stored(&core, "t1").await, None);

    // The old generation is fenced...
    assert!(matches!(
        core.push(WS, request(1, vec![op.clone()])).await,
        Err(PushError::Stale {
            server_generation: 2
        })
    ));
    // ...and the very same op id is applied afresh under the new one: its
    // receipt went with the timeline it belonged to.
    let replay = core.push(WS, request(2, vec![op])).await.unwrap();
    assert_eq!(replay.generation, 2);
    assert_eq!(replay.outcomes[0].result, OpResult::Applied { seq: 2 });
    assert_eq!(stored(&core, "t1").await.unwrap().data, json!({ "v": 1 }));
}

#[tokio::test]
async fn restored_rows_are_numbered_past_every_existing_cursor() {
    let core = SyncCore::new(MemoryServerStore::new());
    for n in 1..=3u64 {
        push(
            &core,
            vec![put(&format!("op-{n}"), &format!("t{n}"), json!({}), n)],
        )
        .await;
    }
    let backup = core.snapshot(WS).await.unwrap().records;
    assert_eq!(backup.len(), 3);

    core.restore(WS, backup).await.unwrap();

    // A replica at cursor 3 that somehow pulled without adopting first
    // would still be handed every restored row.
    let page = core
        .pull(
            WS,
            PullRequest {
                since: 3,
                limit: 100,
            },
        )
        .await
        .unwrap();
    assert_eq!(page.generation, 2);
    let seqs: Vec<u64> = page.changes.iter().map(|r| r.seq).collect();
    assert_eq!(seqs, [4, 5, 6]);
}

// ----- concurrency ----------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_pushes_are_serialized_per_workspace() {
    const WRITERS: u64 = 16;
    const OPS_EACH: u64 = 25;
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));

    let mut tasks = Vec::new();
    for writer in 0..WRITERS {
        let core = core.clone();
        tasks.push(tokio::spawn(async move {
            let mut seqs = Vec::new();
            for n in 0..OPS_EACH {
                // Everyone also fights over one hot record.
                let id = if n % 5 == 0 {
                    "hot".to_string()
                } else {
                    format!("w{writer}-{n}")
                };
                let op = put(
                    &format!("w{writer}-op{n}"),
                    &id,
                    json!({ "by": writer }),
                    n + 1,
                );
                let response = core.push(WS, request(1, vec![op])).await.unwrap();
                if let OpResult::Applied { seq } = response.outcomes[0].result {
                    seqs.push(seq);
                }
            }
            seqs
        }));
    }
    let mut seqs = Vec::new();
    for task in tasks {
        seqs.extend(task.await.unwrap());
    }

    // Every applied op got its own seq, and the seqs issued are exactly
    // 1..=n with no gaps: no two pushes ever interleaved inside the store.
    let unique: BTreeSet<u64> = seqs.iter().copied().collect();
    assert_eq!(unique.len(), seqs.len());
    let high_water = core.store().meta(WS).await.unwrap().cursor;
    assert_eq!(high_water, seqs.len() as u64);
    assert_eq!(unique.last().copied(), Some(high_water));

    // The hot record ends with the highest stamp anyone wrote, whoever
    // arrived last: LWW saw a consistent "existing" version every time.
    assert_eq!(stored(&core, "hot").await.unwrap().updated_at, OPS_EACH - 4);
    // And the feed holds one row per distinct record.
    let page = core
        .pull(
            WS,
            PullRequest {
                since: 0,
                limit: 10_000,
            },
        )
        .await
        .unwrap();
    assert_eq!(page.changes.len() as u64, WRITERS * (OPS_EACH - 5) + 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_racing_pushes_never_leaves_a_half_fenced_batch() {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let pusher = {
        let core = core.clone();
        tokio::spawn(async move {
            let mut accepted = 0u32;
            for n in 0..200u64 {
                let batch: Vec<Operation> = (0..5)
                    .map(|k| put(&format!("op-{n}-{k}"), &format!("r{n}-{k}"), json!({}), 1))
                    .collect();
                match core.push(WS, request(1, batch)).await {
                    // Accepted before the restore: all five applied.
                    Ok(response) => {
                        assert!(response
                            .outcomes
                            .iter()
                            .all(|o| matches!(o.result, OpResult::Applied { .. })));
                        accepted += 1;
                    }
                    // Fenced after it: none applied.
                    Err(PushError::Stale { server_generation }) => {
                        assert_eq!(server_generation, 2);
                        for k in 0..5 {
                            let id = format!("r{n}-{k}");
                            let row = core.store().get(WS, "tasks", &id).await.unwrap();
                            assert_eq!(row, None);
                        }
                    }
                    Err(other) => panic!("unexpected {other:?}"),
                }
                tokio::task::yield_now().await;
            }
            accepted
        })
    };
    tokio::task::yield_now().await;
    core.restore(WS, vec![]).await.unwrap();
    pusher.await.unwrap();

    // Whatever was accepted before the restore was wiped by it; nothing
    // sent under generation 1 exists afterwards.
    assert!(core.snapshot(WS).await.unwrap().records.is_empty());
}

// ----- store failures -------------------------------------------------------

/// A store that can be told to fail its next `apply` or `record_receipt`.
#[derive(Default)]
struct FlakyStore {
    inner: MemoryServerStore,
    fail_next_apply: AtomicBool,
    fail_next_receipt: AtomicBool,
}

fn injected() -> ServerStoreError {
    ServerStoreError::Backend("injected failure".into())
}

#[async_trait]
impl ServerStore for FlakyStore {
    async fn meta(&self, ws: &str) -> Result<WorkspaceMeta, ServerStoreError> {
        self.inner.meta(ws).await
    }
    async fn get(
        &self,
        ws: &str,
        collection: &str,
        id: &str,
    ) -> Result<Option<Record>, ServerStoreError> {
        self.inner.get(ws, collection, id).await
    }
    async fn apply(&self, ws: &str, record: Record) -> Result<u64, ServerStoreError> {
        if self.fail_next_apply.swap(false, Ordering::SeqCst) {
            return Err(injected());
        }
        self.inner.apply(ws, record).await
    }
    async fn op_receipt(&self, ws: &str, op_id: &str) -> Result<Option<u64>, ServerStoreError> {
        self.inner.op_receipt(ws, op_id).await
    }
    async fn record_receipt(
        &self,
        ws: &str,
        op_id: &str,
        seq: u64,
    ) -> Result<(), ServerStoreError> {
        if self.fail_next_receipt.swap(false, Ordering::SeqCst) {
            return Err(injected());
        }
        self.inner.record_receipt(ws, op_id, seq).await
    }
    async fn changes_since(
        &self,
        ws: &str,
        since: u64,
        limit: usize,
    ) -> Result<ChangePage, ServerStoreError> {
        self.inner.changes_since(ws, since, limit).await
    }
    async fn snapshot(&self, ws: &str) -> Result<(Vec<Record>, WorkspaceMeta), ServerStoreError> {
        self.inner.snapshot(ws).await
    }
    async fn replace_all(
        &self,
        ws: &str,
        records: Vec<Record>,
    ) -> Result<WorkspaceMeta, ServerStoreError> {
        self.inner.replace_all(ws, records).await
    }
}

#[tokio::test]
async fn a_store_failure_fails_the_push_and_the_retry_finishes_the_batch() {
    let core = SyncCore::new(FlakyStore::default());
    let batch = vec![
        put("a", "t1", json!({ "v": 1 }), 10),
        put("b", "t2", json!({ "v": 1 }), 10),
    ];
    let mut events = core.subscribe(WS);
    push(&core, vec![put("seed", "seed", json!({}), 1)]).await;

    // The store fails on the batch's first write.
    core.store().fail_next_apply.store(true, Ordering::SeqCst);
    let failed = core.push(WS, request(1, batch.clone())).await;
    assert!(matches!(failed, Err(PushError::Store(_))), "{failed:?}");
    assert_eq!(stored(&core, "t1").await, None);

    // The client retries the identical batch, as the protocol tells it to.
    let retry = push(&core, batch).await;
    assert_eq!(
        outcomes(&retry),
        [
            ("a", &OpResult::Applied { seq: 2 }),
            ("b", &OpResult::Applied { seq: 3 })
        ]
    );
    // Only successful pushes announce themselves.
    assert_eq!(events.recv().await, Some(RemoteEvent::Changed { seq: 1 }));
    assert_eq!(events.recv().await, Some(RemoteEvent::Changed { seq: 3 }));
}

#[tokio::test]
async fn a_batch_cut_short_by_a_failure_keeps_what_it_already_applied() {
    // A batch is not a transaction. What makes that safe is the receipt:
    // the retry answers the ops that got in, and applies the rest.
    let core = SyncCore::new(FlakyStore::default());
    let a = put("a", "t1", json!({ "v": 1 }), 10);
    let b = put("b", "t2", json!({ "v": 1 }), 10);

    push(&core, vec![a.clone()]).await;
    core.store().fail_next_apply.store(true, Ordering::SeqCst);
    assert!(core
        .push(WS, request(1, vec![a.clone(), b.clone()]))
        .await
        .is_err());
    assert!(stored(&core, "t1").await.is_some());
    assert_eq!(stored(&core, "t2").await, None);

    let retry = push(&core, vec![a, b]).await;
    assert_eq!(
        outcomes(&retry),
        [
            ("a", &OpResult::Applied { seq: 1 }),
            ("b", &OpResult::Applied { seq: 2 })
        ]
    );
}

#[tokio::test]
async fn a_failure_between_apply_and_receipt_is_healed_by_the_retry() {
    // The one window where an op can be applied twice: the row was written
    // but its receipt was not. Under the default policy the second
    // application rewrites the same value (equal stamps are not "older"),
    // so the retry succeeds and nothing is lost or duplicated.
    let core = SyncCore::new(FlakyStore::default());
    let op = put("a", "t1", json!({ "v": 1 }), 10);

    core.store().fail_next_receipt.store(true, Ordering::SeqCst);
    assert!(core.push(WS, request(1, vec![op.clone()])).await.is_err());
    assert_eq!(stored(&core, "t1").await.unwrap().seq, 1);

    let retry = push(&core, vec![op.clone()]).await;
    let OpResult::Applied { seq } = retry.outcomes[0].result else {
        panic!("expected the retry to be applied, got {:?}", retry.outcomes);
    };
    let row = stored(&core, "t1").await.unwrap();
    assert_eq!(
        (row.data, row.updated_at, row.seq),
        (json!({ "v": 1 }), 10, seq)
    );
    assert_eq!(core.snapshot(WS).await.unwrap().records.len(), 1);

    // From here on the op has a receipt and is stable.
    let again = push(&core, vec![op]).await;
    assert_eq!(outcomes(&again), outcomes(&retry));
}
