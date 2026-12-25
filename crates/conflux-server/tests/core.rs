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
    SnapshotPage, MAX_PAYLOAD_DEPTH,
};
use conflux_server::{
    BasicValidator, ChangePage, FnValidator, Lww, MaxClockSkew, MemoryServerStore, MergeOutcome,
    MergePolicy, PushError, ServerStore, ServerStoreError, SyncCore, WorkspaceMeta,
};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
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

// ----- the generation fence -----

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

// ----- idempotency -----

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

// ----- timestamps -----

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

// ----- per-op outcomes -----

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
async fn the_same_op_twice_in_one_push_is_applied_once_and_answered_twice() {
    let core = SyncCore::new(MemoryServerStore::new());
    let op = put("a", "t1", json!({ "v": 1 }), 10);
    let response = push(
        &core,
        vec![op.clone(), put("b", "t2", json!({ "v": 1 }), 10), op],
    )
    .await;

    assert_eq!(
        outcomes(&response),
        [
            ("a", &OpResult::Applied { seq: 1 }),
            ("b", &OpResult::Applied { seq: 2 }),
            // What its receipt would have answered, had the first of the
            // two arrived in a push of its own.
            ("a", &OpResult::Applied { seq: 1 }),
        ]
    );
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 2);
    assert_eq!(stored(&core, "t1").await.unwrap().seq, 1);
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

#[tokio::test]
async fn a_policy_sees_seq_zero_on_a_version_made_earlier_in_the_same_push() {
    /// LWW, noting the seq of each version it is shown.
    struct Noting(Arc<Mutex<Vec<Option<u64>>>>);
    impl MergePolicy for Noting {
        fn merge(&self, existing: Option<&Record>, incoming: &Operation) -> MergeOutcome {
            self.0.lock().unwrap().push(existing.map(|e| e.seq));
            Lww::default().merge(existing, incoming)
        }
    }
    let seen = Arc::new(Mutex::new(Vec::new()));
    let core = SyncCore::with(
        MemoryServerStore::new(),
        BasicValidator::default(),
        Noting(seen.clone()),
    );

    push(&core, vec![put("a", "t1", json!({ "v": 1 }), 10)]).await;
    push(
        &core,
        vec![
            put("b", "t1", json!({ "v": 2 }), 11),
            put("c", "t1", json!({ "v": 3 }), 12),
        ],
    )
    .await;
    // Nothing yet; then the stored version at its real seq; then the
    // version op `b` made, which has no seq until the push is stored.
    assert_eq!(*seen.lock().unwrap(), [None, Some(1), Some(0)]);
    assert_eq!(stored(&core, "t1").await.unwrap().seq, 3);
}

// ----- events -----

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

// ----- pull and snapshot -----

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

// ----- restore -----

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

// ----- concurrency -----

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

// ----- store failures -----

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
    // A batch need not be a transaction: this store keeps what it had
    // applied before it failed. What makes that safe is the receipt: the
    // retry answers the ops that got in, and applies the rest.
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

// ----- one push, one call to the store -----

/// A store that notes how each push reached it. It can be told to turn the
/// next batch away whole, as a store that commits a push in one
/// transaction does when the transaction fails, or to answer for one
/// write fewer than it was given.
#[derive(Default)]
struct BatchStore {
    inner: MemoryServerStore,
    batches: Mutex<Vec<usize>>,
    fail_next_batch: AtomicBool,
    answer_short: AtomicBool,
}

#[async_trait]
impl ServerStore for BatchStore {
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
    async fn apply_batch(
        &self,
        ws: &str,
        writes: Vec<(Record, String)>,
    ) -> Result<Vec<u64>, ServerStoreError> {
        self.batches.lock().unwrap().push(writes.len());
        if self.fail_next_batch.swap(false, Ordering::SeqCst) {
            return Err(injected());
        }
        let mut seqs = self.inner.apply_batch(ws, writes).await?;
        if self.answer_short.swap(false, Ordering::SeqCst) {
            seqs.pop();
        }
        Ok(seqs)
    }
}

#[tokio::test]
async fn a_push_reaches_the_store_as_one_batch_of_what_it_applies() {
    let core = SyncCore::with(
        BatchStore::default(),
        BasicValidator::with_collections(["tasks"]),
        Lww::default(),
    );
    let mut refused = put("c", "elsewhere", json!({}), 10);
    refused.collection = "secrets".into();
    let response = push(
        &core,
        vec![
            put("a", "t1", json!({ "v": 1 }), 10),
            refused,
            put("b", "t2", json!({ "v": 1 }), 10),
            put("d", "t1", json!({ "v": 0 }), 5), // older than what "a" makes of it
        ],
    )
    .await;
    let got = outcomes(&response);
    assert_eq!(got[0], ("a", &OpResult::Applied { seq: 1 }));
    assert!(matches!(got[1], ("c", OpResult::Refused { .. })));
    assert_eq!(got[2], ("b", &OpResult::Applied { seq: 2 }));
    assert!(matches!(got[3], ("d", OpResult::Skipped { .. })));
    // Four ops, two of them to store, one call.
    assert_eq!(*core.store().batches.lock().unwrap(), [2]);

    // A push that applies nothing does not ask the store to write.
    push(
        &core,
        vec![
            put("a", "t1", json!({ "v": 1 }), 10), // answered from its receipt
            put("e", "t2", json!({ "v": 0 }), 1),  // skipped
        ],
    )
    .await;
    assert_eq!(*core.store().batches.lock().unwrap(), [2]);
}

#[tokio::test]
async fn a_store_that_turns_a_push_away_whole_leaves_all_of_it_to_the_retry() {
    let core = SyncCore::new(BatchStore::default());
    let batch = vec![
        put("a", "t1", json!({ "v": 1 }), 10),
        put("b", "t2", json!({ "v": 1 }), 10),
        put("c", "t1", json!({ "v": 2 }), 11),
    ];
    let mut events = core.subscribe(WS);

    core.store().fail_next_batch.store(true, Ordering::SeqCst);
    let failed = core.push(WS, request(1, batch.clone())).await;
    assert!(matches!(failed, Err(PushError::Store(_))), "{failed:?}");
    // Nothing of it is there: no row, no receipt, no seq spent.
    assert_eq!(stored(&core, "t1").await, None);
    assert_eq!(core.store().op_receipt(WS, "a").await.unwrap(), None);
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 0);

    // The client retries the identical batch, as the protocol tells it to.
    let retry = push(&core, batch).await;
    assert_eq!(
        outcomes(&retry),
        [
            ("a", &OpResult::Applied { seq: 1 }),
            ("b", &OpResult::Applied { seq: 2 }),
            ("c", &OpResult::Applied { seq: 3 }),
        ]
    );
    assert_eq!(stored(&core, "t1").await.unwrap().data, json!({ "v": 2 }));
    // Only the push that got through announced itself.
    assert_eq!(events.recv().await, Some(RemoteEvent::Changed { seq: 3 }));
}

#[tokio::test]
async fn a_store_that_answers_for_fewer_writes_than_it_was_given_fails_the_push() {
    let core = SyncCore::new(BatchStore::default());
    core.store().answer_short.store(true, Ordering::SeqCst);
    let failed = core
        .push(
            WS,
            request(
                1,
                vec![
                    put("a", "t1", json!({ "v": 1 }), 10),
                    put("b", "t2", json!({ "v": 1 }), 10),
                ],
            ),
        )
        .await;
    // An outage, which the client retries: never an op acknowledged at a
    // seq nobody knows.
    assert!(
        matches!(&failed, Err(PushError::Store(ServerStoreError::Backend(why))) if why.contains("1 of 2")),
        "{failed:?}"
    );
}

// ----- a write that has started is finished -----

/// A store that works the way one with a thread of its own does: a write,
/// once handed over, goes on whether or not the caller keeps waiting for
/// it. Each write waits at a gate until the test lets it through, and each
/// changefeed read is noted.
struct WorkerStore {
    inner: Arc<MemoryServerStore>,
    gate: Arc<tokio::sync::Semaphore>,
    /// Writes that have reached the gate, let through or not.
    arrived: Arc<AtomicUsize>,
    /// The `limit` of every `changes_since`, in order.
    asked: Mutex<Vec<usize>>,
    /// Written to the store right after the first changefeed read.
    rewrite_after_first_read: Mutex<Option<Record>>,
    /// Restored into the store right after the first changefeed read.
    restore_after_first_read: Mutex<Option<Vec<Record>>>,
}

impl WorkerStore {
    /// `open` writes pass the gate without waiting.
    fn new(open: usize) -> Self {
        Self {
            inner: Arc::default(),
            gate: Arc::new(tokio::sync::Semaphore::new(open)),
            arrived: Arc::default(),
            asked: Mutex::default(),
            rewrite_after_first_read: Mutex::default(),
            restore_after_first_read: Mutex::default(),
        }
    }

    /// A store whose writes are never held up.
    fn unhindered() -> Self {
        Self::new(tokio::sync::Semaphore::MAX_PERMITS)
    }

    fn let_through(&self, writes: usize) {
        self.gate.add_permits(writes);
    }

    /// Wait until `writes` writes have reached the gate.
    async fn arrived(&self, writes: usize) {
        while self.arrived.load(Ordering::SeqCst) < writes {
            tokio::task::yield_now().await;
        }
    }

    /// Run a write the way a worker thread would: started here, finished
    /// there, with or without anyone waiting.
    async fn detached<T, F>(&self, write: F) -> Result<T, ServerStoreError>
    where
        T: Send + 'static,
        F: std::future::Future<Output = Result<T, ServerStoreError>> + Send + 'static,
    {
        let (gate, arrived) = (self.gate.clone(), self.arrived.clone());
        tokio::spawn(async move {
            arrived.fetch_add(1, Ordering::SeqCst);
            gate.acquire().await.expect("gate open").forget();
            write.await
        })
        .await
        .expect("the write ran")
    }
}

#[async_trait]
impl ServerStore for WorkerStore {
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
        self.inner.record_receipt(ws, op_id, seq).await
    }
    async fn changes_since(
        &self,
        ws: &str,
        since: u64,
        limit: usize,
    ) -> Result<ChangePage, ServerStoreError> {
        self.asked.lock().unwrap().push(limit);
        let page = self.inner.changes_since(ws, since, limit).await?;
        let rewrite = self.rewrite_after_first_read.lock().unwrap().take();
        if let Some(record) = rewrite {
            self.inner.apply(ws, record).await?;
        }
        let restore = self.restore_after_first_read.lock().unwrap().take();
        if let Some(records) = restore {
            self.inner.replace_all(ws, records).await?;
        }
        Ok(page)
    }
    async fn snapshot(&self, ws: &str) -> Result<(Vec<Record>, WorkspaceMeta), ServerStoreError> {
        self.inner.snapshot(ws).await
    }
    async fn replace_all(
        &self,
        ws: &str,
        records: Vec<Record>,
    ) -> Result<WorkspaceMeta, ServerStoreError> {
        let (inner, ws) = (self.inner.clone(), ws.to_string());
        self.detached(async move { inner.replace_all(&ws, records).await })
            .await
    }
    async fn apply_batch(
        &self,
        ws: &str,
        writes: Vec<(Record, String)>,
    ) -> Result<Vec<u64>, ServerStoreError> {
        let (inner, ws) = (self.inner.clone(), ws.to_string());
        self.detached(async move { inner.apply_batch(&ws, writes).await })
            .await
    }
}

#[tokio::test]
async fn a_push_whose_caller_gives_up_is_finished_before_the_next_one_is_decided() {
    let core = Arc::new(SyncCore::new(WorkerStore::new(0)));
    let mut events = core.subscribe(WS);

    // The newer write. Its request is dropped while the store is still
    // committing it: the client hung up, or a timeout fired.
    let newer = {
        let core = core.clone();
        tokio::spawn(async move {
            core.push(
                WS,
                request(1, vec![put("newer", "t1", json!({ "v": "newer" }), 200)]),
            )
            .await
        })
    };
    core.store().arrived(1).await;
    newer.abort();
    assert!(newer.await.unwrap_err().is_cancelled());

    // The older write to the same record. It may only be decided once the
    // newer one is stored, however long that takes.
    let older = {
        let core = core.clone();
        tokio::spawn(async move {
            core.push(
                WS,
                request(1, vec![put("older", "t1", json!({ "v": "older" }), 100)]),
            )
            .await
        })
    };
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        core.store().arrived.load(Ordering::SeqCst),
        1,
        "the second push reached the store while the first was still being stored"
    );

    core.store().let_through(2);
    let older = older.await.unwrap().unwrap();
    assert!(
        matches!(&older.outcomes[0].result, OpResult::Skipped { .. }),
        "{:?}",
        older.outcomes[0].result
    );
    let row = stored(&core, "t1").await.expect("stored");
    assert_eq!(
        (row.data, row.updated_at, row.seq),
        (json!({ "v": "newer" }), 200, 1)
    );
    // The abandoned push kept its receipt and announced itself, so its
    // retry is answered and other replicas pull it.
    assert_eq!(core.store().op_receipt(WS, "newer").await.unwrap(), Some(1));
    assert_eq!(events.recv().await, Some(RemoteEvent::Changed { seq: 1 }));
}

#[tokio::test]
async fn a_restore_whose_caller_gives_up_is_still_carried_out_and_announced() {
    let core = Arc::new(SyncCore::new(WorkerStore::new(1)));
    push(&core, vec![put("a", "t1", json!({ "v": 1 }), 10)]).await;
    let mut events = core.subscribe(WS);

    let restore = {
        let core = core.clone();
        tokio::spawn(async move { core.restore(WS, Vec::new()).await })
    };
    core.store().arrived(2).await;
    restore.abort();
    assert!(restore.await.unwrap_err().is_cancelled());

    // A push that arrives meanwhile waits for the restore, and is then
    // fenced by it: it was built for the generation the restore ended.
    let late = {
        let core = core.clone();
        tokio::spawn(async move {
            core.push(WS, request(1, vec![put("b", "t2", json!({}), 20)]))
                .await
        })
    };
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert!(!late.is_finished());

    // Room for both at the gate: were the push to get that far, it would
    // go through and be seen below, not wait there for ever.
    core.store().let_through(2);
    assert!(matches!(
        late.await.unwrap(),
        Err(PushError::Stale {
            server_generation: 2
        })
    ));
    assert_eq!(
        events.recv().await,
        Some(RemoteEvent::GenerationChanged { generation: 2 })
    );
    assert!(stored(&core, "t1").await.is_none());
}

#[tokio::test]
async fn a_panic_in_a_policy_still_reaches_the_caller() {
    let core = Arc::new(SyncCore::with(
        MemoryServerStore::new(),
        FnValidator(|op: &Operation| {
            if op.id == "bomb" {
                panic!("validator blew up");
            }
            Ok(())
        }),
        Lww::default(),
    ));
    let caller = {
        let core = core.clone();
        tokio::spawn(async move {
            core.push(WS, request(1, vec![put("a", "bomb", json!({}), 10)]))
                .await
        })
    };
    let panic = caller.await.unwrap_err().into_panic();
    assert_eq!(panic.downcast_ref::<&str>(), Some(&"validator blew up"));

    // The workspace is not left locked behind it.
    let after = push(&core, vec![put("b", "t1", json!({}), 10)]).await;
    assert_eq!(after.outcomes[0].result, OpResult::Applied { seq: 1 });
}

#[test]
fn without_a_tokio_runtime_a_push_runs_in_the_callers_future() {
    // Driven by a bare executor: there is no runtime to hand the work to.
    fn block_on<F: std::future::Future>(future: F) -> F::Output {
        use std::task::{Context, Poll, Wake, Waker};
        struct Noop;
        impl Wake for Noop {
            fn wake(self: Arc<Self>) {}
        }
        let waker = Waker::from(Arc::new(Noop));
        let mut future = std::pin::pin!(future);
        loop {
            if let Poll::Ready(out) = future.as_mut().poll(&mut Context::from_waker(&waker)) {
                return out;
            }
        }
    }

    let core = SyncCore::new(MemoryServerStore::new());
    let response = block_on(core.push(WS, request(1, vec![put("a", "t1", json!({}), 10)])));
    assert_eq!(
        response.unwrap().outcomes[0].result,
        OpResult::Applied { seq: 1 }
    );
    assert_eq!(block_on(core.restore(WS, Vec::new())).unwrap(), 2);
}

// ----- payload depth -----

/// A payload nested exactly `depth` levels.
fn nested(depth: usize) -> Value {
    let mut value = json!("leaf");
    for _ in 0..depth {
        value = Value::Array(vec![value]);
    }
    value
}

#[tokio::test]
async fn a_payload_nested_too_deep_is_refused_whatever_the_validator_says() {
    // A validator that lets everything through: the rule is the
    // protocol's, not a policy's.
    let core = SyncCore::with(
        MemoryServerStore::new(),
        FnValidator(|_: &Operation| Ok(())),
        Lww::default(),
    );
    let response = push(
        &core,
        vec![
            put("at-limit", "t1", nested(MAX_PAYLOAD_DEPTH), 10),
            put("too-deep", "t2", nested(MAX_PAYLOAD_DEPTH + 1), 10),
            // What follows a refused op is not held up by it.
            put("after", "t3", json!({}), 10),
        ],
    )
    .await;
    assert_eq!(response.outcomes[0].result, OpResult::Applied { seq: 1 });
    assert!(
        matches!(&response.outcomes[1].result, OpResult::Refused { reason } if reason.contains("nested")),
        "{:?}",
        response.outcomes[1].result
    );
    assert_eq!(response.outcomes[2].result, OpResult::Applied { seq: 2 });
    assert!(stored(&core, "t2").await.is_none());

    // What was let in can be read back by a replica, as text.
    let page = core
        .pull(
            WS,
            PullRequest {
                since: 0,
                limit: 10,
            },
        )
        .await
        .unwrap();
    let wire = serde_json::to_string(&page).unwrap();
    let read: conflux_core::types::PullResponse = serde_json::from_str(&wire).unwrap();
    assert_eq!(read.changes.len(), 2);
}

#[tokio::test]
async fn a_restore_with_a_payload_nested_too_deep_is_turned_down_whole() {
    let core = SyncCore::new(MemoryServerStore::new());
    push(&core, vec![put("a", "t1", json!({ "v": 1 }), 10)]).await;
    let mut events = core.subscribe(WS);

    let record = |id: &str, data: Value| Record {
        collection: "tasks".into(),
        id: id.into(),
        data,
        updated_at: 20,
        deleted: false,
        seq: 0,
    };
    let refused = core
        .restore(
            WS,
            vec![
                record("fine", json!({})),
                record("deep", nested(MAX_PAYLOAD_DEPTH + 1)),
            ],
        )
        .await;
    assert!(
        matches!(&refused, Err(ServerStoreError::Backend(why)) if why.contains("tasks/deep")),
        "{refused:?}"
    );
    // Nothing happened: same generation, same rows, no event.
    assert_eq!(
        core.store().meta(WS).await.unwrap(),
        WorkspaceMeta {
            generation: 1,
            cursor: 1
        }
    );
    assert!(stored(&core, "t1").await.is_some());
    assert!(stored(&core, "fine").await.is_none());
    push(&core, vec![put("b", "t2", json!({}), 30)]).await;
    assert_eq!(events.recv().await, Some(RemoteEvent::Changed { seq: 2 }));
}

// ----- the size of a pull page -----

/// A payload of about `kib` KiB.
fn blob(kib: usize) -> Value {
    json!({ "body": "x".repeat(kib * 1024) })
}

/// Every page from `since` on, with `limit` rows asked for each time.
async fn pages<S: ServerStore>(core: &SyncCore<S>, limit: u32) -> Vec<Vec<u64>> {
    let mut since = 0;
    let mut pages = Vec::new();
    loop {
        let page = core.pull(WS, PullRequest { since, limit }).await.unwrap();
        assert!(page.cursor >= since, "the cursor went backwards");
        if let Some(last) = page.changes.last() {
            if page.has_more {
                assert_eq!(
                    page.cursor, last.seq,
                    "a cut page resumes after its last row"
                );
            }
        }
        since = page.cursor;
        pages.push(page.changes.iter().map(|r| r.seq).collect());
        if !page.has_more {
            return pages;
        }
    }
}

#[tokio::test]
async fn a_pull_page_ends_at_its_byte_budget_and_the_next_one_carries_on() {
    let core = SyncCore::new(MemoryServerStore::new());
    for n in 1..=10u64 {
        push(
            &core,
            vec![put(&format!("op-{n}"), &format!("t{n}"), blob(300), n)],
        )
        .await;
    }

    // Three records of 300 KiB fit a megabyte; a fourth does not.
    assert_eq!(
        pages(&core, 500).await,
        [vec![1, 2, 3], vec![4, 5, 6], vec![7, 8, 9], vec![10]]
    );
    // The row limit still ends a page first where it is the tighter bound.
    assert_eq!(pages(&core, 2).await.len(), 5);

    let page = core
        .pull(
            WS,
            PullRequest {
                since: 0,
                limit: 500,
            },
        )
        .await
        .unwrap();
    assert!(serde_json::to_vec(&page).unwrap().len() <= 1024 * 1024 + 256);
}

#[tokio::test]
async fn a_record_larger_than_the_page_budget_still_gets_through_alone() {
    let roomy = BasicValidator {
        max_bytes: 4 * 1024 * 1024,
        ..BasicValidator::default()
    };
    let core = SyncCore::with(MemoryServerStore::new(), roomy, Lww::default());
    push(
        &core,
        vec![
            put("a", "small-1", json!({}), 1),
            put("b", "large", blob(2048), 2),
            put("c", "small-2", json!({}), 3),
        ],
    )
    .await;
    assert_eq!(pages(&core, 500).await, [vec![1], vec![2], vec![3]]);
}

#[tokio::test]
async fn a_pull_reads_the_store_in_steps_sized_to_what_it_finds() {
    let core = SyncCore::new(WorkerStore::unhindered());
    let asked =
        |core: &SyncCore<WorkerStore>| std::mem::take(&mut *core.store().asked.lock().unwrap());

    // A few rows, as after an event: one small read answers the pull.
    for n in 1..=5u64 {
        push(
            &core,
            vec![put(&format!("a{n}"), &format!("t{n}"), json!({}), n)],
        )
        .await;
    }
    let page = core
        .pull(
            WS,
            PullRequest {
                since: 0,
                limit: 500,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        (page.changes.len(), page.cursor, page.has_more),
        (5, 5, false)
    );
    assert_eq!(asked(&core), [16]);

    // A long run of small rows: the second read takes the rest of the
    // page, and the page is what one read of `limit` rows would have been.
    for n in 6..=700u64 {
        push(
            &core,
            vec![put(&format!("a{n}"), &format!("t{n}"), json!({}), n)],
        )
        .await;
    }
    let page = core
        .pull(
            WS,
            PullRequest {
                since: 0,
                limit: 500,
            },
        )
        .await
        .unwrap();
    let seqs: Vec<u64> = page.changes.iter().map(|r| r.seq).collect();
    assert_eq!(seqs, (1..=500).collect::<Vec<u64>>());
    assert_eq!((page.cursor, page.has_more), (500, true));
    assert_eq!(asked(&core), [16, 484]);

    // Large rows: after the first read, never more than the budget has
    // room for.
    let big = SyncCore::new(WorkerStore::unhindered());
    for n in 1..=40u64 {
        push(
            &big,
            vec![put(&format!("b{n}"), &format!("t{n}"), blob(100), n)],
        )
        .await;
    }
    let page = big
        .pull(
            WS,
            PullRequest {
                since: 0,
                limit: 500,
            },
        )
        .await
        .unwrap();
    assert_eq!(page.changes.len(), 10);
    assert!(page.has_more);
    assert_eq!(asked(&big), [16]);
    // A limit below the first read is all that is asked for.
    big.pull(WS, PullRequest { since: 0, limit: 3 })
        .await
        .unwrap();
    assert_eq!(asked(&big), [3]);
}

#[tokio::test]
async fn a_record_rewritten_while_its_page_is_read_appears_once_at_its_latest_version() {
    let core = SyncCore::new(WorkerStore::unhindered());
    for n in 1..=40u64 {
        push(
            &core,
            vec![put(
                &format!("op-{n}"),
                &format!("t{n}"),
                json!({ "v": 1 }),
                n,
            )],
        )
        .await;
    }
    // Between the first read of the page and the second, t1 is written
    // again: it leaves seq 1, which the first read returned, for seq 41.
    *core.store().rewrite_after_first_read.lock().unwrap() = Some(Record {
        collection: "tasks".into(),
        id: "t1".into(),
        data: json!({ "v": 2 }),
        updated_at: 99,
        deleted: false,
        seq: 0,
    });

    let page = core
        .pull(
            WS,
            PullRequest {
                since: 0,
                limit: 500,
            },
        )
        .await
        .unwrap();
    let seqs: Vec<u64> = page.changes.iter().map(|r| r.seq).collect();
    assert_eq!(seqs, (2..=41).collect::<Vec<u64>>());
    let t1: Vec<&Record> = page.changes.iter().filter(|r| r.id == "t1").collect();
    assert_eq!(t1.len(), 1);
    assert_eq!(t1[0].data, json!({ "v": 2 }));
    assert_eq!((page.cursor, page.has_more), (41, false));
}

// ----- a snapshot read in pages -----

/// Every page of the snapshot, from the start to the end of the feed.
async fn snapshot_pages<S: ServerStore>(core: &SyncCore<S>) -> Vec<SnapshotPage> {
    let mut after = 0;
    let mut pages = Vec::new();
    loop {
        let page = core.snapshot_page(WS, after).await.unwrap();
        let last = !page.has_more;
        assert!(last || page.next > after, "a page that leads nowhere");
        after = page.next;
        pages.push(page);
        if last {
            return pages;
        }
    }
}

fn seqs(page: &SnapshotPage) -> Vec<u64> {
    page.records.iter().map(|record| record.seq).collect()
}

#[tokio::test]
async fn a_snapshot_read_in_pages_is_the_whole_workspace_a_megabyte_at_a_time() {
    let core = SyncCore::new(MemoryServerStore::new());
    for n in 1..=10u64 {
        push(
            &core,
            vec![put(&format!("op-{n}"), &format!("t{n}"), blob(300), n)],
        )
        .await;
    }
    // One record deleted and one rewritten: seqs 2 and 5 leave the feed
    // for a tombstone at 11 and a new version at 12.
    push(
        &core,
        vec![delete("gone", "t2", 50), put("again", "t5", blob(300), 51)],
    )
    .await;

    let pages = snapshot_pages(&core).await;
    // Three records of 300 KiB to a page, as in a pull. The tombstone is
    // passed over; the last page ends where the feed does.
    assert_eq!(
        pages.iter().map(seqs).collect::<Vec<_>>(),
        [vec![1, 3, 4], vec![6, 7, 8], vec![9, 10, 12]]
    );
    for page in &pages {
        assert_eq!(page.generation, 1);
        assert!(serde_json::to_vec(page).unwrap().len() <= 1024 * 1024 + 256);
        assert!(page.records.iter().all(|record| !record.deleted));
    }
    // The first page says where the workspace stood before it was read.
    assert_eq!(pages[0].cursor, 12);
    assert_eq!(
        pages
            .iter()
            .map(|p| (p.has_more, p.next))
            .collect::<Vec<_>>(),
        [(true, 4), (true, 8), (false, 12)]
    );

    // Nothing was written meanwhile, so the pages together are the
    // snapshot taken in one piece.
    let whole = core.snapshot(WS).await.unwrap();
    let mut expected = whole.records;
    expected.sort_by_key(|record| record.seq);
    let paged: Vec<Record> = pages.into_iter().flat_map(|page| page.records).collect();
    assert_eq!(paged, expected);
}

#[tokio::test]
async fn a_workspace_that_fits_one_page_is_a_complete_snapshot_in_one_answer() {
    let core = SyncCore::new(MemoryServerStore::new());
    // Empty: one page, nothing in it, at the very start.
    let empty = core.snapshot_page(WS, 0).await.unwrap();
    assert_eq!(
        (empty.generation, empty.cursor, empty.has_more, empty.next),
        (1, 0, false, 0)
    );
    assert!(empty.records.is_empty());

    push(
        &core,
        vec![
            put("a", "t1", json!({ "n": 1 }), 10),
            put("b", "t2", json!({ "n": 2 }), 11),
            delete("c", "t1", 12),
        ],
    )
    .await;
    let page = core.snapshot_page(WS, 0).await.unwrap();
    let whole = core.snapshot(WS).await.unwrap();
    assert!(!page.has_more);
    // The same answer as the snapshot in one piece: the cursor covers the
    // deletion, so a client that resumes there is not told of it again.
    assert_eq!(
        (page.generation, page.cursor),
        (whole.generation, whole.cursor)
    );
    assert_eq!(page.cursor, 3);
    assert_eq!(page.records, whole.records);
    assert_eq!(seqs(&page), [2]);
}

#[tokio::test]
async fn a_stretch_of_deletions_is_passed_in_bounded_steps() {
    let core = SyncCore::new(MemoryServerStore::new());
    for n in 0..25_000u64 {
        let tombstone = Record {
            collection: "tasks".into(),
            id: format!("gone-{n}"),
            data: Value::Null,
            updated_at: n + 1,
            deleted: true,
            seq: 0,
        };
        core.store().apply(WS, tombstone).await.unwrap();
    }
    push(&core, vec![put("live", "kept", json!({ "n": 1 }), 30_000)]).await;

    let pages = snapshot_pages(&core).await;
    // No page has to look through the whole stretch to answer...
    assert!(pages.len() >= 3, "{} pages", pages.len());
    let mut after = 0;
    for page in &pages {
        assert!(
            page.next - after <= 10_000,
            "one page passed {after}..{}",
            page.next
        );
        after = page.next;
    }
    // ...and the one live record is found at the end of it.
    let found: Vec<&str> = pages
        .iter()
        .flat_map(|page| &page.records)
        .map(|record| record.id.as_str())
        .collect();
    assert_eq!(found, ["kept"]);
    assert_eq!(after, 25_001);
}

#[tokio::test]
async fn a_record_deleted_while_its_page_is_read_is_left_out_of_the_page() {
    let core = SyncCore::new(WorkerStore::unhindered());
    for n in 1..=40u64 {
        push(
            &core,
            vec![put(
                &format!("op-{n}"),
                &format!("t{n}"),
                json!({ "v": 1 }),
                n,
            )],
        )
        .await;
    }
    // Between the first read of the page and the second, t1 is deleted:
    // the first read returned it live, the second its tombstone.
    *core.store().rewrite_after_first_read.lock().unwrap() = Some(Record {
        collection: "tasks".into(),
        id: "t1".into(),
        data: Value::Null,
        updated_at: 99,
        deleted: true,
        seq: 0,
    });

    let page = core.snapshot_page(WS, 0).await.unwrap();
    assert_eq!(seqs(&page), (2..=40).collect::<Vec<u64>>());
    assert_eq!((page.has_more, page.next), (false, 41));
    // The only page: exact as of where it ended, deletion included.
    assert_eq!(page.cursor, 41);
}

#[tokio::test]
async fn a_page_never_mixes_two_generations() {
    let core = SyncCore::new(WorkerStore::unhindered());
    for n in 1..=40u64 {
        push(
            &core,
            vec![put(
                &format!("op-{n}"),
                &format!("old-{n}"),
                json!({ "v": 1 }),
                n,
            )],
        )
        .await;
    }
    // A backup is restored between the first read of the page and the
    // second. What the first read returned belongs to a workspace that is
    // no more.
    *core.store().restore_after_first_read.lock().unwrap() = Some(vec![Record {
        collection: "tasks".into(),
        id: "restored".into(),
        data: json!({ "v": 2 }),
        updated_at: 7,
        deleted: false,
        seq: 0,
    }]);

    let page = core.snapshot_page(WS, 0).await.unwrap();
    assert_eq!(page.generation, 2);
    let ids: Vec<&str> = page.records.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(ids, ["restored"]);
    assert!(!page.has_more);
    assert_eq!(page.cursor, core.store().meta(WS).await.unwrap().cursor);
}
