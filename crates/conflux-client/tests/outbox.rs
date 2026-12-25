//! The outbox: capturing local writes, coalescing them, freezing what has
//! been sent, and delivering it exactly once.
//!
//! These are the client obligations PROTOCOL.md calls *Capture*, *Freeze
//! (exact resend)*, *Bounded pushes* and *Field-level writes*, checked from
//! the outside: through the store's outbox and through the requests that
//! actually reach the wire.

#[macro_use]
mod common;

use common::*;
use conflux_client::{EngineConfig, EngineError, Patch, SyncEngine, SyncEvent, SyncStatus};
use conflux_core::store::LocalStore;
use conflux_core::types::{
    OpKind, Operation, PushRequest, Record, RecoveryKind, MAX_PAYLOAD_DEPTH,
};
use conflux_server::ServerStore;
use serde_json::{json, Value};
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn put_then_delete_coalesces_into_one_delete() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;

    a.go_offline();
    a.sync.put("tasks", "t1", json!({ "v": 1 })).await.unwrap();
    let created = a.outbox().await;
    a.sync.delete("tasks", "t1").await.unwrap();

    // One op, in the same queue slot and under the same id, now a delete.
    let outbox = a.outbox().await;
    assert_eq!(outbox.len(), 1);
    assert_eq!(outbox[0].op.op_id, created[0].op.op_id);
    assert_eq!(outbox[0].op.kind, OpKind::Delete);
    assert_eq!(outbox[0].op.data, None);
    assert!(outbox[0].op.updated_at > created[0].op.updated_at);
    assert_eq!(a.data("tasks", "t1").await, None);

    // The server never hears of the short-lived record's contents.
    a.go_online();
    a.settle().await;
    assert_eq!(server_data(&core, "tasks", "t1").await, None);
    assert_eq!(a.wire.pushes().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn writes_to_different_records_keep_their_order() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;

    a.go_offline();
    a.sync
        .put("tasks", "first", json!({ "n": 1 }))
        .await
        .unwrap();
    a.sync
        .put("tasks", "second", json!({ "n": 2 }))
        .await
        .unwrap();
    // Editing the first record again coalesces in place: it does not jump
    // behind the second.
    a.sync
        .put("tasks", "first", json!({ "n": 3 }))
        .await
        .unwrap();

    let ids: Vec<String> = a.outbox().await.into_iter().map(|p| p.op.id).collect();
    assert_eq!(ids, ["first", "second"]);
    assert_eq!(a.sync.status().pending(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_frozen_op_is_never_rewritten_and_is_resent_verbatim() {
    let core = server();
    // No live events: with them, the server's own `changed` signal for the
    // write whose response was lost makes the engine retry at once, and
    // the frozen state this test inspects would be gone before we look.
    let a = Rig::new(&core).polling_only().spawn().await;
    a.settle().await;

    // The push reaches the server, but its response is lost.
    a.net.drop_next_push_response();
    a.sync.put("docs", "d1", json!({ "rev": 1 })).await.unwrap();
    a.sync.sync_now().await.unwrap();
    assert_eq!(a.sync.status(), SyncStatus::Offline { pending: 1 });
    let frozen = a.outbox().await;
    assert!(frozen[0].inflight);

    // The user keeps typing. The new edit must not be folded into the op
    // the server may already hold a receipt for.
    a.sync.put("docs", "d1", json!({ "rev": 2 })).await.unwrap();
    let outbox = a.outbox().await;
    assert_eq!(outbox.len(), 2);
    assert_eq!(outbox[0], frozen[0], "the frozen op changed");
    assert!(!outbox[1].inflight);
    assert_eq!(outbox[1].op.data, Some(json!({ "rev": 2 })));
    assert_ne!(outbox[1].op.op_id, frozen[0].op.op_id);
    // The local view already shows the newest edit.
    assert_eq!(a.data("docs", "d1").await, Some(json!({ "rev": 2 })));

    a.settle().await;

    // On the wire: the retry carries the frozen op byte for byte, followed
    // by the newer edit.
    let pushes = a.wire.pushes();
    assert_eq!(pushes.len(), 2);
    assert_eq!(pushes[0].ops, vec![frozen[0].op.clone()]);
    assert_eq!(pushes[1].ops.len(), 2);
    assert_eq!(pushes[1].ops[0], frozen[0].op);
    assert_eq!(pushes[1].ops[1], outbox[1].op);

    // On the server: two versions were written in total, one per op. Had
    // the retry re-applied the frozen op, the feed would be at 3.
    assert_eq!(
        server_data(&core, "docs", "d1").await,
        Some(json!({ "rev": 2 }))
    );
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 2);
}

#[tokio::test(start_paused = true)]
async fn a_backlog_is_delivered_in_fifo_batches() {
    let core = server();
    let config = EngineConfig {
        push_batch: 3,
        ..test_config()
    };
    let a = Rig::new(&core).config(config).spawn().await;
    a.settle().await;

    a.go_offline();
    for i in 0..10 {
        a.sync
            .put("rows", format!("r{i}"), json!({ "i": i }))
            .await
            .unwrap();
    }
    assert_eq!(a.sync.status().pending(), 10);

    a.go_online();
    a.settle().await;

    let pushes = a.wire.pushes();
    let sizes: Vec<usize> = pushes.iter().map(|p| p.ops.len()).collect();
    assert_eq!(sizes, [3, 3, 3, 1]);
    let sent: Vec<String> = pushes
        .iter()
        .flat_map(|p| p.ops.iter().map(|op| op.id.clone()))
        .collect();
    let expected: Vec<String> = (0..10).map(|i| format!("r{i}")).collect();
    assert_eq!(sent, expected);

    // Applied in that order too: seq follows queue position.
    for i in 0..10u64 {
        let row = core
            .store()
            .get(WS, "rows", &format!("r{i}"))
            .await
            .unwrap()
            .expect("row");
        assert_eq!(row.seq, i + 1);
    }
}

#[tokio::test(start_paused = true)]
async fn ops_carry_the_generation_they_were_captured_under() {
    let core = server();

    // Captured before the replica has ever reached a server: generation 0.
    let a = Rig::new(&core).offline().spawn().await;
    a.sync.put("tasks", "early", json!({})).await.unwrap();
    assert_eq!(a.outbox().await[0].op.generation, 0);

    // First contact: the push is fenced (the server is at 1), the replica
    // adopts the workspace and replays the op under its real generation.
    a.go_online();
    a.settle().await;
    let pushes = a.wire.pushes();
    assert_eq!(pushes.len(), 2);
    assert_eq!((pushes[0].generation, pushes[0].ops[0].generation), (0, 0));
    assert_eq!((pushes[1].generation, pushes[1].ops[0].generation), (1, 1));
    assert_eq!(pushes[0].ops[0].op_id, pushes[1].ops[0].op_id);
    // A first boot is not a restore: nothing to archive.
    assert!(a.sync.recovery().await.unwrap().is_empty());
    assert_eq!(server_data(&core, "tasks", "early").await, Some(json!({})));

    // From here on, new work is stamped with the adopted generation.
    a.go_offline();
    a.sync.put("tasks", "later", json!({})).await.unwrap();
    assert_eq!(a.outbox().await[0].op.generation, 1);
}

#[tokio::test(start_paused = true)]
async fn a_failed_capture_is_reported_and_queues_nothing() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;

    a.store.fail_capture(true);
    let err = a
        .sync
        .put("tasks", "t1", json!({ "title": "lost?" }))
        .await
        .unwrap_err();
    assert!(matches!(err, EngineError::Store(_)), "got {err:?}");
    assert!(matches!(
        a.sync.delete("tasks", "t1").await,
        Err(EngineError::Store(_))
    ));
    // The caller was told, and nothing half-happened.
    assert_eq!(a.data("tasks", "t1").await, None);
    assert!(a.outbox().await.is_empty());
    assert_eq!(a.sync.status(), SyncStatus::Synced);

    // The engine is unharmed: the next write goes through.
    a.store.fail_capture(false);
    a.sync
        .put("tasks", "t1", json!({ "title": "kept" }))
        .await
        .unwrap();
    a.settle().await;
    assert_eq!(
        server_data(&core, "tasks", "t1").await,
        Some(json!({ "title": "kept" }))
    );
}

#[tokio::test(start_paused = true)]
async fn deleting_a_record_this_replica_never_saw_is_still_sent() {
    // Another replica may hold the record; "not here" is not "nowhere".
    let core = server();
    let a = client(&core, 1_000_000).await;
    let b = Rig::new(&core).clock(2_000_000).offline().spawn().await;

    a.sync.put("tasks", "t1", json!({ "v": 1 })).await.unwrap();
    a.settle().await;

    // `b` is offline and has never pulled t1.
    assert_eq!(b.data("tasks", "t1").await, None);
    b.sync.delete("tasks", "t1").await.unwrap();
    assert_eq!(b.sync.status().pending(), 1);

    b.go_online();
    settle_all(&[&a, &b]).await;
    assert_eq!(server_data(&core, "tasks", "t1").await, None);
    assert_eq!(a.data("tasks", "t1").await, None);
}

/// Several tasks write through clones of one handle while the engine syncs
/// underneath them, on a real multi-threaded runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_all_land_exactly_once() {
    const WRITERS: usize = 8;
    const PER_WRITER: usize = 25;

    let core = server();
    let a = client(&core, 1_000_000).await;
    let b = client(&core, 2_000_000).await;

    let mut tasks = Vec::new();
    for w in 0..WRITERS {
        let sync = a.sync.clone();
        tasks.push(tokio::spawn(async move {
            for i in 0..PER_WRITER {
                sync.put("rows", format!("w{w}-{i}"), json!({ "w": w, "i": i }))
                    .await
                    .unwrap();
                // Everyone also fights over one hot record.
                sync.put("rows", "hot", json!({ "w": w, "i": i }))
                    .await
                    .unwrap();
            }
        }));
    }
    for task in tasks {
        task.await.expect("writer task");
    }

    wait_until!("a drains", a.sync.status() == SyncStatus::Synced);
    let expected = WRITERS * PER_WRITER + 1;
    wait_until!(
        "b receives every row",
        b.sync.list("rows").await.unwrap().len() == expected
            && b.sync.status() == SyncStatus::Synced
    );

    // Server, writer and reader agree on every record, the contested one
    // included.
    let (server_rows, _) = core.store().snapshot(WS).await.unwrap();
    assert_eq!(server_rows.len(), expected);
    for row in server_rows {
        assert_eq!(a.data("rows", &row.id).await.as_ref(), Some(&row.data));
        wait_until!(
            "b converges on the row",
            b.data("rows", &row.id).await.as_ref() == Some(&row.data)
        );
    }
    assert!(a.outbox().await.is_empty());

    a.sync.shutdown().await;
    b.sync.shutdown().await;
}

// ----- the size of a push -----

/// A payload whose op comes to a little over a kilobyte on the wire.
fn kilobyte(n: usize) -> Value {
    json!({ "n": n, "body": "x".repeat(1000) })
}

/// The size of a push as an HTTP transport sends it.
fn body_len(push: &PushRequest) -> usize {
    serde_json::to_vec(push).unwrap().len()
}

/// The record ids each push carried, push by push.
fn ids_sent(pushes: &[PushRequest]) -> Vec<Vec<String>> {
    pushes
        .iter()
        .map(|push| push.ops.iter().map(|op| op.id.clone()).collect())
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_backlog_is_cut_into_requests_that_fit_the_byte_budget() {
    const BUDGET: usize = 2_500;
    let core = server();
    let config = EngineConfig {
        push_bytes: BUDGET,
        ..test_config()
    };
    let a = Rig::new(&core).config(config).spawn().await;
    a.settle().await;

    a.go_offline();
    for i in 0..5 {
        a.sync
            .put("rows", format!("r{i}"), kilobyte(i))
            .await
            .unwrap();
    }
    a.go_online();
    a.settle().await;

    // Two of these fit the budget, three do not.
    let pushes = a.wire.pushes();
    assert_eq!(
        ids_sent(&pushes),
        [vec!["r0", "r1"], vec!["r2", "r3"], vec!["r4"]]
    );
    for (n, push) in pushes.iter().enumerate() {
        assert!(body_len(push) <= BUDGET, "push {n} is over the budget");
        // Each batch is as long as the budget allows: the op that leads
        // the next request would not have fitted into this one.
        if let Some(next) = pushes.get(n + 1) {
            let mut longer = push.clone();
            longer.ops.push(next.ops[0].clone());
            assert!(body_len(&longer) > BUDGET, "push {n} stopped early");
        }
    }

    // Delivered once each, in the order they were written.
    for i in 0..5u64 {
        let row = core
            .store()
            .get(WS, "rows", &format!("r{i}"))
            .await
            .unwrap()
            .expect("row");
        assert_eq!(row.seq, i + 1);
    }
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 5);
}

/// The ops the engine reported as refused, as `(record id, reason)`.
fn refusals(events: &mut tokio::sync::broadcast::Receiver<SyncEvent>) -> Vec<(String, String)> {
    let mut refused = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let SyncEvent::OpRefused { op, reason } = event {
            refused.push((op.id, reason));
        }
    }
    refused
}

#[tokio::test(start_paused = true)]
async fn an_op_too_large_for_any_push_is_set_aside_and_the_queue_moves_on() {
    let core = server();
    let config = EngineConfig {
        push_bytes: 2_500,
        ..test_config()
    };
    let a = Rig::new(&core).config(config).spawn().await;
    a.settle().await;
    let mut events = a.sync.events();

    a.go_offline();
    let large = json!({ "body": "x".repeat(5_000) });
    a.sync.put("rows", "small-1", json!({})).await.unwrap();
    a.sync.put("rows", "large", large.clone()).await.unwrap();
    a.sync.put("rows", "small-2", json!({})).await.unwrap();
    a.sync.put("rows", "small-3", json!({})).await.unwrap();
    a.go_online();
    a.settle().await;

    // No request could carry the large op, so none was built around it.
    // Sent anyway, it would have been turned away with its whole request,
    // again and again, and nothing behind it would ever have left. The
    // ops around it went in order.
    let pushes = a.wire.pushes();
    assert_eq!(
        ids_sent(&pushes),
        [vec!["small-1"], vec!["small-2", "small-3"]]
    );
    assert!(pushes.iter().all(|push| body_len(push) <= 2_500));
    assert_eq!(server_data(&core, "rows", "large").await, None);
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 3);
    assert_eq!(a.sync.status(), SyncStatus::Synced);
    assert!(a.outbox().await.is_empty());

    // It was not dropped on the floor: the payload is in the recovery
    // log, with a reason that names the setting, and the application was
    // told, exactly as for an op the server refused.
    let recovery = a.sync.recovery().await.unwrap();
    assert_eq!(recovery.len(), 1);
    assert_eq!(recovery[0].kind, RecoveryKind::Refused);
    assert_eq!(recovery[0].ops.len(), 1);
    assert_eq!(recovery[0].ops[0].id, "large");
    assert_eq!(recovery[0].ops[0].data, Some(large));
    let reason = recovery[0].reason.clone().expect("a reason");
    assert!(
        reason.contains("push_bytes") && reason.contains("2500"),
        "{reason}"
    );
    assert_eq!(refusals(&mut events), [("large".to_string(), reason)]);

    // And the replica shows what the server holds: the record that never
    // got there is gone, the others are as written.
    assert_eq!(a.data("rows", "large").await, None);
    for id in ["small-1", "small-2", "small-3"] {
        assert_eq!(a.data("rows", id).await, Some(json!({})));
    }
}

#[tokio::test(start_paused = true)]
async fn with_default_settings_a_huge_record_does_not_strand_the_edits_behind_it() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;

    a.go_offline();
    // Three megabytes: more than the reference router accepts in a request
    // body, so a push that carried it would be turned away whole.
    a.sync
        .put(
            "rows",
            "huge",
            json!({ "body": "x".repeat(3 * 1024 * 1024) }),
        )
        .await
        .unwrap();
    for i in 0..20 {
        a.sync
            .put("rows", format!("r{i}"), json!({ "i": i }))
            .await
            .unwrap();
    }
    a.go_online();
    a.settle().await;

    let pushes = a.wire.pushes();
    assert!(
        pushes.iter().all(|push| body_len(push) <= 1024 * 1024),
        "a request over the push budget was sent"
    );
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 20);
    for i in 0..20 {
        assert!(server_data(&core, "rows", &format!("r{i}")).await.is_some());
    }
    assert_eq!(a.sync.status(), SyncStatus::Synced);
    let recovery = a.sync.recovery().await.unwrap();
    assert_eq!(recovery.len(), 1);
    assert_eq!(recovery[0].ops[0].id, "huge");
}

/// A replica that an earlier run left with a large op frozen (it was sent
/// under a roomier budget and the response never came), restarted with a
/// budget the op no longer fits.
#[tokio::test(start_paused = true)]
async fn a_frozen_op_that_no_longer_fits_is_set_aside_too() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;

    a.go_offline();
    a.sync
        .put("rows", "large", json!({ "body": "x".repeat(5_000) }))
        .await
        .unwrap();
    a.sync.put("rows", "small", json!({})).await.unwrap();
    a.sync.sync_now().await.unwrap();
    assert!(a.outbox().await.iter().all(|p| p.inflight));
    a.sync.shutdown().await;

    let config = EngineConfig {
        push_bytes: 2_500,
        ..test_config()
    };
    let restarted = Rig::new(&core)
        .store(a.store.clone())
        .config(config)
        .spawn()
        .await;
    restarted.settle().await;

    assert_eq!(ids_sent(&restarted.wire.pushes()), [vec!["small"]]);
    assert!(restarted.outbox().await.is_empty());
    let recovery = restarted.sync.recovery().await.unwrap();
    assert_eq!(recovery.len(), 1);
    assert_eq!(recovery[0].ops[0].id, "large");
    // The server never had it, and after the repair neither has the
    // replica.
    assert_eq!(restarted.data("rows", "large").await, None);
    assert_eq!(restarted.data("rows", "small").await, Some(json!({})));
}

#[tokio::test]
async fn a_push_budget_too_small_for_any_op_is_a_configuration_error() {
    let core = server();
    for push_bytes in [0, 255] {
        let net = std::sync::Arc::new(conflux_server::LoopbackTransport::new(core.clone(), WS));
        let refused = SyncEngine::builder()
            .store(conflux_client::MemoryStore::new())
            .transport_arc(net)
            .config(EngineConfig {
                push_bytes,
                ..test_config()
            })
            .spawn()
            .await;
        assert!(
            matches!(&refused, Err(EngineError::Misconfigured(why)) if why.contains("push_bytes")),
            "push_bytes = {push_bytes}"
        );
    }
    // The least that is accepted.
    let config = EngineConfig {
        push_bytes: 256,
        ..test_config()
    };
    let a = Rig::new(&core).config(config).spawn().await;
    a.sync.put("rows", "r1", json!({})).await.unwrap();
    a.settle().await;
    assert_eq!(server_data(&core, "rows", "r1").await, Some(json!({})));
}

// ----- how much of the queue a flush reads -----

#[tokio::test(start_paused = true)]
async fn a_flush_reads_about_as_much_of_the_queue_as_it_sends() {
    let core = server();
    let config = EngineConfig {
        push_bytes: 2_500,
        ..test_config()
    };
    let a = Rig::new(&core).config(config).spawn().await;
    a.settle().await;

    // Ten ops of a kilobyte each, two to a request. After the first look
    // at the queue, each batch is built from a read of three: the two that
    // go and the one that shows where the batch ends.
    a.go_offline();
    for i in 0..10 {
        a.sync
            .put("rows", format!("big{i}"), kilobyte(i))
            .await
            .unwrap();
    }
    a.store.outbox_reads();
    a.go_online();
    a.settle().await;
    assert_eq!(a.wire.pushes().len(), 5);
    // Every flush opens with one read of sixteen (the later ones find the
    // queue empty). The one that drained the backlog went on in threes:
    // four reads that each built a batch, and the one that found nothing
    // left.
    let reads = a.store.outbox_reads();
    assert_eq!(reads[0], 16);
    assert!(
        reads.iter().all(|&asked| asked == 16 || asked == 3),
        "a batch of two was built from a longer read: {reads:?}"
    );
    assert_eq!(reads.iter().filter(|&&asked| asked == 3).count(), 5);
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 10);
}

#[tokio::test(start_paused = true)]
async fn a_long_backlog_of_small_ops_still_leaves_in_full_batches() {
    let core = server();
    let config = EngineConfig {
        push_batch: 50,
        ..test_config()
    };
    let a = Rig::new(&core).config(config).spawn().await;
    a.settle().await;

    a.go_offline();
    for i in 0..120 {
        a.sync
            .put("rows", format!("r{i}"), json!({ "i": i }))
            .await
            .unwrap();
    }
    a.store.outbox_reads();
    a.go_online();
    a.settle().await;

    // The read grows until it holds a whole batch, and stays there.
    let sizes: Vec<usize> = a.wire.pushes().iter().map(|p| p.ops.len()).collect();
    assert_eq!(sizes, [50, 50, 20]);
    // Three batches and the look that found the queue empty; whatever
    // follows is a later flush opening on an empty queue.
    let reads = a.store.outbox_reads();
    assert_eq!(&reads[..6], [16, 32, 50, 50, 50, 50]);
    assert!(reads[6..].iter().all(|&asked| asked == 16), "{reads:?}");
    // In the order they were written.
    let sent: Vec<String> = a
        .wire
        .pushes()
        .into_iter()
        .flat_map(|p| p.ops)
        .map(|op| op.id)
        .collect();
    let written: Vec<String> = (0..120).map(|i| format!("r{i}")).collect();
    assert_eq!(sent, written);
}

// ----- payloads nested too deep -----

/// A payload nested exactly `depth` levels.
fn nested(depth: usize) -> Value {
    let mut value = json!("leaf");
    for _ in 0..depth {
        value = Value::Array(vec![value]);
    }
    value
}

#[tokio::test(start_paused = true)]
async fn a_write_nested_too_deep_is_rejected_before_it_is_captured() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;
    a.sync
        .put("tasks", "t1", json!({ "title": "kept" }))
        .await
        .unwrap();
    a.settle().await;

    let rejected = |result: Result<(), EngineError>| {
        assert!(
            matches!(&result, Err(EngineError::Rejected(why)) if why.contains("nested")),
            "{result:?}"
        );
    };
    // A new record, a put over an existing one, and a patch that would
    // make an existing one too deep.
    rejected(
        a.sync
            .put("tasks", "deep", nested(MAX_PAYLOAD_DEPTH + 1))
            .await,
    );
    rejected(
        a.sync
            .put("tasks", "t1", json!({ "tree": nested(MAX_PAYLOAD_DEPTH) }))
            .await,
    );
    rejected(
        a.sync
            .patch(
                "tasks",
                "t1",
                Patch::new().set("tree", nested(MAX_PAYLOAD_DEPTH)),
            )
            .await
            .map(drop),
    );
    // Nothing was written and nothing queued.
    assert_eq!(a.data("tasks", "deep").await, None);
    assert_eq!(
        a.data("tasks", "t1").await,
        Some(json!({ "title": "kept" }))
    );
    assert!(a.outbox().await.is_empty());

    // At the limit a payload is an ordinary write, and arrives.
    let at_limit = nested(MAX_PAYLOAD_DEPTH);
    a.sync
        .put("tasks", "limit", at_limit.clone())
        .await
        .unwrap();
    a.settle().await;
    assert_eq!(server_data(&core, "tasks", "limit").await, Some(at_limit));
}

/// An op that an earlier build captured before the depth rule existed.
#[tokio::test(start_paused = true)]
async fn a_queued_op_nested_too_deep_is_set_aside_and_the_queue_moves_on() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;
    a.sync.shutdown().await;

    let deep = nested(MAX_PAYLOAD_DEPTH + 1);
    let record = Record {
        collection: "tasks".into(),
        id: "deep".into(),
        data: deep.clone(),
        updated_at: 1 << 30,
        deleted: false,
        seq: 0,
    };
    let op = Operation {
        op_id: "legacy-op".into(),
        collection: "tasks".into(),
        id: "deep".into(),
        kind: OpKind::Put,
        data: Some(deep),
        updated_at: 1 << 30,
        generation: 1,
    };
    a.store.apply_local(&record, &op).await.unwrap();

    let restarted = Rig::new(&core).store(a.store.clone()).spawn().await;
    restarted
        .sync
        .put("tasks", "after", json!({}))
        .await
        .unwrap();
    restarted.settle().await;

    assert_eq!(ids_sent(&restarted.wire.pushes()), [vec!["after"]]);
    assert_eq!(server_data(&core, "tasks", "after").await, Some(json!({})));
    let recovery = restarted.sync.recovery().await.unwrap();
    assert_eq!(recovery.len(), 1);
    assert_eq!(recovery[0].ops[0].op_id, "legacy-op");
    assert!(recovery[0].reason.as_deref().unwrap().contains("nested"));
    assert_eq!(restarted.data("tasks", "deep").await, None);
    assert!(restarted.outbox().await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn whichever_bound_is_reached_first_ends_the_batch() {
    let core = server();
    let config = EngineConfig {
        push_batch: 3,
        push_bytes: 2_500,
        ..test_config()
    };
    let a = Rig::new(&core).config(config).spawn().await;
    a.settle().await;

    a.go_offline();
    for i in 0..3 {
        a.sync
            .put("rows", format!("big{i}"), kilobyte(i))
            .await
            .unwrap();
    }
    for i in 0..4 {
        a.sync
            .put("rows", format!("tiny{i}"), json!({ "n": i }))
            .await
            .unwrap();
    }
    a.go_online();
    a.settle().await;

    assert_eq!(
        ids_sent(&a.wire.pushes()),
        [
            vec!["big0", "big1"],           // a third would pass the byte budget
            vec!["big2", "tiny0", "tiny1"], // three ops, well within the bytes
            vec!["tiny2", "tiny3"],
        ]
    );
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 7);
}

/// A replica that an earlier attempt left with its whole backlog frozen in
/// one batch, as a build without the byte budget would, and which has
/// since been given a smaller budget.
#[tokio::test(start_paused = true)]
async fn ops_frozen_as_one_batch_are_resent_unchanged_in_smaller_ones() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;

    a.go_offline();
    for i in 0..5 {
        a.sync
            .put("rows", format!("r{i}"), kilobyte(i))
            .await
            .unwrap();
    }
    // One attempt with all five in it: it fails, and they stay frozen.
    a.sync.sync_now().await.unwrap();
    assert_eq!(ids_sent(&a.wire.pushes()).concat().len(), 5);
    let frozen = a.outbox().await;
    assert!(frozen.iter().all(|p| p.inflight));
    a.sync.shutdown().await;

    let config = EngineConfig {
        push_bytes: 2_500,
        ..test_config()
    };
    let restarted = Rig::new(&core)
        .store(a.store.clone())
        .config(config)
        .spawn()
        .await;
    restarted.settle().await;

    // Same ops, same payloads, same order; only the grouping differs.
    let pushes = restarted.wire.pushes();
    let sizes: Vec<usize> = pushes.iter().map(|p| p.ops.len()).collect();
    assert_eq!(sizes, [2, 2, 1]);
    let resent: Vec<_> = pushes.into_iter().flat_map(|p| p.ops).collect();
    let expected: Vec<_> = frozen.into_iter().map(|p| p.op).collect();
    assert_eq!(resent, expected);
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 5);
    assert!(restarted.outbox().await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_write_made_while_a_batch_is_on_the_wire_follows_the_rest_of_the_backlog() {
    let core = server();
    let config = EngineConfig {
        push_bytes: 2_500,
        ..test_config()
    };
    let a = Rig::new(&core).config(config).spawn().await;
    a.settle().await;

    a.wire.set_push_delay(Duration::from_secs(2));
    for i in 0..3 {
        a.sync
            .put("rows", format!("r{i}"), kilobyte(i))
            .await
            .unwrap();
    }
    // Past the debounce: the first two are on the wire, the third waits
    // for the next request.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(a.sync.status(), SyncStatus::Syncing { pending: 3 });
    let outbox = a.outbox().await;
    let frozen: Vec<bool> = outbox.iter().map(|p| p.inflight).collect();
    assert_eq!(frozen, [true, true, false], "only what was sent is frozen");

    a.sync.put("rows", "late", json!({})).await.unwrap();
    // The op that was left out of the first request is not frozen, so an
    // edit to its record still coalesces into it.
    a.sync
        .put("rows", "r2", json!({ "edited": true }))
        .await
        .unwrap();
    assert_eq!(a.outbox().await.len(), 4);

    wait_until!(
        "everything to be delivered",
        a.sync.status() == SyncStatus::Synced
    );
    assert_eq!(
        ids_sent(&a.wire.pushes()),
        [vec!["r0", "r1"], vec!["r2", "late"]]
    );
    assert_eq!(
        server_data(&core, "rows", "r2").await,
        Some(json!({ "edited": true }))
    );
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 4);
}

// ----- field-level writes -----

#[tokio::test(start_paused = true)]
async fn a_patch_is_captured_as_a_put_of_the_resulting_payload() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.sync
        .put("tasks", "t1", json!({ "title": "base", "draft": true }))
        .await
        .unwrap();
    a.settle().await;

    a.go_offline();
    let changes = Patch::new().set("done", json!(true)).remove("draft");
    assert!(a.sync.patch("tasks", "t1", changes).await.unwrap());

    let patched = json!({ "title": "base", "done": true });
    assert_eq!(a.data("tasks", "t1").await, Some(patched.clone()));
    assert_eq!(a.sync.status().pending(), 1);
    // The protocol knows nothing of patches: what is queued is a put.
    let outbox = a.outbox().await;
    assert_eq!(outbox.len(), 1);
    assert_eq!(outbox[0].op.kind, OpKind::Put);
    assert_eq!(outbox[0].op.data, Some(patched.clone()));

    a.go_online();
    a.settle().await;
    assert_eq!(server_data(&core, "tasks", "t1").await, Some(patched));
}

#[tokio::test(start_paused = true)]
async fn a_patch_that_changes_nothing_queues_nothing_and_starts_no_sync() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    let base = json!({ "title": "base", "due": null });
    a.sync.put("tasks", "t1", base.clone()).await.unwrap();
    a.settle().await;
    let (pushes, pulls) = (a.wire.pushes().len(), a.wire.pulls().len());

    let no_ops = [
        Patch::new(),
        Patch::new().set("title", json!("base")),
        Patch::new().set("due", Value::Null),
        Patch::new().remove("never-there"),
        Patch::new().set("_f", json!({ "title": 1 })),
    ];
    for patch in no_ops {
        let described = format!("{patch:?}");
        let queued = a.sync.patch("tasks", "t1", patch).await.unwrap();
        assert!(!queued, "{described}");
    }

    assert!(a.outbox().await.is_empty());
    assert_eq!(a.data("tasks", "t1").await, Some(base));
    assert_eq!(a.sync.status(), SyncStatus::Synced);
    // No flush was scheduled either.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        (a.wire.pushes().len(), a.wire.pulls().len()),
        (pushes, pulls)
    );
}

#[tokio::test(start_paused = true)]
async fn a_patch_cannot_create_a_record_or_bring_a_deleted_one_back() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.sync
        .put("tasks", "t1", json!({ "title": "base" }))
        .await
        .unwrap();
    a.settle().await;
    let retitle = || Patch::new().set("title", json!("patched"));

    // A record this replica has never held.
    assert!(!a.sync.patch("tasks", "ghost", retitle()).await.unwrap());
    assert_eq!(a.data("tasks", "ghost").await, None);
    assert!(a.outbox().await.is_empty());

    // A record deleted here, the delete still queued.
    a.go_offline();
    a.sync.delete("tasks", "t1").await.unwrap();
    assert!(!a.sync.patch("tasks", "t1", retitle()).await.unwrap());
    assert_eq!(a.data("tasks", "t1").await, None);
    let outbox = a.outbox().await;
    assert_eq!(outbox.len(), 1);
    assert_eq!(outbox[0].op.kind, OpKind::Delete);

    a.go_online();
    a.settle().await;
    assert_eq!(server_data(&core, "tasks", "t1").await, None);
    assert_eq!(server_data(&core, "tasks", "ghost").await, None);
}

#[tokio::test(start_paused = true)]
async fn a_patch_to_a_record_another_replica_deleted_is_dropped() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    let b = client(&core, 2_000_000).await;
    a.sync
        .put("tasks", "t1", json!({ "title": "base" }))
        .await
        .unwrap();
    settle_all(&[&a, &b]).await;

    // The deletion has reached `a` by the time its user saves an edit.
    b.sync.delete("tasks", "t1").await.unwrap();
    settle_all(&[&a, &b]).await;
    let retitle = Patch::new().set("title", json!("too late"));
    assert!(!a.sync.patch("tasks", "t1", retitle).await.unwrap());

    assert!(a.outbox().await.is_empty());
    settle_all(&[&a, &b]).await;
    assert_eq!(server_data(&core, "tasks", "t1").await, None);
    assert_eq!(a.data("tasks", "t1").await, None);
    assert_eq!(b.data("tasks", "t1").await, None);
}

#[tokio::test(start_paused = true)]
async fn a_patch_that_races_a_remote_delete_loses_to_the_tombstone() {
    let core = server();
    let a = client(&core, 3_000_000).await;
    let b = client(&core, 2_000_000).await;
    a.sync
        .put("tasks", "t1", json!({ "title": "base" }))
        .await
        .unwrap();
    settle_all(&[&a, &b]).await;

    // `a` has not heard of the deletion yet, so its patch is captured...
    a.go_offline();
    b.sync.delete("tasks", "t1").await.unwrap();
    b.settle().await;
    let retitle = Patch::new().set("title", json!("raced"));
    assert!(a.sync.patch("tasks", "t1", retitle).await.unwrap());
    assert_eq!(
        a.data("tasks", "t1").await,
        Some(json!({ "title": "raced" }))
    );

    // ...and settled like any put that meets a tombstone, newer clock or
    // not: the record stays deleted and `a` repairs its view.
    a.go_online();
    settle_all(&[&a, &b]).await;
    assert_eq!(server_data(&core, "tasks", "t1").await, None);
    assert_eq!(a.data("tasks", "t1").await, None);
    assert_eq!(b.data("tasks", "t1").await, None);
}

#[tokio::test(start_paused = true)]
async fn a_patch_to_a_payload_without_fields_is_dropped() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.sync.put("notes", "text", json!("plain")).await.unwrap();
    a.sync.put("notes", "list", json!([1, 2, 3])).await.unwrap();
    a.sync.put("notes", "null", Value::Null).await.unwrap();
    a.settle().await;

    for id in ["text", "list", "null"] {
        let patch = Patch::new().set("title", json!("x"));
        assert!(!a.sync.patch("notes", id, patch).await.unwrap(), "{id}");
    }
    assert!(a.outbox().await.is_empty());
    assert_eq!(a.data("notes", "text").await, Some(json!("plain")));
    assert_eq!(a.data("notes", "list").await, Some(json!([1, 2, 3])));
}

#[tokio::test(start_paused = true)]
async fn a_patch_coalesces_into_the_records_unsent_op() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;

    a.go_offline();
    a.sync
        .put("tasks", "first", json!({ "title": "one" }))
        .await
        .unwrap();
    a.sync
        .put("tasks", "second", json!({ "title": "two" }))
        .await
        .unwrap();
    let created = a.outbox().await;

    let done = Patch::new().set("done", json!(true));
    assert!(a.sync.patch("tasks", "first", done).await.unwrap());

    // Still two ops. The first kept its id and its place in the queue and
    // now carries the patched payload.
    let outbox = a.outbox().await;
    assert_eq!(outbox.len(), 2);
    assert_eq!(outbox[0].op.op_id, created[0].op.op_id);
    assert_eq!(
        outbox[0].op.data,
        Some(json!({ "title": "one", "done": true }))
    );
    assert!(outbox[0].op.updated_at > created[0].op.updated_at);
    assert_eq!(outbox[1], created[1]);

    // The server sees one write per record.
    a.go_online();
    a.settle().await;
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 2);
    assert_eq!(
        server_data(&core, "tasks", "first").await,
        Some(json!({ "title": "one", "done": true }))
    );
}

#[tokio::test(start_paused = true)]
async fn a_patch_queues_behind_an_op_that_was_already_sent() {
    let core = server();
    // Polling only, for the reason given on the frozen-op test above.
    let a = Rig::new(&core).polling_only().spawn().await;
    a.settle().await;

    // The push reaches the server, but its response is lost.
    a.net.drop_next_push_response();
    a.sync
        .put("docs", "d1", json!({ "title": "draft", "rev": 1 }))
        .await
        .unwrap();
    a.sync.sync_now().await.unwrap();
    assert_eq!(a.sync.status(), SyncStatus::Offline { pending: 1 });
    let frozen = a.outbox().await;
    assert!(frozen[0].inflight);

    let bump = Patch::new().set("rev", json!(2));
    assert!(a.sync.patch("docs", "d1", bump).await.unwrap());

    // The server may hold a receipt for the frozen op under its payload:
    // the patch became a second op behind it.
    let patched = json!({ "title": "draft", "rev": 2 });
    let outbox = a.outbox().await;
    assert_eq!(outbox.len(), 2);
    assert_eq!(outbox[0], frozen[0], "the frozen op changed");
    assert!(!outbox[1].inflight);
    assert_eq!(outbox[1].op.data, Some(patched.clone()));
    assert_eq!(a.data("docs", "d1").await, Some(patched.clone()));

    a.settle().await;
    assert_eq!(server_data(&core, "docs", "d1").await, Some(patched));
    // Two versions written, one per op: the retry was answered from the
    // receipt.
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, 2);
}

#[tokio::test(start_paused = true)]
async fn a_patch_made_during_a_slow_push_is_captured_at_once_and_sent_next() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.sync
        .put("tasks", "t1", json!({ "title": "base" }))
        .await
        .unwrap();
    a.settle().await;
    let before = a.wire.pushes().len();

    a.wire.set_push_delay(Duration::from_secs(2));
    a.sync.put("tasks", "other", json!({})).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(a.sync.status(), SyncStatus::Syncing { pending: 1 });

    let asked_at = tokio::time::Instant::now();
    let done = Patch::new().set("done", json!(true));
    assert!(a.sync.patch("tasks", "t1", done).await.unwrap());
    let waited = asked_at.elapsed();
    assert!(
        waited < Duration::from_millis(100),
        "capturing a patch took {waited:?}"
    );
    let patched = json!({ "title": "base", "done": true });
    assert_eq!(a.data("tasks", "t1").await, Some(patched.clone()));
    assert_eq!(a.sync.status(), SyncStatus::Syncing { pending: 2 });
    // A patch that changes nothing is answered just as promptly.
    let same = Patch::new().set("done", json!(true));
    assert!(!a.sync.patch("tasks", "t1", same).await.unwrap());
    assert!(asked_at.elapsed() < Duration::from_millis(100));

    wait_until!(
        "both writes to be delivered",
        a.sync.status() == SyncStatus::Synced
    );
    assert_eq!(
        ids_sent(&a.wire.pushes()[before..]),
        [vec!["other"], vec!["t1"]]
    );
    assert_eq!(server_data(&core, "tasks", "t1").await, Some(patched));
}

#[tokio::test(start_paused = true)]
async fn a_patch_that_cannot_be_captured_is_reported_and_changes_nothing() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    let base = json!({ "title": "base" });
    a.sync.put("tasks", "t1", base.clone()).await.unwrap();
    a.settle().await;

    a.store.fail_capture(true);
    let retitle = || Patch::new().set("title", json!("patched"));
    let err = a.sync.patch("tasks", "t1", retitle()).await.unwrap_err();
    assert!(matches!(err, EngineError::Store(_)), "got {err:?}");
    assert_eq!(a.data("tasks", "t1").await, Some(base));
    assert!(a.outbox().await.is_empty());

    // The engine is unharmed, and a stopped one says so.
    a.store.fail_capture(false);
    assert!(a.sync.patch("tasks", "t1", retitle()).await.unwrap());
    a.settle().await;
    a.sync.shutdown().await;
    assert!(matches!(
        a.sync
            .patch("tasks", "t1", Patch::new().remove("title"))
            .await,
        Err(EngineError::Closed)
    ));
}

// ----- capture while a cycle is on the wire -----

/// "The network is a background concern": a write is captured as soon as
/// the store has it, however long the request the engine is waiting on
/// takes. (On a connection that silently drops packets, that request can
/// take as long as the transport's timeout.)
#[tokio::test(start_paused = true)]
async fn a_write_made_during_a_slow_push_is_captured_at_once_and_sent_next() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;
    let before = a.wire.pushes().len();

    a.wire.set_push_delay(Duration::from_secs(2));
    a.sync.put("tasks", "first", json!({})).await.unwrap();
    // Past the debounce: the push carrying `first` is now in flight.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(a.sync.status(), SyncStatus::Syncing { pending: 1 });

    let asked_at = tokio::time::Instant::now();
    a.sync.put("tasks", "second", json!({})).await.unwrap();
    let waited = asked_at.elapsed();
    assert!(
        waited < Duration::from_millis(100),
        "capturing a local write took {waited:?}"
    );
    // Captured means readable and counted, not merely accepted.
    assert_eq!(a.data("tasks", "second").await, Some(json!({})));
    assert_eq!(a.sync.status(), SyncStatus::Syncing { pending: 2 });

    wait_until!(
        "both writes to be delivered",
        a.sync.status() == SyncStatus::Synced
    );
    // `first` was frozen when it left, so `second` could not join it; it
    // went out in the next request of the same flush.
    let sent: Vec<Vec<String>> = a.wire.pushes()[before..]
        .iter()
        .map(|push| push.ops.iter().map(|op| op.id.clone()).collect())
        .collect();
    assert_eq!(sent, [["first"], ["second"]]);
    for id in ["first", "second"] {
        assert_eq!(server_data(&core, "tasks", id).await, Some(json!({})));
    }
}

#[tokio::test(start_paused = true)]
async fn an_edit_made_while_its_record_is_on_the_wire_queues_behind_it() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;
    let before = a.wire.pushes().len();

    a.wire.set_push_delay(Duration::from_secs(2));
    a.sync.put("tasks", "t1", json!({ "v": 1 })).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    // The same record again, while its first version is being sent. The
    // op on the wire is frozen: the edit must not be folded into it.
    a.sync.put("tasks", "t1", json!({ "v": 2 })).await.unwrap();
    assert_eq!(a.outbox().await.len(), 2);

    wait_until!(
        "both versions to be delivered",
        a.sync.status() == SyncStatus::Synced
    );
    let versions: Vec<Option<serde_json::Value>> = a.wire.pushes()[before..]
        .iter()
        .flat_map(|push| push.ops.iter().map(|op| op.data.clone()))
        .collect();
    assert_eq!(versions, [Some(json!({ "v": 1 })), Some(json!({ "v": 2 }))]);
    assert_eq!(
        server_data(&core, "tasks", "t1").await,
        Some(json!({ "v": 2 }))
    );
    assert_eq!(a.data("tasks", "t1").await, Some(json!({ "v": 2 })));
}
