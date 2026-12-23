//! The outbox: capturing local writes, coalescing them, freezing what has
//! been sent, and delivering it exactly once.
//!
//! These are the client obligations PROTOCOL.md calls *Capture* and
//! *Freeze (exact resend)*, checked from the outside: through the store's
//! outbox and through the requests that actually reach the wire.

#[macro_use]
mod common;

use common::*;
use conflux_client::{EngineConfig, EngineError, SyncStatus};
use conflux_core::types::OpKind;
use conflux_server::ServerStore;
use serde_json::json;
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

// ----- capture while a cycle is on the wire --------------------------------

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
