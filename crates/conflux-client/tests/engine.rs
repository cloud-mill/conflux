//! End-to-end engine tests over an in-process server (loopback transport):
//! convergence, offline healing, idempotent retry, conflict policies,
//! restore adoption with replay, refusal recovery, and crash restart.

#[macro_use]
mod common;

use common::*;
use conflux_client::{MemoryStore, SyncEngine, SyncHandle, SyncStatus};
use conflux_core::resolver::FieldLwwResolve;
use conflux_core::types::RecoveryKind;
use conflux_server::{
    BasicValidator, FieldLww, LoopbackTransport, Lww, MemoryServerStore, ServerStore, SyncCore,
};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

async fn data_eq(
    sync: &SyncHandle,
    collection: &str,
    id: &str,
    expected: &serde_json::Value,
) -> bool {
    match sync.get(collection, id).await.expect("get") {
        Some(r) => &r.data == expected,
        None => false,
    }
}

#[tokio::test]
async fn two_clients_converge_through_live_events() {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let a = client(&core, 1_000_000).await;
    let b = client(&core, 1_000_001).await;

    let task = json!({ "title": "write the docs" });
    a.sync.put("tasks", "t1", task.clone()).await.unwrap();

    wait_until!(
        "b sees a's record",
        data_eq(&b.sync, "tasks", "t1", &task).await
    );
    wait_until!("a is synced", a.sync.status() == SyncStatus::Synced);
    wait_until!("b is synced", b.sync.status() == SyncStatus::Synced);

    a.sync.shutdown().await;
    b.sync.shutdown().await;
}

#[tokio::test]
async fn offline_edits_queue_and_heal_on_reconnect() {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let a = client(&core, 1_000_000).await;
    let b = client(&core, 1_000_001).await;
    wait_until!("a bootstrapped", a.sync.status() == SyncStatus::Synced);

    a.net.set_online(false);
    let doc = json!({ "body": "written offline" });
    a.sync.put("notes", "n1", doc.clone()).await.unwrap();

    wait_until!(
        "a reports offline with pending work",
        matches!(a.sync.status(), SyncStatus::Offline { pending: 1 })
    );
    // Local reads keep working offline.
    assert!(data_eq(&a.sync, "notes", "n1", &doc).await);

    a.net.set_online(true);
    wait_until!(
        "b sees the offline edit",
        data_eq(&b.sync, "notes", "n1", &doc).await
    );
    wait_until!("a drained", a.sync.status() == SyncStatus::Synced);

    a.sync.shutdown().await;
    b.sync.shutdown().await;
}

#[tokio::test]
async fn lost_push_response_retries_idempotently() {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let a = client(&core, 1_000_000).await;
    wait_until!("a bootstrapped", a.sync.status() == SyncStatus::Synced);

    a.net.drop_next_push_response();
    let doc = json!({ "n": 1 });
    a.sync.put("counters", "c1", doc.clone()).await.unwrap();

    // The push applies server-side but the response is lost; the engine
    // retries the exact frozen op and the receipt answers it.
    wait_until!(
        "a recovers and drains",
        a.sync.status() == SyncStatus::Synced
    );
    let server_row = core
        .store()
        .get(WS, "counters", "c1")
        .await
        .unwrap()
        .expect("row");
    assert_eq!(server_row.data, doc);

    // Exactly one application: the retried op must not have re-applied.
    let meta = core.store().meta(WS).await.unwrap();
    assert_eq!(meta.cursor, server_row.seq, "retry re-applied the op");

    a.sync.shutdown().await;
}

#[tokio::test]
async fn concurrent_record_edits_converge_by_lww() {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let a = client(&core, 1_000_000).await; // older wall clock
    let b = client(&core, 2_000_000).await; // newer wall clock

    let base = json!({ "title": "base" });
    a.sync.put("tasks", "t1", base.clone()).await.unwrap();
    wait_until!("b has base", data_eq(&b.sync, "tasks", "t1", &base).await);

    a.net.set_online(false);
    b.net.set_online(false);
    let from_a = json!({ "title": "from a" });
    let from_b = json!({ "title": "from b" });
    a.sync.put("tasks", "t1", from_a).await.unwrap();
    b.sync.put("tasks", "t1", from_b.clone()).await.unwrap();

    a.net.set_online(true);
    wait_until!("a drained", a.sync.status() == SyncStatus::Synced);
    b.net.set_online(true);
    wait_until!("b drained", b.sync.status() == SyncStatus::Synced);

    // B's stamp is newer: both replicas and the server settle on it.
    wait_until!(
        "a converged to b",
        data_eq(&a.sync, "tasks", "t1", &from_b).await
    );
    wait_until!(
        "b kept its edit",
        data_eq(&b.sync, "tasks", "t1", &from_b).await
    );

    a.sync.shutdown().await;
    b.sync.shutdown().await;
}

#[tokio::test]
async fn field_merge_keeps_both_concurrent_field_edits() {
    let store = MemoryServerStore::new();
    let core = Arc::new(SyncCore::with(
        store,
        BasicValidator::default(),
        FieldLww::default(),
    ));
    let mut config = test_config();
    config.field_merged.insert("tasks".to_string());
    let a = Rig::new(&core)
        .clock(1_000_000)
        .config(config.clone())
        .spawn_with(|b| b.resolver(FieldLwwResolve))
        .await;
    let b = Rig::new(&core)
        .clock(2_000_000)
        .config(config)
        .spawn_with(|b| b.resolver(FieldLwwResolve))
        .await;

    a.sync
        .put("tasks", "t1", json!({ "title": "base", "status": "open" }))
        .await
        .unwrap();
    wait_until!(
        "b has base",
        b.sync
            .get("tasks", "t1")
            .await
            .unwrap()
            .is_some_and(|r| r.data["title"] == "base")
    );

    a.net.set_online(false);
    b.net.set_online(false);
    // A edits the title; B edits the status, concurrently.
    a.sync
        .put(
            "tasks",
            "t1",
            json!({ "title": "A TITLE", "status": "open" }),
        )
        .await
        .unwrap();
    b.sync
        .put("tasks", "t1", json!({ "title": "base", "status": "done" }))
        .await
        .unwrap();
    a.net.set_online(true);
    wait_until!("a drained", a.sync.status() == SyncStatus::Synced);
    b.net.set_online(true);
    wait_until!("b drained", b.sync.status() == SyncStatus::Synced);

    for (name, c) in [("a", &a), ("b", &b)] {
        wait_until!("field merge visible", {
            let r = c.sync.get("tasks", "t1").await.unwrap();
            r.is_some_and(|r| r.data["title"] == "A TITLE" && r.data["status"] == "done")
        });
        let _ = name;
    }

    a.sync.shutdown().await;
    b.sync.shutdown().await;
}

#[tokio::test]
async fn delete_wins_over_concurrent_put() {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let a = client(&core, 1_000_000).await;
    let b = client(&core, 2_000_000).await; // b's edit is NEWER than the delete

    let base = json!({ "title": "doomed" });
    a.sync.put("tasks", "t1", base.clone()).await.unwrap();
    wait_until!("b has base", data_eq(&b.sync, "tasks", "t1", &base).await);

    b.net.set_online(false);
    b.sync
        .put("tasks", "t1", json!({ "title": "edited while a deletes" }))
        .await
        .unwrap();
    a.sync.delete("tasks", "t1").await.unwrap();
    wait_until!("a's delete flushed", a.sync.status() == SyncStatus::Synced);

    b.net.set_online(true);
    // B's put is skipped (tombstone-wins) and B repairs from a snapshot.
    wait_until!("b drained", b.sync.status() == SyncStatus::Synced);
    wait_until!(
        "b's record is gone",
        b.sync.get("tasks", "t1").await.unwrap().is_none()
    );
    assert!(a.sync.get("tasks", "t1").await.unwrap().is_none());

    a.sync.shutdown().await;
    b.sync.shutdown().await;
}

#[tokio::test]
async fn refused_op_is_archived_and_queue_keeps_flowing() {
    let store = MemoryServerStore::new();
    let core = Arc::new(SyncCore::with(
        store,
        BasicValidator::with_collections(["tasks"]),
        Lww::default(),
    ));
    let a = client(&core, 1_000_000).await;
    wait_until!("a bootstrapped", a.sync.status() == SyncStatus::Synced);

    a.net.set_online(false);
    a.sync
        .put("forbidden", "x", json!({ "boom": true }))
        .await
        .unwrap();
    let good = json!({ "title": "fine" });
    a.sync.put("tasks", "ok", good.clone()).await.unwrap();
    a.net.set_online(true);

    wait_until!(
        "queue drains despite the refusal",
        a.sync.status() == SyncStatus::Synced
    );
    assert_eq!(
        core.store()
            .get(WS, "tasks", "ok")
            .await
            .unwrap()
            .expect("row")
            .data,
        good
    );
    assert!(core
        .store()
        .get(WS, "forbidden", "x")
        .await
        .unwrap()
        .is_none());

    // The refused payload is preserved in the recovery log.
    let recovery = a.sync.recovery().await.unwrap();
    assert_eq!(recovery.len(), 1);
    assert_eq!(recovery[0].kind, RecoveryKind::Refused);
    assert_eq!(recovery[0].ops[0].collection, "forbidden");
    // And the snapshot repair removed the refused record locally.
    wait_until!(
        "refused record repaired away",
        a.sync.get("forbidden", "x").await.unwrap().is_none()
    );

    a.sync.shutdown().await;
}

#[tokio::test]
async fn restore_rebases_and_replays_pre_restore_work() {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let a = client(&core, 1_000_000).await;

    let kept = json!({ "title": "kept" });
    a.sync.put("tasks", "kept", kept.clone()).await.unwrap();
    wait_until!("baseline synced", a.sync.status() == SyncStatus::Synced);

    // A goes offline and keeps editing.
    a.net.set_online(false);
    let offline_edit = json!({ "title": "made before the restore" });
    a.sync
        .put("tasks", "pre-restore", offline_edit.clone())
        .await
        .unwrap();

    // Meanwhile the workspace is restored from a backup (generation bump).
    let (snapshot, _) = core.store().snapshot(WS).await.unwrap();
    let restored: Vec<_> = snapshot.into_iter().filter(|r| r.id == "kept").collect();
    let new_generation = core.restore(WS, restored).await.unwrap();
    assert_eq!(new_generation, 2);

    // Reconnect: the push is fenced (stale generation), the engine adopts
    // the snapshot, rebases the queued op onto generation 2, replays it,
    // and converges - no user involved.
    a.net.set_online(true);
    wait_until!("pre-restore work replayed", {
        let row = core.store().get(WS, "tasks", "pre-restore").await.unwrap();
        row.is_some_and(|r| r.data == offline_edit)
    });
    wait_until!("a drained", a.sync.status() == SyncStatus::Synced);
    assert!(data_eq(&a.sync, "tasks", "kept", &kept).await);

    // The replay left a paper trail.
    let recovery = a.sync.recovery().await.unwrap();
    assert!(recovery
        .iter()
        .any(|e| e.kind == RecoveryKind::RestoreReplay
            && e.ops.iter().any(|op| op.id == "pre-restore")));

    // Server-side the record is stamped with the new generation's receipts.
    let meta = core.store().meta(WS).await.unwrap();
    assert_eq!(meta.generation, 2);

    a.sync.shutdown().await;
}

#[tokio::test]
async fn rapid_edits_coalesce_into_one_op() {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let mut config = test_config();
    config.flush_debounce = Duration::from_millis(500); // hold the flush
    let a = Rig::new(&core)
        .clock(1_000_000)
        .config(config)
        .spawn()
        .await;
    wait_until!("a bootstrapped", a.sync.status() == SyncStatus::Synced);

    for i in 0..25 {
        a.sync.put("docs", "d1", json!({ "rev": i })).await.unwrap();
    }
    assert_eq!(
        a.sync.status().pending(),
        1,
        "edits to one record must coalesce"
    );

    a.sync.sync_now().await.unwrap();
    wait_until!("drained", a.sync.status() == SyncStatus::Synced);
    let row = core
        .store()
        .get(WS, "docs", "d1")
        .await
        .unwrap()
        .expect("row");
    assert_eq!(row.data, json!({ "rev": 24 }));
    // One op applied: the server feed advanced by exactly one for this record.
    assert_eq!(core.store().meta(WS).await.unwrap().cursor, row.seq);

    a.sync.shutdown().await;
}

#[tokio::test]
async fn queued_work_survives_engine_restart() {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let store: Arc<dyn conflux_core::LocalStore> = Arc::new(MemoryStore::new());

    // First engine: offline from the start, captures work, shuts down.
    let offline_transport = Arc::new(LoopbackTransport::new(core.clone(), WS));
    offline_transport.set_online(false);
    let first = SyncEngine::builder()
        .store_arc(store.clone())
        .transport_arc(offline_transport)
        .config(test_config())
        .clock(|| 1_000_000)
        .spawn()
        .await
        .unwrap();
    let doc = json!({ "title": "captured before restart" });
    first.put("tasks", "t1", doc.clone()).await.unwrap();
    first.shutdown().await;

    // Second engine on the same store, now online: the queued op flushes
    // (first-boot generation 0 work adopts the server generation silently).
    let second = SyncEngine::builder()
        .store_arc(store)
        .transport_arc(Arc::new(LoopbackTransport::new(core.clone(), WS)))
        .config(test_config())
        .clock(|| 1_000_001)
        .spawn()
        .await
        .unwrap();
    wait_until!(
        "restarted engine drains",
        second.status() == SyncStatus::Synced
    );
    assert_eq!(
        core.store()
            .get(WS, "tasks", "t1")
            .await
            .unwrap()
            .expect("row")
            .data,
        doc
    );
    // First-boot adoption is not a restore: no recovery entry.
    assert!(second.recovery().await.unwrap().is_empty());

    second.shutdown().await;
}
