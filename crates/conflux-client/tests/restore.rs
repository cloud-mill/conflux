//! Generation fencing: what a replica does when the workspace is replaced
//! underneath it (a restore from backup), and when the fence misbehaves.
//!
//! PROTOCOL.md calls this *Generation adoption*. The happy path (offline
//! work replayed onto the restored workspace) is in `engine.rs`; these
//! tests cover the paper trail, frozen ops, idle replicas and the loop
//! guard.

#[macro_use]
mod common;

use common::*;
use conflux_client::{SyncEvent, SyncStatus};
use conflux_core::types::{Operation, RecoveryKind};
use conflux_server::ServerStore;
use serde_json::json;
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn a_replay_archives_the_restored_rows_it_overwrites() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.sync
        .put("tasks", "t1", json!({ "title": "as backed up" }))
        .await
        .unwrap();
    a.sync
        .put("tasks", "untouched", json!({ "title": "bystander" }))
        .await
        .unwrap();
    a.settle().await;
    let (backup, _) = core.store().snapshot(WS).await.unwrap();

    // Offline, `a` edits one backed-up record and creates a new one.
    a.go_offline();
    a.sync
        .put("tasks", "t1", json!({ "title": "edited offline" }))
        .await
        .unwrap();
    a.sync
        .put("tasks", "t2", json!({ "title": "created offline" }))
        .await
        .unwrap();
    let queued: Vec<Operation> = a.outbox().await.into_iter().map(|p| p.op).collect();

    assert_eq!(core.restore(WS, backup).await.unwrap(), 2);
    a.go_online();
    a.settle().await;

    // The replay went through: the offline work is on the restored server.
    assert_eq!(
        server_data(&core, "tasks", "t1").await,
        Some(json!({ "title": "edited offline" }))
    );
    assert_eq!(
        server_data(&core, "tasks", "t2").await,
        Some(json!({ "title": "created offline" }))
    );

    // And it left a complete paper trail: the ops exactly as they were
    // queued (still stamped with the old generation), plus the restored
    // version of the one record the replay overwrote. Records the replay
    // did not touch, and records that did not exist in the backup, have
    // nothing to archive.
    let recovery = a.sync.recovery().await.unwrap();
    assert_eq!(recovery.len(), 1);
    let entry = &recovery[0];
    assert_eq!(entry.kind, RecoveryKind::RestoreReplay);
    assert_eq!(entry.reason, None);
    assert_eq!(entry.ops, queued);
    assert!(entry.ops.iter().all(|op| op.generation == 1));
    assert_eq!(entry.replaced.len(), 1);
    assert_eq!(entry.replaced[0].id, "t1");
    assert_eq!(entry.replaced[0].data, json!({ "title": "as backed up" }));
}

/// The entry is the only record of the versions a replay overwrites. If it
/// cannot be written the replay must wait: adopting anyway would write the
/// offline edits over the restored rows and leave no trace of them.
#[tokio::test(start_paused = true)]
async fn a_replay_that_cannot_be_archived_waits_and_overwrites_nothing() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.sync
        .put("tasks", "t1", json!({ "title": "as backed up" }))
        .await
        .unwrap();
    a.settle().await;
    let (backup, _) = core.store().snapshot(WS).await.unwrap();

    a.go_offline();
    a.sync
        .put("tasks", "t1", json!({ "title": "edited offline" }))
        .await
        .unwrap();
    assert_eq!(core.restore(WS, backup).await.unwrap(), 2, "generation 2");

    a.store.fail_recovery(true);
    a.go_online();
    a.sync.sync_now().await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;

    // The restored row is intact, and the edit is still queued under the
    // generation it was made in, shown locally, with nothing archived.
    assert_eq!(
        server_data(&core, "tasks", "t1").await,
        Some(json!({ "title": "as backed up" }))
    );
    let queued = a.outbox().await;
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].op.generation, 1);
    assert_eq!(
        a.data("tasks", "t1").await,
        Some(json!({ "title": "edited offline" }))
    );
    assert!(matches!(
        a.sync.status(),
        SyncStatus::Offline { pending: 1 }
    ));

    // With the log writable again the adoption goes through, paper trail
    // included.
    a.store.fail_recovery(false);
    wait_until!("the replay to land", a.sync.status() == SyncStatus::Synced);
    assert_eq!(
        server_data(&core, "tasks", "t1").await,
        Some(json!({ "title": "edited offline" }))
    );
    let recovery = a.sync.recovery().await.unwrap();
    assert_eq!(recovery.len(), 1);
    assert_eq!(recovery[0].kind, RecoveryKind::RestoreReplay);
    assert_eq!(recovery[0].replaced.len(), 1);
    assert_eq!(
        recovery[0].replaced[0].data,
        json!({ "title": "as backed up" })
    );
}

#[tokio::test(start_paused = true)]
async fn an_op_already_sent_before_the_restore_is_rebased_and_replayed() {
    let core = server();
    let a = Rig::new(&core).polling_only().spawn().await;
    a.settle().await;

    // The op reaches the old workspace, but `a` never learns that.
    a.net.drop_next_push_response();
    a.sync
        .put("tasks", "t1", json!({ "title": "sent, unconfirmed" }))
        .await
        .unwrap();
    a.sync.sync_now().await.unwrap();
    let frozen = a.outbox().await;
    assert!(frozen[0].inflight);

    // The restore discards that write along with its receipt.
    core.restore(WS, vec![]).await.unwrap();
    assert_eq!(server_data(&core, "tasks", "t1").await, None);

    a.settle().await;

    // The retry was fenced, the frozen op was restamped (the one change a
    // frozen op may ever undergo) and replayed under the new generation.
    let pushes = a.wire.pushes();
    let generations: Vec<(u64, u64)> = pushes
        .iter()
        .map(|p| (p.generation, p.ops[0].generation))
        .collect();
    assert_eq!(generations, [(1, 1), (1, 1), (2, 2)]);
    let replayed = &pushes[2].ops[0];
    assert_eq!(
        *replayed,
        Operation {
            generation: 2,
            ..frozen[0].op.clone()
        },
        "only the generation may differ"
    );

    assert_eq!(
        server_data(&core, "tasks", "t1").await,
        Some(json!({ "title": "sent, unconfirmed" }))
    );
    assert_eq!(a.sync.status(), SyncStatus::Synced);
    let recovery = a.sync.recovery().await.unwrap();
    assert_eq!(recovery.len(), 1);
    assert_eq!(recovery[0].kind, RecoveryKind::RestoreReplay);
}

#[tokio::test(start_paused = true)]
async fn an_idle_replica_adopts_a_restore_and_forgets_what_the_backup_lacks() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    let b = client(&core, 2_000_000).await;
    a.sync
        .put("tasks", "kept", json!({ "v": 1 }))
        .await
        .unwrap();
    a.settle().await;
    let (backup, _) = core.store().snapshot(WS).await.unwrap();
    a.sync
        .put("tasks", "after-backup", json!({ "v": 1 }))
        .await
        .unwrap();
    settle_all(&[&a, &b]).await;
    assert!(b.data("tasks", "after-backup").await.is_some());

    let mut events = b.sync.events();
    core.restore(WS, backup).await.unwrap();
    // No sync_now: the generation event alone must bring `b` over.
    wait_until!(
        "b adopts the restore",
        b.data("tasks", "after-backup").await.is_none()
    );
    wait_until!("b settles", b.sync.status() == SyncStatus::Synced);

    assert_eq!(b.data("tasks", "kept").await, Some(json!({ "v": 1 })));
    let mut snapshots = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let SyncEvent::SnapshotApplied {
            generation,
            replayed,
        } = event
        {
            snapshots.push((generation, replayed));
        }
    }
    assert_eq!(snapshots, [(2, 0)], "one adoption, nothing to replay");
    // Nothing of `b`'s was rewritten, so there is nothing to archive.
    assert!(b.sync.recovery().await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn work_captured_after_adoption_needs_no_rebase() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;
    core.restore(WS, vec![]).await.unwrap();
    a.settle().await;

    a.sync.put("tasks", "t1", json!({})).await.unwrap();
    a.settle().await;

    // Stamped with generation 2 from the start: one push, no fence, no
    // recovery entry.
    let pushes = a.wire.pushes();
    assert_eq!(pushes.len(), 1);
    assert_eq!((pushes[0].generation, pushes[0].ops[0].generation), (2, 2));
    assert!(a.sync.recovery().await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_fence_that_never_lifts_backs_off_instead_of_spinning() {
    // A server whose push endpoint keeps answering "stale" although its
    // snapshot says the generation is current (a deployment mid-rollout,
    // say). Adopting again cannot help; the engine must not loop on it.
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;
    let snapshots_before = a.wire.snapshot_count();

    a.wire.set_fault(Fault::StalePush);
    a.sync.put("tasks", "t1", json!({ "v": 1 })).await.unwrap();
    a.sync.sync_now().await.unwrap();

    // Three adoptions, then the cycle gives up and reports offline.
    assert_eq!(a.wire.pushes().len(), 4);
    assert_eq!(a.wire.snapshot_count() - snapshots_before, 3);
    assert_eq!(a.sync.status(), SyncStatus::Offline { pending: 1 });
    // The work is untouched, still shown locally, and nothing was archived:
    // no op ever carried a foreign generation.
    assert_eq!(a.data("tasks", "t1").await, Some(json!({ "v": 1 })));
    assert!(a.sync.recovery().await.unwrap().is_empty());

    // When the server sorts itself out, the ordinary retry delivers it.
    a.wire.set_fault(Fault::None);
    wait_until!("retry to deliver", a.sync.status() == SyncStatus::Synced);
    assert_eq!(
        server_data(&core, "tasks", "t1").await,
        Some(json!({ "v": 1 }))
    );
}

#[tokio::test(start_paused = true)]
async fn a_write_made_while_the_snapshot_is_in_flight_is_replayed_with_the_rest() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.sync
        .put("tasks", "kept", json!({ "v": 1 }))
        .await
        .unwrap();
    a.settle().await;
    let (backup, _) = core.store().snapshot(WS).await.unwrap();
    let snapshots_before = a.wire.snapshot_count();

    a.wire.set_snapshot_delay(Duration::from_secs(2));
    core.restore(WS, backup).await.unwrap();
    // The generation event has started an adoption; its snapshot is on the
    // wire.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(a.wire.snapshot_count(), snapshots_before + 1);
    assert_eq!(a.sync.status(), SyncStatus::Syncing { pending: 0 });

    // A write made now is stamped with the generation the replica still
    // believes in. It is captured without waiting for the snapshot...
    let asked_at = tokio::time::Instant::now();
    a.sync
        .put("tasks", "mid-flight", json!({ "v": 1 }))
        .await
        .unwrap();
    let waited = asked_at.elapsed();
    assert!(
        waited < Duration::from_millis(100),
        "capturing a local write took {waited:?}"
    );

    // ...and the adoption that follows treats it like any other work from
    // before the restore: archived, rebased, kept on screen, replayed.
    wait_until!("a settles", a.sync.status() == SyncStatus::Synced);
    let written = Some(json!({ "v": 1 }));
    assert_eq!(a.data("tasks", "mid-flight").await, written);
    assert_eq!(server_data(&core, "tasks", "mid-flight").await, written);
    let replay = a.wire.pushes().last().unwrap().clone();
    assert_eq!((replay.generation, replay.ops[0].generation), (2, 2));
    let recovery = a.sync.recovery().await.unwrap();
    assert_eq!(recovery.len(), 1);
    assert_eq!(recovery[0].kind, RecoveryKind::RestoreReplay);
    assert_eq!(recovery[0].ops[0].id, "mid-flight");
}
