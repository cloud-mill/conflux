//! Conflicting edits: how they are settled, what the losing replica ends up
//! showing, and what trace is left.
//!
//! Two layers are covered. The first half goes through the normal path, in
//! which the server's merge policy decides and the loser repairs itself.
//! The second half reaches the client-side [`Resolver`], which the engine
//! only consults when a remote put arrives while local work is still
//! queued. Every sync cycle flushes before it pulls, so that takes either
//! an interrupted flush (most tests arrange one with
//! [`FaultyStore::fail_freeze`], which is the deterministic way) or an
//! edit made while the pull itself is in flight (the last test here).

#[macro_use]
mod common;

use common::*;
use conflux_client::{EngineConfig, SyncEvent, SyncStatus};
use conflux_core::resolver::{FieldLwwResolve, Resolution, Resolver};
use conflux_core::types::{OpKind, Record, RecoveryKind};
use conflux_server::{BasicValidator, FieldLww, Lww, MemoryServerStore, SyncCore};
use serde_json::{json, Value};
use std::sync::Arc;
use std::time::Duration;

/// A slow-clock replica `a` and a fast-clock replica `b`, both holding
/// `tasks/t1 = {"title": "base"}`, both offline with a conflicting edit
/// queued. `b`'s edit carries the newer stamp.
async fn two_conflicting_offline_edits(
    core: &Arc<Core>,
    a_config: EngineConfig,
) -> (Replica, Replica) {
    let a = Rig::new(core)
        .clock(1_000_000)
        .config(a_config)
        .spawn()
        .await;
    let b = client(core, 2_000_000).await;
    a.sync
        .put("tasks", "t1", json!({ "title": "base" }))
        .await
        .unwrap();
    settle_all(&[&a, &b]).await;

    a.go_offline();
    b.go_offline();
    a.sync
        .put("tasks", "t1", json!({ "title": "from a" }))
        .await
        .unwrap();
    b.sync
        .put("tasks", "t1", json!({ "title": "from b" }))
        .await
        .unwrap();
    (a, b)
}

// ----- settled by the server ----------------------------------------------

#[tokio::test(start_paused = true)]
async fn the_older_edit_loses_and_its_replica_repairs_itself() {
    let core = server();
    let (a, b) = two_conflicting_offline_edits(&core, test_config()).await;
    let mut a_events = a.sync.events();

    // The newer edit arrives first, so the older one is skipped outright.
    b.go_online();
    b.settle().await;
    a.go_online();
    a.settle().await;

    let winner = Some(json!({ "title": "from b" }));
    assert_eq!(server_data(&core, "tasks", "t1").await, winner);
    assert_eq!(b.data("tasks", "t1").await, winner);
    // `a` was still showing its own edit when the server said no. Nothing
    // on the changefeed would correct that; the snapshot repair does.
    assert_eq!(a.data("tasks", "t1").await, winner);

    // The app is told which edit lost, payload included...
    let mut skipped = None;
    while let Ok(event) = a_events.try_recv() {
        if let SyncEvent::OpSkipped { op, reason } = event {
            skipped = Some((op, reason));
        }
    }
    let (op, reason) = skipped.expect("an OpSkipped event");
    assert_eq!(op.data, Some(json!({ "title": "from a" })));
    assert_eq!(reason, "older than existing version");
    // ...but by default that event is the only trace.
    assert!(a.sync.recovery().await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn the_outcome_does_not_depend_on_who_reconnects_first() {
    let core = server();
    let (a, b) = two_conflicting_offline_edits(&core, test_config()).await;

    // Opposite order from the test above: the older edit lands first, is
    // applied, and is then overwritten by the newer one.
    a.go_online();
    a.settle().await;
    b.go_online();
    settle_all(&[&a, &b]).await;

    let winner = Some(json!({ "title": "from b" }));
    assert_eq!(server_data(&core, "tasks", "t1").await, winner);
    assert_eq!(a.data("tasks", "t1").await, winner);
    assert_eq!(b.data("tasks", "t1").await, winner);
}

#[tokio::test(start_paused = true)]
async fn a_skipped_edit_is_archived_when_configured() {
    let core = server();
    let config = EngineConfig {
        archive_skipped: true,
        ..test_config()
    };
    let (a, b) = two_conflicting_offline_edits(&core, config).await;
    b.go_online();
    b.settle().await;
    a.go_online();
    a.settle().await;

    let recovery = a.sync.recovery().await.unwrap();
    assert_eq!(recovery.len(), 1);
    assert_eq!(recovery[0].kind, RecoveryKind::Skipped);
    assert_eq!(
        recovery[0].reason.as_deref(),
        Some("older than existing version")
    );
    assert_eq!(recovery[0].ops.len(), 1);
    assert_eq!(recovery[0].ops[0].data, Some(json!({ "title": "from a" })));
    assert!(recovery[0].replaced.is_empty());

    // The log is the application's to manage.
    a.sync.clear_recovery().await.unwrap();
    assert!(a.sync.recovery().await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_edit_made_after_seeing_a_newer_stamp_outranks_it() {
    // Clock skew: `fast` stamps its writes a thousand seconds ahead of
    // `slow`. Without the HLC ratchet, nothing `slow` writes afterwards
    // could ever win.
    let core = server();
    let fast = client(&core, 2_000_000).await;
    let slow = client(&core, 1_000_000).await;

    fast.sync
        .put("tasks", "t1", json!({ "by": "fast" }))
        .await
        .unwrap();
    settle_all(&[&fast, &slow]).await;
    assert_eq!(
        slow.data("tasks", "t1").await,
        Some(json!({ "by": "fast" }))
    );

    // `slow` has seen the record, so its edit is causally later.
    slow.sync
        .put("tasks", "t1", json!({ "by": "slow" }))
        .await
        .unwrap();
    settle_all(&[&fast, &slow]).await;

    let winner = Some(json!({ "by": "slow" }));
    assert_eq!(server_data(&core, "tasks", "t1").await, winner);
    assert_eq!(fast.data("tasks", "t1").await, winner);
    assert_eq!(slow.data("tasks", "t1").await, winner);
}

#[tokio::test(start_paused = true)]
async fn an_edit_after_a_restart_still_outranks_what_the_replica_had_seen() {
    // The ratchet has to survive a restart: `slow`'s wall clock is as far
    // behind afterwards as it was before, and a clock rebuilt from that
    // alone would stamp its next edit older than the record it is editing.
    let core = server();
    let fast = client(&core, 9_000_000).await;
    let slow = client(&core, 1_000_000).await;
    fast.sync
        .put("tasks", "t1", json!({ "by": "fast" }))
        .await
        .unwrap();
    settle_all(&[&fast, &slow]).await;

    slow.sync.shutdown().await;
    let slow = Rig::new(&core)
        .clock(1_000_001)
        .store(slow.store.clone())
        .spawn()
        .await;
    slow.settle().await;

    slow.sync
        .put("tasks", "t1", json!({ "by": "slow, after restart" }))
        .await
        .unwrap();
    settle_all(&[&fast, &slow]).await;

    let winner = Some(json!({ "by": "slow, after restart" }));
    assert_eq!(server_data(&core, "tasks", "t1").await, winner);
    assert_eq!(fast.data("tasks", "t1").await, winner);
}

#[tokio::test(start_paused = true)]
async fn a_record_recreated_after_a_restart_outranks_the_deletion_it_had_seen() {
    // The same, where what `slow` saw was a deletion. Nothing is left in
    // its store to read the stamp back from, so this only works if the
    // store remembers the newest stamp it was ever handed.
    let core = Arc::new(SyncCore::with(
        MemoryServerStore::new(),
        BasicValidator::default(),
        Lww { resurrect: true },
    ));
    let fast = client(&core, 9_000_000).await;
    let slow = client(&core, 1_000_000).await;
    slow.sync
        .put("tasks", "t1", json!({ "v": 1 }))
        .await
        .unwrap();
    settle_all(&[&fast, &slow]).await;
    fast.sync.delete("tasks", "t1").await.unwrap();
    settle_all(&[&fast, &slow]).await;
    assert_eq!(slow.data("tasks", "t1").await, None);

    slow.sync.shutdown().await;
    let slow = Rig::new(&core)
        .clock(1_000_001)
        .store(slow.store.clone())
        .spawn()
        .await;
    slow.settle().await;

    slow.sync
        .put("tasks", "t1", json!({ "v": 2 }))
        .await
        .unwrap();
    settle_all(&[&fast, &slow]).await;

    let recreated = Some(json!({ "v": 2 }));
    assert_eq!(server_data(&core, "tasks", "t1").await, recreated);
    assert_eq!(fast.data("tasks", "t1").await, recreated);
}

/// Delete `tasks/t1` on one replica, then write it again from another that
/// has already seen the deletion. Returns the server and the rewriting
/// replica once everything has settled.
async fn recreate_a_deleted_record(policy: Lww) -> (Arc<Core>, Replica) {
    let core = Arc::new(SyncCore::with(
        MemoryServerStore::new(),
        BasicValidator::default(),
        policy,
    ));
    let a = client(&core, 1_000_000).await;
    let b = client(&core, 2_000_000).await;
    a.sync.put("tasks", "t1", json!({ "v": 1 })).await.unwrap();
    settle_all(&[&a, &b]).await;
    a.sync.delete("tasks", "t1").await.unwrap();
    settle_all(&[&a, &b]).await;
    assert_eq!(b.data("tasks", "t1").await, None);

    b.sync.put("tasks", "t1", json!({ "v": 2 })).await.unwrap();
    settle_all(&[&a, &b]).await;
    (core, b)
}

#[tokio::test(start_paused = true)]
async fn a_deleted_id_stays_deleted_by_default() {
    let (core, b) = recreate_a_deleted_record(Lww::default()).await;
    // Tombstone-wins: the put is skipped and `b` repairs back to "gone".
    assert_eq!(server_data(&core, "tasks", "t1").await, None);
    assert_eq!(b.data("tasks", "t1").await, None);
    assert_eq!(b.sync.status(), SyncStatus::Synced);
}

#[tokio::test(start_paused = true)]
async fn a_deleted_id_can_be_recreated_when_the_policy_allows_resurrection() {
    let (core, b) = recreate_a_deleted_record(Lww { resurrect: true }).await;
    let recreated = Some(json!({ "v": 2 }));
    assert_eq!(server_data(&core, "tasks", "t1").await, recreated);
    assert_eq!(b.data("tasks", "t1").await, recreated);
}

// ----- settled by the client-side resolver --------------------------------

/// Always lets the remote version win.
struct RemoteWins;

impl Resolver for RemoteWins {
    fn resolve(&self, _local: &Record, _remote: &Record) -> Resolution {
        Resolution::AcceptRemote
    }
}

/// Field-merging server, replica `a` with the given resolver and a store
/// whose freeze step can fail, and a plain replica `b`. Both start out
/// holding `tasks/t1 = {"title": "base", "status": "open"}`.
async fn resolver_rig(resolver: impl Resolver) -> (Arc<Core>, Replica, Replica) {
    let core = Arc::new(SyncCore::with(
        MemoryServerStore::new(),
        BasicValidator::default(),
        FieldLww::default(),
    ));
    let mut config = test_config();
    config.field_merged.insert("tasks".to_string());
    let a = Rig::new(&core)
        .clock(1_000_000)
        .config(config.clone())
        .spawn_with(|builder| builder.resolver(resolver))
        .await;
    let b = Rig::new(&core)
        .clock(2_000_000)
        .config(config)
        .spawn()
        .await;
    a.sync
        .put("tasks", "t1", json!({ "title": "base", "status": "open" }))
        .await
        .unwrap();
    settle_all(&[&a, &b]).await;
    (core, a, b)
}

/// A record's payload without its `_f` clocks, for readable assertions.
fn fields(data: Option<Value>) -> Option<Value> {
    data.map(|mut v| {
        if let Some(obj) = v.as_object_mut() {
            obj.remove("_f");
        }
        v
    })
}

/// `a` edits the title while its flushes are being cut short; `b` then
/// closes the task and syncs. Returns once `a` has pulled `b`'s version
/// with its own edit still queued, i.e. once the resolver has run.
async fn collide_with_an_unsent_edit(a: &Replica, b: &Replica) {
    a.store.fail_freeze(true);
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
    b.settle().await;
    a.sync.sync_now().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn the_default_resolver_keeps_the_queued_edit_on_screen() {
    let (core, a, b) = resolver_rig(conflux_core::PendingWins).await;
    collide_with_an_unsent_edit(&a, &b).await;

    // `b`'s version went past, but `a` still shows what its user typed.
    assert_eq!(
        fields(a.data("tasks", "t1").await),
        Some(json!({ "title": "A TITLE", "status": "open" }))
    );
    assert_eq!(a.sync.status().pending(), 1);

    // Once the flush gets through, the server merges and truth comes back.
    a.store.fail_freeze(false);
    settle_all(&[&a, &b]).await;
    let merged = Some(json!({ "title": "A TITLE", "status": "done" }));
    assert_eq!(fields(server_data(&core, "tasks", "t1").await), merged);
    assert_eq!(fields(a.data("tasks", "t1").await), merged);
    assert_eq!(fields(b.data("tasks", "t1").await), merged);
}

#[tokio::test(start_paused = true)]
async fn accept_remote_shows_the_remote_version_and_drops_the_queued_edit() {
    let (core, a, b) = resolver_rig(RemoteWins).await;
    collide_with_an_unsent_edit(&a, &b).await;

    let remote = Some(json!({ "title": "base", "status": "done" }));
    assert_eq!(fields(a.data("tasks", "t1").await), remote);
    assert!(
        a.outbox().await.is_empty(),
        "the queued edit was not dropped"
    );
    assert_eq!(a.sync.status(), SyncStatus::Synced);

    // Nothing is left to push: the server never sees the dropped edit.
    a.store.fail_freeze(false);
    settle_all(&[&a, &b]).await;
    assert_eq!(fields(server_data(&core, "tasks", "t1").await), remote);
    assert!(a
        .wire
        .pushes()
        .iter()
        .all(|push| push
            .ops
            .iter()
            .all(|op| op.data.as_ref().map(|d| &d["title"]) != Some(&json!("A TITLE")))));
}

#[tokio::test(start_paused = true)]
async fn a_merge_rewrites_the_queued_op_to_match_what_is_shown() {
    let (core, a, b) = resolver_rig(FieldLwwResolve).await;
    let before = a.outbox().await;
    assert!(before.is_empty());
    collide_with_an_unsent_edit(&a, &b).await;

    // Both edits are visible immediately, before anything was pushed...
    let merged = Some(json!({ "title": "A TITLE", "status": "done" }));
    let shown = a.sync.get("tasks", "t1").await.unwrap().expect("record");
    assert_eq!(fields(Some(shown.data.clone())), merged);

    // ...and the queued op now carries exactly that, clocks included: what
    // the user sees is what will be pushed.
    let outbox = a.outbox().await;
    assert_eq!(outbox.len(), 1);
    assert!(!outbox[0].inflight);
    assert_eq!(outbox[0].op.kind, OpKind::Put);
    assert_eq!(outbox[0].op.data.as_ref(), Some(&shown.data));
    assert_eq!(outbox[0].op.updated_at, shown.updated_at);

    a.store.fail_freeze(false);
    settle_all(&[&a, &b]).await;
    assert_eq!(fields(server_data(&core, "tasks", "t1").await), merged);
    assert_eq!(fields(b.data("tasks", "t1").await), merged);
}

#[tokio::test(start_paused = true)]
async fn a_merge_never_touches_an_op_that_was_already_sent() {
    let (core, a, b) = resolver_rig(FieldLwwResolve).await;

    // `a`'s edit is sent once into a dead link, which freezes it.
    a.go_offline();
    a.sync
        .put(
            "tasks",
            "t1",
            json!({ "title": "A TITLE", "status": "open" }),
        )
        .await
        .unwrap();
    a.sync.sync_now().await.unwrap();
    let frozen = a.outbox().await;
    assert!(frozen[0].inflight);

    // Back online, but flushes are cut short, so the pull finds the frozen
    // op still queued when `b`'s version arrives.
    a.store.fail_freeze(true);
    b.sync
        .put("tasks", "t1", json!({ "title": "base", "status": "done" }))
        .await
        .unwrap();
    b.settle().await;
    a.go_online();
    a.sync.sync_now().await.unwrap();

    // The resolver asked for a merge; the engine declined, because the op's
    // payload may already be receipted under its id.
    assert_eq!(a.outbox().await, frozen);
    assert_eq!(
        fields(a.data("tasks", "t1").await),
        Some(json!({ "title": "A TITLE", "status": "open" }))
    );

    // The server-side merge gets to the same place a moment later.
    a.store.fail_freeze(false);
    settle_all(&[&a, &b]).await;
    let merged = Some(json!({ "title": "A TITLE", "status": "done" }));
    assert_eq!(fields(server_data(&core, "tasks", "t1").await), merged);
    assert_eq!(fields(a.data("tasks", "t1").await), merged);
}

#[tokio::test(start_paused = true)]
async fn a_remote_delete_applies_even_over_a_queued_edit() {
    // Even a resolver that would keep local never gets a say: tombstones
    // are not negotiable, or a skipped one would resurrect the row forever.
    let (core, a, b) = resolver_rig(conflux_core::PendingWins).await;
    a.store.fail_freeze(true);
    a.sync
        .put(
            "tasks",
            "t1",
            json!({ "title": "edited", "status": "open" }),
        )
        .await
        .unwrap();
    b.sync.delete("tasks", "t1").await.unwrap();
    b.settle().await;
    a.sync.sync_now().await.unwrap();

    assert_eq!(a.data("tasks", "t1").await, None);
    assert_eq!(a.sync.status().pending(), 1, "the edit itself stays queued");

    // When the edit is finally pushed it loses to the tombstone.
    a.store.fail_freeze(false);
    settle_all(&[&a, &b]).await;
    assert_eq!(server_data(&core, "tasks", "t1").await, None);
    assert_eq!(a.data("tasks", "t1").await, None);
    assert_eq!(b.data("tasks", "t1").await, None);
}

#[tokio::test(start_paused = true)]
async fn a_queued_delete_is_not_undone_by_a_remote_put() {
    let (core, a, b) = resolver_rig(RemoteWins).await;
    a.store.fail_freeze(true);
    a.sync.delete("tasks", "t1").await.unwrap();
    b.sync
        .put("tasks", "t1", json!({ "title": "base", "status": "done" }))
        .await
        .unwrap();
    b.settle().await;
    a.sync.sync_now().await.unwrap();

    // The record stays deleted locally (the resolver is not even asked:
    // there is no local version to weigh against the remote one)...
    assert_eq!(a.data("tasks", "t1").await, None);
    assert_eq!(a.outbox().await.len(), 1);

    // ...and the delete wins everywhere once it is pushed.
    a.store.fail_freeze(false);
    settle_all(&[&a, &b]).await;
    assert_eq!(server_data(&core, "tasks", "t1").await, None);
    assert_eq!(b.data("tasks", "t1").await, None);
}

#[tokio::test(start_paused = true)]
async fn an_edit_made_while_a_pull_is_in_flight_is_not_overwritten_by_it() {
    let core = server();
    // `a`'s clock is ahead, so its edit is the one that should win.
    let a = client(&core, 3_000_000).await;
    let b = client(&core, 2_000_000).await;
    b.sync
        .put("tasks", "t1", json!({ "by": "nobody yet" }))
        .await
        .unwrap();
    settle_all(&[&a, &b]).await;

    // `b` edits the record. The event reaches `a`, whose link is slow.
    a.wire.set_pull_delay(Duration::from_secs(2));
    b.sync
        .put("tasks", "t1", json!({ "by": "b" }))
        .await
        .unwrap();
    b.settle().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(a.sync.status(), SyncStatus::Syncing { pending: 0 });

    // The user of `a` edits the same record while that pull is in flight.
    // The edit is captured without waiting for it...
    let asked_at = tokio::time::Instant::now();
    a.sync
        .put("tasks", "t1", json!({ "by": "a" }))
        .await
        .unwrap();
    let waited = asked_at.elapsed();
    assert!(
        waited < Duration::from_millis(100),
        "capturing a local write took {waited:?}"
    );

    // ...and when the pull then delivers `b`'s version, the record has a
    // queued edit: it is held back like any other. `a` never shows it.
    let mut checks = 0;
    while a.sync.status() != SyncStatus::Synced {
        assert_eq!(a.data("tasks", "t1").await, Some(json!({ "by": "a" })));
        checks += 1;
        assert!(checks < 400, "replica did not settle");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    // No sync_now was needed for the edit to be pushed afterwards.
    settle_all(&[&a, &b]).await;
    let winner = Some(json!({ "by": "a" }));
    assert_eq!(server_data(&core, "tasks", "t1").await, winner);
    assert_eq!(a.data("tasks", "t1").await, winner);
    assert_eq!(b.data("tasks", "t1").await, winner);
}
