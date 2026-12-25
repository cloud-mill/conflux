//! Failure handling and lifecycle: transport errors of every kind, retry
//! pacing, and what starting, stopping and dropping an engine does.
//!
//! The rule under test throughout is PROTOCOL.md's *Outages*: any transport
//! failure means offline, never data loss.

#[macro_use]
mod common;

use common::*;
use conflux_client::{EngineConfig, EngineError, MemoryStore, SyncEngine, SyncEvent, SyncStatus};
use conflux_core::hlc::Hlc;
use conflux_core::types::{Record, RecoveryKind};
use conflux_core::LocalStore;
use conflux_server::{
    BasicValidator, LoopbackTransport, Lww, MemoryServerStore, ServerStore, SyncCore,
};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;

/// Arm `fault`, write a record, and check that the engine treats the
/// failure as an outage: status offline, work held and still readable,
/// nothing on the server. Then lift the fault and check delivery.
async fn assert_fault_holds_the_queue(fault: Fault) {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;

    a.wire.set_fault(fault);
    a.sync
        .put("tasks", "t1", json!({ "title": "held" }))
        .await
        .unwrap();
    a.sync.sync_now().await.unwrap();
    assert_eq!(a.sync.status(), SyncStatus::Offline { pending: 1 });
    assert_eq!(
        a.data("tasks", "t1").await,
        Some(json!({ "title": "held" }))
    );
    assert_eq!(server_data(&core, "tasks", "t1").await, None);
    // A failed request is not a refusal: nothing goes to the recovery log.
    assert!(a.sync.recovery().await.unwrap().is_empty());

    a.wire.set_fault(Fault::None);
    wait_until!(
        "the retry to deliver",
        a.sync.status() == SyncStatus::Synced
    );
    assert_eq!(
        server_data(&core, "tasks", "t1").await,
        Some(json!({ "title": "held" }))
    );
}

#[tokio::test(start_paused = true)]
async fn rejected_credentials_hold_the_queue_until_they_are_fixed() {
    assert_fault_holds_the_queue(Fault::Unauthorized).await;
}

#[tokio::test(start_paused = true)]
async fn an_unparseable_reply_is_an_outage_not_data_loss() {
    assert_fault_holds_the_queue(Fault::Garbled).await;
}

/// The gaps between consecutive pushes recorded on a replica's wire.
fn push_gaps(replica: &Replica) -> Vec<Duration> {
    replica
        .wire
        .push_times()
        .windows(2)
        .map(|w| w[1] - w[0])
        .collect()
}

fn backoff_config() -> EngineConfig {
    EngineConfig {
        retry_initial: Duration::from_millis(100),
        retry_max: Duration::from_millis(500),
        // Out of the way: only the backoff should be scheduling cycles.
        reconcile_interval: Duration::from_secs(3_600),
        ..test_config()
    }
}

#[tokio::test(start_paused = true)]
async fn retries_back_off_exponentially_up_to_the_cap() {
    let core = server();
    let a = Rig::new(&core).config(backoff_config()).spawn().await;
    a.settle().await;

    a.go_offline();
    a.sync.put("tasks", "t1", json!({})).await.unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;

    let ms = Duration::from_millis;
    assert_eq!(
        push_gaps(&a)[..6],
        [ms(100), ms(200), ms(400), ms(500), ms(500), ms(500)]
    );
    assert_eq!(a.sync.status(), SyncStatus::Offline { pending: 1 });
}

#[tokio::test(start_paused = true)]
async fn a_recovery_resets_the_backoff() {
    let core = server();
    let a = Rig::new(&core).config(backoff_config()).spawn().await;
    a.settle().await;

    // First outage: long enough for the delay to reach its cap.
    a.go_offline();
    a.sync.put("tasks", "t1", json!({})).await.unwrap();
    tokio::time::sleep(Duration::from_secs(3)).await;
    a.go_online();
    wait_until!(
        "first outage to heal",
        a.sync.status() == SyncStatus::Synced
    );
    let pushes_so_far = a.wire.pushes().len();

    // Second outage: the ramp starts from the bottom again.
    a.go_offline();
    a.sync.put("tasks", "t2", json!({})).await.unwrap();
    tokio::time::sleep(Duration::from_secs(1)).await;
    let ms = Duration::from_millis;
    assert_eq!(
        push_gaps(&a)[pushes_so_far..pushes_so_far + 2],
        [ms(100), ms(200)]
    );
}

#[tokio::test(start_paused = true)]
async fn rejected_credentials_skip_straight_to_the_slowest_retry_rate() {
    let core = server();
    let a = Rig::new(&core).config(backoff_config()).spawn().await;
    a.settle().await;

    a.wire.set_fault(Fault::Unauthorized);
    a.sync.put("tasks", "t1", json!({})).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;

    // No ramp: hammering a server that rejects the token helps nobody.
    let ms = Duration::from_millis;
    assert_eq!(push_gaps(&a)[..3], [ms(500), ms(500), ms(500)]);
}

#[tokio::test(start_paused = true)]
async fn reconnecting_heals_at_once_without_waiting_out_the_backoff() {
    let core = server();
    let config = EngineConfig {
        retry_initial: Duration::from_secs(3_600),
        retry_max: Duration::from_secs(3_600),
        reconcile_interval: Duration::from_secs(86_400),
        ..test_config()
    };
    let a = Rig::new(&core).config(config).spawn().await;
    a.settle().await;

    a.go_offline();
    a.sync.put("tasks", "t1", json!({})).await.unwrap();
    a.sync.sync_now().await.unwrap();
    assert_eq!(a.sync.status(), SyncStatus::Offline { pending: 1 });

    // The next scheduled retry is an hour away. The transport's `connected`
    // event must not wait for it.
    let reconnected_at = tokio::time::Instant::now();
    a.go_online();
    wait_until!("reconnect to heal", a.sync.status() == SyncStatus::Synced);
    assert!(reconnected_at.elapsed() < Duration::from_secs(1));
    assert_eq!(server_data(&core, "tasks", "t1").await, Some(json!({})));
}

// ----- recovering without being nudged -----

/// Retries have to probe the server even when there is nothing to push. A
/// read-mostly replica on a transport without live events has no other way
/// to find out that an outage is over: no write of its own will come along
/// to try the connection, and no `connected` event will announce it.
#[tokio::test(start_paused = true)]
async fn an_idle_replica_recovers_from_an_outage_on_its_own() {
    let core = server();
    let writer = client(&core, 1_000_000).await;
    let config = EngineConfig {
        reconcile_interval: Duration::from_secs(30),
        ..test_config()
    };
    let reader = Rig::new(&core)
        .clock(2_000_000)
        .config(config)
        .polling_only()
        .spawn()
        .await;
    reader.settle().await;

    // A brief outage, during which the reader happens to poll.
    reader.go_offline();
    reader.sync.sync_now().await.unwrap();
    assert_eq!(reader.sync.status(), SyncStatus::Offline { pending: 0 });
    reader.go_online();

    writer.sync.put("tasks", "t1", json!({})).await.unwrap();
    writer.settle().await;

    wait_until!(
        "the reader to notice the server is back",
        reader.sync.status() == SyncStatus::Synced
    );
    assert_eq!(reader.data("tasks", "t1").await, Some(json!({})));
}

#[tokio::test(start_paused = true)]
async fn a_first_sync_that_fails_is_retried_until_it_succeeds() {
    let core = server();
    let writer = client(&core, 1_000_000).await;
    writer.sync.put("tasks", "t1", json!({})).await.unwrap();
    writer.settle().await;

    // A new device, installed while the server cannot be reached.
    let fresh = Rig::new(&core)
        .clock(2_000_000)
        .polling_only()
        .offline()
        .spawn()
        .await;
    wait_until!(
        "the first attempt to fail",
        fresh.sync.status() == SyncStatus::Offline { pending: 0 }
    );
    assert_eq!(fresh.data("tasks", "t1").await, None);

    fresh.go_online();
    wait_until!(
        "a retry to bootstrap the replica",
        fresh.sync.status() == SyncStatus::Synced
    );
    assert_eq!(fresh.data("tasks", "t1").await, Some(json!({})));
}

#[tokio::test(start_paused = true)]
async fn an_idle_replica_with_rejected_credentials_polls_at_the_slowest_rate_too() {
    let core = server();
    let a = Rig::new(&core)
        .config(backoff_config())
        .polling_only()
        .spawn()
        .await;
    a.sync.put("tasks", "t1", json!({})).await.unwrap();
    a.settle().await;
    let before = a.wire.pulls().len();

    // Nothing queued: from here on only pulls reach the wire.
    a.wire.set_fault(Fault::Unauthorized);
    a.sync.sync_now().await.unwrap();
    assert_eq!(a.sync.status(), SyncStatus::Offline { pending: 0 });
    tokio::time::sleep(Duration::from_secs(2)).await;

    let gaps: Vec<Duration> = a.wire.pull_times()[before..]
        .windows(2)
        .map(|w| w[1] - w[0])
        .collect();
    let ms = Duration::from_millis;
    assert_eq!(gaps[..3], [ms(500), ms(500), ms(500)]);
}

// ----- a push that gets nowhere -----

/// A push the server accepts must shorten the queue. If it settles nothing
/// (here: a reply with no outcome for the op that was sent), resending at
/// once would get the same reply again, forever. It is an outage like any
/// other.
#[tokio::test(start_paused = true)]
async fn a_push_that_settles_nothing_is_retried_with_backoff_not_in_a_loop() {
    let core = server();
    let a = Rig::new(&core).config(backoff_config()).spawn().await;
    a.settle().await;
    let before = a.wire.pushes().len();

    a.wire.set_fault(Fault::SilentPush);
    a.sync.put("tasks", "t1", json!({})).await.unwrap();
    a.sync.sync_now().await.unwrap();
    assert_eq!(
        a.wire.pushes().len() - before,
        1,
        "one attempt per cycle (the fault itself gives up after {SILENT_PUSH_BUDGET})"
    );
    assert_eq!(a.sync.status(), SyncStatus::Offline { pending: 1 });

    // The retries are paced like those of any outage...
    tokio::time::sleep(Duration::from_secs(1)).await;
    let ms = Duration::from_millis;
    assert_eq!(
        push_gaps(&a)[before..before + 3],
        [ms(100), ms(200), ms(400)]
    );

    // ...and the op, still queued, is delivered once replies make sense.
    a.wire.set_fault(Fault::None);
    wait_until!(
        "the retry to deliver",
        a.sync.status() == SyncStatus::Synced
    );
    assert_eq!(server_data(&core, "tasks", "t1").await, Some(json!({})));
}

#[tokio::test(start_paused = true)]
async fn answered_ops_the_store_cannot_remove_are_retried_and_applied_once() {
    let core = server();
    // Without live events, so that the echo of the replica's own push does
    // not start extra cycles and only the backoff paces the retries.
    let a = Rig::new(&core)
        .config(backoff_config())
        .polling_only()
        .spawn()
        .await;
    a.settle().await;
    let before = a.wire.pushes().len();

    // The local disk stops taking writes at the worst moment: the server
    // has answered, and the answer cannot be recorded.
    a.store.fail_remove(true);
    a.sync.put("tasks", "t1", json!({ "v": 1 })).await.unwrap();
    a.sync.sync_now().await.unwrap();
    assert_eq!(a.wire.pushes().len() - before, 1);
    assert_eq!(a.sync.status(), SyncStatus::Offline { pending: 1 });
    let on_server = core.store().get(WS, "tasks", "t1").await.unwrap();
    assert!(on_server.is_some(), "the write itself did arrive");

    tokio::time::sleep(Duration::from_secs(1)).await;
    a.store.fail_remove(false);
    wait_until!("the retry to settle", a.sync.status() == SyncStatus::Synced);

    // Every attempt resent the same frozen op, and the server answered the
    // repeats from its receipt: the record was written exactly once.
    let attempts = &a.wire.pushes()[before..];
    assert!(attempts.len() > 1);
    let op_ids: std::collections::BTreeSet<&str> = attempts
        .iter()
        .flat_map(|push| push.ops.iter().map(|op| op.op_id.as_str()))
        .collect();
    assert_eq!(op_ids.len(), 1);
    assert_eq!(
        core.store().get(WS, "tasks", "t1").await.unwrap(),
        on_server
    );
    assert_eq!(a.data("tasks", "t1").await, Some(json!({ "v": 1 })));
}

/// How many times the engine has reported an op as refused.
fn refusals(events: &mut tokio::sync::broadcast::Receiver<SyncEvent>) -> usize {
    let mut count = 0;
    while let Ok(event) = events.try_recv() {
        count += usize::from(matches!(event, SyncEvent::OpRefused { .. }));
    }
    count
}

/// The recovery log is the only place a refused payload survives. If it
/// cannot be written, the op must stay queued: dropping it then would lose
/// the user's data with nothing to show for it.
#[tokio::test(start_paused = true)]
async fn a_refused_op_is_kept_until_its_payload_is_on_record() {
    let core = Arc::new(SyncCore::with(
        MemoryServerStore::new(),
        BasicValidator::with_collections(["tasks"]),
        Lww::default(),
    ));
    let a = Rig::new(&core)
        .config(backoff_config())
        .polling_only()
        .spawn()
        .await;
    a.settle().await;
    let mut events = a.sync.events();

    a.store.fail_recovery(true);
    let unwanted = json!({ "kept": "safe" });
    a.sync
        .put("forbidden", "x", unwanted.clone())
        .await
        .unwrap();
    a.sync.put("tasks", "ok", json!({})).await.unwrap();
    a.sync.sync_now().await.unwrap();

    // The server refused the op and took the one behind it. The refusal
    // could not be archived, so the op is still queued, still shown, and
    // nothing has been announced.
    assert_eq!(server_data(&core, "tasks", "ok").await, Some(json!({})));
    let queued = a.outbox().await;
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].op.collection, "forbidden");
    assert_eq!(queued[0].op.data, Some(unwanted.clone()));
    assert_eq!(a.data("forbidden", "x").await, Some(unwanted.clone()));
    assert_eq!(refusals(&mut events), 0);
    assert_eq!(a.sync.status(), SyncStatus::Offline { pending: 1 });

    // It is retried at the backoff's pace, not in a loop.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(a.wire.pushes().len() < 20, "{}", a.wire.pushes().len());
    assert_eq!(a.outbox().await.len(), 1);
    assert_eq!(refusals(&mut events), 0);

    // Once the log can be written the op is archived, announced once, and
    // only then let go.
    a.store.fail_recovery(false);
    wait_until!(
        "the refusal to settle",
        a.sync.status() == SyncStatus::Synced
    );
    let recovery = a.sync.recovery().await.unwrap();
    assert_eq!(recovery.len(), 1);
    assert_eq!(recovery[0].kind, RecoveryKind::Refused);
    assert_eq!(recovery[0].ops[0].data, Some(unwanted));
    assert_eq!(refusals(&mut events), 1);
    assert!(a.outbox().await.is_empty());
    assert_eq!(a.data("forbidden", "x").await, None);
}

/// The same rule for an op the engine sets aside itself, and for an edit
/// that lost a conflict when those are being archived.
#[tokio::test(start_paused = true)]
async fn an_op_set_aside_or_skipped_is_kept_until_it_is_on_record_too() {
    let core = server();
    let config = EngineConfig {
        push_bytes: 2_500,
        archive_skipped: true,
        ..backoff_config()
    };
    let a = Rig::new(&core)
        .clock(1_000_000)
        .config(config)
        .polling_only()
        .spawn()
        .await;
    let b = client(&core, 2_000_000).await;
    a.sync.put("tasks", "t1", json!({ "v": 0 })).await.unwrap();
    settle_all(&[&a, &b]).await;

    // `a` loses a conflict on t1 and queues a record too large to send.
    a.go_offline();
    a.sync
        .put("tasks", "t1", json!({ "v": "a" }))
        .await
        .unwrap();
    b.sync
        .put("tasks", "t1", json!({ "v": "b" }))
        .await
        .unwrap();
    b.settle().await;
    let large = json!({ "body": "x".repeat(5_000) });
    a.sync.put("tasks", "large", large.clone()).await.unwrap();

    a.store.fail_recovery(true);
    a.go_online();
    a.sync.sync_now().await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    // Neither op has left the queue, and neither payload is gone.
    let queued: Vec<String> = a.outbox().await.into_iter().map(|p| p.op.id).collect();
    assert_eq!(queued, ["t1", "large"]);
    assert!(a.sync.recovery().await.unwrap().is_empty());

    a.store.fail_recovery(false);
    wait_until!("both to settle", a.sync.status() == SyncStatus::Synced);
    let recovery = a.sync.recovery().await.unwrap();
    let kinds: Vec<RecoveryKind> = recovery.iter().map(|e| e.kind).collect();
    assert_eq!(kinds, [RecoveryKind::Skipped, RecoveryKind::Refused]);
    assert_eq!(recovery[0].ops[0].data, Some(json!({ "v": "a" })));
    assert_eq!(recovery[1].ops[0].data, Some(large));
    assert!(a.outbox().await.is_empty());
    assert_eq!(a.data("tasks", "t1").await, Some(json!({ "v": "b" })));
    assert_eq!(a.data("tasks", "large").await, None);
}

// ----- a misbehaving peer -----

/// A stamp of `u64::MAX` cannot come out of any clock. The reference
/// server refuses to store one (see its `core` tests), but a replica
/// cannot assume that of every server it will ever talk to, nor of data
/// stored before that check existed. Seeing such a record must cost the
/// replica nothing: it used to leave the clock unable to produce a later
/// stamp, which ended the engine at its next local write.
#[tokio::test(start_paused = true)]
async fn a_stamp_no_clock_could_have_made_does_not_stop_a_replica_from_writing() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.sync
        .put("tasks", "mine", json!({ "v": 1 }))
        .await
        .unwrap();
    a.settle().await;

    // Planted in the server's store directly, which is what a server
    // without the range check would have ended up holding.
    core.store()
        .apply(
            WS,
            Record {
                collection: "tasks".into(),
                id: "poison".into(),
                data: json!({}),
                updated_at: u64::MAX,
                deleted: false,
                seq: 0,
            },
        )
        .await
        .unwrap();
    a.settle().await;
    assert_eq!(a.data("tasks", "poison").await, Some(json!({})));

    // `a` merely *saw* that record. Its own, unrelated work goes on...
    a.sync
        .put("tasks", "mine", json!({ "v": 2 }))
        .await
        .expect("the engine is still running");
    a.settle().await;
    let mine = core
        .store()
        .get(WS, "tasks", "mine")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(mine.data, json!({ "v": 2 }));
    // ...stamped by its own clock, which was not dragged anywhere.
    assert_eq!(Hlc::wall_ms(mine.updated_at), 1_000_000);
}

// ----- lifecycle -----

#[tokio::test]
async fn spawning_without_a_store_or_a_transport_is_a_configuration_error() {
    let core = server();

    let no_store = SyncEngine::builder()
        .transport(LoopbackTransport::new(core.clone(), WS))
        .spawn()
        .await;
    assert!(matches!(no_store, Err(EngineError::Misconfigured(msg)) if msg.contains("store")));

    let no_transport = SyncEngine::builder()
        .store(MemoryStore::new())
        .spawn()
        .await;
    assert!(
        matches!(no_transport, Err(EngineError::Misconfigured(msg)) if msg.contains("transport"))
    );
}

#[tokio::test(start_paused = true)]
async fn a_stopped_engine_refuses_writes_but_still_serves_reads() {
    let core = server();
    let a = Rig::new(&core).offline().spawn().await;
    a.sync
        .put("tasks", "t1", json!({ "title": "queued" }))
        .await
        .unwrap();
    let other_handle = a.sync.clone();

    a.sync.shutdown().await;
    // Idempotent, from any clone.
    a.sync.shutdown().await;
    other_handle.shutdown().await;

    for result in [
        a.sync.put("tasks", "t2", json!({})).await,
        a.sync.delete("tasks", "t1").await,
        a.sync.sync_now().await,
        other_handle.put("tasks", "t3", json!({})).await,
    ] {
        assert!(matches!(result, Err(EngineError::Closed)), "got {result:?}");
    }

    // Reads go to the store, which outlives the engine; the queued work is
    // still there for the next engine.
    assert_eq!(
        a.data("tasks", "t1").await,
        Some(json!({ "title": "queued" }))
    );
    assert_eq!(a.outbox().await.len(), 1);
    assert!(a.sync.recovery().await.unwrap().is_empty());
}

#[tokio::test(start_paused = true)]
async fn dropping_every_handle_stops_the_engine_and_releases_its_resources() {
    let core = server();
    let Replica {
        sync, store, wire, ..
    } = client(&core, 1_000_000).await;
    let clone = sync.clone();
    sync.sync_now().await.unwrap();
    // The engine task and both handles hold the store.
    assert!(Arc::strong_count(&store) > 1);

    // One handle left: still running.
    drop(sync);
    clone.put("tasks", "t1", json!({})).await.unwrap();

    // None left: nobody can reach the engine any more, so it winds down on
    // its own and lets go of the store and the transport.
    drop(clone);
    wait_until!(
        "engine to release the store",
        Arc::strong_count(&store) == 1
    );
    wait_until!(
        "engine to release the transport",
        Arc::strong_count(&wire) == 1
    );
    // What it had captured is still in the store for a successor.
    assert!(store.get_record("tasks", "t1").await.unwrap().is_some());
}

#[tokio::test(start_paused = true)]
async fn an_engine_restarted_on_the_same_store_resumes_where_it_left_off() {
    let core = server();
    let first = client(&core, 1_000_000).await;
    first.sync.put("tasks", "synced", json!({})).await.unwrap();
    first.settle().await;
    first.go_offline();
    first.sync.put("tasks", "queued", json!({})).await.unwrap();
    let meta_before = first.store.meta().await.unwrap();
    first.sync.shutdown().await;

    let second = Rig::new(&core)
        .clock(1_000_001)
        .store(first.store.clone())
        .spawn()
        .await;
    second.settle().await;

    // Same replica identity, cursor carried over (so the restart pulled
    // rather than re-bootstrapping), queued work delivered.
    let meta_after = second.store.meta().await.unwrap();
    assert_eq!(meta_after.client_id, meta_before.client_id);
    assert!(meta_before.since > 0 && meta_after.since > meta_before.since);
    assert_eq!(second.wire.snapshot_count(), 0);
    assert_eq!(second.wire.pushes()[0].client_id, meta_before.client_id);
    assert_eq!(server_data(&core, "tasks", "queued").await, Some(json!({})));
    assert_eq!(second.data("tasks", "synced").await, Some(json!({})));
}

/// Once the server has turned an edit down, the replica is showing
/// something the changefeed will never correct (the row that beat the edit
/// is already behind its cursor), so it owes itself a snapshot. That debt
/// has to survive the app being closed before it could be paid.
#[tokio::test(start_paused = true)]
async fn a_pending_repair_survives_a_restart() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    let b = client(&core, 2_000_000).await;
    a.sync.put("tasks", "t1", json!({ "v": 1 })).await.unwrap();
    settle_all(&[&a, &b]).await;
    b.sync.delete("tasks", "t1").await.unwrap();
    settle_all(&[&a, &b]).await;

    // `a` writes the deleted id again. The server skips it (tombstone
    // wins), which obliges `a` to repair from a snapshot - but the
    // snapshot request fails, and then the app is closed.
    a.wire.set_fault(Fault::SnapshotDown);
    a.sync.put("tasks", "t1", json!({ "v": 2 })).await.unwrap();
    a.sync.sync_now().await.unwrap();
    assert!(a.outbox().await.is_empty(), "the op was acknowledged");
    assert_eq!(a.data("tasks", "t1").await, Some(json!({ "v": 2 })));
    a.sync.shutdown().await;

    // Next launch, on a healthy network.
    let a = Rig::new(&core)
        .clock(1_000_001)
        .store(a.store.clone())
        .spawn()
        .await;
    settle_all(&[&a, &b]).await;

    assert_eq!(server_data(&core, "tasks", "t1").await, None);
    assert_eq!(
        a.data("tasks", "t1").await,
        None,
        "the replica still shows a record the server considers deleted"
    );
    // Paid once: later launches do not keep re-reading the snapshot.
    a.sync.shutdown().await;
    let a = Rig::new(&core)
        .clock(1_000_002)
        .store(a.store.clone())
        .spawn()
        .await;
    a.settle().await;
    assert_eq!(a.wire.snapshot_count(), 0);
}

// ----- requests that arrive while a cycle is on the wire -----

#[tokio::test(start_paused = true)]
async fn sync_now_called_during_a_cycle_still_gets_a_cycle_of_its_own() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    // Past bootstrap, so that cycles end with a pull and not a snapshot.
    a.sync.put("tasks", "seed", json!({})).await.unwrap();
    a.settle().await;

    // Every cycle now ends with a two-second pull.
    a.wire.set_pull_delay(Duration::from_secs(2));
    a.sync.put("tasks", "first", json!({})).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    // `first` has been pushed and the cycle is waiting on its pull, so a
    // write made now has missed this cycle's flush.
    a.sync.put("tasks", "second", json!({})).await.unwrap();
    assert_eq!(a.sync.status(), SyncStatus::Syncing { pending: 1 });

    // "Sync now" means a cycle that starts after the call, not the tail of
    // one that was already running.
    a.sync.sync_now().await.unwrap();
    assert_eq!(a.sync.status(), SyncStatus::Synced);
    assert_eq!(server_data(&core, "tasks", "second").await, Some(json!({})));
}

#[tokio::test(start_paused = true)]
async fn shutting_down_during_a_cycle_finishes_the_exchange_and_refuses_what_follows() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.settle().await;

    a.wire.set_push_delay(Duration::from_secs(2));
    a.sync.put("tasks", "sent", json!({})).await.unwrap();
    // Past the debounce: the push is in flight.
    tokio::time::sleep(Duration::from_millis(50)).await;

    let stopping = tokio::spawn({
        let sync = a.sync.clone();
        async move { sync.shutdown().await }
    });
    // Let the request reach the engine.
    tokio::time::sleep(Duration::from_millis(1)).await;

    // The engine is still running, and still listening for writes while it
    // waits. A write issued after the shutdown request must not slip in
    // ahead of it all the same.
    let late = a.sync.put("tasks", "late", json!({})).await;
    assert!(matches!(late, Err(EngineError::Closed)), "{late:?}");
    stopping.await.unwrap();

    // The push that was in flight was seen through, not abandoned.
    assert_eq!(server_data(&core, "tasks", "sent").await, Some(json!({})));
    assert!(a.outbox().await.is_empty());
    assert_eq!(a.data("tasks", "late").await, None);
}

#[tokio::test(start_paused = true)]
async fn dropping_every_handle_during_a_cycle_stops_the_engine_once_it_finishes() {
    let core = server();
    let Replica {
        sync, store, wire, ..
    } = client(&core, 1_000_000).await;
    sync.sync_now().await.unwrap();

    wire.set_push_delay(Duration::from_secs(2));
    sync.put("tasks", "t1", json!({})).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    drop(sync);

    wait_until!(
        "engine to release the store",
        Arc::strong_count(&store) == 1
    );
    // It did not walk away from the request it had on the wire.
    assert_eq!(server_data(&core, "tasks", "t1").await, Some(json!({})));
    assert!(store.pending_ops(usize::MAX).await.unwrap().is_empty());
}
