//! The inbound half: how remote changes reach a replica (pages, polling,
//! live events), and what the application is told while it happens.

#[macro_use]
mod common;

use common::*;
use conflux_client::{EngineConfig, SyncEvent, SyncStatus};
use conflux_core::types::RecordKey;
use serde_json::json;
use std::collections::BTreeSet;
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn a_replica_that_fell_behind_catches_up_page_by_page() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    let config = EngineConfig {
        pull_limit: 2,
        ..test_config()
    };
    let b = Rig::new(&core)
        .clock(2_000_000)
        .config(config)
        .spawn()
        .await;

    // Give `b` a cursor, so it catches up through the changefeed rather
    // than by bootstrapping from a snapshot.
    a.sync.put("rows", "seed", json!({})).await.unwrap();
    settle_all(&[&a, &b]).await;

    b.go_offline();
    for i in 0..7 {
        a.sync
            .put("rows", format!("r{i}"), json!({ "i": i }))
            .await
            .unwrap();
    }
    a.sync.delete("rows", "seed").await.unwrap();
    a.settle().await;
    let pulls_before = b.wire.pulls().len();
    // However many snapshots it took `b` to bootstrap (one per cycle it
    // ran while the workspace was still empty), that part is over.
    let snapshots_before = b.wire.snapshot_count();

    b.go_online();
    b.settle().await;

    // Eight changed records (seven puts and one tombstone), two per page.
    let catch_up = &b.wire.pulls()[pulls_before..pulls_before + 4];
    assert!(catch_up.iter().all(|pull| pull.limit == 2));
    assert!(
        catch_up.windows(2).all(|w| w[0].since < w[1].since),
        "each page must resume after the previous one: {catch_up:?}"
    );

    let mut ids: Vec<String> = b
        .sync
        .list("rows")
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.id)
        .collect();
    ids.sort();
    assert_eq!(ids, ["r0", "r1", "r2", "r3", "r4", "r5", "r6"]);
    // No snapshot was needed: paging alone brought the replica level.
    assert_eq!(b.wire.snapshot_count(), snapshots_before);
}

#[tokio::test(start_paused = true)]
async fn without_live_events_the_reconcile_timer_brings_changes_in() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    let config = EngineConfig {
        reconcile_interval: Duration::from_secs(30),
        ..test_config()
    };
    let b = Rig::new(&core)
        .clock(2_000_000)
        .config(config)
        .polling_only()
        .spawn()
        .await;
    b.settle().await;

    a.sync
        .put("tasks", "t1", json!({ "title": "eventually" }))
        .await
        .unwrap();
    a.settle().await;

    // Nothing pokes `b`: it has no events and no local work to flush.
    tokio::time::sleep(Duration::from_secs(29)).await;
    assert_eq!(b.data("tasks", "t1").await, None);

    // The first reconcile tick, 30 s after the engine started.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        b.data("tasks", "t1").await,
        Some(json!({ "title": "eventually" }))
    );
}

#[tokio::test(start_paused = true)]
async fn a_local_write_also_brings_remote_changes_in() {
    // Every cycle pulls, whatever started it, so a replica that is writing
    // stays current even without events or a short reconcile interval.
    let core = server();
    let a = client(&core, 1_000_000).await;
    let b = Rig::new(&core)
        .clock(2_000_000)
        .polling_only()
        .spawn()
        .await;
    b.settle().await;

    a.sync.put("tasks", "theirs", json!({})).await.unwrap();
    a.settle().await;
    assert_eq!(b.data("tasks", "theirs").await, None);

    b.sync.put("tasks", "mine", json!({})).await.unwrap();
    wait_until!("b's write to flush", b.sync.status() == SyncStatus::Synced);
    assert_eq!(b.data("tasks", "theirs").await, Some(json!({})));
}

#[tokio::test(start_paused = true)]
async fn one_write_walks_the_status_through_pending_syncing_synced() {
    let core = server();
    let config = EngineConfig {
        flush_debounce: Duration::from_millis(50),
        ..test_config()
    };
    let a = Rig::new(&core).config(config).spawn().await;
    a.settle().await;
    let mut events = a.sync.events();
    let mut status_rx = a.sync.watch_status();

    let wrote_at = tokio::time::Instant::now();
    a.sync.put("tasks", "t1", json!({})).await.unwrap();
    // Captured, not yet sent: the debounce is still running.
    assert_eq!(a.sync.status(), SyncStatus::Pending { pending: 1 });

    let mut statuses = Vec::new();
    while statuses.last() != Some(&SyncStatus::Synced) {
        let event = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("a status event")
            .expect("event channel open");
        if let SyncEvent::Status(status) = event {
            statuses.push(status);
        }
    }
    assert_eq!(
        statuses,
        [
            SyncStatus::Pending { pending: 1 },
            SyncStatus::Syncing { pending: 1 },
            SyncStatus::Synced,
        ]
    );
    // The flush waited out the debounce, and not a moment longer.
    assert_eq!(wrote_at.elapsed(), Duration::from_millis(50));

    // The watch channel agrees with where the events ended up.
    assert_eq!(*status_rx.borrow_and_update(), SyncStatus::Synced);
}

#[tokio::test(start_paused = true)]
async fn a_burst_of_writes_flushes_once_after_the_first_writes_debounce() {
    let core = server();
    let config = EngineConfig {
        flush_debounce: Duration::from_millis(100),
        ..test_config()
    };
    let a = Rig::new(&core).config(config).spawn().await;
    a.settle().await;

    let started = tokio::time::Instant::now();
    for i in 0..5 {
        a.sync
            .put("rows", format!("r{i}"), json!({}))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    wait_until!("burst to flush", a.sync.status() == SyncStatus::Synced);

    // One push carried the whole burst, sent 100 ms after the FIRST write:
    // later writes joined the scheduled flush instead of postponing it.
    let pushes = a.wire.pushes();
    assert_eq!(pushes.len(), 1);
    assert_eq!(pushes[0].ops.len(), 5);
    assert_eq!(a.wire.push_times()[0] - started, Duration::from_millis(100));
}

#[tokio::test(start_paused = true)]
async fn remote_changes_are_announced_with_their_keys() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    let b = client(&core, 2_000_000).await;
    a.sync.put("tasks", "old", json!({})).await.unwrap();
    settle_all(&[&a, &b]).await;

    let mut events = b.sync.events();
    a.sync.put("tasks", "new", json!({})).await.unwrap();
    a.sync.delete("tasks", "old").await.unwrap();
    settle_all(&[&a, &b]).await;

    let mut announced = BTreeSet::new();
    while let Ok(event) = events.try_recv() {
        if let SyncEvent::Applied { keys } = event {
            announced.extend(keys);
        }
    }
    // Both the new record and the deletion: enough for a UI to re-render
    // exactly what changed.
    assert_eq!(
        announced,
        BTreeSet::from([
            RecordKey::new("tasks", "new"),
            RecordKey::new("tasks", "old")
        ])
    );
}

#[tokio::test(start_paused = true)]
async fn a_replicas_own_writes_are_not_announced_as_remote_changes_twice() {
    // The server echoes every applied write as a `changed` event. For the
    // writer that echo is old news; it must not cost another sync cycle.
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.sync.put("tasks", "seed", json!({})).await.unwrap();
    a.settle().await;
    let pulls_before = a.wire.pulls().len();

    a.sync.put("tasks", "t1", json!({})).await.unwrap();
    wait_until!("write to flush", a.sync.status() == SyncStatus::Synced);
    // Let the echo arrive and be considered.
    tokio::time::sleep(Duration::from_secs(1)).await;

    assert_eq!(
        a.wire.pulls().len() - pulls_before,
        1,
        "one cycle for one write"
    );
}

#[tokio::test(start_paused = true)]
async fn bootstrap_is_announced_as_a_snapshot() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.sync.put("tasks", "t1", json!({})).await.unwrap();
    a.settle().await;

    let b = Rig::new(&core).clock(2_000_000).offline().spawn().await;
    let mut events = b.sync.events();
    b.go_online();
    b.settle().await;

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
    assert_eq!(snapshots, [(1, 0)]);
    assert_eq!(b.data("tasks", "t1").await, Some(json!({})));
}
