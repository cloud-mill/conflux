//! A workspace too large for one page: how a replica takes it in.
//!
//! A snapshot of more than one page is never held in memory. Each page
//! goes into the store's staging area as it arrives, out of sight, and the
//! staged records take the place of the record cache in one step at the
//! end. These tests cover that path through the engine: first boot, a
//! restore, writes on both sides while the pages are arriving, and the
//! ways it can be interrupted.
//!
//! The records here are about 300 KiB each, so the server sends three to a
//! page.

#[macro_use]
mod common;

use common::*;
use conflux_client::SyncEvent;
use conflux_core::store::LocalStore;
use conflux_core::types::{OpKind, OpResult, Operation, PushRequest, Record, RecoveryKind};
use conflux_server::ServerStore;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// A payload of about 300 KiB.
fn bulky(n: u64) -> Value {
    json!({ "n": n, "body": "x".repeat(300 * 1024) })
}

/// Write to the server directly, as some other replica would have.
/// `None` deletes.
async fn server_write(core: &Core, id: &str, data: Option<Value>) {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    let n = NEXT.fetch_add(1, Ordering::SeqCst);
    let generation = core.store().meta(WS).await.unwrap().generation;
    let op = Operation {
        op_id: format!("server-write-{n}"),
        collection: "docs".into(),
        id: id.into(),
        kind: if data.is_some() {
            OpKind::Put
        } else {
            OpKind::Delete
        },
        data,
        // Older than anything a test replica writes (their clocks start
        // at 1 000 000 ms), newer than the write before.
        updated_at: (1_000 << 10) + n,
        generation,
    };
    let request = PushRequest {
        client_id: "another-replica".into(),
        generation,
        ops: vec![op],
    };
    let response = core.push(WS, request).await.unwrap();
    assert!(
        matches!(response.outcomes[0].result, OpResult::Applied { .. }),
        "{id}: {:?}",
        response.outcomes[0].result
    );
}

/// `big-1` to `big-<count>`, written in that order.
async fn seed(core: &Core, count: u64) {
    for n in 1..=count {
        server_write(core, &format!("big-{n}"), Some(bulky(n))).await;
    }
}

/// The server's live records of `docs`, by id.
async fn on_server(core: &Core) -> Vec<Record> {
    let (mut records, _) = core.store().snapshot(WS).await.unwrap();
    records.retain(|record| record.collection == "docs");
    records.sort_by(|a, b| a.id.cmp(&b.id));
    records
}

/// The replica's records of `docs`, by id.
async fn on_replica(replica: &Replica) -> Vec<Record> {
    let mut records = replica.sync.list("docs").await.unwrap();
    records.sort_by(|a, b| a.id.cmp(&b.id));
    records
}

fn ids(records: &[Record]) -> Vec<&str> {
    records.iter().map(|record| record.id.as_str()).collect()
}

/// The adoptions among the events received so far, as
/// `(generation, replayed)`.
fn adoptions(events: &mut tokio::sync::broadcast::Receiver<SyncEvent>) -> Vec<(u64, usize)> {
    let mut seen = Vec::new();
    while let Ok(event) = events.try_recv() {
        if let SyncEvent::SnapshotApplied {
            generation,
            replayed,
        } = event
        {
            seen.push((generation, replayed));
        }
    }
    seen
}

#[tokio::test(start_paused = true)]
async fn a_workspace_larger_than_a_page_is_taken_in_a_page_at_a_time() {
    let core = server();
    seed(&core, 8).await;
    let a = Rig::new(&core).offline().spawn().await;
    let mut events = a.sync.events();
    a.go_online();
    a.settle().await;

    // All of it arrived, to the seq.
    assert_eq!(on_replica(&a).await, on_server(&core).await);
    let meta = a.store.meta().await.unwrap();
    assert_eq!((meta.generation, meta.since), (1, 8));
    assert_eq!(adoptions(&mut events), [(1, 0)]);

    // Three requests for pages, then the changes since the first of them
    // (there were none).
    assert_eq!(a.wire.snapshot_pages(), [0, 3, 6]);
    assert_eq!(a.wire.pulls()[0].since, 8);
    // No more than a page was ever in the engine's hands: every page went
    // to the staging area as it came, and nothing was handed over whole.
    assert_eq!(a.store.staged_pages(), [3, 3, 2, 0]);
    assert_eq!(a.store.whole_snapshots(), Vec::<usize>::new());

    // From here the replica is like any other: the next change comes
    // through the changefeed, with no second snapshot.
    server_write(&core, "big-1", Some(json!({ "n": "small now" }))).await;
    a.settle().await;
    assert_eq!(
        a.data("docs", "big-1").await,
        Some(json!({ "n": "small now" }))
    );
    assert_eq!(a.wire.snapshot_count(), 1);
}

#[tokio::test(start_paused = true)]
async fn what_changes_while_the_pages_arrive_is_in_what_the_replica_adopts() {
    let core = server();
    seed(&core, 11).await;
    let a = Rig::new(&core).offline().spawn().await;

    // The first page (big-1, big-2, big-3) has arrived and is staged.
    let server = core.clone();
    a.wire.between_pages(async move {
        server_write(&server, "big-1", None).await; // staged already: deleted
        server_write(&server, "big-2", Some(json!({ "v": 2 }))).await; // staged already: rewritten
        server_write(&server, "big-11", None).await; // not read yet: deleted
        server_write(&server, "big-5", Some(json!({ "v": 2 }))).await; // next up: rewritten
        server_write(&server, "new", Some(json!({ "v": 1 }))).await;
    });
    // And once more, after the second page (big-4, big-6, big-7).
    let server = core.clone();
    a.wire.between_pages(async move {
        server_write(&server, "big-4", None).await; // staged a moment ago: deleted
    });
    a.go_online();
    a.settle().await;
    assert_eq!(
        a.wire.snapshot_pages(),
        [0, 3, 7],
        "three pages, written to in between"
    );

    // No two pages were read at the same moment, and still the replica
    // holds exactly what the server does once the reading is over.
    let server = on_server(&core).await;
    assert_eq!(
        ids(&server),
        ["big-10", "big-2", "big-3", "big-5", "big-6", "big-7", "big-8", "big-9", "new"]
    );
    assert_eq!(on_replica(&a).await, server);
    let cursor = core.store().meta(WS).await.unwrap().cursor;
    assert_eq!(a.store.meta().await.unwrap().since, cursor);
    // One reading was enough.
    assert_eq!(a.wire.snapshot_count(), 1);
    assert_eq!(a.store.whole_snapshots(), Vec::<usize>::new());
}

#[tokio::test(start_paused = true)]
async fn edits_made_before_and_while_a_large_snapshot_arrives_are_kept_and_sent() {
    let core = server();
    seed(&core, 8).await;
    let a = Rig::new(&core).offline().spawn().await;

    // Before the replica has ever reached the server: one edit to a
    // record the server has, one new record.
    a.sync
        .put("docs", "big-2", json!({ "edited": "before first contact" }))
        .await
        .unwrap();
    a.sync
        .put("docs", "mine", json!({ "made": "offline" }))
        .await
        .unwrap();
    // And one while the pages are arriving. The engine takes it at once:
    // a request in flight does not make local writes wait.
    let sync = a.sync.clone();
    a.wire.between_pages(async move {
        sync.put("docs", "during", json!({ "made": "meanwhile" }))
            .await
            .unwrap();
        // The cache is still what it was before the snapshot: staging
        // touches nothing a reader can see.
        assert_eq!(sync.get("docs", "big-1").await.unwrap(), None);
    });
    let mut events = a.sync.events();
    a.go_online();
    a.settle().await;

    // All three were replayed over the snapshot and reached the server.
    assert_eq!(adoptions(&mut events), [(1, 3)]);
    for (id, data) in [
        ("big-2", json!({ "edited": "before first contact" })),
        ("mine", json!({ "made": "offline" })),
        ("during", json!({ "made": "meanwhile" })),
    ] {
        assert_eq!(a.data("docs", id).await, Some(data.clone()), "{id} locally");
        assert_eq!(server_data(&core, "docs", id).await, Some(data), "{id}");
    }
    assert_eq!(on_replica(&a).await, on_server(&core).await);
    // A first sync restores nothing, so there is nothing to archive.
    assert!(a.sync.recovery().await.unwrap().is_empty());
    assert_eq!(a.store.whole_snapshots(), Vec::<usize>::new());
}

/// A backup of `count` bulky records and the task `t1`.
fn large_backup(count: u64) -> Vec<Record> {
    let mut backup: Vec<Record> = (1..=count)
        .map(|n| Record {
            collection: "docs".into(),
            id: format!("big-{n}"),
            data: bulky(n),
            updated_at: (1_000 << 10) + n,
            deleted: false,
            seq: 0,
        })
        .collect();
    backup.push(Record {
        collection: "tasks".into(),
        id: "t1".into(),
        data: json!({ "title": "as backed up" }),
        updated_at: 1_000 << 10,
        deleted: false,
        seq: 0,
    });
    backup
}

#[tokio::test(start_paused = true)]
async fn a_large_restore_is_adopted_from_the_staging_area_with_its_paper_trail() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.sync
        .put(
            "tasks",
            "only-here",
            json!({ "title": "not in the backup" }),
        )
        .await
        .unwrap();
    a.settle().await;

    // Offline, `a` edits a record the backup holds and makes a new one.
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

    assert_eq!(core.restore(WS, large_backup(8)).await.unwrap(), 2);
    let restored = core.store().get(WS, "tasks", "t1").await.unwrap().unwrap();
    let mut events = a.sync.events();
    a.go_online();
    a.settle().await;

    // The restored workspace came in page by page...
    assert!(!a.store.staged_pages().is_empty());
    assert!(
        a.store.whole_snapshots().iter().all(|records| *records < 9),
        "the restore was held in memory: {:?}",
        a.store.whole_snapshots()
    );
    assert_eq!(adoptions(&mut events), [(2, 2)]);
    assert_eq!(a.store.meta().await.unwrap().generation, 2);
    // ...replaced what the replica had, apart from its queued work...
    assert_eq!(on_replica(&a).await, on_server(&core).await);
    assert_eq!(on_replica(&a).await.len(), 8);
    assert_eq!(a.data("tasks", "only-here").await, None);
    // ...which was replayed onto it...
    assert_eq!(
        server_data(&core, "tasks", "t1").await,
        Some(json!({ "title": "edited offline" }))
    );
    assert_eq!(
        server_data(&core, "tasks", "t2").await,
        Some(json!({ "title": "created offline" }))
    );
    // ...after the restored row it overwrote had been put on record,
    // read out of the staging area: the row exactly as restored.
    let recovery = a.sync.recovery().await.unwrap();
    assert_eq!(recovery.len(), 1);
    assert_eq!(recovery[0].kind, RecoveryKind::RestoreReplay);
    assert_eq!(recovery[0].ops, queued);
    assert_eq!(recovery[0].replaced, [restored]);
}

/// Staging is several steps where adopting from memory is one, so there
/// are more places to stop. Wherever it stops, the replica is as it was:
/// its cache, its generation, its queue, its recovery log.
#[tokio::test(start_paused = true)]
async fn a_store_that_fails_while_a_snapshot_is_staged_leaves_the_replica_as_it_was() {
    let core = server();
    let a = client(&core, 1_000_000).await;
    a.sync
        .put(
            "tasks",
            "only-here",
            json!({ "title": "not in the backup" }),
        )
        .await
        .unwrap();
    a.settle().await;
    a.go_offline();
    a.sync
        .put("tasks", "t1", json!({ "title": "edited offline" }))
        .await
        .unwrap();
    core.restore(WS, large_backup(8)).await.unwrap();

    let unchanged = |what: &'static str| {
        let a = &a;
        async move {
            assert_eq!(a.store.meta().await.unwrap().generation, 1, "{what}");
            assert_eq!(
                a.data("tasks", "only-here").await,
                Some(json!({ "title": "not in the backup" })),
                "{what}"
            );
            assert_eq!(
                a.data("tasks", "t1").await,
                Some(json!({ "title": "edited offline" })),
                "{what}"
            );
            assert!(on_replica(a).await.is_empty(), "{what}");
            assert_eq!(a.outbox().await.len(), 1, "{what}");
            assert!(a.sync.recovery().await.unwrap().is_empty(), "{what}");
        }
    };

    // A page cannot be written.
    a.store.fail_stage(true);
    a.go_online();
    a.sync.sync_now().await.unwrap();
    unchanged("a page could not be staged").await;
    assert_eq!(a.store.staged_pages(), Vec::<usize>::new());

    // Every page is written, and the staged rows cannot be read back to
    // archive the one the queued edit is about to overwrite.
    a.store.fail_stage(false);
    a.store.fail_staged_read(true);
    a.sync.sync_now().await.unwrap();
    unchanged("the staged snapshot could not be read").await;
    assert!(a.store.staged_pages().len() >= 3);

    // The store recovers, and the next reading goes through.
    a.store.fail_staged_read(false);
    a.settle().await;
    assert_eq!(a.store.meta().await.unwrap().generation, 2);
    assert_eq!(on_replica(&a).await, on_server(&core).await);
    assert_eq!(a.data("tasks", "only-here").await, None);
    assert_eq!(
        server_data(&core, "tasks", "t1").await,
        Some(json!({ "title": "edited offline" }))
    );
    let recovery = a.sync.recovery().await.unwrap();
    assert_eq!(
        recovery.len(),
        1,
        "archived once, by the reading that adopted"
    );
    assert_eq!(
        recovery[0].replaced[0].data,
        json!({ "title": "as backed up" })
    );
}

#[tokio::test(start_paused = true)]
async fn a_workspace_replaced_while_its_snapshot_is_read_is_read_again() {
    let core = server();
    seed(&core, 8).await;
    let a = Rig::new(&core).offline().spawn().await;

    // One page in, a backup is restored: what was read belongs to a
    // workspace that is no more.
    let server = core.clone();
    a.wire.between_pages(async move {
        let backup = vec![Record {
            collection: "docs".into(),
            id: "restored".into(),
            data: json!({ "from": "backup" }),
            updated_at: 1_000 << 10,
            deleted: false,
            seq: 0,
        }];
        server.restore(WS, backup).await.unwrap();
    });
    let mut events = a.sync.events();
    a.go_online();
    a.settle().await;

    // The second page gave the restore away and the reading began again.
    assert_eq!(a.wire.snapshot_pages(), [0, 3, 0]);
    assert_eq!(adoptions(&mut events), [(2, 0)]);
    assert_eq!(a.store.meta().await.unwrap().generation, 2);
    // Nothing of the old workspace got in: the one page that had been
    // staged was left behind, and the restored workspace, small enough
    // for a page, was adopted from memory.
    assert_eq!(ids(&on_replica(&a).await), ["restored"]);
    assert_eq!(a.store.staged_pages(), [3]);
    assert_eq!(a.store.whole_snapshots(), [1]);
}

/// A store written before staging existed reports no staging area. The
/// engine then does what it always did, and holds the snapshot in memory.
#[tokio::test(start_paused = true)]
async fn a_store_without_a_staging_area_is_handed_the_snapshot_in_one_piece() {
    let core = server();
    seed(&core, 8).await;
    let store = FaultyStore::new();
    store.no_staging(true);
    let a = Rig::new(&core).store(Arc::clone(&store)).spawn().await;
    a.settle().await;

    assert_eq!(on_replica(&a).await, on_server(&core).await);
    assert_eq!(a.store.meta().await.unwrap().since, 8);
    assert_eq!(a.store.whole_snapshots(), [8]);
    assert_eq!(a.store.staged_pages(), Vec::<usize>::new());
    // The first page showed there was more than a page; the whole was
    // then asked for in one piece.
    assert_eq!(a.wire.snapshot_pages(), [0]);
    assert_eq!(a.wire.snapshot_count(), 2);
}
