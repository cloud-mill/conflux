//! What is specific to SQLite: durability across reopening the file,
//! rollback when a step fails part-way, corrupt and unusable databases,
//! concurrent use of one store, and a full engine run over a real database
//! file. (What every `LocalStore` must do is in `contract.rs`.)

use async_trait::async_trait;
use conflux_client::{EngineConfig, SyncEngine, SyncStatus};
use conflux_core::store::{LocalStore, StoreError};
use conflux_core::transport::{EventStream, Transport, TransportError};
use conflux_core::types::{
    OpKind, OpResult, Operation, PullRequest, PullResponse, PushRequest, PushResponse, Record,
    RecoveryEntry, RecoveryKind, SnapshotPage, SnapshotResponse,
};
use conflux_server::{LoopbackTransport, MemoryServerStore, ServerStore, SyncCore};
use conflux_sqlite::SqliteStore;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

fn op(id: &str, record_id: &str, kind: OpKind, data: Option<serde_json::Value>) -> Operation {
    Operation {
        op_id: id.to_string(),
        collection: "tasks".to_string(),
        id: record_id.to_string(),
        kind,
        data,
        updated_at: 1,
        generation: 1,
    }
}

fn record(id: &str, data: serde_json::Value) -> Record {
    Record {
        collection: "tasks".to_string(),
        id: id.to_string(),
        data,
        updated_at: 1,
        deleted: false,
        seq: 0,
    }
}

#[tokio::test]
async fn record_and_meta_roundtrip() {
    let store = SqliteStore::open_in_memory().unwrap();
    let meta = store.meta().await.unwrap();
    assert!(!meta.client_id.is_empty());
    assert_eq!((meta.since, meta.generation), (0, 0));

    let r = record("t1", json!({ "title": "hello" }));
    store.put_record(&r).await.unwrap();
    assert_eq!(
        store.get_record("tasks", "t1").await.unwrap().unwrap().data,
        r.data
    );
    assert_eq!(store.list_records("tasks").await.unwrap().len(), 1);

    // Tombstone removes the row.
    store
        .put_record(&Record::tombstone("tasks", "t1", 2))
        .await
        .unwrap();
    assert!(store.get_record("tasks", "t1").await.unwrap().is_none());
}

#[tokio::test]
async fn outbox_coalesces_only_unfrozen_ops() {
    let store = SqliteStore::open_in_memory().unwrap();
    let r1 = record("t1", json!({ "v": 1 }));
    store
        .apply_local(&r1, &op("op1", "t1", OpKind::Put, Some(json!({ "v": 1 }))))
        .await
        .unwrap();
    // Second write to the same record coalesces in place.
    store
        .apply_local(&r1, &op("op2", "t1", OpKind::Put, Some(json!({ "v": 2 }))))
        .await
        .unwrap();
    let pending = store.pending_ops(10).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].op.op_id, "op1"); // kept its identity and position
    assert_eq!(pending[0].op.data, Some(json!({ "v": 2 })));

    // Frozen ops never coalesce.
    store.mark_inflight(&["op1".to_string()]).await.unwrap();
    store
        .apply_local(&r1, &op("op3", "t1", OpKind::Put, Some(json!({ "v": 3 }))))
        .await
        .unwrap();
    let pending = store.pending_ops(10).await.unwrap();
    assert_eq!(pending.len(), 2);
    assert!(pending[0].inflight && !pending[1].inflight);

    // Rewriting a frozen op is refused.
    assert!(store.rewrite_op("op1", json!({}), 9).await.is_err());
    assert!(store.rewrite_op("op3", json!({ "v": 4 }), 9).await.is_ok());

    store
        .remove_ops(&["op1".to_string(), "op3".to_string()])
        .await
        .unwrap();
    assert_eq!(store.pending_count().await.unwrap(), 0);
}

#[tokio::test]
async fn snapshot_replace_preserves_outbox_and_recovery() {
    let store = SqliteStore::open_in_memory().unwrap();
    store.put_record(&record("old", json!({}))).await.unwrap();
    store
        .apply_local(
            &record("mine", json!({ "v": 1 })),
            &op("op1", "mine", OpKind::Put, Some(json!({ "v": 1 }))),
        )
        .await
        .unwrap();

    let snapshot = vec![record("restored", json!({ "from": "backup" }))];
    store.replace_with_snapshot(&snapshot, 2, 42).await.unwrap();

    assert!(store.get_record("tasks", "old").await.unwrap().is_none());
    assert!(store
        .get_record("tasks", "restored")
        .await
        .unwrap()
        .is_some());
    let meta = store.meta().await.unwrap();
    assert_eq!((meta.generation, meta.since), (2, 42));
    // The outbox survived the replace.
    assert_eq!(store.pending_count().await.unwrap(), 1);
    store
        .set_op_generations(&["op1".to_string()], 2)
        .await
        .unwrap();
    assert_eq!(store.pending_ops(10).await.unwrap()[0].op.generation, 2);
}

#[tokio::test]
async fn engine_over_sqlite_syncs_and_survives_restart() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replica.db");
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let config = EngineConfig {
        flush_debounce: Duration::from_millis(5),
        retry_initial: Duration::from_millis(40),
        retry_max: Duration::from_millis(200),
        ..EngineConfig::default()
    };

    // Session 1: offline, capture an edit, shut down.
    {
        let transport = Arc::new(LoopbackTransport::new(core.clone(), "ws"));
        transport.set_online(false);
        let sync = SyncEngine::builder()
            .store(SqliteStore::open(&path).unwrap())
            .transport_arc(transport)
            .config(config.clone())
            .spawn()
            .await
            .unwrap();
        sync.put("tasks", "t1", json!({ "title": "durable" }))
            .await
            .unwrap();
        assert_eq!(sync.status().pending(), 1);
        sync.shutdown().await;
    }

    // Session 2: a fresh store handle on the same file, online: the queued
    // op flushes and the replica converges.
    {
        let sync = SyncEngine::builder()
            .store(SqliteStore::open(&path).unwrap())
            .transport_arc(Arc::new(LoopbackTransport::new(core.clone(), "ws")))
            .config(config)
            .spawn()
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while sync.status() != SyncStatus::Synced {
            assert!(tokio::time::Instant::now() < deadline, "did not drain");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let row = core
            .store()
            .get("ws", "tasks", "t1")
            .await
            .unwrap()
            .expect("row");
        assert_eq!(row.data, json!({ "title": "durable" }));
        sync.shutdown().await;
    }
}

// ----- durability -----

#[tokio::test]
async fn everything_a_replica_knows_survives_reopening_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replica.db");
    let entry = RecoveryEntry {
        at_ms: 7,
        kind: RecoveryKind::Refused,
        reason: Some("too big".into()),
        ops: vec![op("op-refused", "t9", OpKind::Put, Some(json!({})))],
        replaced: vec![],
    };

    let (meta, queued) = {
        let store = SqliteStore::open(&path).unwrap();
        let mut synced = record("synced", json!({ "title": "from server" }));
        synced.seq = 12;
        store.replace_with_snapshot(&[synced], 3, 12).await.unwrap();
        // A sent-but-unconfirmed op, an edit queued behind it, and a
        // queued delete.
        for (op_id, id, kind, data) in [
            ("op-1", "t1", OpKind::Put, Some(json!({ "v": 1 }))),
            ("op-2", "t2", OpKind::Delete, None),
        ] {
            let row = match kind {
                OpKind::Put => record(id, data.clone().unwrap()),
                OpKind::Delete => Record::tombstone("tasks", id, 1),
            };
            store
                .apply_local(&row, &op(op_id, id, kind, data))
                .await
                .unwrap();
        }
        store.mark_inflight(&["op-1".to_string()]).await.unwrap();
        let edit = op("op-3", "t1", OpKind::Put, Some(json!({ "v": 2 })));
        store
            .apply_local(&record("t1", json!({ "v": 2 })), &edit)
            .await
            .unwrap();
        store.add_recovery(&entry).await.unwrap();
        (
            store.meta().await.unwrap(),
            store.pending_ops(usize::MAX).await.unwrap(),
        )
        // The store, and with it the only connection, is dropped here.
    };
    assert_eq!((meta.since, meta.generation), (12, 3));
    assert_eq!(queued.len(), 3);

    let reopened = SqliteStore::open(&path).unwrap();
    // Same replica: same identity, same position.
    assert_eq!(reopened.meta().await.unwrap(), meta);
    // Same queue, in the same order, with the frozen mark intact: the
    // restarted engine must retry `op-1` verbatim and must not coalesce
    // later edits into it.
    assert_eq!(reopened.pending_ops(usize::MAX).await.unwrap(), queued);
    assert!(queued[0].inflight && !queued[1].inflight && !queued[2].inflight);
    assert_eq!(
        reopened
            .get_record("tasks", "t1")
            .await
            .unwrap()
            .unwrap()
            .data,
        json!({ "v": 2 })
    );
    let synced = reopened
        .get_record("tasks", "synced")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (synced.data, synced.seq),
        (json!({ "title": "from server" }), 12)
    );
    assert_eq!(reopened.recovery_entries().await.unwrap(), [entry]);
}

#[tokio::test]
async fn the_clock_mark_and_the_repair_flag_survive_reopening_the_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replica.db");
    {
        let store = SqliteStore::open(&path).unwrap();
        // The newest thing this replica saw was a deletion: no row is left
        // to remember its stamp by.
        store.put_record(&record("t1", json!({}))).await.unwrap();
        store
            .put_record(&Record::tombstone("tasks", "t1", 9_000))
            .await
            .unwrap();
        store.set_repair_pending(true).await.unwrap();
    }

    let reopened = SqliteStore::open(&path).unwrap();
    assert!(reopened.list_records("tasks").await.unwrap().is_empty());
    assert_eq!(reopened.max_stamp().await.unwrap(), 9_000);
    assert!(reopened.repair_pending().await.unwrap());

    reopened.set_repair_pending(false).await.unwrap();
    drop(reopened);
    let reopened = SqliteStore::open(&path).unwrap();
    assert!(!reopened.repair_pending().await.unwrap());
}

#[tokio::test]
async fn a_database_from_before_the_clock_mark_recovers_it_from_its_rows() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replica.db");
    {
        let store = SqliteStore::open(&path).unwrap();
        let mut synced = record("synced", json!({}));
        synced.updated_at = 4_000;
        store.put_record(&synced).await.unwrap();
        // A queued edit, stamped later than any record...
        let mut edit = op("op-1", "t1", OpKind::Put, Some(json!({})));
        edit.updated_at = 6_000;
        store
            .apply_local(&record("t1", json!({})), &edit)
            .await
            .unwrap();
        // ...and a record no clock could have produced.
        let mut absurd = record("absurd", json!({}));
        absurd.updated_at = u64::MAX;
        store.put_record(&absurd).await.unwrap();
    }
    // Turn the file into what an earlier version would have left behind.
    {
        let raw = rusqlite::Connection::open(&path).unwrap();
        let removed = raw
            .execute("DELETE FROM meta WHERE key = 'max_stamp'", [])
            .unwrap();
        assert_eq!(removed, 1, "the mark is kept in the meta table");
    }

    let upgraded = SqliteStore::open(&path).unwrap();
    assert_eq!(upgraded.max_stamp().await.unwrap(), 6_000);
    // Recovered once, then kept: later opens read the stored mark.
    drop(upgraded);
    let raw = rusqlite::Connection::open(&path).unwrap();
    let stored: String = raw
        .query_row("SELECT value FROM meta WHERE key = 'max_stamp'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(stored, "6000");
}

// ----- payloads nested too deep -----

/// JSON text nested `depth` arrays deep: `[[[..."leaf"...]]]`.
fn deep_text(depth: usize) -> String {
    format!("{}\"leaf\"{}", "[".repeat(depth), "]".repeat(depth))
}

/// Make the file look as a build from before payload depth was limited
/// would have left it: holding whatever `scribble` writes, and without the
/// mark that says it has been checked.
fn as_an_older_build_left_it(path: &std::path::Path, scribble: impl FnOnce(&rusqlite::Connection)) {
    let raw = rusqlite::Connection::open(path).unwrap();
    scribble(&raw);
    let removed = raw
        .execute("DELETE FROM meta WHERE key = 'depth_checked'", [])
        .unwrap();
    assert_eq!(removed, 1, "the mark is kept in the meta table");
}

fn queue_raw(raw: &rusqlite::Connection, op_id: &str, id: &str, data: &str) {
    raw.execute(
        "INSERT INTO outbox (op_id, collection, record_id, kind, data, updated_at, generation, inflight)
         VALUES (?1, 'tasks', ?2, 'put', ?3, 7, 1, 0)",
        rusqlite::params![op_id, id, data],
    )
    .unwrap();
    raw.execute(
        "INSERT OR REPLACE INTO records (collection, id, data, updated_at, seq)
         VALUES ('tasks', ?1, ?2, 7, 0)",
        rusqlite::params![id, data],
    )
    .unwrap();
}

#[tokio::test]
async fn a_database_holding_payloads_too_deep_to_read_is_put_right_when_opened() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replica.db");
    let unreadable = deep_text(500);
    let over_the_limit = deep_text(110);
    let store = SqliteStore::open(&path).unwrap();
    store
        .apply_local(
            &record("first", json!({ "n": 1 })),
            &op("op-first", "first", OpKind::Put, Some(json!({ "n": 1 }))),
        )
        .await
        .unwrap();
    let kept_entry = RecoveryEntry {
        at_ms: 5,
        kind: RecoveryKind::Skipped,
        reason: Some("older".into()),
        ops: vec![op("op-old", "old", OpKind::Put, Some(json!("PAYLOAD")))],
        replaced: vec![],
    };
    store.add_recovery(&kept_entry).await.unwrap();

    as_an_older_build_left_it(&path, |raw| {
        // A queued write far too deep to parse, with its record...
        queue_raw(raw, "op-deep", "deep", &unreadable);
        // ...one that parses but that no server accepts...
        queue_raw(raw, "op-110", "one-ten", &over_the_limit);
        // ...an ordinary one queued behind both...
        queue_raw(raw, "op-last", "last", r#"{"n":2}"#);
        // ...a record too deep to parse that no queued op accounts for...
        raw.execute(
            "INSERT INTO records (collection, id, data, updated_at, seq)
             VALUES ('tasks', 'orphan', ?1, 9, 4)",
            [&unreadable],
        )
        .unwrap();
        // ...and a recovery entry that archived such a payload.
        let entry = serde_json::to_string(&kept_entry)
            .unwrap()
            .replace("\"PAYLOAD\"", &unreadable);
        raw.execute("INSERT INTO recovery (entry) VALUES (?1)", [&entry])
            .unwrap();
    });

    // This is the state the fix is for: the handle that was open all
    // along cannot read its queue, its records or its recovery log.
    assert!(store.pending_ops(10).await.is_err());
    assert!(store.list_records("tasks").await.is_err());
    assert!(store.recovery_entries().await.is_err());
    drop(store);

    let opened = SqliteStore::open(&path).unwrap();

    // The queue is readable and holds what can be sent, in order.
    let queued: Vec<String> = opened
        .pending_ops(10)
        .await
        .unwrap()
        .into_iter()
        .map(|p| p.op.op_id)
        .collect();
    assert_eq!(queued, ["op-first", "op-last"]);
    // So are the records. The unreadable ones are gone; the one that is
    // merely over the limit is left where it is.
    let mut ids: Vec<String> = opened
        .list_records("tasks")
        .await
        .unwrap()
        .into_iter()
        .map(|r| r.id)
        .collect();
    ids.sort();
    assert_eq!(ids, ["first", "last", "one-ten"]);
    // The replica knows it has to fetch the server's versions.
    assert!(opened.repair_pending().await.unwrap());

    // And nothing was thrown away: every payload is in the recovery log,
    // as the JSON text it was stored as.
    let log = opened.recovery_entries().await.unwrap();
    assert_eq!(log.len(), 5);
    assert_eq!(log[0], kept_entry, "an entry that was fine is untouched");
    let text_of = |entry: &RecoveryEntry| {
        assert_eq!(entry.kind, RecoveryKind::Refused);
        assert!(
            entry.reason.as_deref().unwrap().contains("too deep")
                || entry.reason.as_deref().unwrap().contains("levels deep")
        );
        (
            entry.ops[0].op_id.clone(),
            entry.ops[0].id.clone(),
            entry.ops[0]
                .data
                .as_ref()
                .unwrap()
                .as_str()
                .unwrap()
                .to_string(),
        )
    };
    // The entry that could not be read is still in its place in the log.
    let (_, _, rewritten) = text_of(&log[1]);
    assert!(rewritten.contains(&unreadable) && rewritten.contains("op-old"));
    assert_eq!(
        text_of(&log[2]),
        ("op-deep".into(), "deep".into(), unreadable.clone())
    );
    assert_eq!(
        text_of(&log[3]),
        ("op-110".into(), "one-ten".into(), over_the_limit)
    );
    let (_, orphan, payload) = text_of(&log[4]);
    assert_eq!((orphan.as_str(), payload), ("orphan", unreadable));
    assert_eq!(log[4].ops[0].updated_at, 9);

    // Once is enough: opening again finds nothing more to do.
    drop(opened);
    let again = SqliteStore::open(&path).unwrap();
    assert_eq!(again.recovery_entries().await.unwrap(), log);
    assert_eq!(again.pending_count().await.unwrap(), 2);
}

#[tokio::test]
async fn an_older_database_with_nothing_too_deep_is_left_exactly_as_it_was() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replica.db");
    {
        let store = SqliteStore::open(&path).unwrap();
        store
            .apply_local(
                &record("t1", json!({ "text": "[[[[ not nesting ]]]]" })),
                &op("op-1", "t1", OpKind::Put, Some(json!({ "n": 1 }))),
            )
            .await
            .unwrap();
    }
    as_an_older_build_left_it(&path, |_| {});

    let opened = SqliteStore::open(&path).unwrap();
    assert_eq!(opened.pending_count().await.unwrap(), 1);
    assert_eq!(opened.list_records("tasks").await.unwrap().len(), 1);
    assert!(opened.recovery_entries().await.unwrap().is_empty());
    assert!(!opened.repair_pending().await.unwrap());
    drop(opened);
    // Marked, so that the tables are not read through at every start.
    let raw = rusqlite::Connection::open(&path).unwrap();
    let marked: i64 = raw
        .query_row(
            "SELECT count(*) FROM meta WHERE key = 'depth_checked'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(marked, 1);
}

/// The whole point, end to end: a device whose queue was stopped by a
/// payload it could not read syncs again after the update, and the user
/// can still get at what they wrote.
#[tokio::test]
async fn a_replica_stopped_by_an_unreadable_payload_syncs_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replica.db");
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let config = EngineConfig {
        flush_debounce: Duration::from_millis(5),
        retry_initial: Duration::from_millis(40),
        retry_max: Duration::from_millis(200),
        ..EngineConfig::default()
    };
    let unreadable = deep_text(2_000);
    drop(SqliteStore::open(&path).unwrap());
    as_an_older_build_left_it(&path, |raw| {
        queue_raw(raw, "op-deep", "deep", &unreadable);
        queue_raw(raw, "op-after", "after", r#"{"title":"waiting behind it"}"#);
    });

    let sync = SyncEngine::builder()
        .store(SqliteStore::open(&path).unwrap())
        .transport_arc(Arc::new(LoopbackTransport::new(core.clone(), "ws")))
        .config(config)
        .spawn()
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while sync.status() != SyncStatus::Synced {
        assert!(tokio::time::Instant::now() < deadline, "did not drain");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let arrived = core.store().get("ws", "tasks", "after").await.unwrap();
    assert_eq!(
        arrived.expect("row").data,
        json!({ "title": "waiting behind it" })
    );
    assert!(core
        .store()
        .get("ws", "tasks", "deep")
        .await
        .unwrap()
        .is_none());
    assert!(sync.get("tasks", "deep").await.unwrap().is_none());
    assert_eq!(sync.list("tasks").await.unwrap().len(), 1);
    let log = sync.recovery().await.unwrap();
    assert_eq!(log.len(), 1);
    assert_eq!(log[0].ops[0].data, Some(json!(unreadable)));
    sync.shutdown().await;
}

#[tokio::test]
async fn a_local_write_nested_too_deep_is_turned_away_whole() {
    let store = SqliteStore::open_in_memory().unwrap();
    let mut deep = json!("leaf");
    for _ in 0..101 {
        deep = serde_json::Value::Array(vec![deep]);
    }
    let fine = json!({ "n": 1 });

    // Through capture: neither the record nor the op is written, whichever
    // of the two carries the payload.
    for (in_record, in_op) in [(&deep, &deep), (&deep, &fine), (&fine, &deep)] {
        let refused = store
            .apply_local(
                &record("t1", in_record.clone()),
                &op("op-1", "t1", OpKind::Put, Some(in_op.clone())),
            )
            .await;
        assert!(
            matches!(&refused, Err(StoreError::Backend(why)) if why.contains("levels deep")),
            "{refused:?}"
        );
    }
    // And through a plain record write.
    assert!(store.put_record(&record("t1", deep)).await.is_err());
    assert_eq!(store.get_record("tasks", "t1").await.unwrap(), None);
    assert_eq!(store.pending_count().await.unwrap(), 0);
}

#[tokio::test]
async fn each_database_is_its_own_replica() {
    let dir = tempfile::tempdir().unwrap();
    let a = SqliteStore::open(dir.path().join("a.db")).unwrap();
    let b = SqliteStore::open(dir.path().join("b.db")).unwrap();
    let in_memory = SqliteStore::open_in_memory().unwrap();

    let ids = [
        a.meta().await.unwrap().client_id,
        b.meta().await.unwrap().client_id,
        in_memory.meta().await.unwrap().client_id,
    ];
    assert!(ids[0] != ids[1] && ids[1] != ids[2] && ids[0] != ids[2]);

    a.put_record(&record("t1", json!({}))).await.unwrap();
    assert_eq!(b.get_record("tasks", "t1").await.unwrap(), None);
}

#[tokio::test]
async fn clones_are_handles_to_one_database() {
    let store = SqliteStore::open_in_memory().unwrap();
    let handle = store.clone();
    handle.put_record(&record("t1", json!({}))).await.unwrap();
    assert!(store.get_record("tasks", "t1").await.unwrap().is_some());
    // An in-memory database lives as long as any handle does.
    drop(store);
    assert!(handle.get_record("tasks", "t1").await.unwrap().is_some());
}

// ----- failure -----

#[tokio::test]
async fn a_capture_that_cannot_be_queued_does_not_touch_the_record() {
    // Atomic capture, observed from the failing side. Op ids are unique in
    // the outbox, so queueing a second op under a used id fails; the
    // record write that preceded it in the same step must be undone.
    let store = SqliteStore::open_in_memory().unwrap();
    let first = op("op-1", "t1", OpKind::Put, Some(json!({ "v": 1 })));
    store
        .apply_local(&record("t1", json!({ "v": 1 })), &first)
        .await
        .unwrap();
    store
        .put_record(&record("t2", json!({ "v": "before" })))
        .await
        .unwrap();

    let reused_id = op("op-1", "t2", OpKind::Put, Some(json!({ "v": "after" })));
    let result = store
        .apply_local(&record("t2", json!({ "v": "after" })), &reused_id)
        .await;
    assert!(matches!(result, Err(StoreError::Backend(_))), "{result:?}");

    assert_eq!(
        store.get_record("tasks", "t2").await.unwrap().unwrap().data,
        json!({ "v": "before" })
    );
    assert_eq!(store.pending_count().await.unwrap(), 1);

    // The store is still perfectly usable afterwards.
    let retry = op("op-2", "t2", OpKind::Put, Some(json!({ "v": "after" })));
    store
        .apply_local(&record("t2", json!({ "v": "after" })), &retry)
        .await
        .unwrap();
    assert_eq!(store.pending_count().await.unwrap(), 2);
}

#[tokio::test]
async fn opening_fails_cleanly_when_the_path_is_unusable() {
    let dir = tempfile::tempdir().unwrap();

    // A directory that does not exist is not created for you.
    let missing_parent = dir.path().join("no-such-dir").join("replica.db");
    assert!(matches!(
        SqliteStore::open(&missing_parent),
        Err(StoreError::Backend(_))
    ));

    // A file that is not a database is rejected, and left untouched.
    let not_a_database = dir.path().join("notes.txt");
    let contents = "this is not a SQLite database, just some text\n".repeat(64);
    std::fs::write(&not_a_database, &contents).unwrap();
    assert!(matches!(
        SqliteStore::open(&not_a_database),
        Err(StoreError::Backend(_))
    ));
    assert_eq!(std::fs::read_to_string(&not_a_database).unwrap(), contents);
}

#[tokio::test]
async fn a_damaged_row_is_an_error_not_a_panic_or_a_silent_default() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replica.db");
    let store = SqliteStore::open(&path).unwrap();
    store
        .put_record(&record("good", json!({ "ok": true })))
        .await
        .unwrap();
    store
        .put_record(&record("bad", json!({ "ok": true })))
        .await
        .unwrap();
    let queued = op("op-1", "bad", OpKind::Put, Some(json!({})));
    store
        .apply_local(&record("bad", json!({})), &queued)
        .await
        .unwrap();

    // Something other than Conflux scribbles on the file.
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute(
        "UPDATE records SET data = '{ truncated' WHERE id = 'bad'",
        [],
    )
    .unwrap();
    raw.execute("UPDATE outbox SET data = 'not json'", [])
        .unwrap();
    raw.execute("INSERT INTO recovery (entry) VALUES ('{}')", [])
        .unwrap();
    drop(raw);

    assert!(store.get_record("tasks", "bad").await.is_err());
    assert!(store.list_records("tasks").await.is_err());
    assert!(store.pending_ops(10).await.is_err());
    assert!(store.recovery_entries().await.is_err());
    // Rows that are intact stay readable.
    assert_eq!(
        store
            .get_record("tasks", "good")
            .await
            .unwrap()
            .unwrap()
            .data,
        json!({ "ok": true })
    );
    assert_eq!(store.pending_count().await.unwrap(), 1);
}

// ----- concurrency -----

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_from_many_tasks_are_serialized_without_losing_any() {
    const TASKS: usize = 8;
    const EACH: usize = 40;
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteStore::open(dir.path().join("replica.db")).unwrap();

    let mut tasks = Vec::new();
    for t in 0..TASKS {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            for n in 0..EACH {
                let id = format!("t{t}-{n}");
                let data = json!({ "task": t, "n": n });
                let capture = op(&format!("op-{t}-{n}"), &id, OpKind::Put, Some(data.clone()));
                store
                    .apply_local(&record(&id, data), &capture)
                    .await
                    .unwrap();
                // Interleave reads and a second write path with the captures.
                assert!(store.get_record("tasks", &id).await.unwrap().is_some());
                if n % 10 == 0 {
                    let entry = RecoveryEntry {
                        at_ms: n as u64,
                        kind: RecoveryKind::Skipped,
                        reason: None,
                        ops: vec![],
                        replaced: vec![],
                    };
                    store.add_recovery(&entry).await.unwrap();
                }
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    assert_eq!(store.pending_count().await.unwrap(), TASKS * EACH);
    assert_eq!(
        store.list_records("tasks").await.unwrap().len(),
        TASKS * EACH
    );
    assert_eq!(
        store.recovery_entries().await.unwrap().len(),
        TASKS * (EACH / 10)
    );

    // Within one task captures were sequential, so each task's ops must
    // appear in the queue in the order that task made them.
    let queue = store.pending_ops(usize::MAX).await.unwrap();
    for t in 0..TASKS {
        let prefix = format!("op-{t}-");
        let order: Vec<usize> = queue
            .iter()
            .filter_map(|p| p.op.op_id.strip_prefix(&prefix)?.parse().ok())
            .collect();
        assert_eq!(order, (0..EACH).collect::<Vec<_>>(), "task {t}");
    }
}

#[tokio::test]
async fn a_long_backlog_is_read_back_in_order() {
    // Offline for a long time: thousands of queued ops, read in the
    // engine's batch size from the front.
    let store = SqliteStore::open_in_memory().unwrap();
    for n in 0..2_000 {
        let id = format!("t{n}");
        let capture = op(
            &format!("op-{n}"),
            &id,
            OpKind::Put,
            Some(json!({ "n": n })),
        );
        store
            .apply_local(&record(&id, json!({ "n": n })), &capture)
            .await
            .unwrap();
    }
    assert_eq!(store.pending_count().await.unwrap(), 2_000);

    let mut next = 0;
    loop {
        let batch = store.pending_ops(200).await.unwrap();
        if batch.is_empty() {
            break;
        }
        let batch_ids: Vec<String> = batch.into_iter().map(|p| p.op.op_id).collect();
        for op_id in &batch_ids {
            assert_eq!(*op_id, format!("op-{next}"));
            next += 1;
        }
        store.remove_ops(&batch_ids).await.unwrap();
    }
    assert_eq!(next, 2_000);
}

// ----- a snapshot staged on disk -----
//
// A snapshot of more than one page is written to a table of its own as it
// arrives and replaces the rows of `records` in one transaction at the end.
// (What every store's staging area must do is in `contract.rs`.)

/// The tables of a database, apart from SQLite's own.
fn tables(path: &Path) -> Vec<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let mut names: Vec<String> = raw
        .prepare("SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    names.sort();
    names
}

fn count(path: &Path, table: &str) -> u64 {
    let raw = rusqlite::Connection::open(path).unwrap();
    raw.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
        row.get(0)
    })
    .unwrap()
}

/// The columns of `records`, and what it is indexed by.
fn shape_of_records(path: &Path) -> Vec<String> {
    let raw = rusqlite::Connection::open(path).unwrap();
    let mut shape = Vec::new();
    for pragma in ["table_info", "index_list"] {
        let mut statement = raw.prepare(&format!("PRAGMA {pragma}(records)")).unwrap();
        let columns = statement.column_count();
        let mut rows = statement.query([]).unwrap();
        while let Some(row) = rows.next().unwrap() {
            let cells: Vec<String> = (0..columns)
                .map(|i| format!("{:?}", row.get_ref(i).unwrap()))
                .collect();
            shape.push(format!("{pragma}: {}", cells.join(" | ")));
        }
    }
    shape
}

/// Copy a database that is still open, as a process that was killed would
/// have left it on disk: nothing closed, nothing tidied up, the latest
/// commits still in the write-ahead log.
fn as_a_crash_left_it(live: &Path, image: &Path) {
    let wal = |path: &Path| PathBuf::from(format!("{}-wal", path.display()));
    std::fs::copy(live, image).unwrap();
    if wal(live).exists() {
        std::fs::copy(wal(live), wal(image)).unwrap();
    }
}

#[tokio::test]
async fn a_snapshot_half_staged_when_the_process_died_is_discarded_on_the_next_start() {
    let dir = tempfile::tempdir().unwrap();
    let (live, image) = (dir.path().join("live.db"), dir.path().join("image.db"));
    let store = SqliteStore::open(&live).unwrap();
    let held = record("held", json!({ "title": "from the last sync" }));
    store
        .replace_with_snapshot(std::slice::from_ref(&held), 1, 4)
        .await
        .unwrap();
    let edit = op("op-1", "mine", OpKind::Put, Some(json!({ "unsent": true })));
    let mine = record("mine", json!({ "unsent": true }));
    store.apply_local(&mine, &edit).await.unwrap();

    // Two pages of a new snapshot arrive, and the process dies.
    assert!(store.begin_staged_snapshot().await.unwrap());
    let page = |from: u64| -> Vec<Record> {
        (from..from + 3)
            .map(|n| record(&format!("incoming-{n}"), json!({ "n": n })))
            .collect()
    };
    store.stage_snapshot(&page(0)).await.unwrap();
    store.stage_snapshot(&page(3)).await.unwrap();
    as_a_crash_left_it(&live, &image);
    assert_eq!(
        count(&image, "snapshot_staging"),
        6,
        "the image is of a reading under way"
    );
    assert_eq!(count(&image, "records"), 2);

    // The next start. What was half staged is gone...
    let reopened = SqliteStore::open(&image).unwrap();
    assert_eq!(tables(&image), ["meta", "outbox", "records", "recovery"]);
    // ...and everything the replica had is there, untouched: its records,
    // its place in the feed, and its unsent edit.
    let mut records = reopened.list_records("tasks").await.unwrap();
    records.sort_by(|a, b| a.id.cmp(&b.id));
    assert_eq!(records, [held, mine.clone()]);
    let meta = reopened.meta().await.unwrap();
    assert_eq!((meta.generation, meta.since), (1, 4));
    assert_eq!(meta.client_id, store.meta().await.unwrap().client_id);
    let queued = reopened.pending_ops(usize::MAX).await.unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].op, edit);

    // Nothing of the lost reading can be adopted by mistake.
    assert!(reopened.replace_with_staged_snapshot(2, 9).await.is_err());
    assert!(reopened.stage_snapshot(&page(6)).await.is_err());
    assert_eq!(reopened.list_records("tasks").await.unwrap().len(), 2);
    assert_eq!(reopened.meta().await.unwrap().generation, 1);

    // The reading is simply done again, from its first page.
    assert!(reopened.begin_staged_snapshot().await.unwrap());
    reopened.stage_snapshot(&page(0)).await.unwrap();
    reopened.replace_with_staged_snapshot(2, 9).await.unwrap();
    assert_eq!(reopened.list_records("tasks").await.unwrap(), page(0));
    assert_eq!(reopened.pending_count().await.unwrap(), 1);
}

#[tokio::test]
async fn a_staged_snapshot_leaves_the_database_laid_out_as_a_new_one_is() {
    let dir = tempfile::tempdir().unwrap();
    let (fresh, used) = (dir.path().join("fresh.db"), dir.path().join("used.db"));
    drop(SqliteStore::open(&fresh).unwrap());

    let store = SqliteStore::open(&used).unwrap();
    store.put_record(&record("old", json!({}))).await.unwrap();
    // Twice over: the staging table is made and dropped once per reading.
    for round in 1..=2u64 {
        assert!(store.begin_staged_snapshot().await.unwrap());
        let adopted = record(&format!("round-{round}"), json!({ "round": round }));
        store
            .stage_snapshot(std::slice::from_ref(&adopted))
            .await
            .unwrap();
        store
            .replace_with_staged_snapshot(round, round * 10)
            .await
            .unwrap();
        assert_eq!(store.list_records("tasks").await.unwrap(), [adopted]);
        assert_eq!(tables(&used), ["meta", "outbox", "records", "recovery"]);
        assert_eq!(shape_of_records(&used), shape_of_records(&fresh));
    }

    // What was adopted is written to like any record, and is still there
    // when the file is opened again.
    store.put_record(&record("later", json!({}))).await.unwrap();
    drop(store);
    let reopened = SqliteStore::open(&used).unwrap();
    let mut ids: Vec<String> = reopened
        .list_records("tasks")
        .await
        .unwrap()
        .into_iter()
        .map(|record| record.id)
        .collect();
    ids.sort();
    assert_eq!(ids, ["later", "round-2"]);
    let meta = reopened.meta().await.unwrap();
    assert_eq!((meta.generation, meta.since), (2, 20));
    let raw = rusqlite::Connection::open(&used).unwrap();
    let check: String = raw
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(check, "ok");
}

/// The file is the application's to query, and some applications attach
/// things of their own to `records`: an index for a query they run, a
/// view. Adopting a snapshot from memory has always left those alone.
/// Adopting a staged one must too, or they would hold until the day the
/// workspace outgrew a page.
#[tokio::test]
async fn what_an_application_attached_to_the_records_table_outlives_a_staged_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("replica.db");
    let store = SqliteStore::open(&path).unwrap();
    store.put_record(&record("old", json!({}))).await.unwrap();
    let raw = rusqlite::Connection::open(&path).unwrap();
    raw.execute_batch(
        "CREATE INDEX app_by_stamp ON records (updated_at);
         CREATE VIEW app_ids AS SELECT id FROM records;
         CREATE TABLE app_log (id TEXT);
         CREATE TRIGGER app_on_insert AFTER INSERT ON records
             BEGIN INSERT INTO app_log VALUES (new.id); END;",
    )
    .unwrap();
    let attached = |raw: &rusqlite::Connection| -> Vec<String> {
        let mut names: Vec<String> = raw
            .prepare("SELECT name FROM sqlite_master WHERE name LIKE 'app_%'")
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        names.sort();
        names
    };
    let before = attached(&raw);
    assert_eq!(before.len(), 4);

    assert!(store.begin_staged_snapshot().await.unwrap());
    store
        .stage_snapshot(&[record("a", json!({})), record("b", json!({}))])
        .await
        .unwrap();
    store.replace_with_staged_snapshot(1, 2).await.unwrap();

    assert_eq!(attached(&raw), before);
    let column = |sql: &str| -> Vec<String> {
        let mut ids: Vec<String> = raw
            .prepare(sql)
            .unwrap()
            .query_map([], |row| row.get(0))
            .unwrap()
            .map(Result::unwrap)
            .collect();
        ids.sort();
        ids
    };
    // The view shows the adopted records, and the trigger saw them go in.
    assert_eq!(column("SELECT id FROM app_ids"), ["a", "b"]);
    assert_eq!(column("SELECT id FROM app_log"), ["a", "b"]);
    let check: String = raw
        .query_row("PRAGMA integrity_check", [], |row| row.get(0))
        .unwrap();
    assert_eq!(check, "ok");
}

/// A link to the server that can go down part of the way through a
/// snapshot, and that never hands a workspace over in one piece.
struct Link {
    inner: LoopbackTransport<MemoryServerStore>,
    /// How many more snapshot pages get through before the link goes
    /// down and stays down.
    pages_left: AtomicUsize,
    down: AtomicBool,
}

impl Link {
    fn new(core: &Arc<SyncCore<MemoryServerStore>>, pages: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: LoopbackTransport::new(core.clone(), "ws"),
            pages_left: AtomicUsize::new(pages),
            down: AtomicBool::new(false),
        })
    }

    fn check(&self) -> Result<(), TransportError> {
        if self.down.load(Ordering::SeqCst) {
            return Err(TransportError::Unavailable("the link is down".into()));
        }
        Ok(())
    }
}

#[async_trait]
impl Transport for Link {
    async fn push(&self, request: PushRequest) -> Result<PushResponse, TransportError> {
        self.check()?;
        self.inner.push(request).await
    }

    async fn pull(&self, request: PullRequest) -> Result<PullResponse, TransportError> {
        self.check()?;
        self.inner.pull(request).await
    }

    async fn snapshot(&self) -> Result<SnapshotResponse, TransportError> {
        panic!("the workspace was asked for in one piece");
    }

    async fn snapshot_page(&self, after: u64) -> Result<SnapshotPage, TransportError> {
        self.check()?;
        let left = self.pages_left.load(Ordering::SeqCst);
        if left == 0 {
            self.down.store(true, Ordering::SeqCst);
            return self.check().map(|()| unreachable!());
        }
        self.pages_left.store(left - 1, Ordering::SeqCst);
        self.inner.snapshot_page(after).await
    }

    async fn events(&self) -> EventStream {
        self.inner.events().await
    }
}

/// The whole of it, on a real file: a device is killed part of the way
/// through taking in a workspace larger than a page, and is started again.
#[tokio::test]
async fn a_replica_killed_while_a_large_snapshot_arrives_starts_it_again_and_loses_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let (live, image) = (dir.path().join("live.db"), dir.path().join("image.db"));
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let config = EngineConfig {
        flush_debounce: Duration::from_millis(5),
        retry_initial: Duration::from_millis(40),
        retry_max: Duration::from_millis(200),
        ..EngineConfig::default()
    };
    // Eight records of about 300 KiB: three to a page.
    for n in 0..8u64 {
        let request = PushRequest {
            client_id: "another-replica".into(),
            generation: 1,
            ops: vec![Operation {
                op_id: format!("seed-{n}"),
                collection: "docs".into(),
                id: format!("big-{n}"),
                kind: OpKind::Put,
                data: Some(json!({ "n": n, "body": "x".repeat(300 * 1024) })),
                updated_at: 1_000 + n,
                generation: 1,
            }],
        };
        let response = core.push("ws", request).await.unwrap();
        assert!(matches!(
            response.outcomes[0].result,
            OpResult::Applied { .. }
        ));
    }
    let (mut on_server, _) = core.store().snapshot("ws").await.unwrap();
    on_server.sort_by(|a, b| a.id.cmp(&b.id));

    // The first run. An edit is made before the server has been reached,
    // then two pages arrive, then the link goes down.
    let store = SqliteStore::open(&live).unwrap();
    let link = Link::new(&core, 2);
    link.down.store(true, Ordering::SeqCst);
    let sync = SyncEngine::builder()
        .store(store.clone())
        .transport_arc(link.clone())
        .config(config.clone())
        .spawn()
        .await
        .unwrap();
    sync.put("tasks", "mine", json!({ "made": "before first contact" }))
        .await
        .unwrap();
    link.down.store(false, Ordering::SeqCst);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !(link.down.load(Ordering::SeqCst) && link.pages_left.load(Ordering::SeqCst) == 0) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the link never went down"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Stop the engine so that nothing is writing, and take the image with
    // the database still open: a process that was killed closes nothing.
    sync.shutdown().await;
    as_a_crash_left_it(&live, &image);
    assert_eq!(
        count(&image, "snapshot_staging"),
        6,
        "two pages were on disk"
    );
    assert_eq!(count(&image, "records"), 1, "and no reader had seen them");
    drop(store);

    // The second run, on what the first left behind.
    let restarted = SqliteStore::open(&image).unwrap();
    assert_eq!(tables(&image), ["meta", "outbox", "records", "recovery"]);
    assert!(restarted.list_records("docs").await.unwrap().is_empty());
    assert_eq!(restarted.pending_count().await.unwrap(), 1);
    let link = Link::new(&core, usize::MAX);
    let sync = SyncEngine::builder()
        .store(restarted.clone())
        .transport_arc(link)
        .config(config)
        .spawn()
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while sync.status() != SyncStatus::Synced {
        assert!(tokio::time::Instant::now() < deadline, "did not sync");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // The workspace is all there, and so is the edit, on both sides.
    let mut held = sync.list("docs").await.unwrap();
    held.sort_by(|a, b| a.id.cmp(&b.id));
    assert_eq!(held.len(), 8);
    assert_eq!(held, on_server);
    let mine = json!({ "made": "before first contact" });
    assert_eq!(sync.get("tasks", "mine").await.unwrap().unwrap().data, mine);
    let arrived = core.store().get("ws", "tasks", "mine").await.unwrap();
    assert_eq!(arrived.expect("the edit reached the server").data, mine);
    sync.shutdown().await;

    // The staging table went with the adoption, and what was adopted is
    // there the next time the file is opened.
    drop(restarted);
    assert_eq!(tables(&image), ["meta", "outbox", "records", "recovery"]);
    let reopened = SqliteStore::open(&image).unwrap();
    assert_eq!(reopened.list_records("docs").await.unwrap().len(), 8);
    assert_eq!(reopened.meta().await.unwrap().since, 9);
}
