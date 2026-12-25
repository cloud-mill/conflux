//! What is specific to SQLite: durability across reopening the file (and
//! across a server that was killed), rollback when a step fails part-way,
//! damaged and unusable databases, concurrent use of one store, and
//! receipt retention as it is kept on disk. (What every `ServerStore`
//! must do is in `contract.rs`; real engines against a server on this
//! store are in `engine.rs`.)

use conflux_core::types::{Record, MAX_PAYLOAD_DEPTH};
use conflux_server::{ServerStore, ServerStoreError, SyncCore, WorkspaceMeta};
use conflux_server_sqlite::SqliteServerStore;
use serde_json::json;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

const WS: &str = "ws";

/// A task whose payload and stamp say which version it is.
fn task(id: &str, version: u64) -> Record {
    Record {
        collection: "tasks".into(),
        id: id.into(),
        data: json!({ "version": version }),
        updated_at: version,
        deleted: false,
        seq: 0,
    }
}

fn meta(generation: u64, cursor: u64) -> WorkspaceMeta {
    WorkspaceMeta { generation, cursor }
}

/// A directory for one test's database, and the path of the file in it.
fn database() -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("server.db");
    (dir, path)
}

fn open(path: &Path) -> SqliteServerStore {
    SqliteServerStore::open(path).unwrap()
}

/// A connection of the test's own to the same file: something other than
/// Conflux looking at, or scribbling on, the database.
fn raw(path: &Path) -> rusqlite::Connection {
    rusqlite::Connection::open(path).unwrap()
}

/// Everything a workspace holds that a client could ever be told: its
/// position, its whole changefeed, its snapshot, and the answers to a set
/// of receipt lookups.
#[derive(Debug, PartialEq)]
struct Contents {
    meta: WorkspaceMeta,
    feed: Vec<Record>,
    live: Vec<Record>,
    receipts: Vec<Option<u64>>,
}

async fn contents(store: &SqliteServerStore, workspace: &str, ops: &[&str]) -> Contents {
    let page = store.changes_since(workspace, 0, usize::MAX).await.unwrap();
    assert!(!page.has_more);
    let (mut live, at) = store.snapshot(workspace).await.unwrap();
    live.sort_by_key(|r| r.seq);
    let meta = store.meta(workspace).await.unwrap();
    assert_eq!(at, meta);
    assert_eq!(page.cursor, meta.cursor);
    let mut receipts = Vec::new();
    for op in ops {
        receipts.push(store.op_receipt(workspace, op).await.unwrap());
    }
    Contents {
        meta,
        feed: page.changes,
        live,
        receipts,
    }
}

// ----- durability -----

const OPS: [&str; 5] = ["op-1", "op-2", "op-3", "op-9", "never-applied"];

/// Two workspaces with a bit of everything in them: a rewritten row, a
/// tombstone, receipts, and one that has been restored.
async fn populate(store: &SqliteServerStore) {
    store
        .apply_with_receipt("a", task("kept", 1), "op-1")
        .await
        .unwrap();
    store
        .apply_with_receipt("a", task("gone", 1), "op-2")
        .await
        .unwrap();
    store
        .apply_with_receipt("a", Record::tombstone("tasks", "gone", 2), "op-3")
        .await
        .unwrap();
    store.apply("a", task("kept", 2)).await.unwrap();

    store.apply("b", task("lost", 1)).await.unwrap();
    store.replace_all("b", vec![task("x", 1)]).await.unwrap();
    store
        .apply_with_receipt("b", task("y", 1), "op-9")
        .await
        .unwrap();
}

#[tokio::test]
async fn everything_a_workspace_holds_survives_reopening_the_file() {
    let (_dir, path) = database();
    let before = {
        let store = open(&path);
        populate(&store).await;
        (
            contents(&store, "a", &OPS).await,
            contents(&store, "b", &OPS).await,
        )
        // The store, and with it every connection, is dropped here.
    };

    // What was written, spelled out once, so that "the same as before"
    // below cannot be satisfied by two empty stores.
    assert_eq!(before.0.meta, meta(1, 4));
    assert_eq!(before.0.receipts, [Some(1), Some(2), Some(3), None, None]);
    let feed: Vec<(&str, u64, bool)> = before
        .0
        .feed
        .iter()
        .map(|r| (r.id.as_str(), r.seq, r.deleted))
        .collect();
    assert_eq!(feed, [("gone", 3, true), ("kept", 4, false)]);
    assert_eq!(before.0.live.len(), 1);
    assert_eq!(before.1.meta, meta(2, 3));
    assert_eq!(before.1.receipts, [None, None, None, Some(3), None]);
    assert_eq!(before.1.live.len(), 2);

    let reopened = open(&path);
    assert_eq!(contents(&reopened, "a", &OPS).await, before.0);
    assert_eq!(contents(&reopened, "b", &OPS).await, before.1);
    // A workspace that was never written is still the fresh one.
    assert_eq!(reopened.meta("c").await.unwrap(), meta(1, 0));
}

#[tokio::test]
async fn the_seq_counter_keeps_rising_across_reopens_and_restores() {
    let (_dir, path) = database();
    {
        let store = open(&path);
        for id in ["a", "b", "c"] {
            store.apply(WS, task(id, 1)).await.unwrap();
        }
    }
    {
        let store = open(&path);
        assert_eq!(store.meta(WS).await.unwrap(), meta(1, 3));
        assert_eq!(store.apply(WS, task("d", 1)).await.unwrap(), 4);
        // A restore numbers its rows after everything before it...
        let restored = store.replace_all(WS, vec![task("a", 1)]).await.unwrap();
        assert_eq!(restored, meta(2, 5));
    }
    {
        // ...and the generation it moved to is not forgotten either.
        let store = open(&path);
        assert_eq!(store.meta(WS).await.unwrap(), meta(2, 5));
        assert_eq!(store.apply(WS, task("e", 1)).await.unwrap(), 6);
        // Restored to nothing: no row is left to remember the position by.
        assert_eq!(store.replace_all(WS, vec![]).await.unwrap(), meta(3, 6));
    }
    let store = open(&path);
    assert_eq!(store.meta(WS).await.unwrap(), meta(3, 6));
    // A replica that had pulled everything before the restart is told
    // there is nothing new, at the cursor it already holds...
    let idle = store.changes_since(WS, 6, 10).await.unwrap();
    assert!(idle.changes.is_empty() && !idle.has_more);
    assert_eq!(idle.cursor, 6);
    // ...and the next write lands beyond it.
    assert_eq!(store.apply(WS, task("f", 1)).await.unwrap(), 7);
    let page = store.changes_since(WS, 6, 10).await.unwrap();
    assert_eq!(page.changes.len(), 1);
    assert_eq!((page.changes[0].id.as_str(), page.cursor), ("f", 7));
}

#[tokio::test]
async fn the_newest_row_being_rewritten_or_deleted_does_not_lower_the_position() {
    // The high-water mark is a row of its own. Were it derived from the
    // records (`MAX(seq)`), it would be right here only by accident.
    let (_dir, path) = database();
    {
        let store = open(&path);
        store.apply("one", task("a", 1)).await.unwrap();
        store.apply("one", task("a", 2)).await.unwrap();
        store.apply("two", task("a", 1)).await.unwrap();
        store.replace_all("two", vec![]).await.unwrap();
        store.replace_all("two", vec![]).await.unwrap();
    }
    let store = open(&path);
    assert_eq!(store.meta("one").await.unwrap(), meta(1, 2));
    assert_eq!(store.meta("two").await.unwrap(), meta(3, 1));
    assert_eq!(store.apply("two", task("b", 1)).await.unwrap(), 2);
}

#[tokio::test]
async fn a_write_is_in_the_file_when_the_call_returns() {
    let (_dir, path) = database();
    let store = open(&path);
    let other = raw(&path);
    let rows = |sql: &str| -> i64 { other.query_row(sql, [], |row| row.get(0)).unwrap() };

    store
        .apply_with_receipt(WS, task("a", 1), "op-1")
        .await
        .unwrap();
    // No transaction is left open and nothing is buffered in the process:
    // an unrelated connection finds all three parts of the write.
    assert_eq!(rows("SELECT COUNT(*) FROM records"), 1);
    assert_eq!(rows("SELECT COUNT(*) FROM receipts"), 1);
    assert_eq!(
        rows("SELECT cursor FROM workspaces WHERE workspace = 'ws'"),
        1
    );
}

#[tokio::test]
async fn a_server_that_is_killed_loses_nothing_it_acknowledged() {
    // The nearest a test can come to `kill -9`: take the files as they are
    // on disk while the store is still open (nothing closed, no
    // checkpoint), and start a new store on the copy.
    let (dir, path) = database();
    let store = open(&path);
    populate(&store).await;
    let acknowledged = (
        contents(&store, "a", &OPS).await,
        contents(&store, "b", &OPS).await,
    );

    let after_the_kill = dir.path().join("after-the-kill");
    std::fs::create_dir(&after_the_kill).unwrap();
    let mut copied = Vec::new();
    for file in ["server.db", "server.db-wal"] {
        let from = dir.path().join(file);
        if from.exists() {
            std::fs::copy(&from, after_the_kill.join(file)).unwrap();
            copied.push(file);
        }
    }
    // The writes are still in the write-ahead log, which is the case
    // worth testing: nothing has been folded into the main file yet.
    assert_eq!(copied, ["server.db", "server.db-wal"]);

    let recovered = open(&after_the_kill.join("server.db"));
    assert_eq!(contents(&recovered, "a", &OPS).await, acknowledged.0);
    assert_eq!(contents(&recovered, "b", &OPS).await, acknowledged.1);
    assert_eq!(recovered.apply("a", task("next", 1)).await.unwrap(), 5);
    drop(store);
}

#[tokio::test]
async fn each_database_is_its_own_server() {
    let dir = tempfile::tempdir().unwrap();
    let a = open(&dir.path().join("a.db"));
    let b = open(&dir.path().join("b.db"));
    let in_memory = SqliteServerStore::open_in_memory().unwrap();

    a.apply(WS, task("t1", 1)).await.unwrap();
    assert_eq!(b.get(WS, "tasks", "t1").await.unwrap(), None);
    assert_eq!(in_memory.get(WS, "tasks", "t1").await.unwrap(), None);
    assert_eq!(b.meta(WS).await.unwrap(), meta(1, 0));
}

#[tokio::test]
async fn clones_are_handles_to_one_database() {
    let store = SqliteServerStore::open_in_memory().unwrap();
    let handle = store.clone();
    handle.apply(WS, task("t1", 1)).await.unwrap();
    assert!(store.get(WS, "tasks", "t1").await.unwrap().is_some());
    // An in-memory database lives as long as any handle does.
    drop(store);
    assert!(handle.get(WS, "tasks", "t1").await.unwrap().is_some());
    assert_eq!(handle.apply(WS, task("t2", 1)).await.unwrap(), 2);
}

#[tokio::test]
async fn a_workspace_is_taken_back_to_a_backup_through_a_restore() {
    // The procedure the crate docs give: never swap the file; read the
    // workspace out of the backup and restore it into the live database.
    let (dir, path) = database();
    let core = SyncCore::new(open(&path));
    let live = core.store();
    live.apply(WS, task("a", 1)).await.unwrap();
    live.apply(WS, task("b", 1)).await.unwrap();

    let backup_path = dir.path().join("backup.db");
    raw(&path)
        .execute("VACUUM INTO ?1", [backup_path.to_str().unwrap()])
        .unwrap();

    // Life goes on after the backup was taken.
    live.apply(WS, task("a", 2)).await.unwrap();
    live.apply(WS, Record::tombstone("tasks", "b", 2))
        .await
        .unwrap();
    live.apply(WS, task("c", 1)).await.unwrap();
    assert_eq!(live.meta(WS).await.unwrap(), meta(1, 5));

    // The backup is opened for reading only, and may well be read-only
    // itself, as an archived file or a mounted snapshot is.
    let taken = std::fs::read(&backup_path).unwrap();
    let _read_only = ReadOnly::make(&[&backup_path]);
    let backup = SqliteServerStore::open_read_only(&backup_path).unwrap();
    let (records, taken_at) = backup.snapshot(WS).await.unwrap();
    assert_eq!(taken_at, meta(1, 2));
    assert_eq!(core.restore(WS, records).await.unwrap(), 2);

    // The rows are the backup's; the counters carried on from the live
    // database, so every replica's cursor is behind the restored rows.
    let (mut restored, at) = live.snapshot(WS).await.unwrap();
    restored.sort_by(|x, y| x.id.cmp(&y.id));
    let seen: Vec<(&str, u64, u64)> = restored
        .iter()
        .map(|r| (r.id.as_str(), r.updated_at, r.seq))
        .collect();
    assert_eq!(seen, [("a", 1, 6), ("b", 1, 7)]);
    assert_eq!(at, meta(2, 7));
    // The backup itself was only read: it holds what it held, and the file
    // is the one that was taken, byte for byte.
    assert_eq!(backup.meta(WS).await.unwrap(), meta(1, 2));
    drop(backup);
    assert_eq!(std::fs::read(&backup_path).unwrap(), taken);
}

/// Files made read-only for a test, and writable again when it ends, so
/// that the temporary directory can be removed.
struct ReadOnly(Vec<PathBuf>);

impl ReadOnly {
    fn make(paths: &[&Path]) -> Self {
        for path in paths {
            let mut permissions = std::fs::metadata(path).unwrap().permissions();
            permissions.set_readonly(true);
            std::fs::set_permissions(path, permissions).unwrap();
        }
        Self(paths.iter().map(|path| path.to_path_buf()).collect())
    }
}

impl Drop for ReadOnly {
    fn drop(&mut self) {
        for path in &self.0 {
            if let Ok(metadata) = std::fs::metadata(path) {
                let mut permissions = metadata.permissions();
                #[allow(clippy::permissions_set_readonly_false)]
                permissions.set_readonly(false);
                let _ = std::fs::set_permissions(path, permissions);
            }
        }
    }
}

#[tokio::test]
async fn a_database_opened_read_only_can_be_read_in_full_and_not_written() {
    let (dir, path) = database();
    {
        let store = open(&path);
        populate(&store).await;
    }
    let backup_path = dir.path().join("backup.db");
    raw(&path)
        .execute("VACUUM INTO ?1", [backup_path.to_str().unwrap()])
        .unwrap();
    let live = open(&path);
    let expected = (
        contents(&live, "a", &OPS).await,
        contents(&live, "b", &OPS).await,
    );
    let taken = std::fs::read(&backup_path).unwrap();

    let backup = SqliteServerStore::open_read_only(&backup_path).unwrap();
    let held = |backup: SqliteServerStore| async move {
        (
            contents(&backup, "a", &OPS).await,
            contents(&backup, "b", &OPS).await,
        )
    };
    assert_eq!(held(backup.clone()).await, expected);
    assert!(backup.get("a", "tasks", "kept").await.unwrap().is_some());

    // Every kind of write is turned away, and none leaves a mark.
    let refused = |result: Result<(), ServerStoreError>| {
        assert!(
            matches!(&result, Err(ServerStoreError::Backend(_))),
            "{result:?}"
        );
    };
    refused(backup.apply(WS, task("z", 1)).await.map(drop));
    refused(
        backup
            .apply_with_receipt(WS, task("z", 1), "op-z")
            .await
            .map(drop),
    );
    refused(
        backup
            .apply_batch(WS, vec![(task("z", 1), "op-z".into())])
            .await
            .map(drop),
    );
    refused(backup.record_receipt(WS, "op-z", 1).await);
    refused(backup.replace_all(WS, vec![]).await.map(drop));
    assert_eq!(held(backup.clone()).await, expected);
    drop(backup);
    assert_eq!(std::fs::read(&backup_path).unwrap(), taken);
    // No journal or log was left beside it either.
    let beside: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|name| name.starts_with("backup.db") && name != "backup.db")
        .collect();
    assert!(beside.is_empty(), "{beside:?}");
}

#[tokio::test]
async fn opening_read_only_never_creates_or_lays_out_a_file() {
    let dir = tempfile::tempdir().unwrap();

    let missing = dir.path().join("no-such.db");
    assert!(matches!(
        SqliteServerStore::open_read_only(&missing),
        Err(ServerStoreError::Backend(_))
    ));
    assert!(!missing.exists());

    // An empty database is not a server database, and stays empty.
    let empty = dir.path().join("empty.db");
    drop(raw(&empty));
    std::fs::write(&empty, b"").unwrap();
    let refused = SqliteServerStore::open_read_only(&empty);
    assert!(
        matches!(&refused, Err(ServerStoreError::Backend(why)) if why.contains("no server database")),
        "{:?}",
        refused.err()
    );
    assert_eq!(std::fs::metadata(&empty).unwrap().len(), 0);
}

// ----- failure -----

#[tokio::test]
async fn a_write_whose_receipt_cannot_be_stored_does_not_store_the_row() {
    // Row and receipt are one step, observed from the failing side: the
    // receipt is written second, and when that fails the row written
    // first must go too.
    let (_dir, path) = database();
    let store = open(&path);
    store
        .apply_with_receipt(WS, task("a", 1), "op-1")
        .await
        .unwrap();
    let before = contents(&store, WS, &["op-1", "op-2"]).await;

    let other = raw(&path);
    other
        .execute_batch(
            "CREATE TRIGGER receipts_fail BEFORE INSERT ON receipts
             BEGIN SELECT RAISE(ABORT, 'injected receipt failure'); END;",
        )
        .unwrap();
    let failed = store.apply_with_receipt(WS, task("a", 2), "op-2").await;
    assert!(
        matches!(&failed, Err(ServerStoreError::Backend(reason)) if reason.contains("injected")),
        "{failed:?}"
    );
    let failed = store.apply_with_receipt(WS, task("b", 1), "op-2").await;
    assert!(failed.is_err());
    assert!(store.record_receipt(WS, "op-2", 9).await.is_err());

    // Not the new version, not the new row, not a seq, not a receipt.
    assert_eq!(contents(&store, WS, &["op-1", "op-2"]).await, before);

    // The store is perfectly usable afterwards, and the seq the failed
    // write would have taken is not skipped.
    other.execute_batch("DROP TRIGGER receipts_fail").unwrap();
    let seq = store
        .apply_with_receipt(WS, task("a", 2), "op-2")
        .await
        .unwrap();
    assert_eq!(seq, 2);
    assert_eq!(store.op_receipt(WS, "op-2").await.unwrap(), Some(2));
}

#[tokio::test]
async fn a_restore_that_fails_part_way_leaves_the_workspace_as_it_was() {
    let (_dir, path) = database();
    let store = open(&path);
    for (id, op) in [("a", "op-1"), ("b", "op-2"), ("c", "op-3")] {
        store.apply_with_receipt(WS, task(id, 1), op).await.unwrap();
    }
    let ops = ["op-1", "op-2", "op-3"];
    let before = contents(&store, WS, &ops).await;

    // The third of four restored rows cannot be written. By then the old
    // rows and receipts have been deleted and two new rows stored.
    let other = raw(&path);
    other
        .execute_batch(
            "CREATE TRIGGER records_fail BEFORE INSERT ON records WHEN NEW.id = 'poison'
             BEGIN SELECT RAISE(ABORT, 'injected record failure'); END;",
        )
        .unwrap();
    let backup = vec![task("x", 1), task("y", 1), task("poison", 1), task("z", 1)];
    let failed = store.replace_all(WS, backup.clone()).await;
    assert!(
        matches!(&failed, Err(ServerStoreError::Backend(reason)) if reason.contains("injected")),
        "{failed:?}"
    );

    // Same generation, same rows at the same seqs, same receipts: no
    // replica could tell that a restore was attempted.
    assert_eq!(contents(&store, WS, &ops).await, before);
    assert_eq!(before.meta, meta(1, 3));

    other.execute_batch("DROP TRIGGER records_fail").unwrap();
    assert_eq!(store.replace_all(WS, backup).await.unwrap(), meta(2, 7));
}

#[tokio::test]
async fn opening_fails_cleanly_when_the_path_is_unusable() {
    let dir = tempfile::tempdir().unwrap();

    // A directory that does not exist is not created for you.
    let missing_parent = dir.path().join("no-such-dir").join("server.db");
    assert!(matches!(
        SqliteServerStore::open(&missing_parent),
        Err(ServerStoreError::Backend(_))
    ));

    // A file that is not a database is rejected, and left untouched.
    let not_a_database = dir.path().join("notes.txt");
    let contents = "this is not a SQLite database, just some text\n".repeat(64);
    std::fs::write(&not_a_database, &contents).unwrap();
    assert!(matches!(
        SqliteServerStore::open(&not_a_database),
        Err(ServerStoreError::Backend(_))
    ));
    assert_eq!(std::fs::read_to_string(&not_a_database).unwrap(), contents);
}

#[tokio::test]
async fn a_database_that_is_someone_elses_is_refused_and_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let refusal = |path: &Path| match SqliteServerStore::open(path) {
        Err(ServerStoreError::Backend(why)) => why,
        Ok(_) => panic!("{} was opened as a server database", path.display()),
    };

    // Some other application's database. Like most SQLite files it has
    // never set a schema version, which is also what a new file looks like.
    let theirs = dir.path().join("their-app.db");
    {
        let conn = raw(&theirs);
        conn.execute_batch(
            "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT);
             INSERT INTO notes (body) VALUES ('do not touch');",
        )
        .unwrap();
    }
    let before = std::fs::read(&theirs).unwrap();
    assert!(refusal(&theirs).contains("did not create"));
    // Not a table added, not a version stamped, not even the journal mode
    // changed: the file is the one that was found.
    assert_eq!(std::fs::read(&theirs).unwrap(), before);
    assert!(!dir.path().join("their-app.db-wal").exists());

    // A database that happens to carry this layout's version number, with
    // tables of another shape: a replica's local store, say.
    let replica = dir.path().join("replica.db");
    {
        let conn = raw(&replica);
        conn.execute_batch(
            "CREATE TABLE records (collection TEXT, id TEXT, data TEXT);
             CREATE TABLE outbox (op_id TEXT PRIMARY KEY, op TEXT);
             PRAGMA user_version = 1;",
        )
        .unwrap();
    }
    let before = std::fs::read(&replica).unwrap();
    assert!(refusal(&replica).contains("not a Conflux server database"));
    assert_eq!(std::fs::read(&replica).unwrap(), before);
    // The same goes for opening it to read.
    assert!(matches!(
        SqliteServerStore::open_read_only(&replica),
        Err(ServerStoreError::Backend(_))
    ));

    // An empty file is nobody's yet, and is laid out as a new database.
    let blank = dir.path().join("blank.db");
    std::fs::write(&blank, b"").unwrap();
    let store = SqliteServerStore::open(&blank).unwrap();
    assert_eq!(store.apply(WS, task("a", 1)).await.unwrap(), 1);
}

#[tokio::test]
async fn a_database_from_a_later_layout_is_refused_and_left_alone() {
    let (_dir, path) = database();
    {
        let store = open(&path);
        store.apply(WS, task("a", 1)).await.unwrap();
    }
    let other = raw(&path);
    let version: i64 = other
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 1, "the layout version is kept in user_version");

    // What a newer Conflux would have left behind.
    other.pragma_update(None, "user_version", 2).unwrap();
    let refused = SqliteServerStore::open(&path);
    assert!(
        matches!(&refused, Err(ServerStoreError::Backend(reason)) if reason.contains("version 2")),
        "{:?}",
        refused.err()
    );
    let version: i64 = other
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 2);

    // Nothing was touched: with the version put back, it is all there.
    other.pragma_update(None, "user_version", 1).unwrap();
    let store = open(&path);
    assert_eq!(store.meta(WS).await.unwrap(), meta(1, 1));
}

#[tokio::test]
async fn a_damaged_row_is_an_error_not_a_panic_or_a_silent_default() {
    let (_dir, path) = database();
    let store = open(&path);
    for workspace in ["bad-json", "bad-type", "bad-seq", "bad-cursor", "intact"] {
        store.apply(workspace, task("a", 1)).await.unwrap();
        store.apply(workspace, task("b", 1)).await.unwrap();
    }

    // Something other than Conflux scribbles on the file.
    let other = raw(&path);
    other
        .execute_batch(
            "UPDATE records SET data = '{ truncated' WHERE workspace = 'bad-json' AND id = 'b';
             UPDATE records SET updated_at = 'yesterday' WHERE workspace = 'bad-type' AND id = 'b';
             UPDATE records SET seq = -7 WHERE workspace = 'bad-seq' AND id = 'b';
             UPDATE workspaces SET cursor = -5 WHERE workspace = 'bad-cursor';",
        )
        .unwrap();
    drop(other);

    for workspace in ["bad-json", "bad-type", "bad-seq"] {
        assert!(store.get(workspace, "tasks", "b").await.is_err());
        assert!(store.snapshot(workspace).await.is_err(), "{workspace}");
        // The row next to it is still served.
        assert!(store.get(workspace, "tasks", "a").await.unwrap().is_some());
    }
    for workspace in ["bad-json", "bad-type"] {
        assert!(
            store.changes_since(workspace, 0, 10).await.is_err(),
            "{workspace}"
        );
        // A page that ends before the damage is still served.
        let page = store.changes_since(workspace, 0, 1).await.unwrap();
        assert_eq!(page.changes.len(), 1);
    }

    // A position that cannot be one is not issued from: no negative seq
    // ever reaches a client.
    assert!(store.meta("bad-cursor").await.is_err());
    assert!(store.changes_since("bad-cursor", 0, 10).await.is_err());
    assert!(store.snapshot("bad-cursor").await.is_err());
    assert!(store.apply("bad-cursor", task("c", 1)).await.is_err());
    assert!(store
        .apply_with_receipt("bad-cursor", task("c", 1), "op-1")
        .await
        .is_err());
    assert!(store.replace_all("bad-cursor", vec![]).await.is_err());
    assert_eq!(store.get("bad-cursor", "tasks", "c").await.unwrap(), None);

    // Damage in one workspace is not an outage for the others.
    assert_eq!(store.meta("intact").await.unwrap(), meta(1, 2));
    assert_eq!(store.snapshot("intact").await.unwrap().0.len(), 2);
    assert_eq!(store.apply("intact", task("c", 1)).await.unwrap(), 3);
}

// ----- concurrency -----

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_and_readers_in_many_workspaces_keep_every_feed_consistent() {
    const WORKSPACES: usize = 4;
    const WRITERS: usize = 3;
    const EACH: u64 = 50;
    let (_dir, path) = database();
    let store = open(&path);

    let mut tasks = Vec::new();
    for w in 0..WORKSPACES {
        for writer in 0..WRITERS {
            let store = store.clone();
            tasks.push(tokio::spawn(async move {
                let workspace = format!("w{w}");
                for n in 0..EACH {
                    let id = format!("r{}", n % 10);
                    let op = format!("{writer}-{n}");
                    let seq = store
                        .apply_with_receipt(&workspace, task(&id, n), &op)
                        .await
                        .unwrap();
                    // Interleave every kind of read with the writes.
                    assert_eq!(store.op_receipt(&workspace, &op).await.unwrap(), Some(seq));
                    let page = store.changes_since(&workspace, 0, 5).await.unwrap();
                    assert!(page
                        .changes
                        .windows(2)
                        .all(|pair| pair[0].seq < pair[1].seq));
                    if n % 10 == 0 {
                        let (records, at) = store.snapshot(&workspace).await.unwrap();
                        assert!(records.iter().all(|r| r.seq <= at.cursor));
                    }
                }
            }));
        }
    }
    for task in tasks {
        task.await.unwrap();
    }

    let per_workspace = WRITERS as u64 * EACH;
    for w in 0..WORKSPACES {
        let workspace = format!("w{w}");
        // One seq per write, none lost or reused.
        assert_eq!(
            store.meta(&workspace).await.unwrap(),
            meta(1, per_workspace)
        );
        let page = store.changes_since(&workspace, 0, 100).await.unwrap();
        let seqs: Vec<u64> = page.changes.iter().map(|r| r.seq).collect();
        assert_eq!(seqs.len(), 10, "one row per record");
        assert!(seqs.windows(2).all(|pair| pair[0] < pair[1]));
        for writer in 0..WRITERS {
            for n in [0, EACH - 1] {
                let op = format!("{writer}-{n}");
                assert!(store.op_receipt(&workspace, &op).await.unwrap().is_some());
            }
        }
    }
    // And the file holds what the handles say, for the next start.
    drop(store);
    let reopened = open(&path);
    assert_eq!(reopened.meta("w0").await.unwrap(), meta(1, per_workspace));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_racing_writes_never_mixes_the_two_timelines() {
    // `SyncCore` keeps a restore and the pushes of its workspace apart.
    // The store is also reached without the core (admin tooling), and
    // must then still do each call as a whole.
    let (_dir, path) = database();
    let store = open(&path);
    let writer = {
        let store = store.clone();
        tokio::spawn(async move {
            for n in 0..200u64 {
                store
                    .apply_with_receipt(WS, task(&format!("t{n}"), 1), &format!("op-{n}"))
                    .await
                    .unwrap();
            }
        })
    };
    let restorer = {
        let store = store.clone();
        tokio::spawn(async move {
            let mut generations = Vec::new();
            for _ in 0..20 {
                let kept = vec![task("restored-a", 1), task("restored-b", 1)];
                generations.push(store.replace_all(WS, kept).await.unwrap().generation);
            }
            generations
        })
    };
    writer.await.unwrap();
    let generations = restorer.await.unwrap();
    assert_eq!(generations, (2..=21).collect::<Vec<u64>>());

    // 200 writes and 20 restores of two rows: every one took its seqs.
    let at = store.meta(WS).await.unwrap();
    assert_eq!(at, meta(21, 240));
    let page = store.changes_since(WS, 0, usize::MAX).await.unwrap();
    let seqs: Vec<u64> = page.changes.iter().map(|r| r.seq).collect();
    assert!(seqs.windows(2).all(|pair| pair[0] < pair[1]));
    // Whatever survived the last restore is whole: a row written after it
    // has its receipt, and no receipt is left for a row it removed.
    for n in 0..200u64 {
        let row = store.get(WS, "tasks", &format!("t{n}")).await.unwrap();
        let receipt = store.op_receipt(WS, &format!("op-{n}")).await.unwrap();
        assert_eq!(row.map(|r| r.seq), receipt, "write {n}");
    }
}

/// A validator that lets everything through and says which op it was
/// shown. An op is validated inside the workspace's write lock, so hearing
/// of one means its push holds that lock and is on its way to the store.
struct Announce(tokio::sync::mpsc::UnboundedSender<String>);

impl conflux_server::Validator for Announce {
    fn validate(&self, op: &conflux_core::types::Operation) -> Result<(), String> {
        let _ = self.0.send(op.op_id.clone());
        Ok(())
    }
}

/// The store commits on a thread of its own, so a write that has been
/// handed over goes on after its caller has gone. `SyncCore` must therefore
/// keep the workspace locked until the write is done, caller or no caller:
/// otherwise the next push reads the record as it was before, decides
/// against that, and is stored after the write it never saw.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_push_dropped_while_it_commits_is_not_overtaken_by_an_older_one() {
    use conflux_core::types::{OpKind, OpResult, Operation, PushRequest};
    let put = |op_id: &str, value: &str, updated_at: u64| PushRequest {
        client_id: "c".into(),
        generation: 1,
        ops: vec![Operation {
            op_id: op_id.into(),
            collection: "tasks".into(),
            id: "t1".into(),
            kind: OpKind::Put,
            data: Some(json!({ "v": value })),
            updated_at,
            generation: 1,
        }],
    };
    let (_dir, path) = database();
    let (shown, mut seen) = tokio::sync::mpsc::unbounded_channel();
    let core = Arc::new(SyncCore::with(
        open(&path),
        Announce(shown),
        conflux_server::Lww::default(),
    ));
    core.push(WS, put("seed", "seed", 10)).await.unwrap();
    assert_eq!(seen.recv().await.as_deref(), Some("seed"));

    // Something slow holds the database's write lock (a backup, another
    // workspace's commit on a busy disk): the store's next write waits.
    let outside = raw(&path);
    outside.execute_batch("BEGIN IMMEDIATE").unwrap();

    // The newer write. Its request is dropped once the push is under way,
    // with its write still waiting for the database.
    let newer = {
        let core = core.clone();
        tokio::spawn(async move { core.push(WS, put("newer", "newer", 200)).await })
    };
    assert_eq!(seen.recv().await.as_deref(), Some("newer"));
    tokio::time::sleep(Duration::from_millis(50)).await;
    newer.abort();
    assert!(newer.await.unwrap_err().is_cancelled());

    // The older write to the same record arrives meanwhile. It is not so
    // much as looked at while the newer one is being stored.
    let older = {
        let core = core.clone();
        tokio::spawn(async move { core.push(WS, put("older", "older", 100)).await })
    };
    let looked_at = tokio::time::timeout(Duration::from_millis(200), seen.recv()).await;
    assert!(
        looked_at.is_err(),
        "the older push was decided while the newer one was still being stored"
    );
    outside.execute_batch("COMMIT").unwrap();

    let older = older.await.unwrap().unwrap();
    assert_eq!(seen.recv().await.as_deref(), Some("older"));
    assert!(
        matches!(&older.outcomes[0].result, OpResult::Skipped { .. }),
        "the older write was decided without seeing the newer one: {:?}",
        older.outcomes[0].result
    );
    let row = core.store().get(WS, "tasks", "t1").await.unwrap().unwrap();
    assert_eq!((row.data, row.updated_at), (json!({ "v": "newer" }), 200));
    assert_eq!(
        core.store().op_receipt(WS, "newer").await.unwrap(),
        Some(row.seq)
    );
}

#[tokio::test]
async fn a_large_workspace_pages_out_in_order() {
    // A replica bootstrapping from the feed: a few thousand rows, read a
    // page at a time, each row once and in seq order.
    let store = SqliteServerStore::open_in_memory().unwrap();
    for n in 0..3_000u64 {
        store
            .apply(WS, task(&format!("t{}", n % 2_000), n))
            .await
            .unwrap();
    }
    let mut since = 0;
    let mut seen = Vec::new();
    loop {
        let page = store.changes_since(WS, since, 500).await.unwrap();
        seen.extend(page.changes.iter().map(|r| r.seq));
        since = page.cursor;
        if !page.has_more {
            break;
        }
    }
    assert_eq!(seen.len(), 2_000);
    assert!(seen.windows(2).all(|pair| pair[0] < pair[1]));
    assert_eq!(since, 3_000);
    assert_eq!(store.snapshot(WS).await.unwrap().0.len(), 2_000);
}

// ----- receipt retention -----

const HOUR: u64 = 3_600_000;

/// A wall clock the test moves by hand, in milliseconds.
#[derive(Clone)]
struct Clock(Arc<AtomicU64>);

impl Clock {
    /// Some afternoon in 2026.
    const START: u64 = 1_790_000_000_000;

    fn new() -> Self {
        Self(Arc::new(AtomicU64::new(Self::START)))
    }

    /// Move to `minutes` after the start (backwards too).
    fn at(&self, minutes: u64) {
        self.0
            .store(Self::START + minutes * 60_000, Ordering::SeqCst);
    }

    /// The store's view of the clock.
    fn reader(&self) -> impl Fn() -> u64 + Send + Sync + 'static {
        let now = self.0.clone();
        move || now.load(Ordering::SeqCst)
    }
}

/// A store that keeps receipts for an hour by `clock`.
fn with_retention(store: SqliteServerStore, clock: &Clock) -> SqliteServerStore {
    store
        .with_receipt_retention(Duration::from_millis(HOUR))
        .with_clock(clock.reader())
}

/// Write one more version of a record, under a receipt.
async fn write(store: &SqliteServerStore, op: &str) -> u64 {
    store
        .apply_with_receipt(WS, task("a", 1), op)
        .await
        .unwrap()
}

async fn receipt(store: &SqliteServerStore, op: &str) -> Option<u64> {
    store.op_receipt(WS, op).await.unwrap()
}

const DAY: u64 = 24 * 60;

#[tokio::test]
async fn receipts_are_kept_for_a_month_by_default() {
    let (_dir, path) = database();
    let clock = Clock::new();
    let store = open(&path).with_clock(clock.reader());
    write(&store, "first").await;
    clock.at(28 * DAY);
    write(&store, "second").await;
    // A month in, the generations turn over for the first time.
    clock.at(30 * DAY);
    write(&store, "third").await;
    // A device that was switched off for a month, with a push it never
    // heard back about, is still answered from the receipt...
    clock.at(60 * DAY - 1);
    write(&store, "fourth").await;
    assert_eq!(receipt(&store, "first").await, Some(1));
    assert_eq!(receipt(&store, "second").await, Some(2));

    // ...and receipts do not pile up with the age of the server: at the
    // second turnover the first generation goes, from the file as well.
    clock.at(60 * DAY);
    write(&store, "fifth").await;
    assert_eq!(receipt(&store, "first").await, None);
    assert_eq!(receipt(&store, "second").await, None);
    assert_eq!(receipt(&store, "third").await, Some(3));
    let stored: i64 = raw(&path)
        .query_row("SELECT COUNT(*) FROM receipts", [], |row| row.get(0))
        .unwrap();
    assert_eq!(stored, 3);
}

#[tokio::test]
async fn receipts_are_kept_for_ever_when_asked() {
    let (_dir, path) = database();
    let clock = Clock::new();
    let store = open(&path)
        .with_receipt_retention(Duration::MAX)
        .with_clock(clock.reader());
    for n in 0..300u64 {
        write(&store, &format!("op-{n}")).await;
    }
    // Years pass; writes go on.
    clock.at(60 * 24 * 365 * 5);
    write(&store, "later").await;
    clock.at(60 * 24 * 365 * 10);
    write(&store, "much-later").await;

    assert_eq!(receipt(&store, "op-0").await, Some(1));
    assert_eq!(receipt(&store, "op-299").await, Some(300));
    assert_eq!(receipt(&store, "later").await, Some(301));
    let stored: i64 = raw(&path)
        .query_row("SELECT COUNT(*) FROM receipts", [], |row| row.get(0))
        .unwrap();
    assert_eq!(stored, 302);
}

#[tokio::test]
async fn a_receipt_outlives_its_retention_and_is_gone_within_two() {
    let clock = Clock::new();
    let store = with_retention(SqliteServerStore::open_in_memory().unwrap(), &clock);

    clock.at(0);
    write(&store, "early").await;
    clock.at(59);
    write(&store, "late").await;

    // One retention after the first receipt the generations turn over.
    // Nothing has aged out yet: "late" is a minute old.
    clock.at(60);
    write(&store, "next").await;
    assert_eq!(receipt(&store, "early").await, Some(1));
    assert_eq!(receipt(&store, "late").await, Some(2));

    // Just short of the second turnover both are still recognised,
    // "late" exactly one retention after it was stored.
    clock.at(119);
    write(&store, "more").await;
    assert_eq!(receipt(&store, "early").await, Some(1));
    assert_eq!(receipt(&store, "late").await, Some(2));

    // The second turnover drops the first generation, and only that.
    clock.at(120);
    write(&store, "last").await;
    assert_eq!(receipt(&store, "early").await, None);
    assert_eq!(receipt(&store, "late").await, None);
    assert_eq!(receipt(&store, "next").await, Some(3));
    assert_eq!(receipt(&store, "more").await, Some(4));
    assert_eq!(receipt(&store, "last").await, Some(5));
    // Only receipts expired: the row and the feed are untouched.
    assert_eq!(store.meta(WS).await.unwrap(), meta(1, 5));
    assert_eq!(store.get(WS, "tasks", "a").await.unwrap().unwrap().seq, 5);
}

#[tokio::test]
async fn after_a_long_quiet_spell_every_old_receipt_goes_at_once() {
    let clock = Clock::new();
    let store = with_retention(SqliteServerStore::open_in_memory().unwrap(), &clock);
    clock.at(0);
    write(&store, "a").await;
    clock.at(60);
    write(&store, "b").await;
    // Nothing is written for five retentions: nothing turns over, and a
    // retry that arrives in that time is still recognised.
    clock.at(6 * 60 - 1);
    assert_eq!(receipt(&store, "a").await, Some(1));
    assert_eq!(receipt(&store, "b").await, Some(2));

    // The next write finds both generations older than one retention.
    clock.at(6 * 60);
    write(&store, "c").await;
    assert_eq!(receipt(&store, "a").await, None);
    assert_eq!(receipt(&store, "b").await, None);
    assert_eq!(receipt(&store, "c").await, Some(3));
}

#[tokio::test]
async fn aged_out_receipts_leave_the_file_a_bounded_number_per_write() {
    const OLD: i64 = 600;
    let (_dir, path) = database();
    let clock = Clock::new();
    let store = with_retention(open(&path), &clock);
    let other = raw(&path);
    let stored = || -> i64 {
        other
            .query_row("SELECT COUNT(*) FROM receipts", [], |row| row.get(0))
            .unwrap()
    };

    clock.at(0);
    for n in 0..OLD {
        write(&store, &format!("old-{n}")).await;
    }
    assert_eq!(stored(), OLD);

    // Two retentions on, the write that turns the generations over stops
    // every old receipt from being recognised...
    clock.at(120);
    write(&store, "new-0").await;
    assert_eq!(receipt(&store, "old-0").await, None);
    assert_eq!(receipt(&store, &format!("old-{}", OLD - 1)).await, None);
    // ...but deletes only some of them: it holds the write lock, and a
    // workspace's whole backlog is not one write's to pay for.
    let left = stored() - 1;
    assert!(left > 0 && left < OLD, "{left} old receipts left");

    // The writes that follow finish the job between them.
    let mut writes = 1;
    while stored() > writes {
        assert!(writes < 20, "old receipts are not going away");
        write(&store, &format!("new-{writes}")).await;
        writes += 1;
    }
    assert!(writes > 2, "the backlog went in a single write after all");
    // What is left is exactly the receipts still in force.
    assert_eq!(stored(), writes);
    for n in 0..writes {
        assert!(receipt(&store, &format!("new-{n}")).await.is_some());
    }

    // A turnover that finds an earlier sweep unfinished loses track of
    // nothing. Build a second backlog, then turn over twice in two writes.
    clock.at(240);
    for n in 0..OLD {
        write(&store, &format!("mid-{n}")).await;
    }
    assert_eq!(stored(), OLD);
    clock.at(360);
    write(&store, "late-0").await;
    clock.at(480);
    write(&store, "late-1").await;
    assert!(stored() > 2, "the second backlog went in two writes");
    for n in 2..12 {
        write(&store, &format!("late-{n}")).await;
    }
    // `late-0` aged out with the backlog at the second turnover; the
    // eleven receipts after it are the ones in force, and all that is left.
    assert_eq!(receipt(&store, "late-0").await, None);
    assert_eq!(
        receipt(&store, "late-1").await,
        Some(OLD as u64 * 2 + writes as u64 + 2)
    );
    assert_eq!(stored(), 11);
}

#[tokio::test]
async fn a_push_of_many_ops_sweeps_no_more_than_a_single_write() {
    const OLD: i64 = 2_000;
    const BATCH: usize = 50;
    let (_dir, path) = database();
    let clock = Clock::new();
    let store = with_retention(open(&path), &clock);
    let other = raw(&path);
    let old_left = || -> i64 {
        other
            .query_row(
                "SELECT COUNT(*) FROM receipts WHERE op_id LIKE 'old-%'",
                [],
                |row| row.get(0),
            )
            .unwrap()
    };
    let batch = |name: &str| -> Vec<(Record, String)> {
        (0..BATCH)
            .map(|n| (task(&format!("{name}-{n}"), 1), format!("{name}-{n}")))
            .collect()
    };

    clock.at(0);
    for chunk in 0..OLD / 100 {
        let writes = (0..100)
            .map(|n| {
                let n = chunk * 100 + n;
                (task(&format!("t{n}"), 1), format!("old-{n}"))
            })
            .collect();
        store.apply_batch(WS, writes).await.unwrap();
    }
    assert_eq!(old_left(), OLD);

    // Two retentions on, every old receipt has aged out. One write of one
    // op removes some of them...
    clock.at(120);
    write(&store, "turnover").await;
    let after_one_op = OLD - old_left();
    assert!(after_one_op > 0 && after_one_op < OLD);
    // ...and one write of fifty ops removes no more than that. Sweeping
    // once per op would have cleared the whole backlog here, in a single
    // transaction, with every other workspace's writes waiting behind it.
    store.apply_batch(WS, batch("first")).await.unwrap();
    assert_eq!(OLD - old_left(), 2 * after_one_op);
    store.apply_batch(WS, batch("second")).await.unwrap();
    assert_eq!(OLD - old_left(), 3 * after_one_op);

    // The receipts of the batches themselves are all in force.
    for n in [0, BATCH - 1] {
        assert!(receipt(&store, &format!("first-{n}")).await.is_some());
        assert!(receipt(&store, &format!("second-{n}")).await.is_some());
    }
}

#[tokio::test]
async fn the_age_of_receipts_is_kept_in_the_file() {
    let (_dir, path) = database();
    let clock = Clock::new();
    {
        let store = with_retention(open(&path), &clock);
        clock.at(0);
        write(&store, "before-the-restart").await;
    }

    // Back within the retention: a retry of that push is still answered
    // from its receipt, however many writes the new process makes.
    clock.at(30);
    {
        let store = with_retention(open(&path), &clock);
        write(&store, "after-the-restart").await;
        assert_eq!(receipt(&store, "before-the-restart").await, Some(1));
    }

    // The process restarts again, long after. Had the age been counted
    // from when the process started, this receipt would never expire on a
    // server that restarts more often than its retention.
    clock.at(150);
    let store = with_retention(open(&path), &clock);
    assert_eq!(receipt(&store, "before-the-restart").await, Some(1));
    write(&store, "much-later").await;
    assert_eq!(receipt(&store, "before-the-restart").await, None);
    assert_eq!(receipt(&store, "after-the-restart").await, None);
    assert_eq!(receipt(&store, "much-later").await, Some(3));
}

#[tokio::test]
async fn a_clock_set_back_keeps_receipts_longer_never_shorter() {
    let clock = Clock::new();
    let store = with_retention(SqliteServerStore::open_in_memory().unwrap(), &clock);
    clock.at(600);
    write(&store, "first").await;
    // The system clock is corrected by ten hours, backwards.
    clock.at(0);
    write(&store, "second").await;
    clock.at(599);
    write(&store, "third").await;
    for op in ["first", "second", "third"] {
        assert!(receipt(&store, op).await.is_some(), "{op}");
    }
    // Time is counted again once the clock passes where it had been.
    clock.at(660);
    write(&store, "fourth").await;
    clock.at(720);
    write(&store, "fifth").await;
    assert_eq!(receipt(&store, "first").await, None);
    assert_eq!(receipt(&store, "third").await, None);
    assert_eq!(receipt(&store, "fourth").await, Some(4));
}

#[tokio::test]
async fn a_restore_clears_receipts_of_both_generations() {
    let (_dir, path) = database();
    let clock = Clock::new();
    let store = with_retention(open(&path), &clock);
    clock.at(0);
    write(&store, "first").await;
    clock.at(60);
    write(&store, "second").await;
    // One in each generation, both in force.
    assert_eq!(receipt(&store, "first").await, Some(1));
    assert_eq!(receipt(&store, "second").await, Some(2));

    store.replace_all(WS, vec![]).await.unwrap();
    assert_eq!(receipt(&store, "first").await, None);
    assert_eq!(receipt(&store, "second").await, None);
    let stored: i64 = raw(&path)
        .query_row("SELECT COUNT(*) FROM receipts", [], |row| row.get(0))
        .unwrap();
    assert_eq!(stored, 0);

    // The replayed work is receipted like any other.
    clock.at(61);
    write(&store, "replayed").await;
    assert_eq!(receipt(&store, "replayed").await, Some(3));
    assert_eq!(receipt(&store, "first").await, None);
}

#[tokio::test]
async fn each_workspace_keeps_its_own_receipt_generations() {
    let clock = Clock::new();
    let store = with_retention(SqliteServerStore::open_in_memory().unwrap(), &clock);
    clock.at(0);
    store
        .apply_with_receipt("quiet", task("a", 1), "op-1")
        .await
        .unwrap();
    store
        .apply_with_receipt("busy", task("a", 1), "op-1")
        .await
        .unwrap();
    // One workspace is written for hours; the other not at all.
    for hour in 1..=5 {
        clock.at(hour * 60);
        let op = format!("op-{}", hour + 1);
        store
            .apply_with_receipt("busy", task("a", 1), &op)
            .await
            .unwrap();
    }
    assert_eq!(store.op_receipt("busy", "op-1").await.unwrap(), None);
    assert_eq!(store.op_receipt("busy", "op-5").await.unwrap(), Some(5));
    // Only a write to its own workspace ages a receipt out.
    assert_eq!(store.op_receipt("quiet", "op-1").await.unwrap(), Some(1));
}

#[tokio::test]
async fn a_retention_set_on_an_existing_database_counts_from_then() {
    let (_dir, path) = database();
    let clock = Clock::new();
    {
        // Run without a retention at first: receipts are kept for ever.
        let store = open(&path)
            .with_receipt_retention(Duration::MAX)
            .with_clock(clock.reader());
        clock.at(0);
        write(&store, "unbounded").await;
    }
    // Ten hours later the server is started with a retention of one.
    clock.at(600);
    let store = with_retention(open(&path), &clock);
    write(&store, "bounded").await;
    // The old receipt gets a whole retention from now, not none at all.
    assert_eq!(receipt(&store, "unbounded").await, Some(1));
    clock.at(659);
    write(&store, "more").await;
    assert_eq!(receipt(&store, "unbounded").await, Some(1));
    clock.at(660);
    write(&store, "turnover").await;
    clock.at(720);
    write(&store, "second-turnover").await;
    assert_eq!(receipt(&store, "unbounded").await, None);
    assert_eq!(receipt(&store, "bounded").await, None);
    assert_eq!(receipt(&store, "turnover").await, Some(4));
}

// ----- payloads the store could not read back -----

/// A payload nested exactly `depth` levels.
fn nested(depth: usize) -> serde_json::Value {
    let mut value = json!("leaf");
    for _ in 0..depth {
        value = serde_json::Value::Array(vec![value]);
    }
    value
}

#[tokio::test]
async fn a_payload_nested_too_deep_to_read_back_is_never_committed() {
    let (_dir, path) = database();
    let store = open(&path);
    store
        .apply_with_receipt(WS, task("a", 1), "op-a")
        .await
        .unwrap();
    let before = contents(&store, WS, &["op-a", "op-deep"]).await;
    let deep = || Record {
        data: nested(MAX_PAYLOAD_DEPTH + 1),
        ..task("deep", 1)
    };
    let refused = |result: Result<(), ServerStoreError>| {
        assert!(
            matches!(&result, Err(ServerStoreError::Backend(why)) if why.contains("tasks/deep")),
            "{result:?}"
        );
    };

    // By every way in, alone or in company. Each is one transaction, so
    // what travelled with the deep record is not stored either.
    refused(store.apply(WS, deep()).await.map(drop));
    refused(
        store
            .apply_with_receipt(WS, deep(), "op-deep")
            .await
            .map(drop),
    );
    refused(
        store
            .apply_batch(
                WS,
                vec![
                    (task("b", 1), "op-b".into()),
                    (deep(), "op-deep".into()),
                    (task("c", 1), "op-c".into()),
                ],
            )
            .await
            .map(drop),
    );
    refused(
        store
            .replace_all(WS, vec![task("b", 1), deep()])
            .await
            .map(drop),
    );

    // The workspace is as it was, and every read of it still works: on
    // this handle and after the file is opened again.
    assert_eq!(contents(&store, WS, &["op-a", "op-deep"]).await, before);
    assert_eq!(store.op_receipt(WS, "op-b").await.unwrap(), None);
    drop(store);
    assert_eq!(
        contents(&open(&path), WS, &["op-a", "op-deep"]).await,
        before
    );

    // At the limit a payload is stored and handed out like any other.
    let store = open(&path);
    let at_limit = Record {
        data: nested(MAX_PAYLOAD_DEPTH),
        ..task("limit", 1)
    };
    let seq = store.apply(WS, at_limit.clone()).await.unwrap();
    assert_eq!(
        store.get(WS, "tasks", "limit").await.unwrap(),
        Some(Record { seq, ..at_limit })
    );
}
