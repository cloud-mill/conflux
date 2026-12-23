//! # conflux-sqlite
//!
//! A durable [`LocalStore`] over SQLite, for desktop and server-side
//! replicas. Every multi-step contract method runs in one SQLite
//! transaction, so crash-safe capture and atomic cursor advancement hold.
//!
//! ```no_run
//! use conflux_sqlite::SqliteStore;
//! let store = SqliteStore::open("replica.db").unwrap();
//! ```
//!
//! A runnable round trip, using an in-memory database:
//!
//! ```
//! use conflux_core::store::LocalStore;
//! use conflux_core::types::{OpKind, Operation, Record};
//! use conflux_sqlite::SqliteStore;
//! use serde_json::json;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let store = SqliteStore::open_in_memory()?;
//!
//! // What the engine does for `sync.put("tasks", "t1", ...)`: the record
//! // and the op that will carry it to the server commit together.
//! let record = Record {
//!     collection: "tasks".into(),
//!     id: "t1".into(),
//!     data: json!({ "title": "Buy milk" }),
//!     updated_at: 1_024,
//!     deleted: false,
//!     seq: 0,
//! };
//! let op = Operation {
//!     op_id: "op-1".into(),
//!     collection: "tasks".into(),
//!     id: "t1".into(),
//!     kind: OpKind::Put,
//!     data: Some(record.data.clone()),
//!     updated_at: 1_024,
//!     generation: 0,
//! };
//! store.apply_local(&record, &op).await?;
//!
//! assert_eq!(store.get_record("tasks", "t1").await?, Some(record));
//! assert_eq!(store.pending_count().await?, 1);
//! # Ok(())
//! # }
//! ```
//!
//! # How it is put together
//!
//! - **One connection, behind a mutex.** Every call takes the lock and
//!   runs on Tokio's blocking pool (`spawn_blocking`), so SQLite never
//!   stalls an async worker and calls are served one at a time. The engine
//!   is the only writer and application reads are short, so a connection
//!   pool would buy little; an application with heavy read traffic can
//!   open its own read-only connection to the same file.
//! - **WAL journal, `synchronous = NORMAL`.** A commit survives the
//!   process crashing. After a power cut or OS crash the last few commits
//!   may be missing, but the database is never corrupt and never holds
//!   part of a transaction. That is the property the engine needs: the
//!   store falls back to an earlier consistent state, cursor included, so
//!   the replica simply pulls again anything it had already pushed. Only
//!   writes that had not reached the server yet are lost with it.
//! - **Atomic methods are one `IMMEDIATE` transaction.** `apply_local`,
//!   `apply_remote` and `replace_with_snapshot` take the write lock before
//!   their first statement, so they either run to completion or change
//!   nothing; an error part-way rolls the whole step back.
//! - **Statements are prepared once.** Every query goes through the
//!   connection's statement cache, so a page of several hundred rows
//!   parses its `INSERT` a single time.
//!
//! # One store per database file
//!
//! [`SqliteStore`] is `Clone`, and clones share the one connection: hand
//! clones to the engine and to your read paths freely. Do **not** run a
//! second engine on the same file, from this process or another: that
//! breaks the single-engine rule in `conflux_core::store`, and SQLite will
//! not stop you (two connections merely take turns at the write lock).
//!
//! # Schema
//!
//! Four tables, created on first open. The layout has never changed; the
//! only addition since is the `max_stamp` key in `meta`, which is computed
//! from the tables when an older database is opened without it:
//!
//! | Table | Holds | Notes |
//! | --- | --- | --- |
//! | `records` | the record cache | key `(collection, id)`; payload as JSON text; no tombstones |
//! | `outbox` | queued ops, in `pos` order | `op_id` unique; `inflight` marks frozen ops |
//! | `recovery` | the recovery log, in `pos` order | each entry as one JSON document |
//! | `meta` | `client_id`, `since`, `generation`, `max_stamp`, `repair_pending` | key/value text |
//!
//! Stamps, seqs and generations are `u64` in the protocol and `INTEGER`
//! (signed 64-bit) in SQLite. They are stored by bit pattern, so every
//! value round-trips, but values of 2^63 and above appear negative to SQL.
//! Nothing here sorts on those columns, and the one comparison (recovering
//! the clock mark for a database that predates it) only looks for valid
//! stamps, which are far below that; keep it in mind before writing ad-hoc
//! queries of your own.
//!
//! The file is yours to back up (use SQLite's backup API or `VACUUM INTO`
//! rather than copying a live WAL database) and to inspect. Restoring an
//! old copy of a *replica* is safe: it re-sends ops the server answers
//! from receipts and pulls what it is missing.

#![warn(missing_docs)]

use async_trait::async_trait;
use conflux_core::hlc::MAX_STAMP;
use conflux_core::store::{LocalStore, PendingOp, StoreError};
use conflux_core::types::{OpKind, Operation, Record, RecordKey, RecoveryEntry, SyncMeta};
use rusqlite::{params, Connection, OptionalExtension, TransactionBehavior};
use serde_json::Value;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// SQLite-backed local store. Clone-cheap (`Arc` inside); safe to share
/// between the engine and application reads.
#[derive(Clone)]
pub struct SqliteStore {
    conn: Arc<Mutex<Connection>>,
    /// In-memory copy of the `max_stamp` meta row, so a write only touches
    /// that row when it actually raises the mark.
    max_stamp: Arc<AtomicU64>,
}

/// Distinct SQL statements this store issues, with room to spare. Past the
/// cache's capacity statements are re-parsed on every use.
const STATEMENT_CACHE: usize = 48;

fn backend(e: impl std::fmt::Display) -> StoreError {
    StoreError::Backend(e.to_string())
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS records (
    collection TEXT NOT NULL,
    id TEXT NOT NULL,
    data TEXT NOT NULL,
    updated_at INTEGER NOT NULL,
    seq INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (collection, id)
);
CREATE TABLE IF NOT EXISTS outbox (
    pos INTEGER PRIMARY KEY AUTOINCREMENT,
    op_id TEXT NOT NULL UNIQUE,
    collection TEXT NOT NULL,
    record_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    data TEXT,
    updated_at INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    inflight INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS outbox_record ON outbox (collection, record_id);
CREATE TABLE IF NOT EXISTS recovery (
    pos INTEGER PRIMARY KEY AUTOINCREMENT,
    entry TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
";

impl SqliteStore {
    /// Open the replica database at `path`, creating the file and schema
    /// if they do not exist. A new database is given a fresh random
    /// `client_id`; an existing one keeps its identity, queue and cursor,
    /// which is what lets an engine resume after a restart.
    ///
    /// This does blocking file IO; call it during startup, or from
    /// `spawn_blocking` if that matters to you.
    ///
    /// # Errors
    ///
    /// [`StoreError::Backend`] if the file cannot be opened or created
    /// (missing directory, permissions) or is not a SQLite database.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StoreError> {
        Self::from_connection(Connection::open(path).map_err(backend)?)
    }

    /// A private in-memory database: the same code paths as a file, gone
    /// when the last clone is dropped. For tests and throwaway replicas.
    ///
    /// # Errors
    ///
    /// [`StoreError::Backend`] if SQLite cannot allocate the database.
    pub fn open_in_memory() -> Result<Self, StoreError> {
        Self::from_connection(Connection::open_in_memory().map_err(backend)?)
    }

    fn from_connection(conn: Connection) -> Result<Self, StoreError> {
        // Best effort: an in-memory database has no WAL mode and reports
        // "memory" instead, which is fine.
        conn.pragma_update(None, "journal_mode", "WAL").ok();
        conn.pragma_update(None, "synchronous", "NORMAL")
            .map_err(backend)?;
        conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE);
        conn.execute_batch(SCHEMA).map_err(backend)?;
        // Initialize replica identity once.
        let existing: Option<String> = conn
            .query_row("SELECT value FROM meta WHERE key = 'client_id'", [], |r| {
                r.get(0)
            })
            .optional()
            .map_err(backend)?;
        if existing.is_none() {
            conn.execute(
                "INSERT INTO meta (key, value) VALUES ('client_id', ?1), ('since', '0'), ('generation', '0')",
                params![uuid::Uuid::new_v4().to_string()],
            )
            .map_err(backend)?;
        }
        let max_stamp = match meta_value(&conn, "max_stamp")? {
            Some(text) => text.parse().unwrap_or(0),
            None => {
                // A database from before the mark was kept: the best that
                // can be recovered is the largest stamp still in a table.
                let recovered =
                    largest_stamp(&conn, "records")?.max(largest_stamp(&conn, "outbox")?);
                set_meta_value(&conn, "max_stamp", &recovered.to_string())?;
                recovered
            }
        };
        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
            max_stamp: Arc::new(AtomicU64::new(max_stamp)),
        })
    }

    /// Run `f` with the connection on the blocking pool. Everything a
    /// trait method does to the database goes through here, which is what
    /// serializes calls. A panic inside `f` (or a cancelled runtime)
    /// surfaces as a backend error, and poisons the lock for later calls.
    async fn with_conn<T, F>(&self, f: F) -> Result<T, StoreError>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T, StoreError> + Send + 'static,
    {
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || {
            let mut conn = conn.lock().map_err(|_| backend("connection poisoned"))?;
            f(&mut conn)
        })
        .await
        .map_err(backend)?
    }
}

/// Rebuild a record from its row. `deleted` is always false: tombstones
/// are never stored (see [`write_record`]).
fn row_to_record(
    collection: String,
    id: String,
    data: String,
    updated_at: i64,
    seq: i64,
) -> Result<Record, StoreError> {
    Ok(Record {
        collection,
        id,
        data: serde_json::from_str(&data).map_err(backend)?,
        updated_at: updated_at as u64,
        deleted: false,
        seq: seq as u64,
    })
}

/// Upsert a live record, or delete the row for a tombstone. Takes a plain
/// connection so that it can run inside a caller's transaction (a
/// `Transaction` derefs to one) or on its own.
fn write_record(conn: &Connection, record: &Record) -> Result<(), StoreError> {
    if record.deleted {
        conn.prepare_cached("DELETE FROM records WHERE collection = ?1 AND id = ?2")
            .map_err(backend)?
            .execute(params![record.collection, record.id])
            .map_err(backend)?;
    } else {
        conn.prepare_cached(
            "INSERT INTO records (collection, id, data, updated_at, seq)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT (collection, id)
             DO UPDATE SET data = ?3, updated_at = ?4, seq = ?5",
        )
        .map_err(backend)?
        .execute(params![
            record.collection,
            record.id,
            serde_json::to_string(&record.data).map_err(backend)?,
            record.updated_at as i64,
            record.seq as i64
        ])
        .map_err(backend)?;
    }
    Ok(())
}

/// The largest valid `updated_at` in a table (0 if there is none). Valid
/// stamps are small enough to be stored as themselves, so the range check
/// also leaves out the negative integers that stand for values of 2^63
/// and above.
fn largest_stamp(conn: &Connection, table: &str) -> Result<u64, StoreError> {
    let largest: Option<i64> = conn
        .query_row(
            &format!("SELECT MAX(updated_at) FROM {table} WHERE updated_at BETWEEN 0 AND ?1"),
            params![MAX_STAMP as i64],
            |row| row.get(0),
        )
        .map_err(backend)?;
    Ok(largest.unwrap_or(0) as u64)
}

/// Write the `max_stamp` row if this call raises the mark. Runs inside the
/// caller's transaction, so the mark and the rows that justify it commit
/// together.
fn persist_max_stamp(conn: &Connection, mark: &StampMark) -> Result<(), StoreError> {
    if mark.raised() {
        set_meta_value(conn, "max_stamp", &mark.seen.to_string())?;
    }
    Ok(())
}

/// The largest stamp one store call is about to write, measured against
/// the store's committed high-water mark. The in-memory copy of the mark
/// is raised by [`StampMark::commit`], after the database has committed,
/// so it never runs ahead of the row it mirrors.
struct StampMark<'a> {
    committed: &'a AtomicU64,
    seen: u64,
}

impl<'a> StampMark<'a> {
    fn new(committed: &'a AtomicU64) -> Self {
        Self {
            committed,
            seen: committed.load(Ordering::SeqCst),
        }
    }

    /// Stamps beyond the protocol's range are not clock readings and do
    /// not count.
    fn note(&mut self, stamp: u64) {
        if stamp <= MAX_STAMP {
            self.seen = self.seen.max(stamp);
        }
    }

    fn raised(&self) -> bool {
        self.seen > self.committed.load(Ordering::SeqCst)
    }

    /// Call once the database change is committed.
    fn commit(self) {
        self.committed.fetch_max(self.seen, Ordering::SeqCst);
    }
}

fn kind_str(kind: OpKind) -> &'static str {
    match kind {
        OpKind::Put => "put",
        OpKind::Delete => "delete",
    }
}

/// Only [`kind_str`] writes this column, so anything other than "delete"
/// is "put".
fn parse_kind(s: &str) -> OpKind {
    if s == "delete" {
        OpKind::Delete
    } else {
        OpKind::Put
    }
}

fn read_pending(conn: &Connection, limit: usize) -> Result<Vec<PendingOp>, StoreError> {
    let mut stmt = conn
        .prepare_cached(
            "SELECT op_id, collection, record_id, kind, data, updated_at, generation, inflight
             FROM outbox ORDER BY pos ASC LIMIT ?1",
        )
        .map_err(backend)?;
    let rows = stmt
        .query_map(params![limit as i64], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, i64>(5)?,
                row.get::<_, i64>(6)?,
                row.get::<_, i64>(7)?,
            ))
        })
        .map_err(backend)?;
    let mut out = Vec::new();
    for row in rows {
        let (op_id, collection, record_id, kind, data, updated_at, generation, inflight) =
            row.map_err(backend)?;
        let data = match data {
            Some(d) => Some(serde_json::from_str::<Value>(&d).map_err(backend)?),
            None => None,
        };
        out.push(PendingOp {
            op: Operation {
                op_id,
                collection,
                id: record_id,
                kind: parse_kind(&kind),
                data,
                updated_at: updated_at as u64,
                generation: generation as u64,
            },
            inflight: inflight != 0,
        });
    }
    Ok(out)
}

fn set_meta_value(conn: &Connection, key: &str, value: &str) -> Result<(), StoreError> {
    conn.prepare_cached(
        "INSERT INTO meta (key, value) VALUES (?1, ?2)
         ON CONFLICT (key) DO UPDATE SET value = ?2",
    )
    .map_err(backend)?
    .execute(params![key, value])
    .map_err(backend)?;
    Ok(())
}

fn meta_value(conn: &Connection, key: &str) -> Result<Option<String>, StoreError> {
    conn.prepare_cached("SELECT value FROM meta WHERE key = ?1")
        .map_err(backend)?
        .query_row(params![key], |r| r.get(0))
        .optional()
        .map_err(backend)
}

fn meta_u64(conn: &Connection, key: &str) -> Result<u64, StoreError> {
    Ok(meta_value(conn, key)?
        .and_then(|s| s.parse().ok())
        .unwrap_or(0))
}

/// Run one statement once per op id, in a single transaction: all of the
/// batch changes or none of it. `run` executes the statement for one id.
fn for_each_op(
    conn: &mut Connection,
    sql: &str,
    op_ids: &[String],
    run: impl Fn(&mut rusqlite::CachedStatement<'_>, &str) -> rusqlite::Result<usize>,
) -> Result<(), StoreError> {
    let tx = conn.transaction().map_err(backend)?;
    {
        let mut stmt = tx.prepare_cached(sql).map_err(backend)?;
        for op_id in op_ids {
            run(&mut stmt, op_id).map_err(backend)?;
        }
    }
    tx.commit().map_err(backend)
}

#[async_trait]
impl LocalStore for SqliteStore {
    async fn get_record(&self, collection: &str, id: &str) -> Result<Option<Record>, StoreError> {
        let (collection, id) = (collection.to_string(), id.to_string());
        self.with_conn(move |conn| {
            conn.prepare_cached(
                "SELECT data, updated_at, seq FROM records WHERE collection = ?1 AND id = ?2",
            )
            .map_err(backend)?
            .query_row(params![collection, id], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })
            .optional()
            .map_err(backend)?
            .map(|(data, updated_at, seq)| {
                row_to_record(collection.clone(), id.clone(), data, updated_at, seq)
            })
            .transpose()
        })
        .await
    }

    async fn list_records(&self, collection: &str) -> Result<Vec<Record>, StoreError> {
        let collection = collection.to_string();
        self.with_conn(move |conn| {
            let mut stmt = conn
                .prepare_cached(
                    "SELECT id, data, updated_at, seq FROM records WHERE collection = ?1",
                )
                .map_err(backend)?;
            let rows = stmt
                .query_map(params![collection], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, i64>(2)?,
                        row.get::<_, i64>(3)?,
                    ))
                })
                .map_err(backend)?;
            let mut out = Vec::new();
            for row in rows {
                let (id, data, updated_at, seq) = row.map_err(backend)?;
                out.push(row_to_record(
                    collection.clone(),
                    id,
                    data,
                    updated_at,
                    seq,
                )?);
            }
            Ok(out)
        })
        .await
    }

    async fn put_record(&self, record: &Record) -> Result<(), StoreError> {
        let record = record.clone();
        let max_stamp = self.max_stamp.clone();
        self.with_conn(move |conn| {
            let mut mark = StampMark::new(&max_stamp);
            mark.note(record.updated_at);
            if mark.raised() {
                // Two rows change: make them one step.
                let tx = conn.transaction().map_err(backend)?;
                write_record(&tx, &record)?;
                persist_max_stamp(&tx, &mark)?;
                tx.commit().map_err(backend)?;
            } else {
                write_record(conn, &record)?;
            }
            mark.commit();
            Ok(())
        })
        .await
    }

    async fn apply_remote(&self, changes: &[Record], cursor: u64) -> Result<(), StoreError> {
        let changes = changes.to_vec();
        let max_stamp = self.max_stamp.clone();
        self.with_conn(move |conn| {
            let mut mark = StampMark::new(&max_stamp);
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(backend)?;
            for record in &changes {
                write_record(&tx, record)?;
                mark.note(record.updated_at);
            }
            set_meta_value(&tx, "since", &cursor.to_string())?;
            persist_max_stamp(&tx, &mark)?;
            tx.commit().map_err(backend)?;
            mark.commit();
            Ok(())
        })
        .await
    }

    async fn replace_with_snapshot(
        &self,
        records: &[Record],
        generation: u64,
        cursor: u64,
    ) -> Result<(), StoreError> {
        let records = records.to_vec();
        let max_stamp = self.max_stamp.clone();
        self.with_conn(move |conn| {
            let mut mark = StampMark::new(&max_stamp);
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(backend)?;
            tx.execute("DELETE FROM records", []).map_err(backend)?;
            for record in &records {
                write_record(&tx, record)?;
                mark.note(record.updated_at);
            }
            set_meta_value(&tx, "generation", &generation.to_string())?;
            set_meta_value(&tx, "since", &cursor.to_string())?;
            persist_max_stamp(&tx, &mark)?;
            tx.commit().map_err(backend)?;
            mark.commit();
            Ok(())
        })
        .await
    }

    async fn apply_local(&self, record: &Record, op: &Operation) -> Result<(), StoreError> {
        let (record, op) = (record.clone(), op.clone());
        let max_stamp = self.max_stamp.clone();
        self.with_conn(move |conn| {
            let mut mark = StampMark::new(&max_stamp);
            mark.note(record.updated_at);
            mark.note(op.updated_at);
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(backend)?;
            write_record(&tx, &record)?;
            // Coalesce into the record's last pending op when not frozen.
            // Only the last one can be unfrozen (per record there is at
            // most one, and it is the newest), so one indexed lookup
            // decides between UPDATE and INSERT.
            let last: Option<(i64, i64)> = tx
                .prepare_cached(
                    "SELECT pos, inflight FROM outbox
                     WHERE collection = ?1 AND record_id = ?2
                     ORDER BY pos DESC LIMIT 1",
                )
                .map_err(backend)?
                .query_row(params![op.collection, op.id], |row| {
                    Ok((row.get(0)?, row.get(1)?))
                })
                .optional()
                .map_err(backend)?;
            let data = op
                .data
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(backend)?;
            match last {
                Some((pos, 0)) => {
                    // The row keeps its `op_id` and `pos`: same identity,
                    // same place in the queue, new content.
                    tx.prepare_cached(
                        "UPDATE outbox SET kind = ?1, data = ?2, updated_at = ?3, generation = ?4
                         WHERE pos = ?5",
                    )
                    .map_err(backend)?
                    .execute(params![
                        kind_str(op.kind),
                        data,
                        op.updated_at as i64,
                        op.generation as i64,
                        pos
                    ])
                    .map_err(backend)?;
                }
                _ => {
                    tx.prepare_cached(
                        "INSERT INTO outbox
                         (op_id, collection, record_id, kind, data, updated_at, generation, inflight)
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0)",
                    )
                    .map_err(backend)?
                    .execute(params![
                        op.op_id,
                        op.collection,
                        op.id,
                        kind_str(op.kind),
                        data,
                        op.updated_at as i64,
                        op.generation as i64
                    ])
                    .map_err(backend)?;
                }
            }
            persist_max_stamp(&tx, &mark)?;
            tx.commit().map_err(backend)?;
            mark.commit();
            Ok(())
        })
        .await
    }

    async fn pending_ops(&self, limit: usize) -> Result<Vec<PendingOp>, StoreError> {
        // SQLite's LIMIT is a signed 64-bit integer; callers pass
        // `usize::MAX` to mean "everything".
        let limit = limit.min(i64::MAX as usize);
        self.with_conn(move |conn| read_pending(conn, limit)).await
    }

    async fn pending_count(&self) -> Result<usize, StoreError> {
        self.with_conn(|conn| {
            conn.prepare_cached("SELECT COUNT(*) FROM outbox")
                .map_err(backend)?
                .query_row([], |r| r.get::<_, i64>(0))
                .map(|n| n as usize)
                .map_err(backend)
        })
        .await
    }

    async fn pending_keys(&self) -> Result<Vec<RecordKey>, StoreError> {
        self.with_conn(|conn| {
            let mut stmt = conn
                .prepare_cached("SELECT DISTINCT collection, record_id FROM outbox")
                .map_err(backend)?;
            let rows = stmt
                .query_map([], |row| {
                    Ok(RecordKey::new(
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                    ))
                })
                .map_err(backend)?;
            rows.collect::<Result<Vec<_>, _>>().map_err(backend)
        })
        .await
    }

    async fn mark_inflight(&self, op_ids: &[String]) -> Result<(), StoreError> {
        let op_ids = op_ids.to_vec();
        self.with_conn(move |conn| {
            for_each_op(
                conn,
                "UPDATE outbox SET inflight = 1 WHERE op_id = ?1",
                &op_ids,
                |stmt, op_id| stmt.execute(params![op_id]),
            )
        })
        .await
    }

    async fn remove_ops(&self, op_ids: &[String]) -> Result<(), StoreError> {
        let op_ids = op_ids.to_vec();
        self.with_conn(move |conn| {
            for_each_op(
                conn,
                "DELETE FROM outbox WHERE op_id = ?1",
                &op_ids,
                |stmt, op_id| stmt.execute(params![op_id]),
            )
        })
        .await
    }

    async fn set_op_generations(
        &self,
        op_ids: &[String],
        generation: u64,
    ) -> Result<(), StoreError> {
        let op_ids = op_ids.to_vec();
        self.with_conn(move |conn| {
            for_each_op(
                conn,
                "UPDATE outbox SET generation = ?1 WHERE op_id = ?2",
                &op_ids,
                |stmt, op_id| stmt.execute(params![generation as i64, op_id]),
            )
        })
        .await
    }

    async fn rewrite_op(
        &self,
        op_id: &str,
        data: Value,
        updated_at: u64,
    ) -> Result<(), StoreError> {
        let op_id = op_id.to_string();
        let max_stamp = self.max_stamp.clone();
        self.with_conn(move |conn| {
            let tx = conn.transaction().map_err(backend)?;
            let inflight: Option<i64> = tx
                .prepare_cached("SELECT inflight FROM outbox WHERE op_id = ?1")
                .map_err(backend)?
                .query_row(params![op_id], |r| r.get(0))
                .optional()
                .map_err(backend)?;
            match inflight {
                None => Ok(()),
                Some(1) => Err(backend(format!("op {op_id} is in flight and frozen"))),
                Some(_) => {
                    let mut mark = StampMark::new(&max_stamp);
                    mark.note(updated_at);
                    tx.prepare_cached(
                        "UPDATE outbox SET data = ?1, updated_at = ?2 WHERE op_id = ?3",
                    )
                    .map_err(backend)?
                    .execute(params![
                        serde_json::to_string(&data).map_err(backend)?,
                        updated_at as i64,
                        op_id
                    ])
                    .map_err(backend)?;
                    persist_max_stamp(&tx, &mark)?;
                    tx.commit().map_err(backend)?;
                    mark.commit();
                    Ok(())
                }
            }
        })
        .await
    }

    async fn meta(&self) -> Result<SyncMeta, StoreError> {
        self.with_conn(|conn| {
            let client_id = meta_value(conn, "client_id")?
                .ok_or_else(|| backend("the meta table has no client_id"))?;
            Ok(SyncMeta {
                client_id,
                since: meta_u64(conn, "since")?,
                generation: meta_u64(conn, "generation")?,
            })
        })
        .await
    }

    async fn set_meta(&self, meta: &SyncMeta) -> Result<(), StoreError> {
        let meta = meta.clone();
        self.with_conn(move |conn| {
            let tx = conn.transaction().map_err(backend)?;
            set_meta_value(&tx, "client_id", &meta.client_id)?;
            set_meta_value(&tx, "since", &meta.since.to_string())?;
            set_meta_value(&tx, "generation", &meta.generation.to_string())?;
            tx.commit().map_err(backend)
        })
        .await
    }

    async fn add_recovery(&self, entry: &RecoveryEntry) -> Result<(), StoreError> {
        let entry = serde_json::to_string(entry).map_err(backend)?;
        self.with_conn(move |conn| {
            conn.prepare_cached("INSERT INTO recovery (entry) VALUES (?1)")
                .map_err(backend)?
                .execute(params![entry])
                .map_err(backend)?;
            Ok(())
        })
        .await
    }

    async fn recovery_entries(&self) -> Result<Vec<RecoveryEntry>, StoreError> {
        self.with_conn(|conn| {
            let mut stmt = conn
                .prepare_cached("SELECT entry FROM recovery ORDER BY pos ASC")
                .map_err(backend)?;
            let rows = stmt
                .query_map([], |row| row.get::<_, String>(0))
                .map_err(backend)?;
            let mut out = Vec::new();
            for row in rows {
                out.push(serde_json::from_str(&row.map_err(backend)?).map_err(backend)?);
            }
            Ok(out)
        })
        .await
    }

    async fn clear_recovery(&self) -> Result<(), StoreError> {
        self.with_conn(|conn| {
            conn.execute("DELETE FROM recovery", []).map_err(backend)?;
            Ok(())
        })
        .await
    }

    async fn max_stamp(&self) -> Result<u64, StoreError> {
        // The in-memory copy mirrors the committed row, and this store is
        // the row's only writer.
        Ok(self.max_stamp.load(Ordering::SeqCst))
    }

    async fn repair_pending(&self) -> Result<bool, StoreError> {
        self.with_conn(|conn| Ok(meta_value(conn, "repair_pending")?.as_deref() == Some("1")))
            .await
    }

    async fn set_repair_pending(&self, pending: bool) -> Result<(), StoreError> {
        self.with_conn(move |conn| {
            set_meta_value(conn, "repair_pending", if pending { "1" } else { "0" })
        })
        .await
    }
}
