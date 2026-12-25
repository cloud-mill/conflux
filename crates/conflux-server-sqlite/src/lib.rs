//! # conflux-server-sqlite
//!
//! A durable [`ServerStore`] over SQLite: the storage half of a Conflux
//! server that keeps its workspaces across restarts. Rows (tombstones
//! included), op receipts, the changefeed sequence and the generation of
//! every workspace live in one database file, and every write that the
//! contract calls one step is one SQLite transaction.
//!
//! ```no_run
//! use conflux_server::SyncCore;
//! use conflux_server_sqlite::SqliteServerStore;
//!
//! let core = SyncCore::new(SqliteServerStore::open("server.db").unwrap());
//! # let _ = core;
//! ```
//!
//! A runnable round trip, using an in-memory database:
//!
//! ```
//! use conflux_core::types::{OpKind, OpResult, Operation, PullRequest, PushRequest};
//! use conflux_server::SyncCore;
//! use conflux_server_sqlite::SqliteServerStore;
//! use serde_json::json;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let core = SyncCore::new(SqliteServerStore::open_in_memory()?);
//!
//! let op = Operation {
//!     op_id: "op-1".into(),
//!     collection: "tasks".into(),
//!     id: "t1".into(),
//!     kind: OpKind::Put,
//!     data: Some(json!({ "title": "Ship it" })),
//!     updated_at: 1_024,
//!     generation: 1,
//! };
//! let request = PushRequest { client_id: "replica-1".into(), generation: 1, ops: vec![op] };
//!
//! // The row and the receipt of the op that wrote it commit together...
//! let response = core.push("workspace", request.clone()).await?;
//! assert_eq!(response.outcomes[0].result, OpResult::Applied { seq: 1 });
//! // ...so a retry is answered from the receipt, on this run of the server
//! // or the next.
//! let retry = core.push("workspace", request).await?;
//! assert_eq!(retry.outcomes[0].result, OpResult::Applied { seq: 1 });
//!
//! let page = core.pull("workspace", PullRequest { since: 0, limit: 100 }).await?;
//! assert_eq!((page.changes.len(), page.cursor, page.has_more), (1, 1, false));
//! # Ok(())
//! # }
//! ```
//!
//! # How it is put together
//!
//! - **One writing connection, behind a mutex.** SQLite admits one writer
//!   at a time whatever the caller does, so writes to all workspaces take
//!   turns here. Every call runs on Tokio's blocking pool
//!   (`spawn_blocking`) and never stalls an async worker.
//! - **A few read-only connections beside it.** With a WAL journal readers
//!   see the last committed state and do not wait for the writer, nor the
//!   writer for them. `meta`, `get`, `op_receipt`, `changes_since` and
//!   `snapshot` use these connections, so a pull is never queued behind a
//!   push. An in-memory database has no WAL and is private to its
//!   connection; there, reads share the writing connection.
//! - **WAL journal, `synchronous = FULL`.** A commit has reached the disk
//!   before the call returns. `conflux-sqlite` settles for `NORMAL`,
//!   because a replica that loses its last few commits in a power cut
//!   pulls them again. A server cannot do the same: replicas keep the seqs
//!   and the generation it handed out and trust them for ever. A server
//!   that came back a few commits short would hand out the same seqs a
//!   second time, for different writes, and every replica whose cursor was
//!   already past them would skip those writes without a sign. That is
//!   "what must never go backwards" in `conflux_server::store`, and it is
//!   worth one `fsync` per commit. On macOS a plain `fsync` returns before
//!   the drive has written, so the store also turns on `fullfsync` and
//!   `checkpoint_fullfsync`; elsewhere those change nothing.
//! - **The log is kept in bounds.** SQLite folds the write-ahead log back
//!   into the database as it goes, but starts the log afresh only at a
//!   moment when no read is in progress, and a busy server may never
//!   offer one. Once the log passes 32 MiB the writer therefore waits
//!   (up to a second) for the reads in progress to end and truncates it.
//!   If they do not end in time the write goes ahead regardless, a
//!   warning is logged, and the next attempt comes after more growth.
//! - **Every multi-step method is one `IMMEDIATE` transaction.** `apply`,
//!   [`apply_with_receipt`](ServerStore::apply_with_receipt),
//!   [`apply_batch`](ServerStore::apply_batch), `record_receipt` and
//!   `replace_all` take the write lock before their first statement and
//!   either run to completion or change nothing.
//!   `changes_since` and `snapshot` read their rows and the position that
//!   goes with them in one read transaction, so a cursor never vouches
//!   for a row the page did not contain.
//! - **The counters are rows of their own.** A workspace's generation and
//!   changefeed high-water mark are stored in the `workspaces` table, not
//!   derived from the records, so they keep rising when a restore leaves
//!   the workspace empty and when the newest row is replaced.
//! - **Statements are prepared once** per connection and reused from its
//!   statement cache. Every lookup is an index search: nothing a client
//!   can ask for scans a table.
//!
//! # What a write costs
//!
//! `SyncCore` hands a push to the store as one call
//! ([`ServerStore::apply_batch`]), and here that call is one transaction:
//! one commit and one `fsync` for the push, whether it applies one op or
//! two hundred. A commit is a millisecond or two on an ordinary SSD and
//! more on a network volume; that is the price of the guarantee above, and
//! it is paid per push. Writes to different workspaces take turns at it;
//! reads do not wait for them.
//!
//! It follows that a push is all or nothing in this store. If it fails
//! part-way, none of its ops was applied and none has a receipt; the
//! client retries the same request and all of them are applied then.
//!
//! # One server per database file
//!
//! [`SqliteServerStore`] is `Clone`, and clones share the connections:
//! hand clones to admin tooling freely. Do **not** open the same file from
//! a second server process. `SyncCore` reads a record, merges an op into
//! it and stores the result under a lock that lives in its own process;
//! two cores on one file would overwrite each other's merges, and SQLite
//! would not stop them (their writes merely take turns).
//!
//! # Schema
//!
//! Three tables, created on first open. The layout is version 1, kept in
//! SQLite's `user_version`; a file written by a later layout is refused
//! rather than misread. So is a file that is somebody else's: the tables
//! are created only in a database that holds nothing at all, and a file
//! with other contents, or one that claims version 1 without these
//! tables, is left exactly as it was found.
//!
//! | Table | Holds | Notes |
//! | --- | --- | --- |
//! | `workspaces` | per workspace: `generation`, `cursor` (the changefeed high-water mark) and the receipt bookkeeping | one row per workspace that has been written; a workspace without a row is at generation 1, cursor 0 |
//! | `records` | the current version of every record, tombstones included | unique on `(workspace, collection, id)` and on `(workspace, seq)`, which is the compacted changefeed; payload as JSON text |
//! | `receipts` | op id to the seq it was applied at | key `(workspace, epoch, op_id)`; `epoch` is the receipt generation, see [`SqliteServerStore::with_receipt_retention`] |
//!
//! `seq`, `cursor` and `generation` are issued by the store, count up from
//! 1 and are stored as themselves, so SQL can order by them. `updated_at`
//! comes from clients and is a `u64` in the protocol and an `INTEGER`
//! (signed 64-bit) in SQLite. It is stored by bit pattern: every value
//! round-trips, but values of 2^63 and above appear negative to SQL.
//! Nothing here sorts or compares that column (and `SyncCore` refuses
//! such stamps in a push); keep it in mind before writing ad-hoc queries
//! of your own.
//!
//! A payload is stored as JSON text and parsed when it is read, which
//! bounds how deeply it may nest. A payload over the protocol's limit
//! ([`MAX_PAYLOAD_DEPTH`] levels of arrays and objects) is
//! not stored: the write fails and changes nothing, since a row that
//! cannot be parsed would break every page and snapshot it appears in.
//! `SyncCore` refuses such payloads before they get here.
//!
//! # Backups, and the one thing not to do with them
//!
//! Back the file up with SQLite's backup API or `VACUUM INTO`, not by
//! copying a live WAL database. The file is yours to inspect.
//!
//! Do **not** put an old copy of the file in the place of the live one.
//! That rolls every workspace back without a generation bump and resets
//! its seqs, which is the corruption the generation fence exists to
//! prevent (restoring an old copy of a *replica* is safe; this is the
//! opposite case). To take a workspace back to an earlier state, open the
//! backup with [`SqliteServerStore::open_read_only`], read the workspace
//! out of it, and hand the records to
//! [`SyncCore::restore`](conflux_server::SyncCore::restore) on the live
//! database. The counters then carry on from where they are, and every
//! replica follows through the generation change. Opening the backup read
//! only matters: [`SqliteServerStore::open`] would write to it (it puts
//! the file in WAL mode), and a backup should stay as it was taken.
//!
//! If the live file is lost altogether, an older copy cannot stand in for
//! it towards replicas that knew the lost one: they hold cursors and
//! generations from its future. Those replicas have to start again from
//! an empty local store.
//!
//! # Housekeeping
//!
//! Receipts are dropped once they are older than 30 days
//! ([`DEFAULT_RECEIPT_RETENTION`]) unless another retention is set
//! ([`SqliteServerStore::with_receipt_retention`]). Tombstones are kept
//! for ever: when one may go is a decision about the replicas that have
//! not pulled it yet, which only the deployment can take (see
//! `conflux_server::store`).

#![warn(missing_docs)]

use async_trait::async_trait;
use conflux_core::types::{nests_deeper_than, Record, MAX_PAYLOAD_DEPTH};
use conflux_server::{
    ChangePage, ServerStore, ServerStoreError, WorkspaceMeta, DEFAULT_RECEIPT_RETENTION,
};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LockResult, Mutex, MutexGuard, TryLockError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// The layout this build reads and writes, kept in `user_version`.
const SCHEMA_VERSION: i64 = 1;

/// Read-only connections opened beside the writer of a WAL database. Up to
/// this many reads run at once; more wait for one of them, never for the
/// writer.
const READERS: usize = 4;

/// Distinct SQL statements one connection issues, with room to spare. Past
/// the cache's capacity statements are re-parsed on every use.
const STATEMENT_CACHE: usize = 32;

/// How long a connection waits for a lock held by another one before it
/// gives up. Within one store that never happens (the writer is alone and
/// WAL readers do not block); this covers a backup or an inspection tool
/// working on the file from outside.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Most aged-out receipts one write removes, whether it stores one receipt
/// or a push of hundreds. Expiry is spread over the writes that follow a
/// turnover, so that no single write pays for a workspace's whole backlog
/// while it holds the write lock.
const RECEIPT_SWEEP: usize = 256;

/// How large the write-ahead log may grow before the writer folds it back
/// into the database and empties it.
///
/// SQLite does that folding by itself, but only as far as no reader still
/// needs the log, and it starts the log afresh only at a moment when no
/// reader is in it at all. A server whose reads always overlap never
/// offers such a moment, and its log would grow for as long as it runs.
/// Past this size the writer therefore waits for the reads in progress to
/// end (new ones no longer need the log by then) and truncates it.
const WAL_LIMIT: u64 = 32 * 1024 * 1024;

/// How long the writer waits for readers when it empties the log. Reads
/// here are short; if they have not let go by then, the attempt is given
/// up and made again once the log has grown some more, so writes are not
/// held up for long by a reader that is stuck.
const WAL_CHECKPOINT_WAIT: Duration = Duration::from_secs(1);

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS workspaces (
    workspace TEXT PRIMARY KEY,
    generation INTEGER NOT NULL,
    cursor INTEGER NOT NULL,
    receipt_epoch INTEGER NOT NULL DEFAULT 0,
    receipt_floor INTEGER NOT NULL DEFAULT 0,
    receipts_opened_ms INTEGER
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS records (
    workspace TEXT NOT NULL,
    collection TEXT NOT NULL,
    id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    deleted INTEGER NOT NULL,
    data TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS records_by_key ON records (workspace, collection, id);
CREATE UNIQUE INDEX IF NOT EXISTS records_by_seq ON records (workspace, seq);
CREATE TABLE IF NOT EXISTS receipts (
    workspace TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    op_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    PRIMARY KEY (workspace, epoch, op_id)
) WITHOUT ROWID;
";

// The statements, named so that the tests can ask SQLite how it runs each
// of them.

const SELECT_WORKSPACE: &str = "
SELECT generation, cursor, receipt_epoch, receipt_floor, receipts_opened_ms
FROM workspaces WHERE workspace = ?1";

const SELECT_META: &str = "SELECT generation, cursor FROM workspaces WHERE workspace = ?1";

const SELECT_RECEIPT_EPOCH: &str = "SELECT receipt_epoch FROM workspaces WHERE workspace = ?1";

const UPSERT_WORKSPACE: &str = "
INSERT INTO workspaces
    (workspace, generation, cursor, receipt_epoch, receipt_floor, receipts_opened_ms)
VALUES (?1, ?2, ?3, ?4, ?5, ?6)
ON CONFLICT (workspace) DO UPDATE SET
    generation = ?2, cursor = ?3, receipt_epoch = ?4, receipt_floor = ?5,
    receipts_opened_ms = ?6";

const SELECT_RECORD: &str = "
SELECT seq, updated_at, deleted, data FROM records
WHERE workspace = ?1 AND collection = ?2 AND id = ?3";

const UPSERT_RECORD: &str = "
INSERT INTO records (workspace, collection, id, seq, updated_at, deleted, data)
VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
ON CONFLICT (workspace, collection, id) DO UPDATE SET
    seq = ?4, updated_at = ?5, deleted = ?6, data = ?7";

/// The changefeed. `INDEXED BY` pins the plan to the feed index: were the
/// index ever missing, the statement would fail instead of quietly
/// sorting a whole workspace for every pull.
const SELECT_CHANGES: &str = "
SELECT collection, id, seq, updated_at, deleted, data
FROM records INDEXED BY records_by_seq
WHERE workspace = ?1 AND seq > ?2
ORDER BY seq ASC LIMIT ?3";

/// Whether the feed holds anything beyond `?2`. Answered from the index
/// alone.
const SELECT_ANY_AFTER: &str = "
SELECT 1 FROM records INDEXED BY records_by_seq
WHERE workspace = ?1 AND seq > ?2 LIMIT 1";

const SELECT_LIVE: &str = "
SELECT collection, id, seq, updated_at, deleted, data
FROM records INDEXED BY records_by_key
WHERE workspace = ?1 AND deleted = 0";

const DELETE_RECORDS: &str = "DELETE FROM records WHERE workspace = ?1";

/// A receipt counts while it is in the current receipt generation or the
/// one before it. The newer of two is the one a later write stored.
const SELECT_RECEIPT: &str = "
SELECT seq FROM receipts
WHERE workspace = ?1 AND epoch IN (?2, ?3) AND op_id = ?4
ORDER BY epoch DESC LIMIT 1";

const UPSERT_RECEIPT: &str = "
INSERT INTO receipts (workspace, epoch, op_id, seq) VALUES (?1, ?2, ?3, ?4)
ON CONFLICT (workspace, epoch, op_id) DO UPDATE SET seq = ?4";

/// Remove up to `?3` receipts of generations before `?2`.
const SWEEP_RECEIPTS: &str = "
DELETE FROM receipts WHERE (workspace, epoch, op_id) IN (
    SELECT workspace, epoch, op_id FROM receipts
    WHERE workspace = ?1 AND epoch < ?2
    ORDER BY epoch, op_id LIMIT ?3
)";

const DELETE_RECEIPTS: &str = "DELETE FROM receipts WHERE workspace = ?1";

fn backend(e: impl std::fmt::Display) -> ServerStoreError {
    ServerStoreError::Backend(e.to_string())
}

/// The wall clock, in milliseconds since the Unix epoch.
type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

fn system_clock() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|since| u64::try_from(since.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}

/// The connections of one database.
struct Db {
    /// Read-only connections to the same file. Empty when the database has
    /// no WAL journal (in memory, or a filesystem that cannot hold one):
    /// reads then share the writer.
    ///
    /// Declared, and so dropped, before the writer. The last connection to
    /// leave a WAL database folds the log into the main file and removes
    /// it, which a read-only connection cannot do: the writer must be the
    /// one that closes last for a shutdown to leave a single tidy file.
    readers: Vec<Mutex<Connection>>,
    writer: Mutex<Connection>,
    /// Where a read that found every reader busy goes to wait, in turn.
    next_reader: AtomicUsize,
    /// The write-ahead log to keep in bounds. `None` when there is none:
    /// in memory, without a WAL journal, or opened read-only.
    wal: Option<Wal>,
}

/// The write-ahead log of a file database, and when to empty it.
struct Wal {
    /// The log file: the database's own name with `-wal` appended.
    path: PathBuf,
    /// The size past which the log is emptied (see [`WAL_LIMIT`]).
    limit: u64,
    /// How long an attempt waits for readers (see [`WAL_CHECKPOINT_WAIT`]).
    wait: Duration,
    /// The log is next emptied when it is larger than this. Normally the
    /// limit; raised for a while after an attempt that readers blocked.
    retry_above: AtomicU64,
}

/// A panic inside a store call unwinds through the transaction it was in,
/// which rolls it back: what the lock guards is still a sound connection.
/// Taking it over keeps one bad call from turning every later one into an
/// outage.
fn unpoisoned(locked: LockResult<MutexGuard<'_, Connection>>) -> MutexGuard<'_, Connection> {
    locked.unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl Db {
    fn writer(&self) -> MutexGuard<'_, Connection> {
        unpoisoned(self.writer.lock())
    }

    /// A connection to read from. Without readers that is the writer.
    /// With them it is a free reader if there is one, and otherwise the
    /// next reader in turn, waited for: never the writer.
    fn reader(&self) -> MutexGuard<'_, Connection> {
        if self.readers.is_empty() {
            return self.writer();
        }
        for reader in &self.readers {
            match reader.try_lock() {
                Ok(free) => return free,
                Err(TryLockError::Poisoned(poisoned)) => return poisoned.into_inner(),
                Err(TryLockError::WouldBlock) => {}
            }
        }
        let turn = self.next_reader.fetch_add(1, Ordering::Relaxed) % self.readers.len();
        unpoisoned(self.readers[turn].lock())
    }

    /// Empty the write-ahead log if it has outgrown its limit. Called by
    /// the writer after each write, with the writing connection in hand.
    ///
    /// Best effort: a log that could not be emptied this time is still a
    /// sound log, and the next write past the mark tries again.
    fn trim_wal(&self, writer: &Connection) {
        let Some(wal) = &self.wal else {
            return;
        };
        let Ok(size) = std::fs::metadata(&wal.path).map(|file| file.len()) else {
            return;
        };
        if size <= wal.retry_above.load(Ordering::Relaxed) {
            return;
        }
        // `TRUNCATE` copies every committed page into the database, waits
        // (through the busy handler) for the readers that still need the
        // log, and cuts the file to nothing. It answers one row; the first
        // column is 1 if a reader outlasted the wait.
        let _ = writer.busy_timeout(wal.wait);
        let emptied = writer.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            row.get::<_, i64>(0)
        });
        let _ = writer.busy_timeout(BUSY_TIMEOUT);
        match emptied {
            Ok(0) => wal.retry_above.store(wal.limit, Ordering::Relaxed),
            blocked => {
                // Not on every write from here on: each attempt makes all
                // writers wait. Again when the log has grown by half the
                // limit.
                wal.retry_above
                    .store(size.saturating_add(wal.limit / 2), Ordering::Relaxed);
                tracing::warn!(
                    wal_bytes = size,
                    outcome = ?blocked,
                    "the write-ahead log is over its limit and could not be emptied; \
                     a long-running read is holding it"
                );
            }
        }
    }
}

/// SQLite-backed server store. Clone-cheap (`Arc` inside): clones are
/// handles to the same database.
///
/// See the [crate docs](crate) for how it is put together and what to
/// keep in mind when running it.
#[derive(Clone)]
pub struct SqliteServerStore {
    db: Arc<Db>,
    /// `None` keeps every receipt.
    receipt_retention: Option<Duration>,
    clock: Clock,
}

impl SqliteServerStore {
    /// Open the server database at `path`, creating the file and schema if
    /// they do not exist. An existing database keeps every workspace as it
    /// was left: rows, tombstones, receipts, generations and changefeed
    /// positions, which is what lets replicas carry on with the cursors
    /// they hold after the server restarts.
    ///
    /// This does blocking file IO; call it during startup, or from
    /// `spawn_blocking` if that matters to you.
    ///
    /// # Errors
    ///
    /// [`ServerStoreError::Backend`] if the file cannot be opened or
    /// created (missing directory, permissions), is not a SQLite database,
    /// was written by a later layout than this build knows, or holds
    /// something other than a server database (it is then left untouched).
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ServerStoreError> {
        Self::open_with(path.as_ref(), WAL_LIMIT, WAL_CHECKPOINT_WAIT)
    }

    /// [`Self::open`], with the size the write-ahead log is kept under and
    /// how long emptying it waits for readers.
    fn open_with(
        path: &Path,
        wal_limit: u64,
        wal_wait: Duration,
    ) -> Result<Self, ServerStoreError> {
        let mut writer = Connection::open(path).map_err(backend)?;
        let wal = prepare_writer(&mut writer)?;
        let mut readers = Vec::new();
        let mut log = None;
        if wal {
            // The name SQLite resolved the path to, with the suffix it
            // gives the log.
            log = writer
                .path()
                .filter(|name| !name.is_empty())
                .map(|name| Wal {
                    path: PathBuf::from(format!("{name}-wal")),
                    limit: wal_limit,
                    wait: wal_wait,
                    retry_above: AtomicU64::new(wal_limit),
                });
            // The same URI handling as `Connection::open`, so that both
            // kinds of connection name the same file.
            let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
                | OpenFlags::SQLITE_OPEN_URI
                | OpenFlags::SQLITE_OPEN_NO_MUTEX;
            for _ in 0..READERS {
                let reader = Connection::open_with_flags(path, flags).map_err(backend)?;
                reader.busy_timeout(BUSY_TIMEOUT).map_err(backend)?;
                reader.set_prepared_statement_cache_capacity(STATEMENT_CACHE);
                readers.push(Mutex::new(reader));
            }
        }
        Ok(Self::from_connections(writer, readers, log))
    }

    /// Open an existing server database for reading, and change nothing
    /// about it: not its rows, not its journal mode, not a byte of the
    /// file. This is how to read a backup (see the [crate docs](crate)):
    /// it works on a file or a volume that is read-only, and it leaves a
    /// writable backup exactly as it was taken.
    ///
    /// Every read works as on any other handle. Every write fails with
    /// [`ServerStoreError::Backend`]. Do not hand such a store to a
    /// `SyncCore` that clients push to.
    ///
    /// ```no_run
    /// use conflux_server::ServerStore;
    /// use conflux_server_sqlite::SqliteServerStore;
    ///
    /// # async fn read(live: conflux_server::SyncCore<SqliteServerStore>) -> Result<(), Box<dyn std::error::Error>> {
    /// let backup = SqliteServerStore::open_read_only("backups/monday.db")?;
    /// let (records, _) = backup.snapshot("workspace").await?;
    /// live.restore("workspace", records).await?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// A backup made with `VACUUM INTO` opens this way wherever it lies.
    /// A file that is still in WAL mode (a copy made with the backup API,
    /// or with the server stopped) needs a directory SQLite can create
    /// its `-shm` file in.
    ///
    /// # Errors
    ///
    /// [`ServerStoreError::Backend`] if the file does not exist or cannot
    /// be read, or is not a server database of the layout this build
    /// reads.
    pub fn open_read_only(path: impl AsRef<Path>) -> Result<Self, ServerStoreError> {
        let flags = OpenFlags::SQLITE_OPEN_READ_ONLY
            | OpenFlags::SQLITE_OPEN_URI
            | OpenFlags::SQLITE_OPEN_NO_MUTEX;
        let conn = Connection::open_with_flags(path.as_ref(), flags).map_err(backend)?;
        conn.busy_timeout(BUSY_TIMEOUT).map_err(backend)?;
        conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE);
        if layout(&conn)? == Layout::Absent {
            return Err(backend("the file holds no server database"));
        }
        // One connection serves every call. It cannot write, so the calls
        // that would are answered by SQLite's own refusal.
        Ok(Self::from_connections(conn, Vec::new(), None))
    }

    /// A private in-memory database: the same schema and code paths as a
    /// file, gone when the last clone is dropped. For tests and examples.
    ///
    /// # Errors
    ///
    /// [`ServerStoreError::Backend`] if SQLite cannot allocate the
    /// database.
    pub fn open_in_memory() -> Result<Self, ServerStoreError> {
        let mut writer = Connection::open_in_memory().map_err(backend)?;
        prepare_writer(&mut writer)?;
        Ok(Self::from_connections(writer, Vec::new(), None))
    }

    fn from_connections(
        writer: Connection,
        readers: Vec<Mutex<Connection>>,
        wal: Option<Wal>,
    ) -> Self {
        Self {
            db: Arc::new(Db {
                readers,
                writer: Mutex::new(writer),
                next_reader: AtomicUsize::new(0),
                wal,
            }),
            receipt_retention: Some(DEFAULT_RECEIPT_RETENTION),
            clock: Arc::new(system_clock),
        }
    }

    /// Drop op receipts once they are older than `retention`, which bounds
    /// the space they take on a busy server (about a hundred bytes per
    /// applied op). Without this they are kept for
    /// [`DEFAULT_RECEIPT_RETENTION`], 30 days; [`Duration::MAX`] keeps
    /// every receipt for ever.
    ///
    /// The meaning is that of
    /// [`MemoryServerStore::with_receipt_retention`](conflux_server::MemoryServerStore::with_receipt_retention),
    /// and so is the advice on choosing a value: a receipt is recognised
    /// for at least `retention` and for at most twice that (longer only
    /// while its workspace receives no writes at all). A retry that
    /// arrives after its receipt is gone is merged again like a new op.
    ///
    /// Receipts live in two generations per workspace. A new receipt goes
    /// into the current one; once that has been open for a whole retention
    /// it becomes the previous one, and what was the previous one has aged
    /// out. Looking a receipt up is a few key lookups and never a scan, and
    /// no per-receipt timestamp is kept. Aged-out receipts stop being
    /// recognised at the turnover and are deleted from the file by the
    /// writes that follow it, a bounded number per write (a push of many
    /// ops is one write).
    ///
    /// The age of a generation is measured on the system's wall clock and
    /// kept in the file, so it carries across restarts. If the clock is
    /// set back, receipts are kept longer, never shorter.
    ///
    /// The retention belongs to the handle, not to the file: set it on the
    /// store you hand to `SyncCore`, every time the server starts.
    ///
    /// ```
    /// use conflux_server_sqlite::SqliteServerStore;
    /// use std::time::Duration;
    ///
    /// // Recognise retries for a week; forget older receipts.
    /// let store = SqliteServerStore::open_in_memory()
    ///     .unwrap()
    ///     .with_receipt_retention(Duration::from_secs(7 * 24 * 3600));
    /// # let _ = store;
    /// ```
    pub fn with_receipt_retention(mut self, retention: Duration) -> Self {
        self.receipt_retention = Some(retention).filter(|kept| *kept != Duration::MAX);
        self
    }

    /// Test seam: supply the wall clock (milliseconds since the Unix
    /// epoch) that receipt retention is measured on.
    pub fn with_clock(mut self, clock: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// The retention and the current time, or `None` to keep receipts for
    /// ever. Read before the call moves to the blocking pool.
    fn receipt_expiry(&self) -> Option<Expiry> {
        self.receipt_retention.map(|retention| Expiry {
            retention_ms: u64::try_from(retention.as_millis()).unwrap_or(u64::MAX),
            now_ms: (self.clock)(),
        })
    }

    /// Run `f` with the writing connection on the blocking pool. Every
    /// change to the database goes through here, one at a time.
    async fn write<T, F>(&self, f: F) -> Result<T, ServerStoreError>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T, ServerStoreError> + Send + 'static,
    {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || {
            let mut writer = db.writer();
            let done = f(&mut writer);
            db.trim_wal(&writer);
            done
        })
        .await
        .map_err(backend)?
    }

    /// Run `f` with a reading connection on the blocking pool.
    async fn read<T, F>(&self, f: F) -> Result<T, ServerStoreError>
    where
        T: Send + 'static,
        F: FnOnce(&mut Connection) -> Result<T, ServerStoreError> + Send + 'static,
    {
        let db = self.db.clone();
        tokio::task::spawn_blocking(move || f(&mut db.reader()))
            .await
            .map_err(backend)?
    }
}

/// What a database file turned out to hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Layout {
    /// Nothing at all: a new file, for this store to lay out.
    Absent,
    /// The tables of the layout this build reads and writes.
    Current,
}

/// Look at what a database holds, changing nothing.
///
/// # Errors
///
/// [`ServerStoreError::Backend`] if the file is not a SQLite database, was
/// written by a later layout, or belongs to something else.
fn layout(conn: &Connection) -> Result<Layout, ServerStoreError> {
    let version: i64 = conn
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .map_err(backend)?;
    match version {
        0 => {
            // Most SQLite files carry version 0, so the number alone does
            // not say "new". Only a file with nothing in it is ours to lay
            // out; adding our tables to someone else's database, and then
            // stamping a version on it, would be vandalism.
            let objects: i64 = conn
                .query_row("SELECT count(*) FROM sqlite_master", [], |row| row.get(0))
                .map_err(backend)?;
            if objects != 0 {
                return Err(backend(
                    "the file is a SQLite database that this store did not create \
                     (it has tables but no schema version); it was left untouched",
                ));
            }
            Ok(Layout::Absent)
        }
        SCHEMA_VERSION => {
            // The number alone could be another application's as well (a
            // replica file of `conflux-sqlite`, for one). Preparing a
            // statement on each table checks that the tables and columns
            // are this layout's, without reading a row.
            for statement in [SELECT_WORKSPACE, SELECT_RECORD, SELECT_RECEIPT] {
                conn.prepare(statement).map_err(|e| {
                    backend(format!(
                        "the file is not a Conflux server database ({e}); it was left untouched"
                    ))
                })?;
            }
            Ok(Layout::Current)
        }
        other => Err(backend(format!(
            "the database has schema version {other}; this build reads version {SCHEMA_VERSION}"
        ))),
    }
}

/// Set a new connection up for writing and bring the schema into being.
/// Returns whether the database runs with a WAL journal.
fn prepare_writer(conn: &mut Connection) -> Result<bool, ServerStoreError> {
    conn.busy_timeout(BUSY_TIMEOUT).map_err(backend)?;
    // Before anything is changed, the journal mode included: a file that
    // is not this store's is refused in the state it was found in.
    let found = layout(conn)?;
    // An in-memory database has no WAL and reports "memory"; a file on a
    // filesystem that cannot hold one keeps its rollback journal. Both
    // work, with every call on this one connection.
    let journal: String = conn
        .pragma_update_and_check(None, "journal_mode", "WAL", |row| row.get(0))
        .map_err(backend)?;
    conn.pragma_update(None, "synchronous", "FULL")
        .map_err(backend)?;
    // On macOS an ordinary `fsync` hands the data to the drive without
    // making it flush its cache, so `FULL` alone would not keep the
    // promise that a commit is on disk. These ask for the real thing, at
    // commit and at checkpoint. Elsewhere they change nothing.
    conn.pragma_update(None, "fullfsync", true)
        .map_err(backend)?;
    conn.pragma_update(None, "checkpoint_fullfsync", true)
        .map_err(backend)?;
    // When SQLite starts the log afresh by itself, it cuts the file back
    // to this size too. (Answers with the limit, hence the query.)
    conn.pragma_update_and_check(None, "journal_size_limit", WAL_LIMIT as i64, |row| {
        row.get::<_, i64>(0)
    })
    .map_err(backend)?;
    conn.set_prepared_statement_cache_capacity(STATEMENT_CACHE);

    if found == Layout::Absent {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(backend)?;
        // Looked at again under the write lock: another process may have
        // laid the file out since the first look.
        if layout(&tx)? == Layout::Absent {
            tx.execute_batch(SCHEMA).map_err(backend)?;
            tx.pragma_update(None, "user_version", SCHEMA_VERSION)
                .map_err(backend)?;
        }
        tx.commit().map_err(backend)?;
    }
    Ok(journal.eq_ignore_ascii_case("wal"))
}

/// A counter the store issues itself (a seq, a cursor, a generation), as
/// read from its column. These count up from small numbers, so a negative
/// one means the file was damaged.
fn counter(value: i64, what: &str) -> Result<u64, ServerStoreError> {
    u64::try_from(value).map_err(|_| backend(format!("the stored {what} is negative ({value})")))
}

/// The same counter on its way into a column.
fn stored(value: u64) -> i64 {
    // `next` refuses to count past `i64::MAX`, so this never truncates.
    value as i64
}

/// The retention in force for one write, and when that write happens.
#[derive(Clone, Copy)]
struct Expiry {
    retention_ms: u64,
    now_ms: u64,
}

/// One row of `workspaces`: a workspace's position and receipt bookkeeping.
struct Workspace {
    generation: u64,
    cursor: u64,
    /// The receipt generation new receipts are stored in.
    receipt_epoch: i64,
    /// No receipt of this workspace is in a generation before this one.
    /// While it trails `receipt_epoch - 1` there are aged-out receipts
    /// left to delete.
    receipt_floor: i64,
    /// When the current receipt generation was opened. `None` until its
    /// first receipt under a retention.
    receipts_opened_ms: Option<u64>,
}

/// A fresh workspace starts at generation 1 (0 marks never-synced client
/// work) with nothing in the changefeed.
impl Default for Workspace {
    fn default() -> Self {
        Self {
            generation: 1,
            cursor: 0,
            receipt_epoch: 0,
            receipt_floor: 0,
            receipts_opened_ms: None,
        }
    }
}

impl Workspace {
    /// The row as stored, or the fresh state if the workspace has never
    /// been written.
    fn load(conn: &Connection, workspace: &str) -> Result<Self, ServerStoreError> {
        let row = conn
            .prepare_cached(SELECT_WORKSPACE)
            .map_err(backend)?
            .query_row(params![workspace], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, Option<i64>>(4)?,
                ))
            })
            .optional()
            .map_err(backend)?;
        let Some((generation, cursor, receipt_epoch, receipt_floor, opened)) = row else {
            return Ok(Self::default());
        };
        Ok(Self {
            generation: counter(generation, "generation")?,
            cursor: counter(cursor, "cursor")?,
            receipt_epoch,
            receipt_floor,
            receipts_opened_ms: opened.map(|ms| ms as u64),
        })
    }

    fn save(&self, conn: &Connection, workspace: &str) -> Result<(), ServerStoreError> {
        conn.prepare_cached(UPSERT_WORKSPACE)
            .map_err(backend)?
            .execute(params![
                workspace,
                stored(self.generation),
                stored(self.cursor),
                self.receipt_epoch,
                self.receipt_floor,
                self.receipts_opened_ms.map(|ms| ms as i64),
            ])
            .map_err(backend)?;
        Ok(())
    }

    fn meta(&self) -> WorkspaceMeta {
        WorkspaceMeta {
            generation: self.generation,
            cursor: self.cursor,
        }
    }

    /// Issue the next changefeed seq.
    fn next_seq(&mut self) -> Result<u64, ServerStoreError> {
        self.cursor = next(self.cursor, "changefeed sequence")?;
        Ok(self.cursor)
    }

    /// Store `record` as the current version of its key, at the next seq.
    /// The superseded version leaves the feed with it: one row per record
    /// is the compaction.
    fn apply(
        &mut self,
        conn: &Connection,
        workspace: &str,
        record: &Record,
    ) -> Result<u64, ServerStoreError> {
        // Rows are kept as JSON text, and the parser that reads them back
        // stops at a depth the encoder does not. A payload past it would
        // be committed and then fail every read of its workspace. A push
        // never carries one (`SyncCore` refuses the op); this is for what
        // reaches the store by another way.
        if nests_deeper_than(&record.data, MAX_PAYLOAD_DEPTH) {
            return Err(backend(format!(
                "record {} is nested more than {MAX_PAYLOAD_DEPTH} levels deep; it was not stored",
                record.key()
            )));
        }
        let seq = self.next_seq()?;
        conn.prepare_cached(UPSERT_RECORD)
            .map_err(backend)?
            .execute(params![
                workspace,
                record.collection,
                record.id,
                stored(seq),
                record.updated_at as i64,
                record.deleted,
                serde_json::to_string(&record.data).map_err(backend)?,
            ])
            .map_err(backend)?;
        Ok(seq)
    }

    /// Get the workspace ready to take the receipts of one write: turn the
    /// receipt generations over if a retention is set and due, and delete
    /// some of what has aged out. Called once per transaction, before its
    /// first [`Self::add_receipt`], so that a push of many ops sweeps as
    /// much as a write of one.
    fn open_receipts(
        &mut self,
        conn: &Connection,
        workspace: &str,
        expiry: Option<Expiry>,
    ) -> Result<(), ServerStoreError> {
        let Some(Expiry {
            retention_ms,
            now_ms,
        }) = expiry
        else {
            return Ok(());
        };
        match self.receipts_opened_ms {
            None => self.receipts_opened_ms = Some(now_ms),
            Some(opened) => {
                // A clock that was set back reads as "just opened":
                // receipts are then kept longer, never dropped early.
                let open_for = now_ms.saturating_sub(opened);
                if open_for >= retention_ms {
                    // The current generation becomes the previous one.
                    // It took its last receipt less than one retention
                    // after it opened (a later one would have turned it
                    // over), so once two retentions have passed it has
                    // aged out as well: step past it too.
                    let steps = if open_for >= retention_ms.saturating_mul(2) {
                        2
                    } else {
                        1
                    };
                    self.receipt_epoch += steps;
                    self.receipts_opened_ms = Some(now_ms);
                }
            }
        }
        let oldest_kept = self.receipt_epoch - 1;
        if self.receipt_floor < oldest_kept {
            let removed = conn
                .prepare_cached(SWEEP_RECEIPTS)
                .map_err(backend)?
                .execute(params![workspace, oldest_kept, RECEIPT_SWEEP as i64])
                .map_err(backend)?;
            if removed < RECEIPT_SWEEP {
                self.receipt_floor = oldest_kept;
            }
        }
        Ok(())
    }

    /// Store a receipt in the current receipt generation.
    fn add_receipt(
        &self,
        conn: &Connection,
        workspace: &str,
        op_id: &str,
        seq: u64,
    ) -> Result<(), ServerStoreError> {
        conn.prepare_cached(UPSERT_RECEIPT)
            .map_err(backend)?
            .execute(params![workspace, self.receipt_epoch, op_id, seq as i64])
            .map_err(backend)?;
        Ok(())
    }
}

/// One step of a counter that must never wrap or leave SQLite's range.
fn next(value: u64, what: &str) -> Result<u64, ServerStoreError> {
    if value >= i64::MAX as u64 {
        return Err(backend(format!("the {what} is exhausted")));
    }
    Ok(value + 1)
}

/// A workspace's position, read without the receipt bookkeeping.
fn read_meta(conn: &Connection, workspace: &str) -> Result<WorkspaceMeta, ServerStoreError> {
    let row = conn
        .prepare_cached(SELECT_META)
        .map_err(backend)?
        .query_row(params![workspace], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
        })
        .optional()
        .map_err(backend)?;
    match row {
        Some((generation, cursor)) => Ok(WorkspaceMeta {
            generation: counter(generation, "generation")?,
            cursor: counter(cursor, "cursor")?,
        }),
        None => Ok(Workspace::default().meta()),
    }
}

/// Rebuild a record from its columns.
fn row_to_record(
    collection: String,
    id: String,
    seq: i64,
    updated_at: i64,
    deleted: bool,
    data: String,
) -> Result<Record, ServerStoreError> {
    Ok(Record {
        collection,
        id,
        data: serde_json::from_str(&data).map_err(backend)?,
        updated_at: updated_at as u64,
        deleted,
        seq: counter(seq, "seq")?,
    })
}

/// A row of `records` as its columns hold it, payload still as text.
struct Row {
    collection: String,
    id: String,
    seq: i64,
    updated_at: i64,
    deleted: bool,
    data: String,
}

/// Run a statement that selects `collection, id, seq, updated_at, deleted,
/// data` and collect the rows, in the statement's order.
///
/// The payloads are left as text on purpose. Parsing them is most of the
/// work of a large read, and it is done by [`decode`] after the read
/// transaction has ended: a transaction that is open for less time holds
/// the write-ahead log for less time.
fn read_rows(
    conn: &Connection,
    sql: &str,
    params: impl rusqlite::Params,
) -> Result<Vec<Row>, ServerStoreError> {
    let mut stmt = conn.prepare_cached(sql).map_err(backend)?;
    let rows = stmt
        .query_map(params, |row| {
            Ok(Row {
                collection: row.get(0)?,
                id: row.get(1)?,
                seq: row.get(2)?,
                updated_at: row.get(3)?,
                deleted: row.get(4)?,
                data: row.get(5)?,
            })
        })
        .map_err(backend)?;
    rows.collect::<Result<_, _>>().map_err(backend)
}

/// Turn rows into records, in order.
fn decode(rows: Vec<Row>) -> Result<Vec<Record>, ServerStoreError> {
    rows.into_iter()
        .map(|row| {
            row_to_record(
                row.collection,
                row.id,
                row.seq,
                row.updated_at,
                row.deleted,
                row.data,
            )
        })
        .collect()
}

#[async_trait]
impl ServerStore for SqliteServerStore {
    async fn meta(&self, workspace: &str) -> Result<WorkspaceMeta, ServerStoreError> {
        let workspace = workspace.to_string();
        self.read(move |conn| read_meta(conn, &workspace)).await
    }

    async fn get(
        &self,
        workspace: &str,
        collection: &str,
        id: &str,
    ) -> Result<Option<Record>, ServerStoreError> {
        let (workspace, collection, id) = (
            workspace.to_string(),
            collection.to_string(),
            id.to_string(),
        );
        self.read(move |conn| {
            conn.prepare_cached(SELECT_RECORD)
                .map_err(backend)?
                .query_row(params![workspace, collection, id], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, bool>(2)?,
                        row.get::<_, String>(3)?,
                    ))
                })
                .optional()
                .map_err(backend)?
                .map(|(seq, updated_at, deleted, data)| {
                    row_to_record(collection, id, seq, updated_at, deleted, data)
                })
                .transpose()
        })
        .await
    }

    async fn apply(&self, workspace: &str, record: Record) -> Result<u64, ServerStoreError> {
        let workspace = workspace.to_string();
        self.write(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(backend)?;
            let mut ws = Workspace::load(&tx, &workspace)?;
            let seq = ws.apply(&tx, &workspace, &record)?;
            ws.save(&tx, &workspace)?;
            tx.commit().map_err(backend)?;
            Ok(seq)
        })
        .await
    }

    async fn op_receipt(
        &self,
        workspace: &str,
        op_id: &str,
    ) -> Result<Option<u64>, ServerStoreError> {
        let (workspace, op_id) = (workspace.to_string(), op_id.to_string());
        self.read(move |conn| {
            // A workspace that was never written has no receipts.
            let epoch: Option<i64> = conn
                .prepare_cached(SELECT_RECEIPT_EPOCH)
                .map_err(backend)?
                .query_row(params![workspace], |row| row.get(0))
                .optional()
                .map_err(backend)?;
            let Some(epoch) = epoch else {
                return Ok(None);
            };
            let seq: Option<i64> = conn
                .prepare_cached(SELECT_RECEIPT)
                .map_err(backend)?
                .query_row(params![workspace, epoch, epoch - 1, op_id], |row| {
                    row.get(0)
                })
                .optional()
                .map_err(backend)?;
            Ok(seq.map(|seq| seq as u64))
        })
        .await
    }

    async fn record_receipt(
        &self,
        workspace: &str,
        op_id: &str,
        seq: u64,
    ) -> Result<(), ServerStoreError> {
        let (workspace, op_id) = (workspace.to_string(), op_id.to_string());
        let expiry = self.receipt_expiry();
        self.write(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(backend)?;
            let mut ws = Workspace::load(&tx, &workspace)?;
            ws.open_receipts(&tx, &workspace, expiry)?;
            ws.add_receipt(&tx, &workspace, &op_id, seq)?;
            ws.save(&tx, &workspace)?;
            tx.commit().map_err(backend)
        })
        .await
    }

    async fn changes_since(
        &self,
        workspace: &str,
        since: u64,
        limit: usize,
    ) -> Result<ChangePage, ServerStoreError> {
        // No seq is ever this large, so nothing lies beyond such a cursor.
        // It is handed back as it came: never lower than the client sent.
        let Ok(after) = i64::try_from(since) else {
            return Ok(ChangePage {
                changes: Vec::new(),
                cursor: since,
                has_more: false,
            });
        };
        let page = i64::try_from(limit).unwrap_or(i64::MAX);
        let workspace = workspace.to_string();
        self.read(move |conn| {
            // One read transaction: the rows and the high-water mark are
            // those of a single instant. Read apart, a write landing in
            // between would let the cursor vouch for a row this page does
            // not contain, and the client would never fetch it.
            let tx = conn.transaction().map_err(backend)?;
            let rows = read_rows(&tx, SELECT_CHANGES, params![workspace, after, page])?;
            let last = match rows.last() {
                Some(row) => counter(row.seq, "seq")?,
                None => since,
            };
            // A page that came back full may have rows behind it. The
            // index says so without reading one: fetching a row too many
            // to find out could mean half a megabyte of payload, read and
            // thrown away on every page.
            let has_more = rows.len() >= limit
                && tx
                    .prepare_cached(SELECT_ANY_AFTER)
                    .map_err(backend)?
                    .exists(params![workspace, stored(last)])
                    .map_err(backend)?;
            // A full page can only vouch for what it returned. The final
            // page vouches for everything up to the high-water mark, which
            // lies beyond the last row whenever the page is empty (nothing
            // new, or a restore that left the workspace empty).
            let cursor = if has_more {
                last
            } else {
                read_meta(&tx, &workspace)?.cursor.max(since)
            };
            // Everything that had to be read at one instant has been.
            drop(tx);
            Ok(ChangePage {
                changes: decode(rows)?,
                cursor,
                has_more,
            })
        })
        .await
    }

    async fn snapshot(
        &self,
        workspace: &str,
    ) -> Result<(Vec<Record>, WorkspaceMeta), ServerStoreError> {
        let workspace = workspace.to_string();
        self.read(move |conn| {
            // One read transaction, for the same reason as in
            // `changes_since`: the cursor must be the one the rows were
            // read at.
            let tx = conn.transaction().map_err(backend)?;
            let rows = read_rows(&tx, SELECT_LIVE, params![workspace])?;
            let meta = read_meta(&tx, &workspace)?;
            drop(tx);
            Ok((decode(rows)?, meta))
        })
        .await
    }

    async fn replace_all(
        &self,
        workspace: &str,
        records: Vec<Record>,
    ) -> Result<WorkspaceMeta, ServerStoreError> {
        let workspace = workspace.to_string();
        self.write(move |conn| {
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(backend)?;
            let mut ws = Workspace::load(&tx, &workspace)?;
            tx.prepare_cached(DELETE_RECORDS)
                .map_err(backend)?
                .execute(params![workspace])
                .map_err(backend)?;
            // Pre-restore receipts would answer "already applied" for work
            // the restore just discarded; clearing them is what lets
            // clients replay it.
            tx.prepare_cached(DELETE_RECEIPTS)
                .map_err(backend)?
                .execute(params![workspace])
                .map_err(backend)?;
            ws.receipt_floor = ws.receipt_epoch;
            ws.receipts_opened_ms = None;
            ws.generation = next(ws.generation, "generation")?;
            // The cursor is deliberately left alone: restored rows continue
            // the old numbering, so every existing cursor is behind them.
            for record in &records {
                ws.apply(&tx, &workspace, record)?;
            }
            ws.save(&tx, &workspace)?;
            tx.commit().map_err(backend)?;
            Ok(ws.meta())
        })
        .await
    }

    async fn apply_with_receipt(
        &self,
        workspace: &str,
        record: Record,
        op_id: &str,
    ) -> Result<u64, ServerStoreError> {
        let (workspace, op_id) = (workspace.to_string(), op_id.to_string());
        let expiry = self.receipt_expiry();
        self.write(move |conn| {
            // One transaction: no reader, and no failure, can come between
            // the row and its receipt.
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(backend)?;
            let mut ws = Workspace::load(&tx, &workspace)?;
            let seq = ws.apply(&tx, &workspace, &record)?;
            ws.open_receipts(&tx, &workspace, expiry)?;
            ws.add_receipt(&tx, &workspace, &op_id, seq)?;
            ws.save(&tx, &workspace)?;
            tx.commit().map_err(backend)?;
            Ok(seq)
        })
        .await
    }

    async fn apply_batch(
        &self,
        workspace: &str,
        writes: Vec<(Record, String)>,
    ) -> Result<Vec<u64>, ServerStoreError> {
        let workspace = workspace.to_string();
        let expiry = self.receipt_expiry();
        self.write(move |conn| {
            // One transaction for the whole push: one commit, one `fsync`,
            // whatever the number of ops. A failure part-way leaves no
            // trace of any of them, and the client's retry applies them
            // all.
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(backend)?;
            let mut ws = Workspace::load(&tx, &workspace)?;
            // Once for the push, not once per op: the time is the same for
            // all of them, and so is the bound on what one write sweeps.
            ws.open_receipts(&tx, &workspace, expiry)?;
            let mut seqs = Vec::with_capacity(writes.len());
            for (record, op_id) in &writes {
                let seq = ws.apply(&tx, &workspace, record)?;
                ws.add_receipt(&tx, &workspace, op_id, seq)?;
                seqs.push(seq);
            }
            ws.save(&tx, &workspace)?;
            tx.commit().map_err(backend)?;
            Ok(seqs)
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const WS: &str = "ws";

    fn record(id: &str, version: u64) -> Record {
        Record {
            collection: "tasks".into(),
            id: id.into(),
            data: json!({ "version": version }),
            updated_at: version,
            deleted: false,
            seq: 0,
        }
    }

    fn file_store() -> (SqliteServerStore, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteServerStore::open(dir.path().join("server.db")).unwrap();
        (store, dir)
    }

    /// Run `calls` against the store from a thread of its own and hand
    /// back what it returns, failing if it does not come back: the calls
    /// were made to wait for something the test is holding.
    fn from_another_thread<T, F, Fut>(store: &SqliteServerStore, blocked_by: &str, calls: F) -> T
    where
        T: Send + 'static,
        F: FnOnce(SqliteServerStore) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = T>,
    {
        let (done, finished) = std::sync::mpsc::channel();
        let store = store.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            done.send(runtime.block_on(calls(store))).unwrap();
        });
        finished
            .recv_timeout(Duration::from_secs(10))
            .unwrap_or_else(|_| panic!("the calls were blocked by {blocked_by}"))
    }

    // ----- connections -----

    #[test]
    fn a_file_database_runs_in_wal_mode_with_full_sync_and_its_own_readers() {
        let (store, _dir) = file_store();
        assert_eq!(store.db.readers.len(), READERS);

        let writer = store.db.writer();
        let journal: String = writer
            .pragma_query_value(None, "journal_mode", |row| row.get(0))
            .unwrap();
        assert_eq!(journal, "wal");
        // 2 is FULL: the commit is on disk before the call returns.
        let synchronous: i64 = writer
            .pragma_query_value(None, "synchronous", |row| row.get(0))
            .unwrap();
        assert_eq!(synchronous, 2);
        let version: i64 = writer
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, SCHEMA_VERSION);
        // Where a plain `fsync` stops short of the platter (macOS), the
        // full one is asked for, at commit and at checkpoint.
        for pragma in ["fullfsync", "checkpoint_fullfsync"] {
            let on: i64 = writer
                .pragma_query_value(None, pragma, |row| row.get(0))
                .unwrap();
            assert_eq!(on, 1, "{pragma}");
        }
        let log_limit: i64 = writer
            .pragma_query_value(None, "journal_size_limit", |row| row.get(0))
            .unwrap();
        assert_eq!(log_limit as u64, WAL_LIMIT);
        drop(writer);
        assert_eq!(
            store.db.wal.as_ref().map(|wal| wal.path.clone()),
            Some(_dir.path().join("server.db-wal"))
        );

        // Nothing can be written through a reader, whatever the code does.
        let reader = store.db.reader();
        assert!(reader.execute("DELETE FROM records", []).is_err());
    }

    #[test]
    fn an_in_memory_database_reads_through_its_one_connection() {
        let store = SqliteServerStore::open_in_memory().unwrap();
        assert!(store.db.readers.is_empty());
        let synchronous: i64 = store
            .db
            .reader()
            .pragma_query_value(None, "synchronous", |row| row.get(0))
            .unwrap();
        assert_eq!(synchronous, 2);
    }

    #[test]
    fn reads_do_not_wait_for_the_writer() {
        // Hold the writing connection (as a large restore would) and read
        // from a second thread. Were reads to go through the writer, that
        // thread would never finish.
        let (store, _dir) = file_store();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            store.apply(WS, record("a", 1)).await.unwrap();
            store
                .apply_with_receipt(WS, record("b", 1), "op-1")
                .await
                .unwrap();
        });

        let writing = store.db.writer();
        let seen = from_another_thread(&store, "the writer", |store| async move {
            let meta = store.meta(WS).await.unwrap();
            let row = store.get(WS, "tasks", "a").await.unwrap();
            let receipt = store.op_receipt(WS, "op-1").await.unwrap();
            let page = store.changes_since(WS, 0, 10).await.unwrap();
            let (records, _) = store.snapshot(WS).await.unwrap();
            (
                meta.cursor,
                row.is_some(),
                receipt,
                page.changes.len(),
                records.len(),
            )
        });
        assert_eq!(seen, (2, true, Some(2), 2, 2));
        drop(writing);
    }

    #[test]
    fn readers_do_not_wait_for_each_other() {
        // All readers but one are busy; a read still gets through.
        let (store, _dir) = file_store();
        let busy: Vec<_> = store.db.readers[..READERS - 1]
            .iter()
            .map(|reader| reader.lock().unwrap())
            .collect();
        let cursor = from_another_thread(&store, "another reader", |store| async move {
            store.meta(WS).await.unwrap().cursor
        });
        assert_eq!(cursor, 0);
        drop(busy);
    }

    #[tokio::test]
    async fn a_panic_inside_a_call_does_not_take_the_store_down() {
        let store = SqliteServerStore::open_in_memory().unwrap();
        store.apply(WS, record("a", 1)).await.unwrap();

        // A bug strikes half-way through a write...
        let outcome: Result<(), ServerStoreError> = store
            .write(|conn| {
                let tx = conn
                    .transaction_with_behavior(TransactionBehavior::Immediate)
                    .map_err(backend)?;
                tx.execute("DELETE FROM records", []).map_err(backend)?;
                panic!("injected panic");
            })
            .await;
        assert!(matches!(outcome, Err(ServerStoreError::Backend(_))));

        // ...its transaction is rolled back, and the next call is served.
        assert!(store.get(WS, "tasks", "a").await.unwrap().is_some());
        assert_eq!(store.apply(WS, record("b", 1)).await.unwrap(), 2);
    }

    // ----- query plans -----

    /// How SQLite runs a statement, one line per step.
    fn plan(conn: &Connection, sql: &str, params: impl rusqlite::Params) -> Vec<String> {
        let mut stmt = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
        let steps = stmt
            .query_map(params, |row| row.get::<_, String>(3))
            .unwrap();
        steps.map(|step| step.unwrap()).collect()
    }

    #[test]
    fn every_statement_a_request_runs_is_an_index_search() {
        let store = SqliteServerStore::open_in_memory().unwrap();
        let conn = store.db.writer();
        let plans = [
            ("workspace", plan(&conn, SELECT_WORKSPACE, params![WS])),
            ("meta", plan(&conn, SELECT_META, params![WS])),
            (
                "receipt epoch",
                plan(&conn, SELECT_RECEIPT_EPOCH, params![WS]),
            ),
            (
                "record",
                plan(&conn, SELECT_RECORD, params![WS, "tasks", "a"]),
            ),
            ("changes", plan(&conn, SELECT_CHANGES, params![WS, 0, 10])),
            ("any after", plan(&conn, SELECT_ANY_AFTER, params![WS, 0])),
            ("snapshot", plan(&conn, SELECT_LIVE, params![WS])),
            (
                "receipt",
                plan(&conn, SELECT_RECEIPT, params![WS, 1, 0, "op"]),
            ),
            ("sweep", plan(&conn, SWEEP_RECEIPTS, params![WS, 1, 10])),
            ("restore: records", plan(&conn, DELETE_RECORDS, params![WS])),
            (
                "restore: receipts",
                plan(&conn, DELETE_RECEIPTS, params![WS]),
            ),
        ];
        for (name, steps) in &plans {
            assert!(!steps.is_empty(), "{name}: no plan");
            for step in steps {
                // `SCAN` is a walk over a whole table or index.
                assert!(!step.starts_with("SCAN"), "{name} scans: {steps:?}");
            }
        }

        // The changefeed walks its own index in order: no sorting step.
        let changes = &plans.iter().find(|(name, _)| *name == "changes").unwrap().1;
        assert!(changes
            .iter()
            .any(|step| step.contains("records_by_seq (workspace=? AND seq>?)")));
        assert!(!changes.iter().any(|step| step.contains("TEMP B-TREE")));
        // A receipt is found by its whole key.
        let receipt = &plans.iter().find(|(name, _)| *name == "receipt").unwrap().1;
        assert!(receipt
            .iter()
            .any(|step| step.contains("PRIMARY KEY (workspace=? AND epoch=? AND op_id=?)")));
    }

    // ----- counters -----

    #[tokio::test]
    async fn a_batch_that_fails_part_way_leaves_nothing_behind() {
        let (store, _dir) = file_store();
        store.apply("ws", record("before", 1)).await.unwrap();
        // Room for one more seq and no further: the second write of the
        // batch has no number to take.
        let brink = i64::MAX - 1;
        store
            .db
            .writer()
            .execute("UPDATE workspaces SET cursor = ?1", params![brink])
            .unwrap();

        let failed = store
            .apply_batch(
                "ws",
                vec![
                    (record("a", 1), "op-1".to_string()),
                    (record("b", 1), "op-2".to_string()),
                    (record("c", 1), "op-3".to_string()),
                ],
            )
            .await;
        assert!(
            matches!(&failed, Err(ServerStoreError::Backend(why)) if why.contains("exhausted")),
            "{failed:?}"
        );

        // Not the write that fitted, nor its receipt, nor the counter.
        assert_eq!(store.get("ws", "tasks", "a").await.unwrap(), None);
        assert_eq!(store.op_receipt("ws", "op-1").await.unwrap(), None);
        assert_eq!(store.meta("ws").await.unwrap().cursor, brink as u64);
        assert_eq!(store.snapshot("ws").await.unwrap().0.len(), 1);
        // And the store is not left holding a transaction open.
        assert_eq!(
            store
                .apply_with_receipt("ws", record("a", 1), "op-1")
                .await
                .unwrap(),
            i64::MAX as u64
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reader_sees_a_batch_whole_or_not_at_all() {
        const BATCH: u64 = 40;
        let (store, _dir) = file_store();
        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let watcher = {
            let (store, done) = (store.clone(), done.clone());
            tokio::spawn(async move {
                let mut seen = Vec::new();
                while !done.load(Ordering::SeqCst) {
                    seen.push(store.meta("ws").await.unwrap().cursor);
                }
                seen
            })
        };
        for round in 0..25 {
            let writes = (0..BATCH)
                .map(|n| (record(&format!("t{n}"), round), format!("op-{round}-{n}")))
                .collect();
            store.apply_batch("ws", writes).await.unwrap();
        }
        done.store(true, Ordering::SeqCst);
        // Every position a reader caught was between two batches.
        for cursor in watcher.await.unwrap() {
            assert_eq!(cursor % BATCH, 0, "a reader saw a batch half written");
        }
        assert_eq!(store.meta("ws").await.unwrap().cursor, 25 * BATCH);
    }

    #[test]
    fn a_counter_stops_rather_than_wrapping() {
        assert_eq!(next(0, "seq").unwrap(), 1);
        assert_eq!(next(i64::MAX as u64 - 1, "seq").unwrap(), i64::MAX as u64);
        assert!(next(i64::MAX as u64, "seq").is_err());
        assert!(next(u64::MAX, "seq").is_err());

        assert_eq!(counter(7, "seq").unwrap(), 7);
        assert!(counter(-1, "seq").is_err());
    }

    // ----- the write-ahead log -----

    /// A record with about `kib` KiB of payload.
    fn bulky(id: usize, kib: usize) -> Record {
        Record {
            collection: "tasks".into(),
            id: format!("t{id}"),
            data: json!({ "body": "x".repeat(kib * 1024) }),
            updated_at: 1,
            deleted: false,
            seq: 0,
        }
    }

    fn file_len(path: &Path) -> u64 {
        std::fs::metadata(path).map(|file| file.len()).unwrap_or(0)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_log_stays_in_bounds_on_a_server_whose_reads_never_stop() {
        const LIMIT: u64 = 512 * 1024;
        // Reads here always end, so emptying the log can always succeed;
        // the wait is made long enough that it never gives up first,
        // however slowly the machine runs the readers. What is measured
        // below then depends on what the store does and not on timing.
        // (Giving up is the next test.)
        const PATIENT: Duration = Duration::from_secs(600);
        let dir = tempfile::tempdir().unwrap();
        let store =
            SqliteServerStore::open_with(&dir.path().join("server.db"), LIMIT, PATIENT).unwrap();
        let log = dir.path().join("server.db-wal");

        // Enough rows that reading them all takes a moment.
        let seed = (0..2_000)
            .map(|n| (bulky(n, 1), format!("seed-{n}")))
            .collect();
        store.apply_batch(WS, seed).await.unwrap();

        // More readers than reading connections, each starting its next
        // snapshot as soon as the last is done: at every instant some read
        // transaction is open, so SQLite never finds the quiet moment in
        // which it would start the log afresh by itself.
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let readers: Vec<_> = (0..READERS * 2)
            .map(|_| {
                let (store, stop) = (store.clone(), stop.clone());
                tokio::spawn(async move {
                    let mut snapshots = 0u32;
                    while !stop.load(Ordering::Relaxed) {
                        let (records, _) = store.snapshot(WS).await.unwrap();
                        assert_eq!(records.len(), 2_000);
                        snapshots += 1;
                    }
                    snapshots
                })
            })
            .collect();

        // Some 16 MiB of pages through the log, a push at a time.
        let mut largest = 0;
        for round in 0..200 {
            let writes = (0..20)
                .map(|n| (bulky((round * 20 + n) % 2_000, 2), format!("w-{round}-{n}")))
                .collect();
            store.apply_batch(WS, writes).await.unwrap();
            largest = largest.max(file_len(&log));
        }
        stop.store(true, Ordering::Relaxed);
        for reader in readers {
            assert!(reader.await.unwrap() > 0);
        }

        // After every push the log was either within its limit or had
        // just been emptied. (Left alone, it ends this test at nearly ten
        // times the limit.)
        assert!(
            largest <= LIMIT,
            "the log reached {largest} bytes against a limit of {LIMIT}"
        );
        // Nothing was lost to the housekeeping.
        assert_eq!(store.meta(WS).await.unwrap().cursor, 2_000 + 200 * 20);
        let (records, _) = store.snapshot(WS).await.unwrap();
        assert_eq!(records.len(), 2_000);
    }

    #[tokio::test]
    async fn a_reader_that_will_not_let_go_delays_the_trim_without_stopping_writes() {
        const LIMIT: u64 = 64 * 1024;
        // A short wait: this reader is not going to let go, and nothing
        // below depends on how long giving up takes.
        const WAIT: Duration = Duration::from_millis(50);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.db");
        let store = SqliteServerStore::open_with(&path, LIMIT, WAIT).unwrap();
        let log = dir.path().join("server.db-wal");
        let wal = store.db.wal.as_ref().unwrap();
        store.apply(WS, bulky(0, 1)).await.unwrap();

        // Something outside the store holds a read transaction open: a
        // backup in progress, or a tool someone left in a transaction.
        let outside = Connection::open(&path).unwrap();
        outside.execute_batch("BEGIN").unwrap();
        let rows: i64 = outside
            .query_row("SELECT count(*) FROM records", [], |row| row.get(0))
            .unwrap();
        assert_eq!(rows, 1);

        // The write that takes the log past its limit tries to empty it,
        // waits, and gives up. The write itself is done.
        let batch = |name: &str| -> Vec<(Record, String)> {
            (0..10)
                .map(|n| (bulky(n, 20), format!("{name}-{n}")))
                .collect()
        };
        store.apply_batch(WS, batch("first")).await.unwrap();
        let blocked_at = file_len(&log);
        assert!(blocked_at > LIMIT);
        let retry_above = wal.retry_above.load(Ordering::Relaxed);
        assert!(retry_above >= blocked_at + LIMIT / 2);
        // The writes that follow are not made to wait for it again: no
        // attempt is made (one would have moved the mark, up or down).
        store.apply(WS, bulky(1, 1)).await.unwrap();
        assert_eq!(wal.retry_above.load(Ordering::Relaxed), retry_above);
        assert_eq!(store.meta(WS).await.unwrap().cursor, 12);

        // ...and once the reader is gone, the next write past the mark
        // empties the log, and the mark is back at the limit.
        outside.execute_batch("COMMIT").unwrap();
        store.apply_batch(WS, batch("second")).await.unwrap();
        assert_eq!(file_len(&log), 0);
        assert_eq!(wal.retry_above.load(Ordering::Relaxed), LIMIT);
        assert_eq!(store.meta(WS).await.unwrap().cursor, 22);
    }

    #[test]
    fn a_database_without_a_log_has_none_to_trim() {
        let store = SqliteServerStore::open_in_memory().unwrap();
        assert!(store.db.wal.is_none());
        // Harmless to ask.
        store.db.trim_wal(&store.db.writer());
    }
}
