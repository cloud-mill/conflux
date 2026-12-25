//! The client-side storage contract.
//!
//! A [`LocalStore`] persists three things for one replica: the record cache,
//! the outbox of queued local mutations, and sync metadata (cursor,
//! generation, client id), plus the local recovery log. Implementations
//! must make the methods documented as atomic genuinely atomic (one
//! transaction): crash-safe write capture is the foundation the engine's
//! guarantees stand on.
//!
//! Concurrency: the engine is the *only* writer. Reads may happen from any
//! thread (the app reading records), so implementations need interior
//! mutability, but they never need to arbitrate concurrent writers. The
//! corollary is an operational rule: never run two engines over one store
//! (two processes on one database file, say). Nothing detects it, and the
//! outbox invariants below stop holding.
//!
//! Outbox invariant maintained by [`LocalStore::apply_local`]: per record,
//! at most one queued (non-inflight) op, which is always the record's last.
//! Ops marked in-flight are frozen: they have been sent at least once, so
//! their op id may already be receipted server-side and their payload must
//! never change (an op id is only interchangeable with its exact payload).
//!
//! # Implementing a store
//!
//! Two implementations ship with Conflux and are the reference for
//! behavior the prose leaves open: `MemoryStore` in `conflux-client`
//! (about two hundred lines, the easiest to read) and `SqliteStore` in
//! `conflux-sqlite` (one SQL transaction per atomic method). The contract
//! tests in `conflux-sqlite/tests/contract.rs` run one generic suite
//! against both; point it at a new implementation to check it the same
//! way.
//!
//! Records the store hands back never have `deleted` set: a tombstone
//! written through any method removes the row instead of storing it.
//!
//! The four methods for staging a snapshot are optional. Implement them
//! when the store keeps its records somewhere larger than memory, so that
//! a replica can adopt a workspace it could not hold in memory at once.

use crate::types::{Operation, Record, RecordKey, RecoveryEntry, SyncMeta};
use async_trait::async_trait;
use serde_json::Value;

/// A queued op plus its in-flight (frozen) marker.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingOp {
    /// The queued mutation, exactly as it will be (or was) sent.
    pub op: Operation,
    /// Sent at least once with unknown outcome. Frozen: never coalesced,
    /// rewritten, or restamped except for generation rebase.
    pub inflight: bool,
}

/// A local store failure. The engine never interprets these: a failed
/// capture is returned to the caller, and a failure inside a sync cycle
/// abandons that step until the next cycle.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// The storage backend failed (IO error, corrupt row, poisoned lock);
    /// the message is backend-specific and meant for logs.
    #[error("store backend error: {0}")]
    Backend(String),
}

/// Client-side persistence for one replica.
///
/// See the [module docs](self) for the concurrency model and the outbox
/// invariant every implementation must uphold.
#[async_trait]
pub trait LocalStore: Send + Sync + 'static {
    // ----- records -----

    /// One record of the replica, or `None` if it does not exist locally
    /// (never written, or deleted).
    async fn get_record(&self, collection: &str, id: &str) -> Result<Option<Record>, StoreError>;

    /// All live records of a collection, in no particular order.
    async fn list_records(&self, collection: &str) -> Result<Vec<Record>, StoreError>;

    /// Write a record locally without queueing anything (remote overlay and
    /// merge paths). A record with `deleted = true` removes the row.
    async fn put_record(&self, record: &Record) -> Result<(), StoreError>;

    /// Apply remote changes and advance the pull cursor in ONE atomic step:
    /// rows and the boundary that describes them commit together or not at
    /// all. Records with `deleted = true` remove rows.
    ///
    /// Atomicity is what makes the cursor trustworthy. Were the cursor to
    /// commit without its rows, those changes would be skipped forever; the
    /// reverse merely re-applies them, which is harmless.
    async fn apply_remote(&self, changes: &[Record], cursor: u64) -> Result<(), StoreError>;

    /// Replace the record cache from a snapshot; records, cursor and
    /// generation commit together. The outbox and the recovery log are
    /// preserved (the engine overlays and rebases pending work itself).
    async fn replace_with_snapshot(
        &self,
        records: &[Record],
        generation: u64,
        cursor: u64,
    ) -> Result<(), StoreError>;

    // ----- outbox -----

    /// Capture a local mutation: write the record (or remove it, for a
    /// tombstone) and queue the op in ONE atomic step. If the record's last
    /// pending op is not in-flight, coalesce: replace that op's kind, data,
    /// stamp and generation in place (keeping its op id and queue position)
    /// instead of appending.
    ///
    /// Keeping the id and position is deliberate: the op has never been
    /// sent, so nothing outside the store knows its id yet, and holding its
    /// place keeps the queue in the order the user first touched each
    /// record.
    async fn apply_local(&self, record: &Record, op: &Operation) -> Result<(), StoreError>;

    /// Queued ops in FIFO order, up to `limit`.
    async fn pending_ops(&self, limit: usize) -> Result<Vec<PendingOp>, StoreError>;

    /// How many ops are queued, in-flight ones included.
    async fn pending_count(&self) -> Result<usize, StoreError>;

    /// Record keys that currently have queued work.
    async fn pending_keys(&self) -> Result<Vec<RecordKey>, StoreError>;

    /// Freeze ops about to be sent (see [`PendingOp::inflight`]). Must be
    /// durable before the push leaves: the mark is what stops a later edit
    /// from rewriting a payload the server may already hold a receipt for.
    async fn mark_inflight(&self, op_ids: &[String]) -> Result<(), StoreError>;

    /// Remove acknowledged (applied, skipped, or refused) ops. Unknown ids
    /// are ignored.
    async fn remove_ops(&self, op_ids: &[String]) -> Result<(), StoreError>;

    /// Restamp queued ops onto a new generation (restore rebase). Applies
    /// to in-flight ops too: a generation-fenced request was rejected
    /// whole, so nothing from it can have been receipted.
    async fn set_op_generations(
        &self,
        op_ids: &[String],
        generation: u64,
    ) -> Result<(), StoreError>;

    /// Rewrite a queued (never in-flight) op's payload after a client-side
    /// merge. Fails if the op is in flight; an unknown id is a no-op.
    async fn rewrite_op(&self, op_id: &str, data: Value, updated_at: u64)
        -> Result<(), StoreError>;

    // ----- metadata and recovery -----

    /// The replica's identity and sync position. A fresh store reports a
    /// newly generated `client_id` with `since` and `generation` both 0;
    /// the id must then stay the same for the life of the store.
    async fn meta(&self) -> Result<SyncMeta, StoreError>;

    /// Overwrite the metadata wholesale. The engine never calls this (it
    /// advances the cursor and generation through [`Self::apply_remote`]
    /// and [`Self::replace_with_snapshot`], atomically with the rows they
    /// describe); it exists for provisioning, migration and test tooling.
    async fn set_meta(&self, meta: &SyncMeta) -> Result<(), StoreError>;

    /// Append an entry to the recovery log.
    async fn add_recovery(&self, entry: &RecoveryEntry) -> Result<(), StoreError>;

    /// The recovery log, oldest entry first.
    async fn recovery_entries(&self) -> Result<Vec<RecoveryEntry>, StoreError>;

    /// Empty the recovery log (once the application has shown or exported
    /// it).
    async fn clear_recovery(&self) -> Result<(), StoreError>;

    // ----- what the engine must remember across restarts -----
    //
    // These three have defaults so that a store written against an earlier
    // version of the trait keeps compiling. The defaults are safe but lose
    // the guarantee each method exists for; durable stores should override
    // all three.

    /// The largest valid `updated_at` this store has ever been handed,
    /// through any write: records (tombstones included, although they
    /// leave no row), captured ops, and op rewrites. 0 if it has seen none.
    ///
    /// The engine seeds its clock from this at startup, so that an edit
    /// made after a restart still outranks everything the replica had seen
    /// before it, whatever the wall clock says. It has to be a high-water
    /// mark and not "the newest row": the stamp of a deletion must count
    /// even though the row it deleted is gone.
    ///
    /// "Valid" means at most [`MAX_STAMP`](crate::hlc::MAX_STAMP). A larger
    /// value is stored like any other when it arrives on a record, but it
    /// must not count here: no clock can follow it, and one such record
    /// would otherwise hide every real stamp the replica has seen.
    ///
    /// The default returns 0: the clock then restarts from the wall clock
    /// alone, and a replica whose wall clock runs behind can lose
    /// conflicts it should win until it next pulls.
    async fn max_stamp(&self) -> Result<u64, StoreError> {
        Ok(0)
    }

    /// Whether a snapshot repair has been requested with
    /// [`Self::set_repair_pending`] and not yet cleared. A fresh store
    /// reports `false`.
    async fn repair_pending(&self) -> Result<bool, StoreError> {
        Ok(false)
    }

    /// Durably record (`true`) or clear (`false`) that the replica must
    /// re-read a snapshot before its view can be trusted.
    ///
    /// The engine sets this before it removes an op the server
    /// acknowledged without applying, and clears it once a snapshot has
    /// been adopted. Without it, an engine stopped in between would
    /// forget the repair and keep showing the rejected edit: the row that
    /// beat it is already behind the cursor, so no pull would correct it.
    ///
    /// The default does nothing (the repair is then remembered in memory
    /// only, for as long as the engine runs).
    async fn set_repair_pending(&self, pending: bool) -> Result<(), StoreError> {
        let _ = pending;
        Ok(())
    }

    // ----- a snapshot too large to hold in memory -----
    //
    // A snapshot that comes in several pages is put into a staging area
    // page by page, out of sight, and takes the place of the record cache
    // in one step once it is complete. The replica then needs memory for
    // one page, not for the workspace. These four have defaults as well: a
    // store without them reports that it has no staging area, and the
    // engine holds such a snapshot in memory and hands it over through
    // [`Self::replace_with_snapshot`], as it does one that fits a page.

    /// Empty the staging area and get it ready for a new snapshot. `false`
    /// means this store has none, and the other three methods are not
    /// called.
    ///
    /// Whatever was staged before is discarded: it belongs to a reading
    /// that was abandoned (a failed request, a restart, a workspace
    /// replaced half way). A durable store should also discard it when it
    /// is opened.
    async fn begin_staged_snapshot(&self) -> Result<bool, StoreError> {
        Ok(false)
    }

    /// Add one page to the staging area. Pages are given in the order to
    /// apply them, and so are the records of a page: a record replaces any
    /// staged version of itself, and one with `deleted = true` removes it.
    ///
    /// Nothing staged is visible through [`Self::get_record`] or
    /// [`Self::list_records`], and the record cache is not touched. The
    /// stamps count towards [`Self::max_stamp`] like those of any write.
    async fn stage_snapshot(&self, records: &[Record]) -> Result<(), StoreError> {
        let _ = records;
        Err(no_staging_area())
    }

    /// One staged record, or `None` if the snapshot being staged does not
    /// hold it. The engine asks for the few records that queued work is
    /// about to overwrite.
    async fn staged_record(
        &self,
        collection: &str,
        id: &str,
    ) -> Result<Option<Record>, StoreError> {
        let _ = (collection, id);
        Err(no_staging_area())
    }

    /// [`Self::replace_with_snapshot`], with the staged records as the
    /// snapshot: they become the record cache, and the cursor and
    /// generation commit with them, in ONE atomic step. The staging area
    /// is left empty. The outbox and the recovery log are preserved.
    ///
    /// Fails, and changes nothing, unless a snapshot was begun with
    /// [`Self::begin_staged_snapshot`] and has not been used yet: an empty
    /// staging area must never be mistaken for an empty workspace.
    async fn replace_with_staged_snapshot(
        &self,
        generation: u64,
        cursor: u64,
    ) -> Result<(), StoreError> {
        let _ = (generation, cursor);
        Err(no_staging_area())
    }
}

fn no_staging_area() -> StoreError {
    StoreError::Backend("this store has no staging area for snapshots".into())
}
