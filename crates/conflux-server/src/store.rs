//! Server-side storage contract and the in-memory reference implementation.
//!
//! A [`ServerStore`] persists, per workspace: the current version of every
//! record (tombstones included - that is what makes the changefeed
//! compacted), op receipts for idempotent replay, the monotone changefeed
//! sequence, and the workspace generation.
//!
//! Two implementations ship with Conflux: [`MemoryServerStore`] below, and
//! a durable one over SQLite in the `conflux-server-sqlite` crate. A
//! deployment with a database of its own implements this trait over it
//! (Postgres, ...). [`SyncCore`](crate::SyncCore) serializes writes per
//! workspace, so implementations only need per-call atomicity.
//!
//! A push reaches the store as one call,
//! [`ServerStore::apply_batch`], however many ops it applies. A durable
//! store that makes that call one transaction pays for one commit per push
//! and not one per op.
//!
//! A new implementation can be checked against the contract suite the two
//! provided ones pass: `crates/conflux-server-sqlite/tests/contract.rs`.
//!
//! # What must never go backwards
//!
//! Clients persist two numbers and trust them forever: their pull cursor
//! (a seq) and the generation they mirror. A durable store must therefore
//! guarantee, across restarts, failovers and its own backups:
//!
//! - **seq only increases** within a workspace, including across restores.
//!   A replica whose cursor is ahead of the store's high-water mark would
//!   silently skip every write until the counter caught up.
//! - **generation only increases**, and changes whenever the rows are
//!   replaced other than through the changefeed. Rolling the database back
//!   underneath the server, without a generation bump, is exactly the
//!   corruption the fence exists to prevent: route every such operation
//!   through [`ServerStore::replace_all`].
//!
//! The in-memory store below meets both for as long as the process lives,
//! which is the whole of its durability: restarting a server built on it
//! resets every workspace, and existing replicas cannot tell. The SQLite
//! store keeps both counters in its file, and has each commit on disk
//! before it answers.
//!
//! # Housekeeping left to implementations
//!
//! Receipts and tombstones accumulate. A receipt is only needed until its
//! client has seen the response, so anything older than the longest
//! outage you intend to tolerate can go. Both stores that ship with
//! Conflux let receipts go after [`DEFAULT_RECEIPT_RETENTION`] unless told
//! otherwise ([`MemoryServerStore::with_receipt_retention`], and its
//! counterpart on the SQLite store).
//! Tombstones can be compacted once every replica has pulled past them; a
//! replica that returns later than that must be made to re-bootstrap (bump
//! the generation, or reject its cursor), or it would keep the deleted rows
//! forever.

use async_trait::async_trait;
use conflux_core::types::{Record, RecordKey};
use std::collections::{BTreeMap, HashMap};
use std::ops::Bound;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

/// How long the stores that ship with Conflux recognise the retry of a
/// push, unless given another retention: 30 days.
///
/// Long enough that a device can be switched off for a month with an
/// unanswered push in its queue and still be answered from the receipt
/// when it returns. A retry later than that is merged like a new op (see
/// [`MemoryServerStore::with_receipt_retention`] for what that means
/// under each policy). Short enough that receipts, at about a hundred
/// bytes per applied op, stop growing with the age of the server: what is
/// kept is one to two months of writes.
pub const DEFAULT_RECEIPT_RETENTION: Duration = Duration::from_secs(30 * 24 * 3600);

/// A server store failure. Reported to clients as an outage (HTTP 500),
/// so they retry; never as a refusal.
#[derive(Debug, thiserror::Error)]
pub enum ServerStoreError {
    /// The storage backend failed; the message is for logs.
    #[error("server store backend error: {0}")]
    Backend(String),
}

/// The two counters that describe a workspace's position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WorkspaceMeta {
    /// Bumped by every restore; generations only ever increase.
    pub generation: u64,
    /// The changefeed high-water mark.
    pub cursor: u64,
}

/// One page of the changefeed, as returned by
/// [`ServerStore::changes_since`].
#[derive(Clone, Debug)]
pub struct ChangePage {
    /// Latest record versions past the requested cursor, ordered by seq.
    pub changes: Vec<Record>,
    /// Where the client should resume. On a full page this is the last
    /// returned row's seq; on the final page it is the workspace's
    /// high-water mark (never below the requested cursor), so an idle
    /// client still advances past seqs that compaction left empty.
    pub cursor: u64,
    /// Whether rows remain beyond this page.
    pub has_more: bool,
}

/// Server-side persistence, scoped by workspace id.
#[async_trait]
pub trait ServerStore: Send + Sync + 'static {
    /// The workspace's current generation and changefeed high-water mark.
    /// A workspace that has never been written reports generation 1 and
    /// cursor 0.
    async fn meta(&self, workspace: &str) -> Result<WorkspaceMeta, ServerStoreError>;

    /// Current version of a record, tombstones included.
    async fn get(
        &self,
        workspace: &str,
        collection: &str,
        id: &str,
    ) -> Result<Option<Record>, ServerStoreError>;

    /// Store a new version and assign it the next changefeed seq (the
    /// record's `seq` field on input is ignored). Returns the assigned seq.
    async fn apply(&self, workspace: &str, record: Record) -> Result<u64, ServerStoreError>;

    /// Idempotency receipt lookup: the seq an op id was applied at.
    async fn op_receipt(
        &self,
        workspace: &str,
        op_id: &str,
    ) -> Result<Option<u64>, ServerStoreError>;

    /// Remember that `op_id` was applied at `seq`. [`SyncCore`](crate::SyncCore)
    /// does not call this directly; it goes through
    /// [`Self::apply_with_receipt`].
    async fn record_receipt(
        &self,
        workspace: &str,
        op_id: &str,
        seq: u64,
    ) -> Result<(), ServerStoreError>;

    /// Latest record versions with `seq > since`, ordered by seq, up to
    /// `limit`. Tombstones included: that is how deletions propagate.
    async fn changes_since(
        &self,
        workspace: &str,
        since: u64,
        limit: usize,
    ) -> Result<ChangePage, ServerStoreError>;

    /// All live records (no tombstones) plus the meta they were read at.
    async fn snapshot(
        &self,
        workspace: &str,
    ) -> Result<(Vec<Record>, WorkspaceMeta), ServerStoreError>;

    /// Replace the workspace (a restore): bump the generation, clear op
    /// receipts (pre-restore work replays deliberately), assign fresh seqs
    /// to the restored records. The changefeed seq keeps increasing across
    /// the bump so cursors stay comparable.
    async fn replace_all(
        &self,
        workspace: &str,
        records: Vec<Record>,
    ) -> Result<WorkspaceMeta, ServerStoreError>;

    /// Store a record version and the receipt of the op that produced it,
    /// returning the new seq. The default [`Self::apply_batch`] calls this
    /// for every op a push applies.
    ///
    /// **Override this to make the two writes one transaction.** The
    /// default runs [`Self::apply`] and then [`Self::record_receipt`], so
    /// a failure between them leaves a row without a receipt and the
    /// client's retry applies the op a second time. Under the LWW policies
    /// that merely rewrites the same value at a new seq; under
    /// [`ArrivalOrder`](crate::ArrivalOrder) it can overwrite a write that
    /// arrived in between.
    async fn apply_with_receipt(
        &self,
        workspace: &str,
        record: Record,
        op_id: &str,
    ) -> Result<u64, ServerStoreError> {
        let seq = self.apply(workspace, record).await?;
        self.record_receipt(workspace, op_id, seq).await?;
        Ok(seq)
    }

    /// Store the record versions a push applies, each with the receipt of
    /// the op that produced it, in the order given. Returns their seqs in
    /// the same order. This is what a push calls, once, after it has
    /// decided every op: `writes` is never empty, and may name one record
    /// more than once (each write then supersedes the one before it, as
    /// separate calls would).
    ///
    /// **Override this to make the batch one transaction.** The default
    /// runs [`Self::apply_with_receipt`] for each write in turn, which is
    /// correct for any store and costs a durable one a commit per op. One
    /// transaction costs one commit for the whole push, and a push of
    /// hundreds of ops is common: it is how a client sends what it queued
    /// while offline.
    ///
    /// The two differ in what a failure leaves behind, and both are safe.
    /// One write at a time, the writes before the failure stay, with their
    /// receipts, and the client's retry is answered from those and applies
    /// the rest. As one transaction, nothing stays and the retry applies
    /// them all. What a store must not do is keep a row without its
    /// receipt, or report success for a write it did not keep.
    async fn apply_batch(
        &self,
        workspace: &str,
        writes: Vec<(Record, String)>,
    ) -> Result<Vec<u64>, ServerStoreError> {
        let mut seqs = Vec::with_capacity(writes.len());
        for (record, op_id) in writes {
            seqs.push(self.apply_with_receipt(workspace, record, &op_id).await?);
        }
        Ok(seqs)
    }
}

// ----- the in-memory store -----

/// One workspace of the in-memory store.
///
/// `rows` holds the current version of every record; `by_seq` is the
/// changefeed index over the same rows. Each record appears in `by_seq`
/// exactly once, at its current seq: that one-entry-per-record property is
/// the compaction.
#[derive(Debug)]
struct Workspace {
    rows: HashMap<RecordKey, Record>,
    by_seq: BTreeMap<u64, RecordKey>,
    receipts: Receipts,
    generation: u64,
    next_seq: u64,
}

/// The op receipts of one workspace: op id to the seq it was applied at.
///
/// Without a retention they are simply kept. With one, they live in two
/// generations: new receipts go into `current`, and once `current` has
/// been open for a whole retention it becomes `previous` and the old
/// `previous` is dropped. A receipt therefore survives at least one
/// retention (it sits out the rest of its own generation, then all of the
/// next) and at most two, plus however long the workspace then stays idle,
/// since only a new receipt turns the generations over. No per-receipt
/// timestamp is kept, and expiry costs nothing per lookup.
#[derive(Debug, Default)]
struct Receipts {
    current: HashMap<String, u64>,
    previous: HashMap<String, u64>,
    /// When `current` was opened. `None` until the first receipt.
    current_since: Option<Instant>,
}

/// Receipts that aged out. Returned rather than dropped in place, so the
/// caller can free a large map after releasing the workspace lock.
type ExpiredReceipts = Option<(HashMap<String, u64>, HashMap<String, u64>)>;

impl Receipts {
    fn get(&self, op_id: &str) -> Option<u64> {
        self.current
            .get(op_id)
            .or_else(|| self.previous.get(op_id))
            .copied()
    }

    /// Record a receipt. `expiry` is the retention and the current time,
    /// or `None` to keep receipts for ever.
    fn insert(
        &mut self,
        op_id: &str,
        seq: u64,
        expiry: Option<(Duration, Instant)>,
    ) -> ExpiredReceipts {
        let mut expired = None;
        if let Some((retention, now)) = expiry {
            match self.current_since {
                None => self.current_since = Some(now),
                Some(opened) => {
                    let open_for = now.saturating_duration_since(opened);
                    if open_for >= retention {
                        // Turn the generations over: `previous` has aged
                        // out, and `current` takes its place.
                        let aged_out = std::mem::replace(
                            &mut self.previous,
                            std::mem::take(&mut self.current),
                        );
                        // `current` took its last receipt less than one
                        // retention after it opened (a later one would have
                        // turned it over). So once two retentions have
                        // passed, what was just moved has aged out as well.
                        let also_aged_out = if open_for >= retention.saturating_mul(2) {
                            std::mem::take(&mut self.previous)
                        } else {
                            HashMap::new()
                        };
                        expired = Some((aged_out, also_aged_out));
                        self.current_since = Some(now);
                    }
                }
            }
        }
        self.current.insert(op_id.to_string(), seq);
        expired
    }

    /// Forget everything, memory included.
    fn clear(&mut self) {
        *self = Self::default();
    }
}

/// A fresh workspace starts at generation 1 (0 marks never-synced client
/// work) with the changefeed about to issue seq 1.
impl Default for Workspace {
    fn default() -> Self {
        Self {
            rows: HashMap::new(),
            by_seq: BTreeMap::new(),
            receipts: Receipts::default(),
            generation: 1,
            next_seq: 1,
        }
    }
}

impl Workspace {
    fn meta(&self) -> WorkspaceMeta {
        WorkspaceMeta {
            generation: self.generation,
            cursor: self.next_seq - 1,
        }
    }

    fn apply(&mut self, mut record: Record) -> u64 {
        let key = record.key();
        // Compaction: the superseded version leaves the feed, so a reader
        // far behind fetches this record once, not once per edit.
        if let Some(old) = self.rows.get(&key) {
            self.by_seq.remove(&old.seq);
        }
        let seq = self.next_seq;
        self.next_seq += 1;
        record.seq = seq;
        self.by_seq.insert(seq, key.clone());
        self.rows.insert(key, record);
        seq
    }
}

/// In-memory [`ServerStore`]: the reference implementation, for tests,
/// examples and embedded single-process use.
///
/// Each workspace has its own lock, so work in one workspace (a large
/// snapshot, say) does not hold up another, and readers of one workspace
/// do not wait for each other.
///
/// Receipts are dropped once they are older than
/// [`DEFAULT_RECEIPT_RETENTION`], or than the retention set with
/// [`Self::with_receipt_retention`]; every applied op costs about a hundred
/// bytes until its receipt is dropped.
#[derive(Debug)]
pub struct MemoryServerStore {
    workspaces: RwLock<HashMap<String, Arc<RwLock<Workspace>>>>,
    /// `None` keeps every receipt.
    receipt_retention: Option<Duration>,
}

impl Default for MemoryServerStore {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryServerStore {
    /// An empty store that keeps receipts for
    /// [`DEFAULT_RECEIPT_RETENTION`]. Workspaces come into being when first
    /// named.
    pub fn new() -> Self {
        Self::with_receipt_retention(DEFAULT_RECEIPT_RETENTION)
    }

    /// An empty store that drops op receipts once they are older than
    /// `retention`, which bounds the memory they take on a busy server.
    /// [`Duration::MAX`] keeps every receipt for ever.
    ///
    /// A receipt is kept for at least `retention` and for at most twice
    /// that (longer only while its workspace receives no writes at all).
    ///
    /// Choose the longest time a client may take to retry a push whose
    /// response it never saw. A retry that arrives after its receipt is
    /// gone is no longer recognised: the op is merged again like a new one.
    /// Under the LWW policies that is harmless (it is skipped as older, or
    /// rewrites the value it already wrote), with one exception: a delete
    /// always applies, so a late retry of a delete removes a record that
    /// was written again in the meantime (possible only with `resurrect`).
    /// Under [`ArrivalOrder`](crate::ArrivalOrder) a late retry overwrites
    /// whatever arrived since.
    ///
    /// ```
    /// use conflux_server::MemoryServerStore;
    /// use std::time::Duration;
    ///
    /// // Recognise retries for a week; forget older receipts.
    /// let store = MemoryServerStore::with_receipt_retention(Duration::from_secs(7 * 24 * 3600));
    /// # let _ = store;
    /// ```
    pub fn with_receipt_retention(retention: Duration) -> Self {
        Self {
            workspaces: RwLock::default(),
            receipt_retention: Some(retention).filter(|kept| *kept != Duration::MAX),
        }
    }

    /// The workspace's own lock, created on first use. The table lock is
    /// held only for the lookup, never while a workspace is being worked
    /// on.
    fn workspace(&self, workspace: &str) -> Arc<RwLock<Workspace>> {
        if let Some(ws) = self
            .workspaces
            .read()
            .expect("server store poisoned")
            .get(workspace)
        {
            return ws.clone();
        }
        self.workspaces
            .write()
            .expect("server store poisoned")
            .entry(workspace.to_string())
            .or_default()
            .clone()
    }

    fn read<T>(&self, workspace: &str, f: impl FnOnce(&Workspace) -> T) -> T {
        let ws = self.workspace(workspace);
        let guard = ws.read().expect("server store poisoned");
        f(&guard)
    }

    fn write<T>(&self, workspace: &str, f: impl FnOnce(&mut Workspace) -> T) -> T {
        let ws = self.workspace(workspace);
        let mut guard = ws.write().expect("server store poisoned");
        f(&mut guard)
    }

    /// Store a receipt, turning the generations over if a retention is set
    /// and due. Aged-out receipts are freed after the lock is released.
    fn add_receipt(&self, ws: &mut Workspace, op_id: &str, seq: u64) -> ExpiredReceipts {
        let expiry = self
            .receipt_retention
            .map(|retention| (retention, Instant::now()));
        ws.receipts.insert(op_id, seq, expiry)
    }
}

#[async_trait]
impl ServerStore for MemoryServerStore {
    async fn meta(&self, workspace: &str) -> Result<WorkspaceMeta, ServerStoreError> {
        Ok(self.read(workspace, |ws| ws.meta()))
    }

    async fn get(
        &self,
        workspace: &str,
        collection: &str,
        id: &str,
    ) -> Result<Option<Record>, ServerStoreError> {
        let key = RecordKey::new(collection, id);
        Ok(self.read(workspace, |ws| ws.rows.get(&key).cloned()))
    }

    async fn apply(&self, workspace: &str, record: Record) -> Result<u64, ServerStoreError> {
        Ok(self.write(workspace, |ws| ws.apply(record)))
    }

    async fn op_receipt(
        &self,
        workspace: &str,
        op_id: &str,
    ) -> Result<Option<u64>, ServerStoreError> {
        Ok(self.read(workspace, |ws| ws.receipts.get(op_id)))
    }

    async fn record_receipt(
        &self,
        workspace: &str,
        op_id: &str,
        seq: u64,
    ) -> Result<(), ServerStoreError> {
        let expired = self.write(workspace, |ws| self.add_receipt(ws, op_id, seq));
        drop(expired);
        Ok(())
    }

    async fn changes_since(
        &self,
        workspace: &str,
        since: u64,
        limit: usize,
    ) -> Result<ChangePage, ServerStoreError> {
        Ok(self.read(workspace, |ws| {
            let mut changes: Vec<Record> = Vec::new();
            let mut has_more = false;
            // An excluded bound, not `since + 1`: the largest cursor there
            // is must be answered like any other, not overflow.
            let after = (Bound::Excluded(since), Bound::Unbounded);
            for (_, key) in ws.by_seq.range(after) {
                if changes.len() >= limit {
                    has_more = true;
                    break;
                }
                if let Some(row) = ws.rows.get(key) {
                    changes.push(row.clone());
                }
            }
            // A full page can only vouch for what it returned. The final
            // page vouches for everything up to the high-water mark, which
            // lies beyond the last row whenever the page is empty (nothing
            // new, or a restore that left the workspace empty). `max(since)`
            // never hands a client a cursor lower than the one it sent.
            let cursor = if has_more {
                changes.last().map(|r| r.seq).unwrap_or(since)
            } else {
                ws.meta().cursor.max(since)
            };
            ChangePage {
                changes,
                cursor,
                has_more,
            }
        }))
    }

    async fn snapshot(
        &self,
        workspace: &str,
    ) -> Result<(Vec<Record>, WorkspaceMeta), ServerStoreError> {
        Ok(self.read(workspace, |ws| {
            let records: Vec<Record> = ws.rows.values().filter(|r| !r.deleted).cloned().collect();
            (records, ws.meta())
        }))
    }

    async fn replace_all(
        &self,
        workspace: &str,
        records: Vec<Record>,
    ) -> Result<WorkspaceMeta, ServerStoreError> {
        Ok(self.write(workspace, |ws| {
            ws.rows.clear();
            ws.by_seq.clear();
            // Pre-restore receipts would answer "already applied" for work
            // the restore just discarded; clearing them is what lets
            // clients replay it.
            ws.receipts.clear();
            ws.generation += 1;
            // `next_seq` is deliberately left alone: restored rows continue
            // the old numbering, so every existing cursor is behind them.
            for record in records {
                ws.apply(record);
            }
            ws.meta()
        }))
    }

    async fn apply_with_receipt(
        &self,
        workspace: &str,
        record: Record,
        op_id: &str,
    ) -> Result<u64, ServerStoreError> {
        // One critical section: no reader, and no failure, can come between
        // the row and its receipt.
        let (seq, expired) = self.write(workspace, |ws| {
            let seq = ws.apply(record);
            (seq, self.add_receipt(ws, op_id, seq))
        });
        drop(expired);
        Ok(seq)
    }

    async fn apply_batch(
        &self,
        workspace: &str,
        writes: Vec<(Record, String)>,
    ) -> Result<Vec<u64>, ServerStoreError> {
        // One critical section for the whole push: a reader sees all of it
        // or none of it, and the lock is taken once.
        let (seqs, expired) = self.write(workspace, |ws| {
            let mut seqs = Vec::with_capacity(writes.len());
            let mut expired = Vec::new();
            for (record, op_id) in writes {
                let seq = ws.apply(record);
                expired.push(self.add_receipt(ws, &op_id, seq));
                seqs.push(seq);
            }
            (seqs, expired)
        });
        drop(expired);
        Ok(seqs)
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

    fn ids(page: &ChangePage) -> Vec<(&str, u64)> {
        page.changes
            .iter()
            .map(|r| (r.id.as_str(), r.seq))
            .collect()
    }

    #[tokio::test]
    async fn an_untouched_workspace_is_empty_at_generation_one() {
        let store = MemoryServerStore::new();
        assert_eq!(
            store.meta(WS).await.unwrap(),
            WorkspaceMeta {
                generation: 1,
                cursor: 0
            }
        );
        assert_eq!(store.get(WS, "tasks", "t1").await.unwrap(), None);
        assert_eq!(store.op_receipt(WS, "op-1").await.unwrap(), None);
        let page = store.changes_since(WS, 0, 10).await.unwrap();
        assert!(page.changes.is_empty() && !page.has_more);
        assert_eq!(page.cursor, 0);
    }

    #[tokio::test]
    async fn apply_assigns_increasing_seqs_and_overrides_the_callers() {
        let store = MemoryServerStore::new();
        let mut sent = record("a", 1);
        sent.seq = 999;
        assert_eq!(store.apply(WS, sent).await.unwrap(), 1);
        assert_eq!(store.apply(WS, record("b", 1)).await.unwrap(), 2);
        assert_eq!(store.apply(WS, record("a", 2)).await.unwrap(), 3);

        let a = store.get(WS, "tasks", "a").await.unwrap().unwrap();
        assert_eq!((a.seq, a.updated_at), (3, 2));
        assert_eq!(store.meta(WS).await.unwrap().cursor, 3);
    }

    #[tokio::test]
    async fn the_changefeed_is_compacted_to_the_latest_version_of_each_record() {
        let store = MemoryServerStore::new();
        for version in 1..=5 {
            store.apply(WS, record("busy", version)).await.unwrap();
        }
        store.apply(WS, record("quiet", 1)).await.unwrap();

        // Six writes, two rows: a replica starting from zero fetches each
        // record once, at its current seq.
        let page = store.changes_since(WS, 0, 100).await.unwrap();
        assert_eq!(ids(&page), [("busy", 5), ("quiet", 6)]);
        assert_eq!(page.changes[0].data, json!({ "version": 5 }));

        // A replica that had seen seq 3 (an old version of `busy`) is sent
        // the current one.
        let page = store.changes_since(WS, 3, 100).await.unwrap();
        assert_eq!(ids(&page), [("busy", 5), ("quiet", 6)]);
    }

    #[tokio::test]
    async fn paging_hands_out_cursors_that_never_skip_a_row() {
        let store = MemoryServerStore::new();
        for id in ["a", "b", "c", "d", "e"] {
            store.apply(WS, record(id, 1)).await.unwrap();
        }

        let first = store.changes_since(WS, 0, 2).await.unwrap();
        assert_eq!(ids(&first), [("a", 1), ("b", 2)]);
        assert!(first.has_more);
        assert_eq!(first.cursor, 2, "a full page vouches only for its rows");

        let second = store.changes_since(WS, first.cursor, 2).await.unwrap();
        assert_eq!(ids(&second), [("c", 3), ("d", 4)]);
        assert!(second.has_more);

        let last = store.changes_since(WS, second.cursor, 2).await.unwrap();
        assert_eq!(ids(&last), [("e", 5)]);
        assert!(!last.has_more);
        assert_eq!(last.cursor, 5);

        // Caught up: an empty page at the same cursor, however often asked.
        let idle = store.changes_since(WS, last.cursor, 2).await.unwrap();
        assert!(idle.changes.is_empty() && !idle.has_more);
        assert_eq!(idle.cursor, 5);
    }

    #[tokio::test]
    async fn a_page_that_exactly_drains_the_feed_reports_no_more() {
        let store = MemoryServerStore::new();
        store.apply(WS, record("a", 1)).await.unwrap();
        store.apply(WS, record("b", 1)).await.unwrap();
        let page = store.changes_since(WS, 0, 2).await.unwrap();
        assert_eq!(page.changes.len(), 2);
        assert!(!page.has_more);
        assert_eq!(page.cursor, 2);
    }

    #[tokio::test]
    async fn a_cursor_from_the_future_is_never_pulled_backwards() {
        // What a replica of a *previous* incarnation of this in-memory
        // store would send. The store cannot serve it (see the module docs
        // on durability), but it must not rewind it either.
        let store = MemoryServerStore::new();
        store.apply(WS, record("a", 1)).await.unwrap();
        let page = store.changes_since(WS, 40, 10).await.unwrap();
        assert!(page.changes.is_empty());
        assert_eq!(page.cursor, 40);

        // The largest cursor a request can carry is answered the same way.
        let page = store.changes_since(WS, u64::MAX, 10).await.unwrap();
        assert!(page.changes.is_empty() && !page.has_more);
        assert_eq!(page.cursor, u64::MAX);
    }

    #[tokio::test]
    async fn tombstones_stay_in_the_changefeed_but_not_in_snapshots() {
        let store = MemoryServerStore::new();
        store.apply(WS, record("kept", 1)).await.unwrap();
        store.apply(WS, record("gone", 1)).await.unwrap();
        let mut tombstone = record("gone", 2);
        tombstone.deleted = true;
        tombstone.data = serde_json::Value::Null;
        store.apply(WS, tombstone).await.unwrap();

        // Replicas that hold the record must hear about its deletion...
        let page = store.changes_since(WS, 0, 10).await.unwrap();
        assert_eq!(ids(&page), [("kept", 1), ("gone", 3)]);
        assert!(page.changes[1].deleted);
        assert!(
            store
                .get(WS, "tasks", "gone")
                .await
                .unwrap()
                .unwrap()
                .deleted
        );

        // ...while a replica starting from a snapshot has nothing to delete.
        let (records, meta) = store.snapshot(WS).await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].id, "kept");
        // The snapshot's cursor still covers the tombstone's seq, so the
        // replica does not pull it afterwards either.
        assert_eq!(meta.cursor, 3);
    }

    #[tokio::test]
    async fn receipts_are_remembered_per_workspace() {
        let store = MemoryServerStore::new();
        store.record_receipt(WS, "op-1", 7).await.unwrap();
        assert_eq!(store.op_receipt(WS, "op-1").await.unwrap(), Some(7));
        assert_eq!(store.op_receipt(WS, "op-2").await.unwrap(), None);
        assert_eq!(store.op_receipt("other", "op-1").await.unwrap(), None);
    }

    #[tokio::test]
    async fn a_row_and_its_receipt_are_stored_as_one_step() {
        let store = MemoryServerStore::new();
        store.apply(WS, record("t0", 1)).await.unwrap();

        let seq = store
            .apply_with_receipt(WS, record("t1", 1), "op-1")
            .await
            .unwrap();
        // Numbered like any other write, and receipted at that number.
        assert_eq!(seq, 2);
        assert_eq!(store.get(WS, "tasks", "t1").await.unwrap().unwrap().seq, 2);
        assert_eq!(store.op_receipt(WS, "op-1").await.unwrap(), Some(2));
        assert_eq!(store.op_receipt("other", "op-1").await.unwrap(), None);
    }

    #[tokio::test]
    async fn replace_all_bumps_the_generation_and_keeps_seqs_rising() {
        let store = MemoryServerStore::new();
        for id in ["a", "b", "c"] {
            store.apply(WS, record(id, 1)).await.unwrap();
        }
        store.record_receipt(WS, "op-1", 3).await.unwrap();

        let meta = store.replace_all(WS, vec![record("a", 1)]).await.unwrap();
        assert_eq!(
            meta,
            WorkspaceMeta {
                generation: 2,
                cursor: 4
            }
        );
        assert_eq!(store.meta(WS).await.unwrap(), meta);

        // The restored row is numbered after everything that came before,
        // so no existing cursor can already be past it.
        let a = store.get(WS, "tasks", "a").await.unwrap().unwrap();
        assert_eq!(a.seq, 4);
        assert_eq!(store.get(WS, "tasks", "b").await.unwrap(), None);
        // Receipts describe the discarded timeline; they must not survive.
        assert_eq!(store.op_receipt(WS, "op-1").await.unwrap(), None);

        // Restoring to nothing still moves the generation, not the seqs.
        let meta = store.replace_all(WS, vec![]).await.unwrap();
        assert_eq!(
            meta,
            WorkspaceMeta {
                generation: 3,
                cursor: 4
            }
        );
        let page = store.changes_since(WS, 0, 10).await.unwrap();
        assert!(page.changes.is_empty());
        assert_eq!(page.cursor, 4, "an idle client still advances");
    }

    #[tokio::test]
    async fn workspaces_do_not_share_rows_or_counters() {
        let store = MemoryServerStore::new();
        store.apply("one", record("a", 1)).await.unwrap();
        store.apply("one", record("b", 1)).await.unwrap();
        store.replace_all("one", vec![]).await.unwrap();

        assert_eq!(store.apply("two", record("a", 1)).await.unwrap(), 1);
        assert_eq!(store.meta("two").await.unwrap().generation, 1);
        assert_eq!(store.get("one", "tasks", "a").await.unwrap(), None);
        assert!(store.get("two", "tasks", "a").await.unwrap().is_some());
    }

    #[tokio::test]
    async fn the_same_id_in_two_collections_is_two_records() {
        let store = MemoryServerStore::new();
        store.apply(WS, record("x", 1)).await.unwrap();
        let mut note = record("x", 2);
        note.collection = "notes".into();
        store.apply(WS, note).await.unwrap();

        assert_eq!(
            store
                .get(WS, "tasks", "x")
                .await
                .unwrap()
                .unwrap()
                .updated_at,
            1
        );
        assert_eq!(
            store
                .get(WS, "notes", "x")
                .await
                .unwrap()
                .unwrap()
                .updated_at,
            2
        );
        assert_eq!(
            store.changes_since(WS, 0, 10).await.unwrap().changes.len(),
            2
        );
    }

    // ----- receipts -----

    #[tokio::test]
    async fn receipts_are_kept_for_ever_by_default() {
        let store = MemoryServerStore::new();
        for n in 0..1_000u64 {
            store
                .apply_with_receipt(WS, record("a", n), &format!("op-{n}"))
                .await
                .unwrap();
        }
        assert_eq!(store.op_receipt(WS, "op-0").await.unwrap(), Some(1));
        assert_eq!(store.op_receipt(WS, "op-999").await.unwrap(), Some(1_000));
    }

    #[test]
    fn a_receipt_outlives_its_retention_and_is_gone_within_two() {
        let hour = Duration::from_secs(3600);
        let start = Instant::now();
        let at = |minutes: u64| Some((hour, start + Duration::from_secs(60 * minutes)));
        let mut receipts = Receipts::default();

        assert!(receipts.insert("early", 1, at(0)).is_none());
        assert!(receipts.insert("late", 2, at(59)).is_none());

        // One retention after the first receipt the generations turn over.
        // Nothing has aged out yet: "late" is a minute old.
        let aged_out = receipts.insert("next", 3, at(60)).expect("a turnover");
        assert!(aged_out.0.is_empty() && aged_out.1.is_empty());
        assert_eq!(receipts.get("early"), Some(1));
        assert_eq!(receipts.get("late"), Some(2));

        // Just short of the second turnover both are still recognised,
        // "late" exactly one retention after it was stored.
        assert!(receipts.insert("more", 4, at(119)).is_none());
        assert_eq!(receipts.get("early"), Some(1));
        assert_eq!(receipts.get("late"), Some(2));

        // The second turnover drops the first generation, and only that.
        let aged_out = receipts.insert("last", 5, at(120)).expect("a turnover");
        assert_eq!(aged_out.0.len(), 2);
        assert!(aged_out.1.is_empty());
        assert_eq!(receipts.get("early"), None);
        assert_eq!(receipts.get("late"), None);
        assert_eq!(receipts.get("next"), Some(3));
        assert_eq!(receipts.get("more"), Some(4));
        assert_eq!(receipts.get("last"), Some(5));
    }

    #[test]
    fn after_a_long_quiet_spell_every_old_receipt_goes_at_once() {
        let hour = Duration::from_secs(3600);
        let start = Instant::now();
        let mut receipts = Receipts::default();
        receipts.insert("a", 1, Some((hour, start)));
        receipts.insert("b", 2, Some((hour, start + hour)));

        // Five retentions later, both generations are older than one.
        let aged_out = receipts
            .insert("c", 3, Some((hour, start + 6 * hour)))
            .expect("a turnover");
        assert_eq!(aged_out.0.len() + aged_out.1.len(), 2);
        assert_eq!(receipts.get("a"), None);
        assert_eq!(receipts.get("b"), None);
        assert_eq!(receipts.get("c"), Some(3));
        assert!(receipts.previous.is_empty());
    }

    #[test]
    fn receipts_without_a_retention_never_turn_over() {
        let mut receipts = Receipts::default();
        for n in 0..100u64 {
            assert!(receipts.insert(&format!("op-{n}"), n, None).is_none());
        }
        assert_eq!(receipts.current.len(), 100);
        assert!(receipts.previous.is_empty());

        receipts.clear();
        assert_eq!(receipts.get("op-1"), None);
    }

    #[test]
    fn a_store_keeps_receipts_for_a_month_unless_told_otherwise() {
        let month = Some(Duration::from_secs(30 * 24 * 3600));
        assert_eq!(MemoryServerStore::new().receipt_retention, month);
        assert_eq!(MemoryServerStore::default().receipt_retention, month);
        let hour = Duration::from_secs(3600);
        assert_eq!(
            MemoryServerStore::with_receipt_retention(hour).receipt_retention,
            Some(hour)
        );
        // For ever is a retention that never runs out.
        assert_eq!(
            MemoryServerStore::with_receipt_retention(Duration::MAX).receipt_retention,
            None
        );
    }

    #[tokio::test]
    async fn a_store_with_a_retention_forgets_old_receipts_and_keeps_recent_ones() {
        let retention = Duration::from_millis(20);
        let store = MemoryServerStore::with_receipt_retention(retention);
        store
            .apply_with_receipt(WS, record("a", 1), "old")
            .await
            .unwrap();
        // Within the retention a retry is recognised.
        assert_eq!(store.op_receipt(WS, "old").await.unwrap(), Some(1));

        // More than two retentions later, the next write lets it go. (The
        // sleep only has a lower bound, which is all this needs.)
        tokio::time::sleep(retention * 3).await;
        store
            .apply_with_receipt(WS, record("a", 2), "new")
            .await
            .unwrap();
        assert_eq!(store.op_receipt(WS, "old").await.unwrap(), None);
        assert_eq!(store.op_receipt(WS, "new").await.unwrap(), Some(2));
        // The rows are untouched: only the receipt expired.
        assert_eq!(store.get(WS, "tasks", "a").await.unwrap().unwrap().seq, 2);
    }

    #[tokio::test]
    async fn a_restore_clears_receipts_of_both_generations() {
        // A retention far longer than the test, so the clock never turns the
        // generations over. The test does that by hand: sleeping into the
        // window between one retention and two is something a busy machine
        // can overshoot.
        let store = MemoryServerStore::with_receipt_retention(Duration::from_secs(3600));
        store
            .apply_with_receipt(WS, record("a", 1), "first")
            .await
            .unwrap();
        // What a write one retention later does: "first" moves to the older
        // generation.
        store.write(WS, |ws| {
            ws.receipts.previous = std::mem::take(&mut ws.receipts.current);
        });
        store
            .apply_with_receipt(WS, record("a", 2), "second")
            .await
            .unwrap();
        store.read(WS, |ws| {
            assert!(ws.receipts.previous.contains_key("first"));
            assert!(ws.receipts.current.contains_key("second"));
        });
        assert_eq!(store.op_receipt(WS, "first").await.unwrap(), Some(1));
        assert_eq!(store.op_receipt(WS, "second").await.unwrap(), Some(2));

        store.replace_all(WS, vec![]).await.unwrap();
        assert_eq!(store.op_receipt(WS, "first").await.unwrap(), None);
        assert_eq!(store.op_receipt(WS, "second").await.unwrap(), None);
    }

    // ----- locking -----

    #[test]
    fn work_in_one_workspace_does_not_block_another() {
        // Hold one workspace's lock (as a long snapshot would) and use
        // another workspace from a second thread. With a store-wide lock
        // that thread would never finish.
        let store = Arc::new(MemoryServerStore::new());
        let busy = store.workspace("busy");
        let guard = busy.write().unwrap();

        let (done, finished) = std::sync::mpsc::channel();
        let other = store.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            runtime.block_on(async {
                let seq = other.apply("free", record("a", 1)).await.unwrap();
                let meta = other.meta("free").await.unwrap();
                let page = other.changes_since("free", 0, 10).await.unwrap();
                done.send((seq, meta.cursor, page.changes.len())).unwrap();
            });
        });
        let result = finished
            .recv_timeout(Duration::from_secs(10))
            .expect("another workspace was blocked");
        assert_eq!(result, (1, 1, 1));
        drop(guard);
    }

    #[test]
    fn readers_of_one_workspace_do_not_block_each_other() {
        let store = Arc::new(MemoryServerStore::new());
        let ws = store.workspace(WS);
        let reading = ws.read().unwrap();

        let (done, finished) = std::sync::mpsc::channel();
        let other = store.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap();
            runtime.block_on(async {
                let meta = other.meta(WS).await.unwrap();
                let page = other.changes_since(WS, 0, 10).await.unwrap();
                done.send((meta.cursor, page.changes.len())).unwrap();
            });
        });
        let result = finished
            .recv_timeout(Duration::from_secs(10))
            .expect("a second reader was blocked");
        assert_eq!(result, (0, 0));
        drop(reading);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_writers_in_many_workspaces_keep_every_feed_consistent() {
        let store = Arc::new(MemoryServerStore::new());
        let mut tasks = Vec::new();
        for w in 0..8 {
            for writer in 0..4 {
                let store = store.clone();
                tasks.push(tokio::spawn(async move {
                    let workspace = format!("w{w}");
                    for n in 0..200u64 {
                        let id = format!("r{}", n % 10);
                        let op = format!("{writer}-{n}");
                        store
                            .apply_with_receipt(&workspace, record(&id, n), &op)
                            .await
                            .unwrap();
                        store.changes_since(&workspace, 0, 5).await.unwrap();
                    }
                }));
            }
        }
        for task in tasks {
            task.await.unwrap();
        }
        for w in 0..8 {
            let workspace = format!("w{w}");
            // 4 writers x 200 applies, one seq each, none lost or reused.
            assert_eq!(store.meta(&workspace).await.unwrap().cursor, 800);
            let page = store.changes_since(&workspace, 0, 100).await.unwrap();
            let seqs: Vec<u64> = page.changes.iter().map(|r| r.seq).collect();
            assert_eq!(seqs.len(), 10, "one row per record");
            assert!(seqs.windows(2).all(|pair| pair[0] < pair[1]));
            assert!(store
                .op_receipt(&workspace, "3-199")
                .await
                .unwrap()
                .is_some());
        }
    }
}
