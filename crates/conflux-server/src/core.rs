//! Transport-independent protocol logic: push, pull, snapshot, restore.
//!
//! [`SyncCore`] is the actual server; the axum layer in [`crate::http`] and
//! the in-process [`crate::loopback::LoopbackTransport`] are both thin
//! shells around it. Embed it directly for single-process apps, or put any
//! transport you like in front of it.

use crate::policy::{BasicValidator, Lww, MergeOutcome, MergePolicy, Validator};
use crate::store::{ServerStore, ServerStoreError};
use conflux_core::hlc::MAX_STAMP;
use conflux_core::types::{
    nests_deeper_than, OpOutcome, OpResult, PullRequest, PullResponse, PushRequest, PushResponse,
    Record, RecordKey, RemoteEvent, SnapshotPage, SnapshotResponse, MAX_PAYLOAD_DEPTH,
};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, Mutex as StdMutex, Weak};
use tokio::sync::{broadcast, Mutex as AsyncMutex};
use tracing::Instrument;

/// How many undelivered events one workspace's channel holds. A subscriber
/// further behind than this loses the oldest ones, which is safe because an
/// event only says "pull", and any later event (or the client's own
/// reconcile timer) says it again. Kept small on purpose: the buffer is
/// allocated per subscribed workspace.
const EVENT_BUFFER: usize = 16;

/// Most bytes of record JSON one pull page carries. A page always carries
/// at least one record, so a single record above the budget still gets
/// through; the page then ends with it.
///
/// Without this bound a page is bounded by its row count alone, and a few
/// hundred large records make a response that a slow link cannot finish
/// inside a client's request timeout. That client would ask for the same
/// page again and again and never catch up.
const PULL_PAGE_BYTES: usize = 1024 * 1024;

/// Rows the first store read of a pull asks for. Most pulls follow a
/// `Changed` event and find a handful of rows, so one small read answers
/// them. A longer page is filled by further reads, each sized by what the
/// rows so far weighed. Kept small because these rows are read before
/// anything is known about their size: sixteen of the largest records the
/// default validator admits are 8 MiB.
const PULL_FIRST_READ: usize = 16;

/// Changefeed rows one page of a paged snapshot looks through at most.
/// Deletions are looked through and left out, so the bound is on the work
/// a request does, and a stretch of the feed that holds nothing but
/// deletions still gets a reader forward by this much. Their size counts
/// towards the page's byte budget like any row's, which keeps what one
/// request reads into memory at about [`PULL_PAGE_BYTES`] either way.
const SNAPSHOT_PAGE_ROWS: usize = 10_000;

/// One event channel per workspace that currently has subscribers.
type EventChannels = StdMutex<HashMap<String, broadcast::Sender<RemoteEvent>>>;

/// Why a push was not processed at all. (Per-op refusals and skips are not
/// errors; they are outcomes inside a successful [`PushResponse`].)
#[derive(Debug, thiserror::Error)]
pub enum PushError {
    /// The client's generation is stale: the whole request was fenced
    /// before anything was applied.
    #[error("stale generation (server is at {server_generation})")]
    Stale {
        /// The workspace's current generation, for the client to adopt.
        server_generation: u64,
    },
    /// The store failed. Whether ops before the failure were applied is
    /// the store's to say (see [`ServerStore::apply_batch`]); either way
    /// the client retries the whole request, and what was applied is
    /// answered from its receipts.
    #[error(transparent)]
    Store(#[from] ServerStoreError),
}

/// How one op of a push is answered, while the push is being decided.
enum Answer {
    /// Already settled: answered from a receipt, refused or skipped.
    Known(OpResult),
    /// Applied by the write at this place in the batch handed to the
    /// store, at the seq the store gives that write.
    Write(usize),
}

/// An event tagged with the workspace it belongs to, for code that relays
/// the events of several workspaces over one channel of its own. The core
/// does not produce this type: [`SyncCore::subscribe`] is per workspace and
/// yields bare [`RemoteEvent`]s.
#[derive(Clone, Debug)]
pub struct WorkspaceEvent {
    /// The workspace the event belongs to.
    pub workspace: String,
    /// The invalidation signal itself.
    pub event: RemoteEvent,
}

/// The server: one instance serves any number of workspaces.
///
/// The core never creates or lists workspaces itself; it passes the name
/// it is given to the store (the reference store creates one on first use,
/// empty, at generation 1). Deciding which names a caller may use is the
/// job of whatever sits in front (see [`crate::http::Authenticator`]).
///
/// Writes to one workspace are serialized by a per-workspace lock held
/// across the whole push (or restore), so merge policies always see the
/// version they are about to replace. Different workspaces do not contend.
/// Share the core between handlers with an `Arc`.
///
/// # A write that has started is finished
///
/// [`push`](Self::push) and [`restore`](Self::restore) run to completion
/// even if the caller stops waiting: the future is dropped because a client
/// hung up, a timeout fired or a task was aborted. Under a Tokio runtime
/// the work is carried by a task of its own, and the caller only awaits its
/// answer.
///
/// That is what keeps the workspace lock meaningful with a store that does
/// its writing on another thread (as `conflux-server-sqlite` does). Were
/// the work to stop where its caller did, the lock would be released while
/// the store was still committing, and the next push could read the
/// record, decide against the old version and overwrite the newer one.
/// The result the caller is no longer there for is not lost either: the
/// write has its receipt, and its event is emitted as usual.
///
/// Without a Tokio runtime there is no task to hand the work to, and it
/// runs in the caller's future as it always did. That is as safe as the
/// store: one that finishes each call before it returns (the in-memory
/// store) loses nothing to a dropped future.
pub struct SyncCore<S: ServerStore> {
    /// Everything the core is made of, shared with the tasks that carry
    /// out its writes.
    shared: Arc<Shared<S>>,
}

struct Shared<S: ServerStore> {
    store: S,
    validator: Arc<dyn Validator>,
    merge: Arc<dyn MergePolicy>,
    /// A channel per subscribed workspace, so an event wakes only the
    /// subscribers it is for: the cost of a write does not grow with the
    /// number of clients connected to other workspaces. Entries are created
    /// by the first subscriber and removed with the last.
    events: Arc<EventChannels>,
    /// Per-workspace write locks, created on first use and never removed.
    locks: StdMutex<HashMap<String, Arc<AsyncMutex<()>>>>,
}

impl<S: ServerStore> SyncCore<S> {
    /// Defaults: [`BasicValidator`] and whole-record [`Lww`] merging.
    pub fn new(store: S) -> Self {
        Self::with(store, BasicValidator::default(), Lww::default())
    }

    /// A core with explicit policies.
    ///
    /// ```
    /// use conflux_server::{BasicValidator, FieldLww, MemoryServerStore, SyncCore};
    ///
    /// // Only two collections exist; concurrent edits merge field by field.
    /// let core = SyncCore::with(
    ///     MemoryServerStore::new(),
    ///     BasicValidator::with_collections(["tasks", "notes"]),
    ///     FieldLww::default(),
    /// );
    /// # let _ = core;
    /// ```
    pub fn with(store: S, validator: impl Validator, merge: impl MergePolicy) -> Self {
        Self {
            shared: Arc::new(Shared {
                store,
                validator: Arc::new(validator),
                merge: Arc::new(merge),
                events: Arc::new(StdMutex::new(HashMap::new())),
                locks: StdMutex::new(HashMap::new()),
            }),
        }
    }

    /// Direct access to the store, for admin tooling and tests. Writing
    /// through it bypasses the workspace lock, validation, receipts and
    /// events: use [`Self::push`] and [`Self::restore`] for anything a
    /// client should notice.
    pub fn store(&self) -> &S {
        &self.shared.store
    }

    /// Subscribe to one workspace's invalidation events, from now on.
    pub fn subscribe(&self, workspace: &str) -> WorkspaceEvents {
        let mut channels = self.shared.events.lock().expect("event table poisoned");
        // Subscribing under the table lock is what lets the last
        // subscriber's drop remove the entry without racing a new one.
        let rx = match channels.get(workspace) {
            Some(tx) => tx.subscribe(),
            None => {
                let (tx, rx) = broadcast::channel(EVENT_BUFFER);
                channels.insert(workspace.to_string(), tx);
                rx
            }
        };
        WorkspaceEvents {
            workspace: workspace.to_string(),
            rx: Some(rx),
            channels: Arc::downgrade(&self.shared.events),
        }
    }

    /// Apply a batch of client ops. Generation-fenced as a whole; then each
    /// op is answered individually: receipt replay, validation, merge.
    ///
    /// Before any policy runs, two protocol rules are applied. An op whose
    /// `updated_at` exceeds [`MAX_STAMP`] is refused: such a stamp is not
    /// valid in the protocol. So is a put whose payload nests deeper than
    /// [`MAX_PAYLOAD_DEPTH`]: it could be stored and then never read back
    /// or handed to a replica.
    ///
    /// Every op is decided first, in order, and an earlier op's effect is
    /// visible to the merge of a later one. What the ops come to is then
    /// handed to the store in one call ([`ServerStore::apply_batch`]), so a
    /// durable store can commit a push once and not once per op.
    ///
    /// A batch is a transaction only if the store makes that call one. The
    /// protocol does not need it to be: a failed push is retried whole, and
    /// receipts answer for whatever part of it the store kept.
    /// On success one `Changed` event is emitted, carrying the highest seq
    /// the batch produced (none if nothing was applied).
    ///
    /// Once started, a push is carried through whether or not the caller
    /// keeps waiting (see the type's docs).
    ///
    /// # Errors
    ///
    /// [`PushError::Stale`] if `req.generation` is not the workspace's
    /// current generation (nothing was applied); [`PushError::Store`] if
    /// the store failed.
    pub async fn push(&self, workspace: &str, req: PushRequest) -> Result<PushResponse, PushError> {
        let shared = self.shared.clone();
        let workspace = workspace.to_string();
        to_completion(async move { shared.push(&workspace, req).await }).await?
    }

    /// Changes after a cursor (the compacted changefeed).
    ///
    /// Reads do not take the write lock, so a pull never waits behind a
    /// large push. The price is that generation and page are read in two
    /// steps: a restore landing in between yields a page labelled with the
    /// old generation. Clients tolerate that (their next pull or push sees
    /// the new generation and adopts a snapshot, replacing everything).
    ///
    /// A `limit` of 0 is treated as 1, so every non-final page makes
    /// progress.
    ///
    /// A page is bounded by size as well as by `limit`: it ends once it
    /// holds about 1 MiB of records, with `has_more` set, and the client's
    /// next pull carries on from its cursor. The bound never holds a
    /// record back: a page carries at least one, however large. Rows are
    /// read from the store in a few steps sized to that budget, so a pull
    /// over large records does not load a whole `limit` of them to send a
    /// few.
    pub async fn pull(
        &self,
        workspace: &str,
        req: PullRequest,
    ) -> Result<PullResponse, ServerStoreError> {
        let generation = self.shared.store.meta(workspace).await?.generation;
        let limit = req.limit.max(1) as usize;
        let (changes, cursor, has_more) = self.feed_page(workspace, req.since, limit).await?;
        Ok(PullResponse {
            generation,
            changes,
            cursor,
            has_more,
        })
    }

    /// One page of a snapshot read in pages: the live records among the
    /// changefeed rows after `after`, bounded like a page of [`pull`]
    /// (about 1 MiB), with where to go on from. See [`SnapshotPage`] for
    /// how a client puts the pages together and why the result is sound.
    ///
    /// This is how a workspace of any size is handed out without building
    /// a response as large as the workspace, which is what [`snapshot`]
    /// does. Like a pull it takes no lock and never waits behind a push.
    ///
    /// The first page (`after` 0) carries the cursor the whole snapshot
    /// stands on. It is read before any row, so no row is behind it. If
    /// that page turns out to reach the end of the feed, it is the whole
    /// workspace as of where it ended, and says so by carrying that
    /// position instead.
    ///
    /// [`pull`]: Self::pull
    /// [`snapshot`]: Self::snapshot
    pub async fn snapshot_page(
        &self,
        workspace: &str,
        after: u64,
    ) -> Result<SnapshotPage, ServerStoreError> {
        let store = &self.shared.store;
        loop {
            // Read before any row, so no row of the page is behind it.
            let meta = store.meta(workspace).await?;
            let (mut records, next, has_more) =
                self.feed_page(workspace, after, SNAPSHOT_PAGE_ROWS).await?;
            // A restore that landed while the rows were read would leave
            // the page labelled with one generation and filled from
            // another. Generations only go up, so the same one before and
            // after means every row came from it.
            if store.meta(workspace).await?.generation != meta.generation {
                continue;
            }
            // A deletion made while the pages are being read reaches the
            // client through the changefeed afterwards; one made before
            // is of a record the client never saw.
            records.retain(|record| !record.deleted);
            let cursor = if after == 0 && !has_more {
                meta.cursor.max(next)
            } else {
                meta.cursor
            };
            return Ok(SnapshotPage {
                generation: meta.generation,
                cursor,
                records,
                has_more,
                next,
            });
        }
    }

    /// The changefeed rows after `since`: at most `limit` of them and about
    /// [`PULL_PAGE_BYTES`], but at least one if there is one. Returns the
    /// rows, the position they reach, and whether the feed goes on.
    async fn feed_page(
        &self,
        workspace: &str,
        since: u64,
        limit: usize,
    ) -> Result<(Vec<Record>, u64, bool), ServerStoreError> {
        let store = &self.shared.store;
        let mut changes: Vec<Record> = Vec::new();
        let mut bytes = 0usize;
        let mut reads = 0usize;
        let mut cursor = since;
        let mut ask = limit.min(PULL_FIRST_READ);
        let (cursor, has_more) = 'page: loop {
            let read = store.changes_since(workspace, cursor, ask).await?;
            reads += 1;
            let rows = read.changes.len();
            for record in read.changes {
                let size = encoded_len(&record);
                if !changes.is_empty() && bytes.saturating_add(size) > PULL_PAGE_BYTES {
                    // The budget is spent. This row and those after it
                    // wait for the next pull, which starts after the last
                    // row kept.
                    break 'page (cursor, true);
                }
                bytes = bytes.saturating_add(size);
                cursor = record.seq;
                changes.push(record);
            }
            // Every row of the read was kept. The page is complete when the
            // feed has nothing more, or the page is full either way. (An
            // empty read that claims more would never end: taken as final.)
            if !read.has_more || rows == 0 || changes.len() >= limit || bytes >= PULL_PAGE_BYTES {
                break (read.cursor, read.has_more);
            }
            cursor = read.cursor;
            // Ask for as many rows as should fit what is left of the
            // budget, going by the rows so far.
            let average = (bytes / changes.len()).max(1);
            ask = ((PULL_PAGE_BYTES - bytes) / average).clamp(1, limit - changes.len());
        };
        if reads > 1 {
            keep_latest_versions(&mut changes);
        }
        Ok((changes, cursor, has_more))
    }

    /// Full workspace state (live records only).
    ///
    /// Taken under the write lock: the records, cursor and generation
    /// describe one instant, with no push or restore half-applied. Clients
    /// rely on that to resume pulling exactly where the snapshot ends.
    ///
    /// The answer is as large as the workspace. That suits a backup, an
    /// in-process replica and a small workspace; over a network, hand a
    /// large one out with [`snapshot_page`](Self::snapshot_page).
    pub async fn snapshot(&self, workspace: &str) -> Result<SnapshotResponse, ServerStoreError> {
        let lock = self.shared.write_lock(workspace);
        let _guard = lock.lock().await;
        let (records, meta) = self.shared.store.snapshot(workspace).await?;
        Ok(SnapshotResponse {
            generation: meta.generation,
            cursor: meta.cursor,
            records,
        })
    }

    /// Replace the workspace with restored state (e.g. from a backup). The
    /// generation bump makes every replica adopt the result through a
    /// snapshot; their queued pre-restore work is rebased and replayed
    /// client-side, deliberately. Returns the new generation.
    ///
    /// The `seq`, and any `deleted` rows, in `records` are taken as the
    /// store defines for `replace_all`: the reference store assigns fresh
    /// seqs and keeps tombstones as tombstones. Pass the output of an
    /// earlier snapshot to restore live state only.
    ///
    /// Once started, a restore is carried through whether or not the
    /// caller keeps waiting (see the type's docs).
    ///
    /// ```
    /// use conflux_server::{MemoryServerStore, SyncCore};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let core = SyncCore::new(MemoryServerStore::new());
    /// let backup = core.snapshot("workspace").await?.records;
    /// // ...later, roll the workspace back to that point:
    /// let generation = core.restore("workspace", backup).await?;
    /// assert_eq!(generation, 2);
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// [`ServerStoreError::Backend`] if the store failed, or if a record's
    /// payload nests deeper than [`MAX_PAYLOAD_DEPTH`]. In the second case
    /// the restore is turned down before it starts and the workspace is
    /// left as it was.
    pub async fn restore(
        &self,
        workspace: &str,
        records: Vec<Record>,
    ) -> Result<u64, ServerStoreError> {
        // The same protocol rule a push applies to each op. A restore has
        // no per-record answer to give, so one such record stops it.
        if let Some(deep) = records
            .iter()
            .find(|record| nests_deeper_than(&record.data, MAX_PAYLOAD_DEPTH))
        {
            return Err(ServerStoreError::Backend(format!(
                "record {} is nested more than {MAX_PAYLOAD_DEPTH} levels deep; nothing was restored",
                deep.key()
            )));
        }
        let shared = self.shared.clone();
        let workspace = workspace.to_string();
        to_completion(async move { shared.restore(&workspace, records).await }).await?
    }
}

/// Run `work` so that it finishes even if the caller stops waiting for it.
///
/// Under a Tokio runtime the work becomes a task of its own; dropping the
/// returned future then only drops the wait. With no runtime to carry it,
/// the work runs in the caller's future.
///
/// # Errors
///
/// [`ServerStoreError::Backend`] if the task was stopped before it
/// finished, which only a runtime that is shutting down does. A panic in
/// the work is passed on to the caller unchanged.
async fn to_completion<T: Send + 'static>(
    work: impl Future<Output = T> + Send + 'static,
) -> Result<T, ServerStoreError> {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return Ok(work.await);
    };
    // The caller's span goes along, so what the work logs still names the
    // request it belongs to.
    match runtime.spawn(work.in_current_span()).await {
        Ok(done) => Ok(done),
        Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
        Err(e) => Err(ServerStoreError::Backend(format!(
            "the write was stopped before it finished: {e}"
        ))),
    }
}

/// Bytes of `record` as JSON, the form a pull page carries it in. Counted
/// without building the encoding.
fn encoded_len(record: &Record) -> usize {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(buf.len());
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    match serde_json::to_writer(&mut count, record) {
        Ok(()) => count.0,
        // Cannot be encoded: larger than any budget, so it travels alone
        // and the failure surfaces where the page is really encoded.
        Err(_) => usize::MAX,
    }
}

/// Drop every version of a record that a later row of the same page
/// supersedes.
///
/// One store read never holds a record twice: the feed is compacted. A
/// page put together from several reads can, when the record was written
/// again between two of them. The later version is the only one the feed
/// still has, so it is the only one the page hands on.
fn keep_latest_versions(changes: &mut Vec<Record>) {
    let mut seen: HashSet<RecordKey> = HashSet::with_capacity(changes.len());
    let mut latest = vec![false; changes.len()];
    for (at, record) in changes.iter().enumerate().rev() {
        latest[at] = seen.insert(record.key());
    }
    let mut latest = latest.into_iter();
    changes.retain(|_| latest.next().unwrap_or(true));
}

impl<S: ServerStore> Shared<S> {
    fn write_lock(&self, workspace: &str) -> Arc<AsyncMutex<()>> {
        let mut locks = self.locks.lock().expect("lock table poisoned");
        // Looked up before inserting, so the common case allocates nothing.
        if let Some(lock) = locks.get(workspace) {
            return lock.clone();
        }
        locks.entry(workspace.to_string()).or_default().clone()
    }

    fn emit(&self, workspace: &str, event: RemoteEvent) {
        // The sender is cloned out so that waking subscribers happens
        // outside the table lock. No entry means nobody is listening.
        let tx = self
            .events
            .lock()
            .expect("event table poisoned")
            .get(workspace)
            .cloned();
        if let Some(tx) = tx {
            let _ = tx.send(event);
        }
    }

    /// The body of [`SyncCore::push`].
    async fn push(&self, workspace: &str, req: PushRequest) -> Result<PushResponse, PushError> {
        let lock = self.write_lock(workspace);
        let _guard = lock.lock().await;

        // The fence is checked under the write lock, so a restore cannot
        // slip in between the check and the first applied op.
        let meta = self.store.meta(workspace).await?;
        if req.generation != meta.generation {
            return Err(PushError::Stale {
                server_generation: meta.generation,
            });
        }

        // Decide every op before storing anything. `writes` is what the
        // push comes to; `answers` holds, for each op in order, its answer
        // or the write that will supply it.
        let mut answers: Vec<(String, Answer)> = Vec::with_capacity(req.ops.len());
        let mut writes: Vec<(Record, String)> = Vec::new();
        // Where in `writes` the latest version of a record is, so that a
        // later op on the same record merges against what the earlier one
        // made of it and not against what the store still holds.
        let mut latest: HashMap<RecordKey, usize> = HashMap::new();
        // The ops this push is going to apply, by id. The same op twice in
        // one push is applied once and answered twice, exactly as its
        // receipt would have answered the second had the first been stored.
        let mut planned: HashMap<String, usize> = HashMap::new();
        for op in req.ops {
            if let Some(&write) = planned.get(&op.op_id) {
                answers.push((op.op_id, Answer::Write(write)));
                continue;
            }
            // Idempotent replay: a lost response is answered from the receipt.
            // Checked before validation on purpose, so tightening the
            // validator later cannot turn an already-applied op into a
            // refusal on retry. Only applied ops have receipts; a skipped
            // or refused op is simply re-evaluated, which is why both
            // decisions are required to be deterministic.
            if let Some(seq) = self.store.op_receipt(workspace, &op.op_id).await? {
                answers.push((op.op_id, Answer::Known(OpResult::Applied { seq })));
                continue;
            }
            // A protocol rule, not a policy: no validator can switch it
            // off. A stamp beyond the valid range would otherwise be
            // stored, win every later comparison, and be handed to every
            // replica.
            if op.updated_at > MAX_STAMP {
                let reason = format!(
                    "timestamp {} is outside the valid range (at most {MAX_STAMP})",
                    op.updated_at
                );
                tracing::warn!(workspace, op = %op.key(), reason, "op refused");
                answers.push((op.op_id, Answer::Known(OpResult::Refused { reason })));
                continue;
            }
            // The other protocol rule. Such a payload could be stored and
            // then not read back, by a store that keeps rows as JSON or by
            // the replicas a pull would hand it to.
            if op
                .data
                .as_ref()
                .is_some_and(|data| nests_deeper_than(data, MAX_PAYLOAD_DEPTH))
            {
                let reason = format!("payload is nested more than {MAX_PAYLOAD_DEPTH} levels deep");
                tracing::warn!(workspace, op = %op.key(), reason, "op refused");
                answers.push((op.op_id, Answer::Known(OpResult::Refused { reason })));
                continue;
            }
            if let Err(reason) = self.validator.validate(&op) {
                tracing::warn!(workspace, op = %op.key(), reason, "op refused");
                answers.push((op.op_id, Answer::Known(OpResult::Refused { reason })));
                continue;
            }
            let key = op.key();
            let stored;
            let existing = match latest.get(&key) {
                Some(&write) => Some(&writes[write].0),
                None => {
                    stored = self.store.get(workspace, &op.collection, &op.id).await?;
                    stored.as_ref()
                }
            };
            match self.merge.merge(existing, &op) {
                MergeOutcome::Apply {
                    data,
                    updated_at,
                    deleted,
                } => {
                    let record = Record {
                        collection: op.collection,
                        id: op.id,
                        data,
                        updated_at,
                        deleted,
                        seq: 0,
                    };
                    let write = writes.len();
                    latest.insert(key, write);
                    planned.insert(op.op_id.clone(), write);
                    answers.push((op.op_id.clone(), Answer::Write(write)));
                    // Row and receipt travel together, so that an op is
                    // never stored without the means to recognise its
                    // retry (as far as the store can make the pair
                    // atomic; see `ServerStore::apply_with_receipt`).
                    writes.push((record, op.op_id));
                }
                MergeOutcome::Skip { reason } => {
                    answers.push((op.op_id, Answer::Known(OpResult::Skipped { reason })));
                }
            }
        }

        let seqs = if writes.is_empty() {
            Vec::new()
        } else {
            let asked = writes.len();
            let seqs = self.store.apply_batch(workspace, writes).await?;
            // A store that answers for fewer writes than it was given has
            // lost track of some. Better an outage, which the client
            // retries, than an op acknowledged at a seq nobody knows.
            if seqs.len() != asked {
                return Err(ServerStoreError::Backend(format!(
                    "the store answered for {} of {asked} writes",
                    seqs.len()
                ))
                .into());
            }
            seqs
        };
        let max_seq = seqs.iter().copied().max().unwrap_or(0);
        let outcomes = answers
            .into_iter()
            .map(|(op_id, answer)| OpOutcome {
                op_id,
                result: match answer {
                    Answer::Known(result) => result,
                    Answer::Write(write) => OpResult::Applied { seq: seqs[write] },
                },
            })
            .collect();
        // Signal after releasing the lock: a client woken by the event can
        // pull immediately without queueing behind this push.
        drop(_guard);

        if max_seq > 0 {
            self.emit(workspace, RemoteEvent::Changed { seq: max_seq });
        }
        Ok(PushResponse {
            generation: meta.generation,
            outcomes,
        })
    }

    /// The body of [`SyncCore::restore`].
    async fn restore(
        &self,
        workspace: &str,
        records: Vec<Record>,
    ) -> Result<u64, ServerStoreError> {
        let lock = self.write_lock(workspace);
        let _guard = lock.lock().await;
        let meta = self.store.replace_all(workspace, records).await?;
        drop(_guard);
        tracing::info!(
            workspace,
            generation = meta.generation,
            "workspace restored"
        );
        self.emit(
            workspace,
            RemoteEvent::GenerationChanged {
                generation: meta.generation,
            },
        );
        Ok(meta.generation)
    }
}

/// A subscription to one workspace's events. Created by
/// [`SyncCore::subscribe`]; dropping it unsubscribes.
pub struct WorkspaceEvents {
    workspace: String,
    /// `Some` until the subscription is dropped.
    rx: Option<broadcast::Receiver<RemoteEvent>>,
    /// Weak, so that subscriptions do not keep the channels open once the
    /// core is gone: that is how [`Self::recv`] learns to return `None`.
    channels: Weak<EventChannels>,
}

impl WorkspaceEvents {
    /// Next event for this workspace. `None` when the core is gone.
    /// A subscriber that falls behind skips the oldest events, which is
    /// safe: events only signal, data flows through pulls.
    pub async fn recv(&mut self) -> Option<RemoteEvent> {
        let rx = self.rx.as_mut()?;
        loop {
            match rx.recv().await {
                Ok(event) => return Some(event),
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }
}

impl Drop for WorkspaceEvents {
    fn drop(&mut self) {
        let Some(channels) = self.channels.upgrade() else {
            return;
        };
        // A poisoned table is still a valid map; a destructor must not panic.
        let mut channels = channels.lock().unwrap_or_else(|e| e.into_inner());
        // Unsubscribe under the lock, then drop the channel if that was its
        // last subscriber, so the table holds only workspaces someone is
        // listening to.
        self.rx = None;
        if channels
            .get(&self.workspace)
            .is_some_and(|tx| tx.receiver_count() == 0)
        {
            channels.remove(&self.workspace);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryServerStore;
    use conflux_core::types::{OpKind, Operation};

    fn put(op_id: &str, id: &str, updated_at: u64) -> PushRequest {
        PushRequest {
            client_id: "test".into(),
            generation: 1,
            ops: vec![Operation {
                op_id: op_id.into(),
                collection: "tasks".into(),
                id: id.into(),
                kind: OpKind::Put,
                data: Some(serde_json::json!({})),
                updated_at,
                generation: 1,
            }],
        }
    }

    fn channel_count<S: ServerStore>(core: &SyncCore<S>) -> usize {
        core.shared.events.lock().unwrap().len()
    }

    #[tokio::test]
    async fn a_workspace_has_an_event_channel_only_while_someone_listens() {
        let core = SyncCore::new(MemoryServerStore::new());
        assert_eq!(channel_count(&core), 0);

        let first = core.subscribe("a");
        let second = core.subscribe("a");
        let other = core.subscribe("b");
        assert_eq!(channel_count(&core), 2);

        drop(first);
        assert_eq!(channel_count(&core), 2, "`a` still has a subscriber");
        drop(second);
        assert_eq!(channel_count(&core), 1);
        drop(other);
        assert_eq!(channel_count(&core), 0);

        // Pushing to a workspace nobody listens to creates no channel.
        core.push("a", put("op-1", "t1", 10)).await.unwrap();
        assert_eq!(channel_count(&core), 0);
    }

    #[tokio::test]
    async fn a_new_subscriber_after_the_last_one_left_still_hears_events() {
        let core = SyncCore::new(MemoryServerStore::new());
        drop(core.subscribe("a"));

        let mut events = core.subscribe("a");
        core.push("a", put("op-1", "t1", 10)).await.unwrap();
        assert_eq!(events.recv().await, Some(RemoteEvent::Changed { seq: 1 }));
    }

    #[tokio::test]
    async fn every_subscriber_of_a_workspace_hears_each_event() {
        let core = SyncCore::new(MemoryServerStore::new());
        let mut subscribers: Vec<_> = (0..5).map(|_| core.subscribe("a")).collect();
        core.push("a", put("op-1", "t1", 10)).await.unwrap();
        for events in &mut subscribers {
            assert_eq!(events.recv().await, Some(RemoteEvent::Changed { seq: 1 }));
        }
    }

    #[test]
    fn a_page_keeps_only_the_latest_version_of_each_record() {
        let row = |id: &str, seq: u64| Record {
            collection: "tasks".into(),
            id: id.into(),
            data: serde_json::json!({ "seq": seq }),
            updated_at: seq,
            deleted: false,
            seq,
        };
        let seqs = |rows: &[Record]| rows.iter().map(|r| r.seq).collect::<Vec<_>>();

        // t1 and t3 were written again while the page was being read.
        let mut page = vec![
            row("t1", 1),
            row("t2", 2),
            row("t3", 3),
            row("t1", 4),
            row("t4", 5),
            row("t3", 6),
        ];
        keep_latest_versions(&mut page);
        assert_eq!(seqs(&page), [2, 4, 5, 6]);

        // Nothing to drop, nothing dropped; the same id in another
        // collection is another record.
        let mut other = row("t1", 3);
        other.collection = "notes".into();
        let mut page = vec![row("t1", 1), row("t2", 2), other];
        keep_latest_versions(&mut page);
        assert_eq!(seqs(&page), [1, 2, 3]);

        let mut empty: Vec<Record> = Vec::new();
        keep_latest_versions(&mut empty);
        assert!(empty.is_empty());
    }

    #[test]
    fn a_record_is_sized_as_its_json() {
        let record = Record {
            collection: "tasks".into(),
            id: "t1".into(),
            data: serde_json::json!({ "title": "Ship it", "tags": ["a", "b"] }),
            updated_at: 1024,
            deleted: false,
            seq: 7,
        };
        assert_eq!(
            encoded_len(&record),
            serde_json::to_vec(&record).unwrap().len()
        );
        let tombstone = Record::tombstone("tasks", "t1", 2048);
        assert_eq!(
            encoded_len(&tombstone),
            serde_json::to_vec(&tombstone).unwrap().len()
        );
    }

    #[tokio::test]
    async fn a_subscription_outliving_the_core_is_dropped_cleanly() {
        let core = SyncCore::new(MemoryServerStore::new());
        let mut events = core.subscribe("a");
        drop(core);
        assert_eq!(events.recv().await, None);
        // And again: the closed state is stable.
        assert_eq!(events.recv().await, None);
        drop(events);
    }
}
