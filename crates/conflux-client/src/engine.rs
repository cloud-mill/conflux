//! The sync engine: a single background task that owns all replica writes.
//!
//! Design:
//!
//! - **Outbox capture.** Every local mutation writes the record and queues
//!   an op in one atomic store step, so a crash never loses captured work.
//! - **Idempotent push.** Ops carry client-generated ids; before a batch is
//!   sent its ops are frozen (marked in-flight). A lost response is retried
//!   with the exact same payloads and the server answers from receipts.
//! - **Pull is the only data path.** Live events, reconnects and the
//!   reconcile timer all just trigger the same serialized catch-up; missed
//!   events are harmless.
//! - **Pending wins the display.** Remote puts never clobber records with
//!   queued local intent (the resolver decides; default keeps local). The
//!   push then merges server-side and the post-flush pull redelivers truth.
//!   Remote deletions always apply: tombstones win.
//! - **Generation fencing.** A server-side restore bumps the workspace
//!   generation. Writes are stamped with the generation they were made
//!   under; on adoption the engine archives what the replay will overlay,
//!   rebases queued work per op (never on a meta transition), replays it,
//!   and keeps going. No user intervention, nothing silently dropped.
//! - **Self-repair.** Any acknowledged-but-not-applied op (skipped,
//!   refused, or a replayed receipt at or behind the cursor) can leave the
//!   replica showing state the changefeed will never correct; the engine
//!   schedules a snapshot repair for exactly those cases.
//!
//! Everything is autonomous: the app gets status and events, never chores.
//!
//! # Shape of the task
//!
//! [`SyncEngineBuilder::spawn`] starts one Tokio task and returns a
//! [`SyncHandle`]. The task is a `select!` loop over four wake-up sources -
//! commands from handles, transport events, the reconcile timer, and a
//! one-shot "wake" deadline used for both write debouncing and retry
//! backoff - and every one of them funnels into the same
//! flush-repair-pull cycle. Nothing else ever writes to the store, which is
//! what lets the store contract skip write arbitration entirely.
//!
//! The loop does one thing at a time, with one exception that matters to
//! users: while a cycle is waiting on the network, local writes are still
//! captured. Each network call is awaited together with the command
//! channel, so a [`SyncHandle::put`] issued mid-cycle returns as soon as
//! the store has it, however slow the server is. That is safe because a
//! capture only ever touches the record cache and the *unfrozen* tail of
//! the outbox, and every step of a cycle re-reads the outbox after its
//! network call returns. (`sync_now` and `shutdown` requests that arrive
//! mid-cycle wait for the cycle to finish, as they always did.) Reads
//! never involve the task at all; they go straight to the store.

use crate::config::EngineConfig;
use crate::events::{SyncEvent, SyncStatus};
use conflux_core::hlc::{system_now_ms, Hlc};
use conflux_core::merge::{stamp_field_clocks, FIELD_CLOCKS_KEY};
use conflux_core::resolver::{PendingWins, Resolution, Resolver};
use conflux_core::store::{LocalStore, PendingOp, StoreError};
use conflux_core::transport::{Transport, TransportError};
use conflux_core::types::{
    OpKind, OpResult, Operation, PullRequest, PushRequest, Record, RecordKey, RecoveryEntry,
    RecoveryKind, RemoteEvent, SyncMeta,
};
use serde_json::Value;
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::JoinHandle;

/// Why a [`SyncHandle`] call or [`SyncEngineBuilder::spawn`] failed.
///
/// Note what is absent: there is no network variant. Sync trouble never
/// surfaces as an error from the API; it shows up as [`SyncStatus::Offline`]
/// and heals on its own.
#[derive(Debug, thiserror::Error)]
pub enum EngineError {
    /// The local store failed. For a write this means the mutation was NOT
    /// captured: nothing was queued, and the caller should retry or report.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The engine task is gone: [`SyncHandle::shutdown`] was called, or the
    /// task panicked. Queued work is still in the store.
    #[error("engine is shut down")]
    Closed,
    /// The builder was missing a required part; the message says which.
    #[error("engine misconfigured: {0}")]
    Misconfigured(&'static str),
}

/// Wall clock in milliseconds since the Unix epoch (injectable for tests).
type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// A request from a [`SyncHandle`] to the engine task. Each carries a
/// oneshot for its reply, so callers can await completion.
enum Command {
    Put {
        collection: String,
        id: String,
        data: Value,
        reply: oneshot::Sender<Result<(), EngineError>>,
    },
    Delete {
        collection: String,
        id: String,
        reply: oneshot::Sender<Result<(), EngineError>>,
    },
    Flush {
        reply: oneshot::Sender<()>,
    },
    Shutdown {
        reply: oneshot::Sender<()>,
    },
}

/// Entry point: `SyncEngine::builder()`.
///
/// The engine itself is never handed out; [`SyncEngineBuilder::spawn`]
/// moves it into a background task and returns a [`SyncHandle`].
///
/// ```
/// use conflux_client::{MemoryStore, SyncEngine, SyncStatus};
/// use conflux_server::{LoopbackTransport, MemoryServerStore, SyncCore};
/// use serde_json::json;
/// use std::sync::Arc;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// // An in-process server; swap in `conflux_http::HttpTransport` for a real one.
/// let server = Arc::new(SyncCore::new(MemoryServerStore::new()));
///
/// let sync = SyncEngine::builder()
///     .store(MemoryStore::new())
///     .transport(LoopbackTransport::new(server.clone(), "my-workspace"))
///     .spawn()
///     .await?;
///
/// sync.put("tasks", "t1", json!({ "title": "Ship it" })).await?;
/// // The write is visible locally at once...
/// assert!(sync.get("tasks", "t1").await?.is_some());
/// // ...and reaches the server in the background (`sync_now` just waits for it).
/// sync.sync_now().await?;
/// assert_eq!(sync.status(), SyncStatus::Synced);
///
/// sync.shutdown().await;
/// # Ok(())
/// # }
/// ```
pub struct SyncEngine;

impl SyncEngine {
    /// Start configuring an engine. A store and a transport are required;
    /// everything else has a default ([`PendingWins`] resolver,
    /// [`EngineConfig::default`], the system clock).
    pub fn builder() -> SyncEngineBuilder {
        SyncEngineBuilder {
            store: None,
            transport: None,
            resolver: Arc::new(PendingWins),
            config: EngineConfig::default(),
            clock: Arc::new(system_now_ms),
        }
    }
}

/// Configures and starts an engine. Obtained from [`SyncEngine::builder`].
pub struct SyncEngineBuilder {
    store: Option<Arc<dyn LocalStore>>,
    transport: Option<Arc<dyn Transport>>,
    resolver: Arc<dyn Resolver>,
    config: EngineConfig,
    clock: Clock,
}

impl SyncEngineBuilder {
    /// The replica's local store (required). The engine becomes its only
    /// writer: do not write to the same store from anywhere else, and do
    /// not start a second engine on it while this one runs.
    pub fn store(mut self, store: impl LocalStore) -> Self {
        self.store = Some(Arc::new(store));
        self
    }

    /// Like [`Self::store`], for a store that is already shared (to keep a
    /// handle for inspection, or to restart an engine on the same store).
    pub fn store_arc(mut self, store: Arc<dyn LocalStore>) -> Self {
        self.store = Some(store);
        self
    }

    /// How the replica reaches its server (required).
    pub fn transport(mut self, transport: impl Transport) -> Self {
        self.transport = Some(Arc::new(transport));
        self
    }

    /// Like [`Self::transport`], for a transport that is already shared.
    pub fn transport_arc(mut self, transport: Arc<dyn Transport>) -> Self {
        self.transport = Some(transport);
        self
    }

    /// The client-side conflict hook. Defaults to [`PendingWins`]. See
    /// [`conflux_core::resolver`] for when it is consulted (rarely).
    pub fn resolver(mut self, resolver: impl Resolver) -> Self {
        self.resolver = Arc::new(resolver);
        self
    }

    /// Tuning knobs. Defaults to [`EngineConfig::default`].
    pub fn config(mut self, config: EngineConfig) -> Self {
        self.config = config;
        self
    }

    /// Test seam: supply the wall clock (milliseconds since epoch).
    pub fn clock(mut self, clock: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Start the engine. Requires a Tokio runtime.
    ///
    /// Returns as soon as the task is spawned; the first sync cycle
    /// (flushing anything a previous run left queued, then bootstrapping
    /// from a snapshot or pulling) runs in the background. The initial
    /// status is [`SyncStatus::Syncing`].
    ///
    /// # Errors
    ///
    /// [`EngineError::Misconfigured`] if the store or transport was not
    /// set; [`EngineError::Store`] if the store cannot be read.
    pub async fn spawn(self) -> Result<SyncHandle, EngineError> {
        let store = self
            .store
            .ok_or(EngineError::Misconfigured("a store is required"))?;
        let transport = self
            .transport
            .ok_or(EngineError::Misconfigured("a transport is required"))?;
        let meta = store.meta().await?;
        let pending = store.pending_count().await?;
        // Resume the clock where the last run left it, so an edit made
        // right after a restart still outranks everything this replica had
        // already seen, even if the wall clock reads earlier than it did.
        let hlc = Hlc::seeded(store.max_stamp().await?);
        // A repair that an earlier run requested but did not get to finish.
        let repair_pending = store.repair_pending().await?;

        // Bounded on purpose: if the engine task is busy, callers wait in
        // `send` instead of piling commands up without limit.
        let (tx, rx) = mpsc::channel(64);
        // Events are best-effort: a subscriber that falls 256 behind loses
        // the oldest (and is told so by `RecvError::Lagged`). Nothing an
        // event reports is needed for correctness.
        let (events, _) = broadcast::channel(256);
        let (status_tx, status_rx) = watch::channel(SyncStatus::Syncing { pending });

        let backoff = self.config.retry_initial;
        let engine = Engine {
            store: store.clone(),
            transport,
            resolver: self.resolver,
            config: self.config,
            clock: self.clock,
            hlc,
            meta,
            commands: rx,
            deferred: VecDeque::new(),
            intake_open: true,
            handles_gone: false,
            online: true,
            backoff,
            in_cycle: false,
            cycle_failed: false,
            wrote_in_cycle: false,
            last_pending: pending,
            needs_snapshot: repair_pending,
            repair_durable: repair_pending,
            stale_adoptions: 0,
            events: events.clone(),
            status: status_tx,
        };
        let task = tokio::spawn(engine.run());

        Ok(SyncHandle {
            store,
            tx,
            events,
            status_rx,
            task: Arc::new(StdMutex::new(Some(task))),
        })
    }
}

/// Cloneable handle to a running engine: the application's API.
///
/// Clones are cheap and all talk to the same engine; share one per task or
/// component freely. The engine stops when [`SyncHandle::shutdown`] is
/// called or when the last handle is dropped, whichever comes first; either
/// way queued work stays in the store for the next engine built on it.
///
/// Writes ([`put`](Self::put), [`delete`](Self::delete)) go through the
/// engine task; reads ([`get`](Self::get), [`list`](Self::list),
/// [`recovery`](Self::recovery)) go straight to the store and keep working
/// after shutdown.
#[derive(Clone)]
pub struct SyncHandle {
    store: Arc<dyn LocalStore>,
    tx: mpsc::Sender<Command>,
    events: broadcast::Sender<SyncEvent>,
    status_rx: watch::Receiver<SyncStatus>,
    task: Arc<StdMutex<Option<JoinHandle<()>>>>,
}

impl SyncHandle {
    /// Create or update a record. Captured locally and atomically; synced
    /// in the background.
    ///
    /// `data` replaces the record's whole payload. Returns once the write
    /// is in the store (record updated, op queued), not once it is synced;
    /// watch [`status`](Self::status) for that. It does not wait for the
    /// network either: a write made while a sync cycle is in the middle of
    /// a request is captured right away. Repeated writes to one record
    /// coalesce into a single queued op until it is first sent.
    ///
    /// For collections listed in [`EngineConfig::field_merged`], an object
    /// payload gets its `_f` field clocks stamped here; do not maintain
    /// `_f` yourself.
    ///
    /// # Errors
    ///
    /// [`EngineError::Store`] if the store rejected the write (nothing was
    /// captured); [`EngineError::Closed`] if the engine has stopped.
    pub async fn put(
        &self,
        collection: impl Into<String>,
        id: impl Into<String>,
        data: Value,
    ) -> Result<(), EngineError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Put {
                collection: collection.into(),
                id: id.into(),
                data,
                reply,
            })
            .await
            .map_err(|_| EngineError::Closed)?;
        rx.await.map_err(|_| EngineError::Closed)?
    }

    /// Delete a record (a tombstone wins over concurrent puts server-side).
    ///
    /// The record disappears locally at once. Deleting a record that does
    /// not exist is not an error: the delete is queued and sent all the
    /// same, since another replica may hold the record.
    ///
    /// # Errors
    ///
    /// Same as [`put`](Self::put).
    pub async fn delete(
        &self,
        collection: impl Into<String>,
        id: impl Into<String>,
    ) -> Result<(), EngineError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Delete {
                collection: collection.into(),
                id: id.into(),
                reply,
            })
            .await
            .map_err(|_| EngineError::Closed)?;
        rx.await.map_err(|_| EngineError::Closed)?
    }

    /// Read one record from the local replica (offline-first: never blocks
    /// on the network).
    pub async fn get(&self, collection: &str, id: &str) -> Result<Option<Record>, EngineError> {
        Ok(self.store.get_record(collection, id).await?)
    }

    /// Read a whole collection from the local replica, in no particular
    /// order. Deleted records are not included.
    pub async fn list(&self, collection: &str) -> Result<Vec<Record>, EngineError> {
        Ok(self.store.list_records(collection).await?)
    }

    /// Current coarse status (for a status chip).
    pub fn status(&self) -> SyncStatus {
        self.status_rx.borrow().clone()
    }

    /// Watch status changes. A watch channel keeps only the latest value:
    /// a slow observer sees where the engine is now, not every state it
    /// passed through. Use [`events`](Self::events) for the full sequence.
    pub fn watch_status(&self) -> watch::Receiver<SyncStatus> {
        self.status_rx.clone()
    }

    /// Subscribe to engine events from now on (earlier events are not
    /// replayed). A receiver that falls too far behind skips ahead and
    /// gets `RecvError::Lagged`; events are informational, so that is safe.
    pub fn events(&self) -> broadcast::Receiver<SyncEvent> {
        self.events.subscribe()
    }

    /// Run one full flush + pull cycle now and wait for it to complete.
    /// Never required for correctness; useful in tests and on app shutdown.
    ///
    /// The cycle starts after the call: if one is already running, that
    /// one finishes first (however long its requests take) and a fresh
    /// cycle follows, so everything written before the call is included.
    ///
    /// `Ok` means the cycle ran, not that it succeeded: if the server is
    /// unreachable the call still returns `Ok` and the status reads
    /// [`SyncStatus::Offline`]. Check [`status`](Self::status) afterwards.
    ///
    /// # Errors
    ///
    /// [`EngineError::Closed`] if the engine has stopped.
    pub async fn sync_now(&self) -> Result<(), EngineError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(Command::Flush { reply })
            .await
            .map_err(|_| EngineError::Closed)?;
        rx.await.map_err(|_| EngineError::Closed)
    }

    /// The local recovery log: everything the engine resolved autonomously.
    pub async fn recovery(&self) -> Result<Vec<RecoveryEntry>, EngineError> {
        Ok(self.store.recovery_entries().await?)
    }

    /// Empty the recovery log, once the application has surfaced or
    /// exported what it wants to keep.
    pub async fn clear_recovery(&self) -> Result<(), EngineError> {
        Ok(self.store.clear_recovery().await?)
    }

    /// Stop the engine. Queued work stays in the store and resumes with the
    /// next engine built on it.
    ///
    /// Waits for the engine task to finish, so the store is quiescent when
    /// this returns. It does not flush first: call
    /// [`sync_now`](Self::sync_now) beforehand for a best-effort final
    /// sync. Idempotent, and safe to call from several clones at once.
    /// Afterwards writes fail with [`EngineError::Closed`]; reads still
    /// work.
    pub async fn shutdown(&self) {
        let (reply, rx) = oneshot::channel();
        if self.tx.send(Command::Shutdown { reply }).await.is_ok() {
            let _ = rx.await;
        }
        let task = self.task.lock().expect("task mutex").take();
        if let Some(task) = task {
            let _ = task.await;
        }
    }
}

struct Engine {
    store: Arc<dyn LocalStore>,
    transport: Arc<dyn Transport>,
    resolver: Arc<dyn Resolver>,
    config: EngineConfig,
    clock: Clock,
    hlc: Hlc,
    meta: SyncMeta,
    /// Requests from handles.
    commands: mpsc::Receiver<Command>,
    /// Commands taken off the channel while a cycle was waiting on the
    /// network, which had to wait for the cycle to finish (see
    /// `serving_writes`). Handled, in order, before anything new.
    deferred: VecDeque<Command>,
    /// False once a shutdown request has been seen or every handle is
    /// gone: nothing further is taken off the channel.
    intake_open: bool,
    /// Every handle was dropped while a cycle was running.
    handles_gone: bool,
    /// Whether the last exchange with the server succeeded. Drives the
    /// reported status and whether a retry is scheduled; it does not stop
    /// a cycle from trying.
    online: bool,
    backoff: Duration,
    /// A cycle is running (the status to report is `Syncing`).
    in_cycle: bool,
    /// Something failed in the current cycle; its remaining steps are
    /// skipped and the next cycle starts over from the flush.
    cycle_failed: bool,
    /// A local write was captured while the current cycle was running.
    wrote_in_cycle: bool,
    /// Outbox size when the status was last published.
    last_pending: usize,
    /// The replica must re-read a snapshot before its view can be trusted.
    needs_snapshot: bool,
    /// The store's durable repair flag is set (it mirrors `needs_snapshot`
    /// for the repairs that a restart could not rediscover by itself).
    repair_durable: bool,
    stale_adoptions: u32,
    events: broadcast::Sender<SyncEvent>,
    status: watch::Sender<SyncStatus>,
}

impl Engine {
    async fn run(mut self) {
        use futures_util::StreamExt;

        let mut remote = self.transport.events().await;
        let period = self.config.reconcile_interval;
        // First tick one full period from now (the cycle below already
        // covers "now"), and never a burst of catch-up ticks after a stall.
        let mut reconcile = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        reconcile.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        self.cycle().await;
        // The single pending deadline: a write debounce while online, the
        // next retry while offline. `None` means "nothing scheduled".
        let mut wake: Option<tokio::time::Instant> = self.after_cycle();

        loop {
            // First, whatever a cycle had to put aside (see
            // `serving_writes`), in the order it arrived.
            if let Some(cmd) = self.deferred.pop_front() {
                if !self.handle_command(cmd, &mut wake).await {
                    break;
                }
                continue;
            }
            if self.handles_gone {
                break;
            }
            tokio::select! {
                cmd = self.commands.recv(), if self.intake_open => match cmd {
                    // Every handle was dropped: nobody can talk to us again.
                    None => break,
                    Some(cmd) => {
                        if !self.handle_command(cmd, &mut wake).await {
                            break;
                        }
                    }
                },
                ev = remote.next() => match ev {
                    Some(RemoteEvent::Connected) => {
                        tracing::debug!("event stream connected; catching up");
                        self.online = true;
                        self.backoff = self.config.retry_initial;
                        self.cycle().await;
                        wake = self.after_cycle();
                    }
                    Some(RemoteEvent::Changed { seq }) => {
                        // The echo of our own push arrives after the cycle
                        // that made it has already pulled past `seq`; this
                        // check is what stops every write costing two cycles.
                        if seq > self.meta.since {
                            self.cycle().await;
                            wake = self.after_cycle();
                        }
                    }
                    Some(RemoteEvent::GenerationChanged { generation }) => {
                        // Already there if our own stale push discovered the
                        // restore before the event reached us.
                        if generation != self.meta.generation {
                            self.needs_snapshot = true;
                            self.cycle().await;
                            wake = self.after_cycle();
                        }
                    }
                    None => {
                        // Transport stream ended; fall back to polling.
                        remote = Box::pin(futures_util::stream::pending());
                    }
                },
                _ = reconcile.tick() => {
                    self.cycle().await;
                    wake = self.after_cycle();
                }
                // The branch is disabled while `wake` is `None`; the
                // `unwrap_or_else` only exists because `select!` evaluates
                // the future expression before it checks the guard.
                _ = tokio::time::sleep_until(
                    wake.unwrap_or_else(tokio::time::Instant::now)
                ), if wake.is_some() => {
                    self.cycle().await;
                    wake = self.after_cycle();
                }
            }
        }
    }

    /// Act on one request from a handle. Returns `false` when the engine
    /// should stop.
    async fn handle_command(
        &mut self,
        cmd: Command,
        wake: &mut Option<tokio::time::Instant>,
    ) -> bool {
        match cmd {
            Command::Put {
                collection,
                id,
                data,
                reply,
            } => {
                let res = self.local_put(collection, id, data).await;
                let _ = reply.send(res);
                self.arm_debounce(wake);
            }
            Command::Delete {
                collection,
                id,
                reply,
            } => {
                let res = self.local_delete(collection, id).await;
                let _ = reply.send(res);
                self.arm_debounce(wake);
            }
            Command::Flush { reply } => {
                self.cycle().await;
                let _ = reply.send(());
                *wake = self.after_cycle();
            }
            Command::Shutdown { reply } => {
                let _ = reply.send(());
                return false;
            }
        }
        true
    }

    /// Schedule the flush that follows a local write, unless something is
    /// already scheduled. Debouncing counts from the FIRST write of a
    /// burst: later writes join the already-scheduled flush instead of
    /// pushing it back, so a steady typist still syncs. While offline the
    /// retry deadline is kept as is.
    fn arm_debounce(&self, wake: &mut Option<tokio::time::Instant>) {
        if wake.is_none() {
            *wake = Some(tokio::time::Instant::now() + self.config.flush_debounce);
        }
    }

    /// Await a network call without making local writes wait for it.
    ///
    /// While `call` is pending, puts and deletes arriving on the command
    /// channel are captured exactly as the main loop would capture them.
    /// Everything else is put aside for the main loop: a `sync_now` means
    /// "run a cycle and tell me when it is done", which cannot be answered
    /// from inside one, and a shutdown request closes the intake so that
    /// whatever was sent after it is still refused, not served.
    ///
    /// `call` must own what it needs (a clone of the transport handle, the
    /// request): it runs interleaved with code that mutates the engine.
    /// The callers hold no engine state across it that a capture could
    /// invalidate; see the module docs.
    async fn serving_writes<T>(&mut self, call: impl Future<Output = T> + Send) -> T {
        tokio::pin!(call);
        loop {
            tokio::select! {
                // Prefer the answer when both are ready: it keeps the order
                // of events deterministic, and the write is served by the
                // next network call or the main loop a moment later.
                biased;
                out = &mut call => return out,
                cmd = self.commands.recv(), if self.intake_open => match cmd {
                    Some(Command::Put { collection, id, data, reply }) => {
                        let res = self.local_put(collection, id, data).await;
                        let _ = reply.send(res);
                        self.wrote_in_cycle = true;
                    }
                    Some(Command::Delete { collection, id, reply }) => {
                        let res = self.local_delete(collection, id).await;
                        let _ = reply.send(res);
                        self.wrote_in_cycle = true;
                    }
                    Some(cmd @ Command::Flush { .. }) => self.deferred.push_back(cmd),
                    Some(cmd @ Command::Shutdown { .. }) => {
                        self.deferred.push_back(cmd);
                        self.intake_open = false;
                    }
                    None => {
                        self.intake_open = false;
                        self.handles_gone = true;
                    }
                },
            }
        }
    }

    /// What to schedule once a cycle has ended.
    ///
    /// Offline: the next retry, after the current backoff, which doubles
    /// (up to the configured ceiling) for the attempt after that.
    ///
    /// Online with writes that were captured after the cycle's flush had
    /// already finished: the ordinary write debounce, as if they had just
    /// been made. Otherwise nothing; the next write, event or reconcile
    /// tick starts the next cycle.
    fn after_cycle(&mut self) -> Option<tokio::time::Instant> {
        let now = tokio::time::Instant::now();
        if !self.online {
            let at = now + self.backoff;
            self.backoff = (self.backoff * 2).min(self.config.retry_max);
            return Some(at);
        }
        if self.wrote_in_cycle && self.last_pending > 0 {
            return Some(now + self.config.flush_debounce);
        }
        None
    }

    // ----- local writes ---------------------------------------------------

    async fn local_put(
        &mut self,
        collection: String,
        id: String,
        mut data: Value,
    ) -> Result<(), EngineError> {
        let now = self.hlc.now_from_wall((self.clock)());
        let previous = self.store.get_record(&collection, &id).await?;
        if self.config.field_merged.contains(&collection) {
            // Clocks are diffed against what this replica currently shows,
            // so only the fields the user actually changed get a new stamp.
            stamp_field_clocks(previous.as_ref().map(|r| &r.data), &mut data, now);
        }
        let record = Record {
            collection: collection.clone(),
            id: id.clone(),
            data: data.clone(),
            updated_at: now,
            deleted: false,
            // Keep the last server seq we saw for this record: the pull path
            // only applies versions with a HIGHER seq, so resetting it to 0
            // here would let a stale page regress the row.
            seq: previous.map(|r| r.seq).unwrap_or(0),
        };
        let op = Operation {
            op_id: uuid::Uuid::new_v4().to_string(),
            collection,
            id,
            kind: OpKind::Put,
            data: Some(data),
            updated_at: now,
            generation: self.meta.generation,
        };
        self.store.apply_local(&record, &op).await?;
        self.publish_status().await;
        Ok(())
    }

    async fn local_delete(&mut self, collection: String, id: String) -> Result<(), EngineError> {
        let now = self.hlc.now_from_wall((self.clock)());
        let record = Record::tombstone(collection.clone(), id.clone(), now);
        let op = Operation {
            op_id: uuid::Uuid::new_v4().to_string(),
            collection,
            id,
            kind: OpKind::Delete,
            data: None,
            updated_at: now,
            generation: self.meta.generation,
        };
        self.store.apply_local(&record, &op).await?;
        self.publish_status().await;
        Ok(())
    }

    // ----- the sync cycle -------------------------------------------------

    /// One full convergence attempt: flush the outbox, repair with a
    /// snapshot if needed, pull the changefeed.
    ///
    /// Flush comes first so that the pull which follows already reflects
    /// our own writes as the server merged them. A consequence worth
    /// knowing: a successful flush leaves the outbox empty, so the pull
    /// normally finds no queued work to collide with and the `Resolver` is
    /// not consulted. It only is when `flush` bailed out early on a store
    /// error while the server stayed reachable.
    ///
    /// A step that fails ends the cycle: the remaining steps are skipped
    /// and the next cycle starts over from the flush. Every cycle is a
    /// real attempt, though, whatever happened to the previous one. In
    /// particular a replica that believes it is offline and has nothing
    /// queued still tries its pull, which is how an idle replica notices
    /// that the server is back without waiting for an event or a write.
    async fn cycle(&mut self) {
        self.in_cycle = true;
        self.cycle_failed = false;
        self.wrote_in_cycle = false;
        // The stale-fence budget is per cycle (see `flush`).
        self.stale_adoptions = 0;
        self.publish_status().await;

        self.flush().await;
        if self.needs_snapshot && !self.cycle_failed {
            self.force_snapshot().await;
            if !self.cycle_failed {
                // Replay rebased work without waiting for the next cycle.
                self.flush().await;
            }
        }
        if !self.cycle_failed {
            self.pull().await;
        }

        self.in_cycle = false;
        self.publish_status().await;
    }

    /// Push the outbox, a batch at a time, until it is empty or something
    /// stops us.
    ///
    /// Every round must shorten the queue. A push that the server accepts
    /// but that settles nothing (no outcome for any op we sent, or the
    /// settled ops could not be removed locally) counts as a failed
    /// attempt and is retried with backoff like any other; without that
    /// rule the same batch would be resent in a tight loop.
    async fn flush(&mut self) {
        loop {
            // Always from the head of the queue: ops left in flight by an
            // earlier failed attempt are resent first, in their original
            // order, before anything newer.
            let pending = match self.store.pending_ops(self.config.push_batch).await {
                Ok(p) => p,
                Err(e) => {
                    // A local failure is not an outage: the engine stays
                    // online, the work stays queued, and the next trigger
                    // (the reconcile tick at the latest) tries again.
                    tracing::error!(error = %e, "reading outbox failed");
                    return;
                }
            };
            if pending.is_empty() {
                return;
            }
            // Freeze BEFORE sending, durably. If the mark cannot be written
            // we must not send: an unfrozen op could be coalesced with a
            // later edit after the server had already receipted its id.
            let op_ids: Vec<String> = pending.iter().map(|p| p.op.op_id.clone()).collect();
            if let Err(e) = self.store.mark_inflight(&op_ids).await {
                tracing::error!(error = %e, "freezing outbox batch failed");
                return;
            }
            let req = PushRequest {
                client_id: self.meta.client_id.clone(),
                generation: self.meta.generation,
                ops: pending.iter().map(|p| p.op.clone()).collect(),
            };
            let transport = self.transport.clone();
            let pushed = self
                .serving_writes(async move { transport.push(req).await })
                .await;
            match pushed {
                Ok(resp) => {
                    if !self.absorb_push_outcomes(&pending, resp.outcomes).await {
                        tracing::warn!("push settled nothing; backing off");
                        self.go_offline("push made no progress");
                        return;
                    }
                    self.online_ok();
                    // Loop: there may be more batches, including writes
                    // captured while this one was on the wire.
                }
                Err(TransportError::StaleGeneration { server_generation }) => {
                    // The whole request was fenced before anything applied,
                    // so even frozen ops are safe to rebase.
                    //
                    // One adoption should always be enough. The budget is
                    // for a server whose push and snapshot disagree about
                    // the generation (or restores in a tight loop): rather
                    // than snapshot forever, give up for this cycle and let
                    // the normal backoff pace the retries.
                    self.stale_adoptions += 1;
                    if self.stale_adoptions > 3 {
                        tracing::warn!("repeated stale-generation fences; backing off");
                        self.go_offline("stale generation loop");
                        return;
                    }
                    tracing::info!(
                        server_generation,
                        "workspace replaced server-side; adopting via snapshot"
                    );
                    self.force_snapshot().await;
                    if self.cycle_failed {
                        return;
                    }
                    // Loop: rebased ops replay under the adopted generation.
                }
                Err(e) => {
                    self.fail(&e);
                    return;
                }
            }
        }
    }

    /// Act on the server's per-op answers. Every outcome is final, so every
    /// answered op leaves the outbox; what differs is the paper trail and
    /// whether the replica now needs a snapshot repair.
    ///
    /// Returns whether the outbox got shorter: `false` if no op of ours
    /// was answered, or if the answered ops could not be removed.
    async fn absorb_push_outcomes(
        &mut self,
        sent: &[PendingOp],
        outcomes: Vec<conflux_core::types::OpOutcome>,
    ) -> bool {
        let by_id: HashMap<&str, &Operation> =
            sent.iter().map(|p| (p.op.op_id.as_str(), &p.op)).collect();
        let mut remove: Vec<String> = Vec::new();
        for outcome in outcomes {
            // An outcome for an op we did not send is ignored rather than
            // trusted to remove something.
            let Some(op) = by_id.get(outcome.op_id.as_str()).copied() else {
                continue;
            };
            match outcome.result {
                OpResult::Applied { seq } => {
                    // A replayed receipt at or behind our cursor means the
                    // authoritative state of this record went past while we
                    // were showing pending intent: repair from a snapshot.
                    if seq <= self.meta.since {
                        self.needs_snapshot = true;
                    }
                    remove.push(outcome.op_id);
                }
                OpResult::Skipped { reason } => {
                    tracing::debug!(op = %op.key(), reason, "op skipped by merge policy");
                    // We are still displaying the edit that lost, and the
                    // row that beat it may already be behind our cursor.
                    self.needs_snapshot = true;
                    // Only puts carry a payload worth keeping.
                    if self.config.archive_skipped && op.kind == OpKind::Put {
                        let entry = RecoveryEntry {
                            at_ms: (self.clock)(),
                            kind: RecoveryKind::Skipped,
                            reason: Some(reason.clone()),
                            ops: vec![op.clone()],
                            replaced: Vec::new(),
                        };
                        let _ = self.store.add_recovery(&entry).await;
                    }
                    self.emit(SyncEvent::OpSkipped {
                        op: op.clone(),
                        reason,
                    });
                    remove.push(outcome.op_id);
                }
                OpResult::Refused { reason } => {
                    tracing::warn!(op = %op.key(), reason, "op refused; archived to recovery");
                    self.needs_snapshot = true;
                    let entry = RecoveryEntry {
                        at_ms: (self.clock)(),
                        kind: RecoveryKind::Refused,
                        reason: Some(reason.clone()),
                        ops: vec![op.clone()],
                        replaced: Vec::new(),
                    };
                    let _ = self.store.add_recovery(&entry).await;
                    self.emit(SyncEvent::OpRefused {
                        op: op.clone(),
                        reason,
                    });
                    remove.push(outcome.op_id);
                }
            }
        }
        if remove.is_empty() {
            return false;
        }
        // The repair request has to outlive the ops that caused it. Once
        // they are removed nothing else records that this replica is
        // showing an edit the server turned down, so the flag is made
        // durable first. Stopping between the two steps resends the ops
        // and repairs anyway: redundant, never wrong.
        if self.needs_snapshot && !self.repair_durable {
            if let Err(e) = self.store.set_repair_pending(true).await {
                tracing::error!(error = %e, "recording the pending repair failed");
                return false;
            }
            self.repair_durable = true;
        }
        // Recovery entries were written above, before this removal. A crash
        // in between resends the ops and archives them a second time: a
        // duplicate entry, never a lost one.
        match self.store.remove_ops(&remove).await {
            Ok(()) => true,
            Err(e) => {
                tracing::error!(error = %e, "removing acknowledged ops failed");
                false
            }
        }
    }

    /// Catch up on the changefeed, page by page, from the replica's cursor.
    async fn pull(&mut self) {
        if self.meta.since == 0 {
            // Nothing applied yet: bootstrap from a snapshot. (A workspace
            // that is still empty has cursor 0 too, so its replicas keep
            // taking this cheap path until the first write lands.)
            self.force_snapshot().await;
            return;
        }
        loop {
            let req = PullRequest {
                since: self.meta.since,
                limit: self.config.pull_limit,
            };
            let transport = self.transport.clone();
            let pulled = self
                .serving_writes(async move { transport.pull(req).await })
                .await;
            match pulled {
                Ok(resp) => {
                    self.online_ok();
                    if resp.generation != self.meta.generation {
                        // A generation bump means the workspace was replaced;
                        // deltas cannot describe that. Take the snapshot.
                        self.needs_snapshot = true;
                        self.force_snapshot().await;
                        return;
                    }
                    let has_more = resp.has_more;
                    if self.apply_pull(resp.changes, resp.cursor).await.is_err() {
                        return;
                    }
                    if !has_more {
                        return;
                    }
                }
                Err(TransportError::StaleGeneration { .. }) => {
                    self.needs_snapshot = true;
                    self.force_snapshot().await;
                    return;
                }
                Err(e) => {
                    self.fail(&e);
                    return;
                }
            }
        }
    }

    /// Decide, row by row, what of one changefeed page reaches the replica,
    /// then commit those rows and the page's cursor together.
    ///
    /// The cursor always advances past the whole page, including rows that
    /// were deliberately held back because local work is pending. That is
    /// safe only because of the self-repair rule: the pending op's outcome
    /// either redelivers the record at a fresh seq or flags a snapshot.
    async fn apply_pull(&mut self, changes: Vec<Record>, cursor: u64) -> Result<(), StoreError> {
        if changes.is_empty() && cursor <= self.meta.since {
            return Ok(());
        }
        // A cursor never moves backwards, whatever the server sends: every
        // local row's seq is at or behind it, and the shortcut below relies
        // on that staying true.
        let cursor = cursor.max(self.meta.since);
        // Read after the network call returned, so that writes captured
        // while it was in flight count as pending here.
        let pending: HashSet<RecordKey> = self.store.pending_keys().await?.into_iter().collect();
        let mut to_apply: Vec<Record> = Vec::new();
        let mut applied_keys: Vec<RecordKey> = Vec::new();
        for change in changes {
            self.observe_clocks(&change);
            let key = change.key();
            if change.deleted {
                // Remote deletions always apply: tombstones win, and
                // skipping one while the cursor advances past it would leave
                // the row resurrected locally forever.
                applied_keys.push(key);
                to_apply.push(change);
                continue;
            }
            if pending.contains(&key) {
                self.resolve_conflict(change, &mut to_apply, &mut applied_keys)
                    .await?;
            } else {
                // Version-monotonic application: never regress a row.
                //
                // A row past our cursor is newer than anything stored (no
                // local seq exceeds the cursor), so the usual case needs no
                // lookup. Only a row at or behind the cursor, which a
                // conforming server does not send, is checked against the
                // version we hold.
                let newer = change.seq > self.meta.since
                    || change.seq
                        > self
                            .store
                            .get_record(&change.collection, &change.id)
                            .await?
                            .map(|r| r.seq)
                            .unwrap_or(0);
                if newer {
                    applied_keys.push(key);
                    to_apply.push(change);
                }
            }
        }
        // Rows and the cursor that describes them commit together.
        self.store.apply_remote(&to_apply, cursor).await?;
        self.meta.since = cursor;
        if !applied_keys.is_empty() {
            self.emit(SyncEvent::Applied { keys: applied_keys });
        }
        Ok(())
    }

    /// A remote put arrived for a record with queued local work.
    ///
    /// Whatever the resolver answers, a frozen op is never touched: it may
    /// already be receipted server-side under its current payload. Outbox
    /// edits made here (dropping or rewriting ops) are written immediately,
    /// ahead of the page commit in `apply_pull`; if that commit then fails
    /// the page is simply pulled and resolved again.
    async fn resolve_conflict(
        &mut self,
        change: Record,
        to_apply: &mut Vec<Record>,
        applied_keys: &mut Vec<RecordKey>,
    ) -> Result<(), StoreError> {
        let key = change.key();
        let Some(local) = self
            .store
            .get_record(&change.collection, &change.id)
            .await?
        else {
            // Pending local delete vs remote put: keep local intent; the
            // queued tombstone settles it server-side.
            return Ok(());
        };
        match self.resolver.resolve(&local, &change) {
            Resolution::KeepLocal => {}
            Resolution::AcceptRemote => {
                let drop_ids: Vec<String> = self
                    .store
                    .pending_ops(usize::MAX)
                    .await?
                    .into_iter()
                    .filter(|p| !p.inflight && p.op.key() == key)
                    .map(|p| p.op.op_id)
                    .collect();
                self.store.remove_ops(&drop_ids).await?;
                applied_keys.push(key);
                to_apply.push(change);
            }
            Resolution::Merge { data, updated_at } => {
                let last = self
                    .store
                    .pending_ops(usize::MAX)
                    .await?
                    .into_iter()
                    .rfind(|p| p.op.key() == key);
                match last {
                    Some(p) if !p.inflight && p.op.kind == OpKind::Put => {
                        // What the user sees is what will be pushed.
                        self.store
                            .rewrite_op(&p.op.op_id, data.clone(), updated_at)
                            .await?;
                        let merged = Record {
                            collection: change.collection,
                            id: change.id,
                            data,
                            updated_at,
                            deleted: false,
                            seq: change.seq,
                        };
                        applied_keys.push(key);
                        to_apply.push(merged);
                    }
                    // Frozen (in-flight) or a pending delete: keep local;
                    // the server merge settles it.
                    _ => {}
                }
            }
        }
        Ok(())
    }

    /// Full replace from a snapshot, with restore adoption semantics:
    /// archive what the replay overlays, rebase foreign-generation work per
    /// op, then overlay still-queued intent so committed edits never
    /// visually vanish.
    ///
    /// One routine serves three callers: first-boot bootstrap, self-repair
    /// within a generation, and adoption of a restored workspace. They
    /// differ only in whether any queued op carries a foreign generation.
    ///
    /// # Crash safety
    ///
    /// The steps below are separate store transactions, not one. The order
    /// is chosen so that stopping after any of them is recoverable:
    ///
    /// 1. *archive* - repeated on retry, at worst a duplicate log entry;
    /// 2. *restamp ops* - makes the ops native to the new generation, so a
    ///    retry sees nothing foreign and does not archive them again (this
    ///    is why the gate is per op and not "did the meta change");
    /// 3. *replace records + cursor + generation* - one transaction; until
    ///    it commits the replica still claims the old generation, so the
    ///    next push is fenced and adoption simply restarts;
    /// 4. *overlay queued intent* - cosmetic; if lost, the edits are still
    ///    queued and reappear when their push is pulled back.
    ///
    /// The visible cost is a brief window, between steps 3 and 4, in which
    /// a concurrent reader can see the snapshot without the queued edits.
    ///
    /// The request itself survives a restart too. A restore is rediscovered
    /// (the generation mismatch is still there), and a same-generation
    /// repair is kept in the store's repair flag from the moment the ops
    /// that caused it are removed until this routine has succeeded.
    async fn force_snapshot(&mut self) {
        let transport = self.transport.clone();
        let fetched = self
            .serving_writes(async move { transport.snapshot().await })
            .await;
        let snap = match fetched {
            Ok(s) => s,
            Err(e) => {
                self.fail(&e);
                return;
            }
        };
        self.online_ok();
        // Generations only ever increase, and within one generation the
        // cursor orders snapshots: never adopt stale state.
        if snap.generation < self.meta.generation
            || (snap.generation == self.meta.generation && snap.cursor < self.meta.since)
        {
            tracing::warn!(
                snapshot_generation = snap.generation,
                snapshot_cursor = snap.cursor,
                "ignoring stale snapshot"
            );
            // Cleared so a server that keeps serving stale snapshots cannot
            // pin the engine in a snapshot loop; the pull that follows
            // still makes whatever progress the changefeed allows.
            self.needs_snapshot = false;
            return;
        }
        for r in &snap.records {
            self.observe_clocks(r);
        }

        // Read after the snapshot arrived: this includes writes captured
        // while it was in flight, which are rebased and overlaid like any
        // other queued work.
        let pending = match self.store.pending_ops(usize::MAX).await {
            Ok(p) => p,
            Err(e) => {
                tracing::error!(error = %e, "reading outbox for snapshot adoption failed");
                return;
            }
        };

        // Rebase pre-restore work onto the adopted generation - gated per
        // op, never on a meta transition (the stale-push path may have seen
        // the new generation before this snapshot landed). Generation 0
        // marks never-synced first-boot work: rebased silently, no archive.
        let foreign: Vec<&PendingOp> = pending
            .iter()
            .filter(|p| p.op.generation != snap.generation)
            .collect();
        let replayed = foreign.len();
        if !foreign.is_empty() {
            if foreign.iter().any(|p| p.op.generation != 0) {
                // A real restore. Before the replay overwrites them, keep
                // the restored versions of every record it will touch.
                let keys: HashSet<RecordKey> = foreign.iter().map(|p| p.op.key()).collect();
                let replaced: Vec<Record> = snap
                    .records
                    .iter()
                    .filter(|r| keys.contains(&r.key()))
                    .cloned()
                    .collect();
                let entry = RecoveryEntry {
                    at_ms: (self.clock)(),
                    kind: RecoveryKind::RestoreReplay,
                    reason: None,
                    ops: foreign.iter().map(|p| p.op.clone()).collect(),
                    replaced,
                };
                if let Err(e) = self.store.add_recovery(&entry).await {
                    tracing::error!(error = %e, "archiving restore replay failed");
                }
            }
            let ids: Vec<String> = foreign.iter().map(|p| p.op.op_id.clone()).collect();
            if let Err(e) = self.store.set_op_generations(&ids, snap.generation).await {
                tracing::error!(error = %e, "rebasing outbox generations failed");
                return;
            }
        }

        if let Err(e) = self
            .store
            .replace_with_snapshot(&snap.records, snap.generation, snap.cursor)
            .await
        {
            tracing::error!(error = %e, "applying snapshot failed");
            return;
        }

        // Overlay still-queued local intent (in queue order) so an unlucky
        // boot or restore never *visually* discards committed edits - they
        // remain both visible and queued.
        // Overlaid records inherit the snapshot row's seq (0 if the snapshot
        // has no such row), keeping version-monotonic pulls meaningful.
        let snapshot_seq: HashMap<RecordKey, u64> =
            snap.records.iter().map(|r| (r.key(), r.seq)).collect();
        for p in &pending {
            let result = match p.op.kind {
                OpKind::Put => match &p.op.data {
                    Some(data) => {
                        let record = Record {
                            collection: p.op.collection.clone(),
                            id: p.op.id.clone(),
                            data: data.clone(),
                            updated_at: p.op.updated_at,
                            deleted: false,
                            seq: snapshot_seq.get(&p.op.key()).copied().unwrap_or(0),
                        };
                        self.store.put_record(&record).await
                    }
                    None => Ok(()),
                },
                OpKind::Delete => {
                    let tomb = Record::tombstone(
                        p.op.collection.clone(),
                        p.op.id.clone(),
                        p.op.updated_at,
                    );
                    self.store.put_record(&tomb).await
                }
            };
            if let Err(e) = result {
                tracing::error!(error = %e, "overlaying pending op failed");
            }
        }

        self.meta.generation = snap.generation;
        self.meta.since = snap.cursor;
        self.needs_snapshot = false;
        if self.repair_durable {
            match self.store.set_repair_pending(false).await {
                Ok(()) => self.repair_durable = false,
                // The flag stays set: one redundant snapshot after the next
                // restart, nothing worse.
                Err(e) => tracing::error!(error = %e, "clearing the repair flag failed"),
            }
        }
        if replayed > 0 {
            tracing::info!(
                replayed,
                generation = snap.generation,
                "replaying pre-restore work"
            );
        }
        self.emit(SyncEvent::SnapshotApplied {
            generation: snap.generation,
            replayed,
        });
    }

    // ----- plumbing -------------------------------------------------------

    /// Ratchet the HLC past every clock riding in a remote record, so this
    /// replica's next edit outranks everything it has seen.
    fn observe_clocks(&self, record: &Record) {
        self.hlc.observe(record.updated_at);
        if let Value::Object(obj) = &record.data {
            if let Some(Value::Object(clocks)) = obj.get(FIELD_CLOCKS_KEY) {
                for v in clocks.values() {
                    if let Some(ts) = v.as_u64() {
                        self.hlc.observe(ts);
                    }
                }
            }
        }
    }

    fn online_ok(&mut self) {
        if !self.online {
            tracing::info!("server reachable again");
        }
        self.online = true;
        self.backoff = self.config.retry_initial;
    }

    /// A step of the current cycle could not be completed: stop the cycle
    /// and let the backoff schedule the next attempt.
    fn go_offline(&mut self, reason: &str) {
        // Log the transition only, not every failed retry of a long outage.
        if self.online {
            tracing::info!(reason, "sync offline; local work continues and will heal");
        }
        self.online = false;
        self.cycle_failed = true;
    }

    /// A transport call failed.
    fn fail(&mut self, error: &TransportError) {
        self.go_offline(&error.to_string());
        if matches!(error, TransportError::Unauthorized) {
            // Retrying quickly cannot fix credentials; skip the ramp-up
            // and poll at the slowest rate.
            self.backoff = self.config.retry_max;
        }
    }

    /// Publish the status for the current state: `Syncing` while a cycle
    /// runs, otherwise where things came to rest.
    async fn publish_status(&mut self) {
        // If the store cannot be read, keep reporting the last known count
        // instead of claiming an empty queue.
        let pending = self
            .store
            .pending_count()
            .await
            .unwrap_or(self.last_pending);
        self.last_pending = pending;
        let status = if self.in_cycle {
            SyncStatus::Syncing { pending }
        } else if !self.online {
            SyncStatus::Offline { pending }
        } else if pending > 0 {
            SyncStatus::Pending { pending }
        } else {
            SyncStatus::Synced
        };
        self.set_status(status);
    }

    /// Update the watch channel and, only on an actual change, emit a
    /// [`SyncEvent::Status`], so subscribers never see repeats.
    fn set_status(&mut self, status: SyncStatus) {
        let changed = self.status.send_if_modified(|current| {
            if *current != status {
                *current = status.clone();
                true
            } else {
                false
            }
        });
        if changed {
            self.emit(SyncEvent::Status(status));
        }
    }

    fn emit(&self, event: SyncEvent) {
        let _ = self.events.send(event);
    }
}
