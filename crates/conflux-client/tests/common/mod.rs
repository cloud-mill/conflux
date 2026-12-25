//! Shared fixtures for the engine integration tests.
//!
//! Every test runs real engines against a real in-process server (a
//! [`SyncCore`] behind a [`LoopbackTransport`]); nothing in the protocol is
//! mocked. Two thin wrappers sit at the engine's boundaries and are
//! transparent until a test arms them:
//!
//! - [`Wire`] wraps the transport: it records every request and can inject
//!   transport-level faults the loopback cannot produce by itself.
//! - [`FaultyStore`] wraps the local store: it can make capture, freezing
//!   and other steps fail, which is how tests reach the engine's
//!   store-error paths.
//!
//! Most tests run with Tokio's clock paused (`start_paused = true`). Time
//! then only moves when every task is idle, and jumps straight to the next
//! timer, so debounce and backoff are exact and nothing sleeps for real.

#![allow(dead_code)] // each test binary uses a different subset

use async_trait::async_trait;
use conflux_client::{
    EngineConfig, MemoryStore, SyncEngine, SyncEngineBuilder, SyncHandle, SyncStatus,
};
use conflux_core::store::{LocalStore, PendingOp, StoreError};
use conflux_core::transport::{EventStream, Transport, TransportError};
use conflux_core::types::{
    Operation, PullRequest, PullResponse, PushRequest, PushResponse, Record, RecordKey,
    RecoveryEntry, SnapshotPage, SnapshotResponse, SyncMeta,
};
use conflux_server::{LoopbackTransport, MemoryServerStore, ServerStore, SyncCore};
use serde_json::Value;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

/// The workspace every test replica syncs.
pub const WS: &str = "test-ws";

pub type Core = SyncCore<MemoryServerStore>;
pub type Loopback = LoopbackTransport<MemoryServerStore>;

/// A fresh server with the default policies (whole-record LWW).
pub fn server() -> Arc<Core> {
    Arc::new(SyncCore::new(MemoryServerStore::new()))
}

/// Engine settings with short timers, so even un-paused tests are quick.
pub fn test_config() -> EngineConfig {
    EngineConfig {
        flush_debounce: Duration::from_millis(5),
        retry_initial: Duration::from_millis(40),
        retry_max: Duration::from_millis(200),
        reconcile_interval: Duration::from_secs(120),
        ..EngineConfig::default()
    }
}

/// Poll a condition until it holds, panicking with `$what` after a generous
/// deadline. Under a paused clock the polling costs no real time.
#[macro_export]
macro_rules! wait_until {
    ($what:expr, $cond:expr) => {{
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            if $cond {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                panic!("timed out waiting for {}", $what);
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }};
}

/// The server's live payload for a record (`None` if absent or deleted).
pub async fn server_data(core: &Core, collection: &str, id: &str) -> Option<Value> {
    core.store()
        .get(WS, collection, id)
        .await
        .expect("server store")
        .filter(|r| !r.deleted)
        .map(|r| r.data)
}

// ----- transport wrapper -----

/// A transport-level fault for [`Wire`] to inject.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Pass everything through.
    None,
    /// Every call is rejected as unauthorized.
    Unauthorized,
    /// Every call fails as an unparseable reply.
    Garbled,
    /// Every push is fenced as stale, whatever generation it carries;
    /// pulls and snapshots work.
    StalePush,
    /// Snapshots fail as an outage; pushes and pulls work.
    SnapshotDown,
    /// Pushes "succeed" without reaching the server and without answering
    /// any op: a reply with an empty outcome list. To keep an engine that
    /// mishandles this from hanging the test, only the first
    /// [`SILENT_PUSH_BUDGET`] pushes get that reply; later ones fail as an
    /// outage.
    SilentPush,
}

/// How many empty replies [`Fault::SilentPush`] hands out.
pub const SILENT_PUSH_BUDGET: usize = 50;

/// Recording, fault-injecting wrapper around a [`LoopbackTransport`].
pub struct Wire {
    inner: Arc<Loopback>,
    live_events: bool,
    fault: Mutex<Fault>,
    push_delay: Mutex<Duration>,
    pull_delay: Mutex<Duration>,
    snapshot_delay: Mutex<Duration>,
    pushes: Mutex<Vec<(Instant, PushRequest)>>,
    pulls: Mutex<Vec<(Instant, PullRequest)>>,
    snapshots: AtomicUsize,
    /// The `after` of every snapshot page asked for.
    snapshot_pages: Mutex<Vec<u64>>,
    /// Things that happen while a snapshot is being read: one is run
    /// before each page after the first is fetched.
    between_pages: Mutex<VecDeque<Meanwhile>>,
    silent_pushes: AtomicUsize,
}

type Meanwhile = Pin<Box<dyn Future<Output = ()> + Send>>;

impl Wire {
    fn new(inner: Arc<Loopback>, live_events: bool) -> Self {
        Self {
            inner,
            live_events,
            fault: Mutex::new(Fault::None),
            push_delay: Mutex::new(Duration::ZERO),
            pull_delay: Mutex::new(Duration::ZERO),
            snapshot_delay: Mutex::new(Duration::ZERO),
            pushes: Mutex::new(Vec::new()),
            pulls: Mutex::new(Vec::new()),
            snapshots: AtomicUsize::new(0),
            snapshot_pages: Mutex::new(Vec::new()),
            between_pages: Mutex::new(VecDeque::new()),
            silent_pushes: AtomicUsize::new(0),
        }
    }

    pub fn set_fault(&self, fault: Fault) {
        *self.fault.lock().unwrap() = fault;
    }

    fn fault(&self) -> Fault {
        *self.fault.lock().unwrap()
    }

    /// Make every push take this long before it reaches the server.
    pub fn set_push_delay(&self, delay: Duration) {
        *self.push_delay.lock().unwrap() = delay;
    }

    /// Make every pull take this long before it reaches the server.
    pub fn set_pull_delay(&self, delay: Duration) {
        *self.pull_delay.lock().unwrap() = delay;
    }

    /// Make every snapshot take this long before it reaches the server.
    pub fn set_snapshot_delay(&self, delay: Duration) {
        *self.snapshot_delay.lock().unwrap() = delay;
    }

    /// Every push request the engine has sent, in order (failed ones too).
    pub fn pushes(&self) -> Vec<PushRequest> {
        self.pushes
            .lock()
            .unwrap()
            .iter()
            .map(|(_, req)| req.clone())
            .collect()
    }

    /// When each push was sent.
    pub fn push_times(&self) -> Vec<Instant> {
        self.pushes
            .lock()
            .unwrap()
            .iter()
            .map(|(t, _)| *t)
            .collect()
    }

    /// Every pull request the engine has sent, in order.
    pub fn pulls(&self) -> Vec<PullRequest> {
        self.pulls
            .lock()
            .unwrap()
            .iter()
            .map(|(_, req)| req.clone())
            .collect()
    }

    /// When each pull was sent.
    pub fn pull_times(&self) -> Vec<Instant> {
        self.pulls.lock().unwrap().iter().map(|(t, _)| *t).collect()
    }

    /// How many times a snapshot was begun: a first page asked for, or
    /// the whole asked for in one piece.
    pub fn snapshot_count(&self) -> usize {
        self.snapshots.load(Ordering::SeqCst)
    }

    /// The position each snapshot page request asked to start after.
    pub fn snapshot_pages(&self) -> Vec<u64> {
        self.snapshot_pages.lock().unwrap().clone()
    }

    /// Have `work` happen while a snapshot is being read: after one of its
    /// pages has arrived and before the next is fetched. Each call queues
    /// one such moment, in order.
    pub fn between_pages(&self, work: impl Future<Output = ()> + Send + 'static) {
        self.between_pages.lock().unwrap().push_back(Box::pin(work));
    }

    fn snapshot_fault(&self) -> Result<(), TransportError> {
        match self.fault() {
            Fault::Unauthorized => Err(TransportError::Unauthorized),
            Fault::Garbled => Err(TransportError::Protocol("garbled reply".into())),
            Fault::SnapshotDown => Err(TransportError::Unavailable("snapshot down".into())),
            _ => Ok(()),
        }
    }
}

#[async_trait]
impl Transport for Wire {
    async fn push(&self, req: PushRequest) -> Result<PushResponse, TransportError> {
        self.pushes
            .lock()
            .unwrap()
            .push((Instant::now(), req.clone()));
        slow_link(&self.push_delay).await;
        match self.fault() {
            Fault::Unauthorized => Err(TransportError::Unauthorized),
            Fault::Garbled => Err(TransportError::Protocol("garbled reply".into())),
            Fault::StalePush => Err(TransportError::StaleGeneration {
                server_generation: req.generation + 1,
            }),
            Fault::SilentPush => {
                if self.silent_pushes.fetch_add(1, Ordering::SeqCst) < SILENT_PUSH_BUDGET {
                    Ok(PushResponse {
                        generation: req.generation,
                        outcomes: Vec::new(),
                    })
                } else {
                    Err(TransportError::Unavailable(
                        "silent-push budget spent".into(),
                    ))
                }
            }
            Fault::None | Fault::SnapshotDown => self.inner.push(req).await,
        }
    }

    async fn pull(&self, req: PullRequest) -> Result<PullResponse, TransportError> {
        self.pulls
            .lock()
            .unwrap()
            .push((Instant::now(), req.clone()));
        slow_link(&self.pull_delay).await;
        match self.fault() {
            Fault::Unauthorized => Err(TransportError::Unauthorized),
            Fault::Garbled => Err(TransportError::Protocol("garbled reply".into())),
            _ => self.inner.pull(req).await,
        }
    }

    async fn snapshot(&self) -> Result<SnapshotResponse, TransportError> {
        self.snapshots.fetch_add(1, Ordering::SeqCst);
        slow_link(&self.snapshot_delay).await;
        self.snapshot_fault()?;
        self.inner.snapshot().await
    }

    async fn snapshot_page(&self, after: u64) -> Result<SnapshotPage, TransportError> {
        self.snapshot_pages.lock().unwrap().push(after);
        if after == 0 {
            self.snapshots.fetch_add(1, Ordering::SeqCst);
        } else {
            let meanwhile = self.between_pages.lock().unwrap().pop_front();
            if let Some(work) = meanwhile {
                work.await;
            }
        }
        slow_link(&self.snapshot_delay).await;
        self.snapshot_fault()?;
        self.inner.snapshot_page(after).await
    }

    async fn events(&self) -> EventStream {
        if self.live_events {
            self.inner.events().await
        } else {
            // A polling-only transport: the stream exists but never yields.
            Box::pin(futures_util::stream::pending())
        }
    }
}

/// Sleep for a configured delay. The lock is released before sleeping.
async fn slow_link(delay: &Mutex<Duration>) {
    let delay = *delay.lock().unwrap();
    if !delay.is_zero() {
        tokio::time::sleep(delay).await;
    }
}

// ----- store wrapper -----

/// A [`MemoryStore`] whose capture and freeze steps can be made to fail.
#[derive(Default)]
pub struct FaultyStore {
    inner: MemoryStore,
    fail_capture: AtomicBool,
    fail_freeze: AtomicBool,
    fail_remove: AtomicBool,
    fail_recovery: AtomicBool,
    fail_stage: AtomicBool,
    fail_staged_read: AtomicBool,
    no_staging: AtomicBool,
    /// The `limit` of each outbox read the engine made.
    outbox_reads: Mutex<Vec<usize>>,
    /// How many records each staged page held.
    staged_pages: Mutex<Vec<usize>>,
    /// How many records each snapshot handed over in one piece held.
    whole_snapshots: Mutex<Vec<usize>>,
}

impl FaultyStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// While on, `apply_local` fails: local writes are rejected.
    pub fn fail_capture(&self, on: bool) {
        self.fail_capture.store(on, Ordering::SeqCst);
    }

    /// While on, `mark_inflight` fails: every flush stops before sending,
    /// leaving the outbox queued (and unfrozen) while the engine stays
    /// online. A deterministic way to have queued work at pull time.
    pub fn fail_freeze(&self, on: bool) {
        self.fail_freeze.store(on, Ordering::SeqCst);
    }

    /// While on, `remove_ops` fails: ops the server has answered stay in
    /// the outbox (a disk that can no longer be written, say).
    pub fn fail_remove(&self, on: bool) {
        self.fail_remove.store(on, Ordering::SeqCst);
    }

    /// While on, `add_recovery` fails: nothing can be archived.
    pub fn fail_recovery(&self, on: bool) {
        self.fail_recovery.store(on, Ordering::SeqCst);
    }

    /// While on, `stage_snapshot` fails: a page of an arriving snapshot
    /// cannot be written.
    pub fn fail_stage(&self, on: bool) {
        self.fail_stage.store(on, Ordering::SeqCst);
    }

    /// While on, `staged_record` fails: the snapshot is staged in full
    /// and cannot be looked at.
    pub fn fail_staged_read(&self, on: bool) {
        self.fail_staged_read.store(on, Ordering::SeqCst);
    }

    /// While on, the store reports that it has no staging area, as one
    /// written before staging existed does.
    pub fn no_staging(&self, on: bool) {
        self.no_staging.store(on, Ordering::SeqCst);
    }

    /// The size, in records, of every page staged so far.
    pub fn staged_pages(&self) -> Vec<usize> {
        self.staged_pages.lock().unwrap().clone()
    }

    /// The size, in records, of every snapshot the engine handed over in
    /// one piece (having held all of it in memory).
    pub fn whole_snapshots(&self) -> Vec<usize> {
        self.whole_snapshots.lock().unwrap().clone()
    }

    /// How many ops each of the engine's outbox reads asked for, since
    /// this was last called. (A test's own look at the whole outbox, which
    /// asks for everything, is not counted.)
    pub fn outbox_reads(&self) -> Vec<usize> {
        std::mem::take(&mut *self.outbox_reads.lock().unwrap())
    }
}

fn injected(what: &str) -> StoreError {
    StoreError::Backend(format!("injected {what} failure"))
}

#[async_trait]
impl LocalStore for FaultyStore {
    async fn get_record(&self, collection: &str, id: &str) -> Result<Option<Record>, StoreError> {
        self.inner.get_record(collection, id).await
    }

    async fn list_records(&self, collection: &str) -> Result<Vec<Record>, StoreError> {
        self.inner.list_records(collection).await
    }

    async fn put_record(&self, record: &Record) -> Result<(), StoreError> {
        self.inner.put_record(record).await
    }

    async fn apply_remote(&self, changes: &[Record], cursor: u64) -> Result<(), StoreError> {
        self.inner.apply_remote(changes, cursor).await
    }

    async fn replace_with_snapshot(
        &self,
        records: &[Record],
        generation: u64,
        cursor: u64,
    ) -> Result<(), StoreError> {
        self.whole_snapshots.lock().unwrap().push(records.len());
        self.inner
            .replace_with_snapshot(records, generation, cursor)
            .await
    }

    async fn apply_local(&self, record: &Record, op: &Operation) -> Result<(), StoreError> {
        if self.fail_capture.load(Ordering::SeqCst) {
            return Err(injected("capture"));
        }
        self.inner.apply_local(record, op).await
    }

    async fn pending_ops(&self, limit: usize) -> Result<Vec<PendingOp>, StoreError> {
        if limit != usize::MAX {
            self.outbox_reads.lock().unwrap().push(limit);
        }
        self.inner.pending_ops(limit).await
    }

    async fn pending_count(&self) -> Result<usize, StoreError> {
        self.inner.pending_count().await
    }

    async fn pending_keys(&self) -> Result<Vec<RecordKey>, StoreError> {
        self.inner.pending_keys().await
    }

    async fn mark_inflight(&self, op_ids: &[String]) -> Result<(), StoreError> {
        if self.fail_freeze.load(Ordering::SeqCst) {
            return Err(injected("freeze"));
        }
        self.inner.mark_inflight(op_ids).await
    }

    async fn remove_ops(&self, op_ids: &[String]) -> Result<(), StoreError> {
        if self.fail_remove.load(Ordering::SeqCst) {
            return Err(injected("remove"));
        }
        self.inner.remove_ops(op_ids).await
    }

    async fn set_op_generations(
        &self,
        op_ids: &[String],
        generation: u64,
    ) -> Result<(), StoreError> {
        self.inner.set_op_generations(op_ids, generation).await
    }

    async fn rewrite_op(
        &self,
        op_id: &str,
        data: Value,
        updated_at: u64,
    ) -> Result<(), StoreError> {
        self.inner.rewrite_op(op_id, data, updated_at).await
    }

    async fn meta(&self) -> Result<SyncMeta, StoreError> {
        self.inner.meta().await
    }

    async fn set_meta(&self, meta: &SyncMeta) -> Result<(), StoreError> {
        self.inner.set_meta(meta).await
    }

    async fn add_recovery(&self, entry: &RecoveryEntry) -> Result<(), StoreError> {
        if self.fail_recovery.load(Ordering::SeqCst) {
            return Err(injected("recovery"));
        }
        self.inner.add_recovery(entry).await
    }

    async fn recovery_entries(&self) -> Result<Vec<RecoveryEntry>, StoreError> {
        self.inner.recovery_entries().await
    }

    async fn clear_recovery(&self) -> Result<(), StoreError> {
        self.inner.clear_recovery().await
    }

    // The trait gives these three defaults, so a wrapper that forgets to
    // forward them still compiles and silently loses what the wrapped
    // store remembers across restarts.
    async fn max_stamp(&self) -> Result<u64, StoreError> {
        self.inner.max_stamp().await
    }

    async fn repair_pending(&self) -> Result<bool, StoreError> {
        self.inner.repair_pending().await
    }

    async fn set_repair_pending(&self, pending: bool) -> Result<(), StoreError> {
        self.inner.set_repair_pending(pending).await
    }

    // The same goes for the four that stage a snapshot: not forwarded, the
    // wrapper would report no staging area and the engine would quietly
    // take the other path.
    async fn begin_staged_snapshot(&self) -> Result<bool, StoreError> {
        if self.no_staging.load(Ordering::SeqCst) {
            return Ok(false);
        }
        self.inner.begin_staged_snapshot().await
    }

    async fn stage_snapshot(&self, records: &[Record]) -> Result<(), StoreError> {
        if self.fail_stage.load(Ordering::SeqCst) {
            return Err(injected("stage"));
        }
        self.staged_pages.lock().unwrap().push(records.len());
        self.inner.stage_snapshot(records).await
    }

    async fn staged_record(
        &self,
        collection: &str,
        id: &str,
    ) -> Result<Option<Record>, StoreError> {
        if self.fail_staged_read.load(Ordering::SeqCst) {
            return Err(injected("staged read"));
        }
        self.inner.staged_record(collection, id).await
    }

    async fn replace_with_staged_snapshot(
        &self,
        generation: u64,
        cursor: u64,
    ) -> Result<(), StoreError> {
        self.inner
            .replace_with_staged_snapshot(generation, cursor)
            .await
    }
}

// ----- replicas -----

/// One running engine plus handles on everything around it.
pub struct Replica {
    /// The application-facing handle.
    pub sync: SyncHandle,
    /// The replica's store, for inspecting the outbox and arming faults.
    pub store: Arc<FaultyStore>,
    /// The loopback link: `set_online`, `drop_next_push_response`.
    pub net: Arc<Loopback>,
    /// The recording wrapper the engine actually talks through.
    pub wire: Arc<Wire>,
}

impl Replica {
    /// The local payload of a record (`None` if it does not exist locally).
    pub async fn data(&self, collection: &str, id: &str) -> Option<Value> {
        self.sync
            .get(collection, id)
            .await
            .expect("local read")
            .map(|r| r.data)
    }

    /// The queued ops, oldest first.
    pub async fn outbox(&self) -> Vec<PendingOp> {
        self.store.pending_ops(usize::MAX).await.expect("outbox")
    }

    pub fn go_offline(&self) {
        self.net.set_online(false);
    }

    pub fn go_online(&self) {
        self.net.set_online(true);
    }

    /// Run sync cycles until the replica reports `Synced`.
    pub async fn settle(&self) {
        for _ in 0..50 {
            self.sync.sync_now().await.expect("engine running");
            if self.sync.status() == SyncStatus::Synced {
                return;
            }
        }
        panic!("replica did not settle: {:?}", self.sync.status());
    }
}

/// Sync a group of replicas until all of them are `Synced` for two full
/// rounds in a row (one round can still be handing a replica's push on to
/// the others).
pub async fn settle_all(replicas: &[&Replica]) {
    let mut clean_rounds = 0;
    for _ in 0..50 {
        let mut all_synced = true;
        for replica in replicas {
            replica.sync.sync_now().await.expect("engine running");
            all_synced &= replica.sync.status() == SyncStatus::Synced;
        }
        clean_rounds = if all_synced { clean_rounds + 1 } else { 0 };
        if clean_rounds == 2 {
            return;
        }
    }
    panic!("replicas did not settle");
}

/// Builder for a [`Replica`]. Defaults: wall clock frozen at 1 000 000 ms,
/// [`test_config`], a fresh store, live events, the default resolver.
pub struct Rig {
    core: Arc<Core>,
    wall_ms: u64,
    config: EngineConfig,
    store: Arc<FaultyStore>,
    live_events: bool,
    start_offline: bool,
}

impl Rig {
    pub fn new(core: &Arc<Core>) -> Self {
        Self {
            core: core.clone(),
            wall_ms: 1_000_000,
            config: test_config(),
            store: FaultyStore::new(),
            live_events: true,
            start_offline: false,
        }
    }

    /// Freeze the replica's wall clock at `wall_ms`. The HLC still issues
    /// increasing stamps; replicas with different clocks model clock skew.
    pub fn clock(mut self, wall_ms: u64) -> Self {
        self.wall_ms = wall_ms;
        self
    }

    pub fn config(mut self, config: EngineConfig) -> Self {
        self.config = config;
        self
    }

    /// Run on an existing store (to restart a replica).
    pub fn store(mut self, store: Arc<FaultyStore>) -> Self {
        self.store = store;
        self
    }

    /// No live events: the replica only learns of remote changes when it
    /// syncs for another reason.
    pub fn polling_only(mut self) -> Self {
        self.live_events = false;
        self
    }

    /// Start with the link down, so the engine has no server contact at
    /// all until the test calls `go_online`.
    pub fn offline(mut self) -> Self {
        self.start_offline = true;
        self
    }

    pub async fn spawn(self) -> Replica {
        self.spawn_with(|builder| builder).await
    }

    /// Spawn after letting the test adjust the engine builder (to install
    /// a resolver, for instance).
    pub async fn spawn_with(
        self,
        customize: impl FnOnce(SyncEngineBuilder) -> SyncEngineBuilder,
    ) -> Replica {
        let net = Arc::new(LoopbackTransport::new(self.core.clone(), WS));
        if self.start_offline {
            net.set_online(false);
        }
        let wire = Arc::new(Wire::new(net.clone(), self.live_events));
        let wall_ms = self.wall_ms;
        let builder = SyncEngine::builder()
            .store_arc(self.store.clone())
            .transport_arc(wire.clone())
            .config(self.config)
            .clock(move || wall_ms);
        let sync = customize(builder).spawn().await.expect("spawn engine");
        Replica {
            sync,
            store: self.store,
            net,
            wire,
        }
    }
}

/// A replica with every default except its wall clock.
pub async fn client(core: &Arc<Core>, wall_ms: u64) -> Replica {
    Rig::new(core).clock(wall_ms).spawn().await
}
