//! Real engines against a server whose workspaces live in SQLite.
//!
//! The point of a durable server store is what replicas do *not* notice:
//! the server stops, or is killed, and starts again on its file, and they
//! carry on with the cursors, generations and frozen pushes they hold.
//! Nothing here is mocked: `SyncEngine`s talk to a `SyncCore` over the
//! loopback transport, and a restart drops the core, closes the database
//! and opens it again.
//!
//! As in the engine's own tests the clock is paused, so debounce and
//! backoff cost no real time; the database work itself runs on real
//! threads and real files.

use async_trait::async_trait;
use conflux_client::{EngineConfig, MemoryStore, SyncEngine, SyncHandle, SyncStatus};
use conflux_core::resolver::FieldLwwResolve;
use conflux_core::store::LocalStore;
use conflux_core::transport::{EventStream, Transport, TransportError};
use conflux_core::types::{
    PullRequest, PullResponse, PushRequest, PushResponse, Record, RemoteEvent, SnapshotResponse,
};
use conflux_server::{
    BasicValidator, FieldLww, LoopbackTransport, Lww, ServerStore, SyncCore, WorkspaceMeta,
};
use conflux_server_sqlite::SqliteServerStore;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio_stream::StreamExt;

/// The workspace every test replica syncs.
const WS: &str = "test-ws";

type Core = SyncCore<SqliteServerStore>;
type Loopback = LoopbackTransport<SqliteServerStore>;

/// Poll a condition until it holds, panicking with `$what` after a generous
/// deadline. Under a paused clock the polling costs no real time.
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

// ----- the link -----

/// A replica's connection to "the server", whichever process that
/// currently is. It outlives restarts the way a client's base URL does:
/// while no server is attached every call fails as an outage, and when one
/// comes back the event stream reconnects and says so.
struct Link {
    server: watch::Sender<Option<Arc<Loopback>>>,
    online: AtomicBool,
    cut_after_push: AtomicBool,
    snapshots: AtomicUsize,
}

impl Link {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            server: watch::Sender::new(None),
            online: AtomicBool::new(true),
            cut_after_push: AtomicBool::new(false),
            snapshots: AtomicUsize::new(0),
        })
    }

    /// Point the link at a (new) server.
    fn attach(&self, core: &Arc<Core>) {
        let loopback = Arc::new(LoopbackTransport::new(core.clone(), WS));
        loopback.set_online(self.online.load(Ordering::SeqCst));
        self.server.send_replace(Some(loopback));
    }

    /// The server went away.
    fn detach(&self) {
        self.server.send_replace(None);
    }

    /// Simulate this replica's own outage, across restarts of the server.
    fn set_online(&self, online: bool) {
        self.online.store(online, Ordering::SeqCst);
        if let Some(server) = self.server.borrow().as_ref() {
            server.set_online(online);
        }
    }

    /// The next push reaches the server and is applied, but this replica
    /// never hears back, and its connection is gone from that moment: what
    /// a client sees when the server dies between committing a push and
    /// answering it. (Losing the answer alone would not do. The server's
    /// own event about the write would prompt an immediate retry.)
    fn cut_after_next_push(&self) {
        self.cut_after_push.store(true, Ordering::SeqCst);
    }

    /// The loopback to the server that is up.
    fn current(&self) -> Result<Arc<Loopback>, TransportError> {
        self.server
            .borrow()
            .clone()
            .ok_or_else(|| TransportError::Unavailable("the server is down".into()))
    }

    /// How many snapshots this replica has fetched.
    fn snapshot_count(&self) -> usize {
        self.snapshots.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Transport for Link {
    async fn push(&self, req: PushRequest) -> Result<PushResponse, TransportError> {
        let answer = self.current()?.push(req).await;
        if answer.is_ok() && self.cut_after_push.swap(false, Ordering::SeqCst) {
            self.detach();
            return Err(TransportError::Unavailable(
                "the server went down before answering".into(),
            ));
        }
        answer
    }

    async fn pull(&self, req: PullRequest) -> Result<PullResponse, TransportError> {
        self.current()?.pull(req).await
    }

    async fn snapshot(&self) -> Result<SnapshotResponse, TransportError> {
        let server = self.current()?;
        self.snapshots.fetch_add(1, Ordering::SeqCst);
        server.snapshot().await
    }

    async fn events(&self) -> EventStream {
        let mut server = self.server.subscribe();
        let (tx, rx) = mpsc::channel::<RemoteEvent>(32);
        tokio::spawn(async move {
            loop {
                // The stream of the server that is up now, if any. The
                // loopback itself is let go at once: holding it would keep
                // a stopped server's database open.
                let attached = server.borrow_and_update().clone();
                let mut events = match attached {
                    Some(loopback) => Some(loopback.events().await),
                    None => None,
                };
                loop {
                    tokio::select! {
                        changed = server.changed() => {
                            if changed.is_err() {
                                return;
                            }
                            break;
                        }
                        event = next_event(&mut events) => match event {
                            Some(event) => {
                                if tx.send(event).await.is_err() {
                                    return;
                                }
                            }
                            // That server is gone; wait for the next one.
                            None => events = None,
                        },
                        _ = tx.closed() => return,
                    }
                }
            }
        });
        Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx))
    }
}

/// The next event of the current server's stream, or never if there is no
/// server.
async fn next_event(events: &mut Option<EventStream>) -> Option<RemoteEvent> {
    match events {
        Some(stream) => stream.next().await,
        None => std::future::pending().await,
    }
}

// ----- the server -----

/// Which policies a (re)started server runs with.
#[derive(Clone, Copy)]
enum Policy {
    /// Whole-record LWW; a deleted id may be written again.
    Lww,
    /// Field-by-field merge of the `items` collection.
    FieldLww,
}

/// A server process that can be stopped, killed and started again on the
/// same data.
struct Server {
    dir: tempfile::TempDir,
    /// The database the running (or next) process opens.
    path: PathBuf,
    policy: Policy,
    core: Option<Arc<Core>>,
    links: Vec<Arc<Link>>,
    kills: usize,
}

impl Server {
    fn start(policy: Policy) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("server.db");
        let mut server = Self {
            dir,
            path,
            policy,
            core: None,
            links: Vec::new(),
            kills: 0,
        };
        server.boot();
        server
    }

    /// Open the database and serve it to every link.
    fn boot(&mut self) {
        let store = SqliteServerStore::open(&self.path).unwrap();
        let core = Arc::new(match self.policy {
            Policy::Lww => {
                SyncCore::with(store, BasicValidator::default(), Lww { resurrect: true })
            }
            Policy::FieldLww => SyncCore::with(
                store,
                BasicValidator::default(),
                FieldLww {
                    fallback: Lww { resurrect: true },
                },
            ),
        });
        for link in &self.links {
            link.attach(&core);
        }
        self.core = Some(core);
    }

    fn core(&self) -> &Arc<Core> {
        self.core.as_ref().expect("the server is down")
    }

    fn store(&self) -> &SqliteServerStore {
        self.core().store()
    }

    async fn meta(&self) -> WorkspaceMeta {
        self.store().meta(WS).await.unwrap()
    }

    /// A new connection to this server, for one replica.
    fn link(&mut self) -> Arc<Link> {
        let link = Link::new();
        link.attach(self.core());
        self.links.push(link.clone());
        link
    }

    /// Cut every connection and wait until no request is left inside the
    /// server. Returns the core, which nothing else refers to any more.
    async fn quiesce(&mut self) -> Core {
        for link in &self.links {
            link.detach();
        }
        let core = self.core.take().expect("the server is down");
        wait_until!(
            "requests in flight to finish",
            Arc::strong_count(&core) == 1
        );
        Arc::into_inner(core).unwrap()
    }

    /// An orderly shutdown: the process ends and its database is closed.
    async fn stop(&mut self) {
        let core = self.quiesce().await;
        drop(core);
        // SQLite removes the write-ahead log when the last connection to
        // a database closes. That it is gone shows that the old process
        // really let go of the file.
        let name = self.path.file_name().unwrap().to_string_lossy();
        let wal = self.path.with_file_name(format!("{name}-wal"));
        assert!(!wal.exists(), "the stopped server still has the file open");
    }

    /// Stop, then start again on the same file.
    async fn restart(&mut self) {
        self.stop().await;
        self.boot();
    }

    /// `kill -9`, then start again: the new process gets the files exactly
    /// as they were on disk, with nothing closed and nothing checkpointed.
    async fn kill_and_restart(&mut self) {
        let core = self.quiesce().await;
        self.kills += 1;
        let after = self.dir.path().join(format!("after-kill-{}", self.kills));
        std::fs::create_dir(&after).unwrap();
        let name = self.path.file_name().unwrap().to_string_lossy().to_string();
        for file in [name.clone(), format!("{name}-wal")] {
            let from = self.path.with_file_name(&file);
            if from.exists() {
                std::fs::copy(&from, after.join(&file)).unwrap();
            }
        }
        // Only now does the old process go: what it would have done on a
        // clean exit is not in the copy.
        drop(core);
        self.path = after.join(name);
        self.boot();
    }
}

// ----- replicas -----

/// Engine settings with short timers.
fn test_config() -> EngineConfig {
    EngineConfig {
        flush_debounce: Duration::from_millis(5),
        retry_initial: Duration::from_millis(40),
        retry_max: Duration::from_millis(200),
        reconcile_interval: Duration::from_secs(120),
        ..EngineConfig::default()
    }
}

/// One running engine plus handles on everything around it.
struct Replica {
    sync: SyncHandle,
    store: Arc<MemoryStore>,
    link: Arc<Link>,
}

impl Replica {
    /// A replica whose wall clock is frozen at `wall_ms`. The HLC still
    /// issues increasing stamps; different clocks model clock skew.
    async fn spawn(server: &mut Server, wall_ms: u64) -> Self {
        let link = server.link();
        let store = Arc::new(MemoryStore::new());
        let mut config = test_config();
        let mut builder = SyncEngine::builder()
            .store_arc(store.clone())
            .transport_arc(link.clone())
            .clock(move || wall_ms);
        if matches!(server.policy, Policy::FieldLww) {
            config.field_merged.insert("items".to_string());
            builder = builder.resolver(FieldLwwResolve);
        }
        let sync = builder.config(config).spawn().await.expect("spawn engine");
        Self { sync, store, link }
    }

    /// The local payload of a record (`None` if it does not exist locally).
    async fn data(&self, id: &str) -> Option<Value> {
        self.sync
            .get("items", id)
            .await
            .expect("local read")
            .map(|r| r.data)
    }

    /// The replica's pull cursor and the generation it mirrors.
    async fn position(&self) -> (u64, u64) {
        let meta = self.store.meta().await.unwrap();
        (meta.since, meta.generation)
    }

    async fn pending(&self) -> usize {
        self.store.pending_count().await.unwrap()
    }
}

/// Sync a group of replicas until all of them are `Synced` for two full
/// rounds in a row (one round can still be handing a replica's push on to
/// the others).
async fn settle_all(replicas: &[&Replica]) {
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

/// The server's live records, by id.
async fn server_rows(server: &Server) -> Vec<Record> {
    let (mut rows, _) = server.store().snapshot(WS).await.unwrap();
    rows.sort_by(|a, b| a.id.cmp(&b.id));
    rows
}

/// Every replica holds exactly what the server holds: payload, stamp and
/// changefeed position of each record, and nothing queued.
async fn assert_converged(server: &Server, replicas: &[&Replica], context: &str) {
    let expected = server_rows(server).await;
    for (i, replica) in replicas.iter().enumerate() {
        assert_eq!(
            replica.sync.status(),
            SyncStatus::Synced,
            "replica {i} ({context})"
        );
        assert_eq!(
            replica.pending().await,
            0,
            "replica {i} still has queued work ({context})"
        );
        let mut local = replica.sync.list("items").await.unwrap();
        local.sort_by(|a, b| a.id.cmp(&b.id));
        assert_eq!(local, expected, "replica {i} diverged ({context})");
    }
}

// ----- scenarios -----

#[tokio::test(start_paused = true)]
async fn replicas_converge_through_a_server_that_keeps_its_data_in_sqlite() {
    let mut server = Server::start(Policy::Lww);
    let a = Replica::spawn(&mut server, 1_000_000).await;
    let b = Replica::spawn(&mut server, 1_000_050).await;

    a.sync
        .put("items", "t1", json!({ "title": "from a" }))
        .await
        .unwrap();
    b.sync
        .put("items", "t2", json!({ "title": "from b" }))
        .await
        .unwrap();
    settle_all(&[&a, &b]).await;
    assert_eq!(b.data("t1").await, Some(json!({ "title": "from a" })));
    assert_eq!(a.data("t2").await, Some(json!({ "title": "from b" })));

    // An edit and a deletion travel the same way.
    b.sync
        .put("items", "t1", json!({ "title": "edited by b" }))
        .await
        .unwrap();
    a.sync.delete("items", "t2").await.unwrap();
    settle_all(&[&a, &b]).await;
    assert_eq!(a.data("t1").await, Some(json!({ "title": "edited by b" })));
    assert_eq!(b.data("t2").await, None);

    assert_converged(&server, &[&a, &b], "plain sync").await;
    // The deletion is a tombstone in the database, not a missing row.
    let gone = server.store().get(WS, "items", "t2").await.unwrap();
    assert!(gone.is_some_and(|row| row.deleted));
}

#[tokio::test(start_paused = true)]
async fn a_server_restart_goes_unnoticed_by_its_replicas() {
    let mut server = Server::start(Policy::Lww);
    let a = Replica::spawn(&mut server, 1_000_000).await;
    let b = Replica::spawn(&mut server, 1_000_050).await;
    for n in 0..5 {
        a.sync
            .put("items", format!("t{n}"), json!({ "n": n }))
            .await
            .unwrap();
    }
    settle_all(&[&a, &b]).await;
    let before = server.meta().await;
    assert_eq!(
        before,
        WorkspaceMeta {
            generation: 1,
            cursor: 5
        }
    );
    assert_eq!(a.position().await, (5, 1));
    assert_eq!(b.position().await, (5, 1));
    let rows_before = server_rows(&server).await;
    let snapshots_before = (a.link.snapshot_count(), b.link.snapshot_count());

    server.stop().await;
    // Life goes on while the server is away: both replicas keep working.
    a.sync
        .put("items", "t0", json!({ "n": "edited while down" }))
        .await
        .unwrap();
    b.sync
        .put("items", "new", json!({ "n": "made while down" }))
        .await
        .unwrap();
    wait_until!(
        "both replicas to notice the outage",
        matches!(a.sync.status(), SyncStatus::Offline { pending: 1 })
            && matches!(b.sync.status(), SyncStatus::Offline { pending: 1 })
    );
    server.boot();

    // The new process holds what the old one acknowledged...
    assert_eq!(server.meta().await, before);
    assert_eq!(server_rows(&server).await, rows_before);

    // ...and the replicas reconnect by themselves and carry on from the
    // cursors they held: no bootstrap, no snapshot, no generation change.
    wait_until!(
        "the replicas to catch up after the restart",
        a.sync.status() == SyncStatus::Synced && b.sync.status() == SyncStatus::Synced
    );
    settle_all(&[&a, &b]).await;
    assert_eq!(
        (a.link.snapshot_count(), b.link.snapshot_count()),
        snapshots_before
    );
    assert_eq!(a.position().await, (7, 1));
    assert_eq!(b.position().await, (7, 1));
    // The two writes made during the outage were numbered after
    // everything the replicas had already pulled, and each reached the
    // other replica.
    assert_eq!(
        server.meta().await,
        WorkspaceMeta {
            generation: 1,
            cursor: 7
        }
    );
    assert_eq!(
        b.data("t0").await,
        Some(json!({ "n": "edited while down" }))
    );
    assert_eq!(a.data("new").await, Some(json!({ "n": "made while down" })));
    assert_converged(&server, &[&a, &b], "after a restart").await;
}

#[tokio::test(start_paused = true)]
async fn a_push_applied_before_a_restart_is_not_applied_again_after_it() {
    let mut server = Server::start(Policy::Lww);
    let a = Replica::spawn(&mut server, 1_000_000).await;
    let b = Replica::spawn(&mut server, 1_000_050).await;
    a.sync
        .put("items", "t0", json!({ "title": "already synced" }))
        .await
        .unwrap();
    settle_all(&[&a, &b]).await;
    assert_eq!(a.position().await, (1, 1));
    let snapshots_before = a.link.snapshot_count();

    // The server applies the push and goes down before answering it.
    a.link.cut_after_next_push();
    a.sync
        .put("items", "t1", json!({ "title": "sent once" }))
        .await
        .unwrap();
    wait_until!(
        "the push to be applied and its answer lost",
        server.meta().await.cursor == 2
            && matches!(a.sync.status(), SyncStatus::Offline { pending: 1 })
    );
    // The row and its receipt are in the database; the replica holds a
    // frozen op it has no answer for.
    server.restart().await;

    // The retry reaches the new process, which knows the op from the
    // receipt the old one stored with the row. It is answered, not merged
    // again. (Merged again, the same put would be stored a second time,
    // at seq 3.)
    wait_until!(
        "the retried push to be settled",
        a.sync.status() == SyncStatus::Synced
    );
    settle_all(&[&a, &b]).await;
    assert_eq!(
        server.meta().await,
        WorkspaceMeta {
            generation: 1,
            cursor: 2
        }
    );
    let row = server
        .store()
        .get(WS, "items", "t1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.seq, 2);
    assert_eq!(a.sync.get("items", "t1").await.unwrap(), Some(row.clone()));
    assert_eq!(b.sync.get("items", "t1").await.unwrap(), Some(row));
    // The replica took the answer at its word: nothing needed repairing.
    assert_eq!(a.link.snapshot_count(), snapshots_before);
    assert_eq!(a.position().await, (2, 1));
    assert_converged(&server, &[&a, &b], "after a lost answer and a restart").await;
}

#[tokio::test(start_paused = true)]
async fn a_restore_made_before_a_restart_still_fences_replicas_after_it() {
    let mut server = Server::start(Policy::Lww);
    let a = Replica::spawn(&mut server, 1_000_000).await;
    let b = Replica::spawn(&mut server, 1_000_050).await;
    a.sync
        .put("items", "kept", json!({ "v": "in the backup" }))
        .await
        .unwrap();
    settle_all(&[&a, &b]).await;
    let backup = server.core().snapshot(WS).await.unwrap().records;

    a.sync
        .put("items", "kept", json!({ "v": "after the backup" }))
        .await
        .unwrap();
    a.sync
        .put("items", "late", json!({ "v": "after the backup" }))
        .await
        .unwrap();
    settle_all(&[&a, &b]).await;
    assert_eq!(
        server.meta().await,
        WorkspaceMeta {
            generation: 1,
            cursor: 3
        }
    );

    // b is away, and edits while it is. The workspace is restored, and the
    // server restarts before b comes back: the generation it has to learn
    // about is known only to the database.
    b.link.set_online(false);
    b.sync
        .put("items", "mine", json!({ "v": "made offline by b" }))
        .await
        .unwrap();
    assert_eq!(server.core().restore(WS, backup).await.unwrap(), 2);
    server.restart().await;
    assert_eq!(
        server.meta().await,
        WorkspaceMeta {
            generation: 2,
            cursor: 4
        }
    );

    b.link.set_online(true);
    settle_all(&[&a, &b]).await;
    // Both adopted the restored state; b's offline work was replayed on
    // top of it, deliberately, and numbered after the restored rows.
    assert_eq!(a.position().await, (5, 2));
    assert_eq!(b.position().await, (5, 2));
    for replica in [&a, &b] {
        assert_eq!(
            replica.data("kept").await,
            Some(json!({ "v": "in the backup" }))
        );
        assert_eq!(replica.data("late").await, None);
        assert_eq!(
            replica.data("mine").await,
            Some(json!({ "v": "made offline by b" }))
        );
    }
    assert_converged(&server, &[&a, &b], "after a restore and a restart").await;
}

#[tokio::test(start_paused = true)]
async fn replicas_carry_on_after_the_server_is_killed() {
    let mut server = Server::start(Policy::Lww);
    let a = Replica::spawn(&mut server, 1_000_000).await;
    let b = Replica::spawn(&mut server, 1_000_050).await;
    for n in 0..20 {
        a.sync
            .put("items", format!("t{n}"), json!({ "n": n }))
            .await
            .unwrap();
        if n % 5 == 0 {
            settle_all(&[&a, &b]).await;
        }
    }
    a.sync.delete("items", "t3").await.unwrap();
    settle_all(&[&a, &b]).await;
    let acknowledged = server.meta().await;
    let rows = server_rows(&server).await;
    let cursors = (a.position().await.0, b.position().await.0);

    server.kill_and_restart().await;

    // Everything a replica was told is in the files the kill left behind:
    // no cursor is ahead of the server that came back.
    assert_eq!(server.meta().await, acknowledged);
    assert_eq!(server_rows(&server).await, rows);
    assert!(cursors.0 <= acknowledged.cursor && cursors.1 <= acknowledged.cursor);

    b.sync
        .put("items", "after", json!({ "n": "after the kill" }))
        .await
        .unwrap();
    wait_until!(
        "the replicas to reconnect",
        a.sync.status() == SyncStatus::Synced && b.sync.status() == SyncStatus::Synced
    );
    settle_all(&[&a, &b]).await;
    assert_eq!(
        a.data("after").await,
        Some(json!({ "n": "after the kill" }))
    );
    assert_eq!(server.meta().await.cursor, acknowledged.cursor + 1);
    assert_converged(&server, &[&a, &b], "after a kill").await;
}

// ----- convergence under random interleavings -----

/// xorshift64*: tiny, deterministic, and good enough to shuffle a test.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        // Any non-zero state works; spread small seeds out.
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % n
    }
}

const STEPS: usize = 200;
const SEEDS: std::ops::Range<u64> = 0..8;

/// The engine's own convergence run (`conflux-client/tests/convergence.rs`)
/// with a server that can also go down: three replicas with skewed clocks
/// do random things to a handful of records while the workspace is
/// restored, and the server stopped or killed, at random moments. Then
/// everyone reconnects and must agree with what the database holds.
///
/// Each run is driven by a seeded generator on a paused clock, so a
/// failure is reproducible from the seed printed in the panic message.
async fn random_run(policy_name: &str, policy: Policy, seed: u64) {
    let mut server = Server::start(policy);
    let mut replicas = Vec::new();
    for wall_ms in [1_000_000, 1_000_050, 2_000_000] {
        replicas.push(Replica::spawn(&mut server, wall_ms).await);
    }
    let mut online = [true; 3];
    let mut rng = Rng::new(seed);
    let mut restarts = 0;

    for _ in 0..STEPS {
        let who = rng.below(3) as usize;
        let replica = &replicas[who];
        let id = format!("r{}", rng.below(8));
        match rng.below(100) {
            // Edit: sometimes both fields, sometimes one (a field removal).
            0..=44 => {
                let mut data = json!({ "title": format!("t{}", rng.below(5)) });
                if rng.below(3) > 0 {
                    data["n"] = json!(rng.below(3));
                }
                replica.sync.put("items", id, data).await.unwrap();
            }
            45..=54 => replica.sync.delete("items", id).await.unwrap(),
            // Outage or recovery of one replica.
            55..=68 => {
                online[who] = !online[who];
                replica.link.set_online(online[who]);
            }
            69..=84 => replica.sync.sync_now().await.unwrap(),
            // Let timers fire: debounced flushes, retries, queued events.
            85..=92 => tokio::time::sleep(Duration::from_millis(rng.below(60))).await,
            // The workspace is restored from a backup taken right now.
            93..=94 => {
                let (backup, _) = server.store().snapshot(WS).await.unwrap();
                server.core().restore(WS, backup).await.unwrap();
            }
            // The server process ends and a new one opens the database.
            95..=97 => {
                server.restart().await;
                restarts += 1;
            }
            _ => {
                server.kill_and_restart().await;
                restarts += 1;
            }
        }
    }

    // Everyone stops editing and can reach the server.
    for replica in &replicas {
        replica.link.set_online(true);
    }
    let all: Vec<&Replica> = replicas.iter().collect();
    settle_all(&all).await;

    let context = format!("policy {policy_name}, seed {seed}, {restarts} restarts");
    assert_converged(&server, &all, &context).await;
    // What they agree on is what the next process would serve as well.
    let rows = server_rows(&server).await;
    let position = server.meta().await;
    server.restart().await;
    assert_eq!(server_rows(&server).await, rows, "{context}");
    assert_eq!(server.meta().await, position, "{context}");
}

#[tokio::test(start_paused = true)]
async fn replicas_converge_whenever_the_server_restarts_under_whole_record_lww() {
    for seed in SEEDS {
        random_run("Lww+resurrect", Policy::Lww, seed).await;
    }
}

#[tokio::test(start_paused = true)]
async fn replicas_converge_whenever_the_server_restarts_under_field_wise_merge() {
    for seed in SEEDS {
        random_run("FieldLww", Policy::FieldLww, seed).await;
    }
}
