//! The HTTP layer, from both ends: real engines over HTTP + SSE against
//! the axum router, and raw requests that pin the wire format and status
//! codes independently of the Rust client.
//!
//! Every test binds its own server to an ephemeral localhost port; nothing
//! leaves the machine.

use async_trait::async_trait;
use axum::extract::DefaultBodyLimit;
use conflux_client::{EngineConfig, MemoryStore, SyncEngine, SyncStatus};
use conflux_core::transport::{EventStream, Transport, TransportError};
use conflux_core::types::{
    PullRequest, PullResponse, PushRequest, PushResponse, Record, SnapshotResponse,
};
use conflux_http::HttpTransport;
use conflux_server::http::{router, Authenticator, SingleWorkspace, StaticTokens};
use conflux_server::{
    ChangePage, MemoryServerStore, ServerStore, ServerStoreError, SyncCore, WorkspaceMeta,
};
use futures_util::StreamExt;
use reqwest::StatusCode;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

macro_rules! wait_until {
    ($what:expr, $cond:expr) => {{
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            if $cond {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                panic!("timed out waiting for {}", $what);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }};
}

fn test_config() -> EngineConfig {
    EngineConfig {
        flush_debounce: Duration::from_millis(5),
        retry_initial: Duration::from_millis(50),
        retry_max: Duration::from_millis(300),
        reconcile_interval: Duration::from_secs(120),
        ..EngineConfig::default()
    }
}

/// Serve `core` on an ephemeral port: `token-a` and `token-b` are two
/// replicas of workspace `ws-http`, `token-other` belongs to `ws-other`.
async fn serve(core: Arc<SyncCore<MemoryServerStore>>) -> String {
    let tokens = StaticTokens(HashMap::from([
        ("token-a".to_string(), "ws-http".to_string()),
        ("token-b".to_string(), "ws-http".to_string()),
        ("token-other".to_string(), "ws-other".to_string()),
    ]));
    serve_with(core, tokens).await
}

async fn serve_with<S: ServerStore>(core: Arc<SyncCore<S>>, auth: impl Authenticator) -> String {
    serve_app(router(core, Arc::new(auth))).await
}

async fn serve_app(app: axum::Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

fn new_core() -> Arc<SyncCore<MemoryServerStore>> {
    Arc::new(SyncCore::new(MemoryServerStore::new()))
}

/// A push body written out by hand, the way a non-Rust client would.
fn push_body(generation: u64, op_id: &str, id: &str) -> Value {
    json!({
        "clientId": "raw-client",
        "generation": generation,
        "ops": [{
            "opId": op_id,
            "collection": "tasks",
            "id": id,
            "kind": "put",
            "data": { "title": "raw" },
            "updatedAt": 1024,
            "generation": generation
        }]
    })
}

async fn post_push(base: &str, token: &str, body: &Value) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("{base}/v1/push"))
        .bearer_auth(token)
        .json(body)
        .send()
        .await
        .unwrap()
}

async fn get(base: &str, path: &str, token: &str) -> reqwest::Response {
    reqwest::Client::new()
        .get(format!("{base}{path}"))
        .bearer_auth(token)
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn engines_converge_over_http_and_sse() {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let base = serve(core.clone()).await;

    let a = SyncEngine::builder()
        .store(MemoryStore::new())
        .transport(HttpTransport::new(&base).bearer("token-a"))
        .config(test_config())
        .spawn()
        .await
        .unwrap();
    let b = SyncEngine::builder()
        .store(MemoryStore::new())
        .transport(HttpTransport::new(&base).bearer("token-b"))
        .config(test_config())
        .spawn()
        .await
        .unwrap();

    // Convergence through a real push, SSE poke, and pull.
    let doc = json!({ "title": "over the wire" });
    a.put("tasks", "t1", doc.clone()).await.unwrap();
    wait_until!("b sees a's record", {
        b.get("tasks", "t1")
            .await
            .unwrap()
            .is_some_and(|r| r.data == doc)
    });

    // Deletions propagate.
    b.delete("tasks", "t1").await.unwrap();
    wait_until!(
        "a sees the delete",
        a.get("tasks", "t1").await.unwrap().is_none()
    );

    // A restore reaches live clients through the SSE generation event.
    let generation = core
        .restore(
            "ws-http",
            vec![Record {
                collection: "tasks".into(),
                id: "restored".into(),
                data: json!({ "title": "from backup" }),
                updated_at: 1,
                deleted: false,
                seq: 0,
            }],
        )
        .await
        .unwrap();
    assert_eq!(generation, 2);
    wait_until!("a adopts the restore", {
        a.get("tasks", "restored").await.unwrap().is_some()
    });
    wait_until!("b adopts the restore", {
        b.get("tasks", "restored").await.unwrap().is_some()
    });
    wait_until!("a settles", a.status() == SyncStatus::Synced);
    assert_eq!(core.store().meta("ws-http").await.unwrap().generation, 2);

    a.shutdown().await;
    b.shutdown().await;
}

/// An [`HttpTransport`] behind a switch, which also notes how many ops each
/// push carried and how it ended. While the switch is off no request leaves
/// the process: a backlog can build up without a dead port to aim at.
struct Switched {
    inner: HttpTransport,
    on: AtomicBool,
    pushes: Mutex<Vec<(usize, Result<(), String>)>>,
}

impl Switched {
    fn on(inner: HttpTransport) -> Arc<Self> {
        Arc::new(Self {
            inner,
            on: AtomicBool::new(true),
            pushes: Mutex::new(Vec::new()),
        })
    }

    fn switch(&self, on: bool) {
        self.on.store(on, Ordering::SeqCst);
    }

    fn check(&self) -> Result<(), TransportError> {
        if self.on.load(Ordering::SeqCst) {
            Ok(())
        } else {
            Err(TransportError::Unavailable("switched off".into()))
        }
    }

    /// Every push that reached the network: its op count and its outcome.
    fn pushes(&self) -> Vec<(usize, Result<(), String>)> {
        self.pushes.lock().unwrap().clone()
    }
}

#[async_trait]
impl Transport for Switched {
    async fn push(&self, req: PushRequest) -> Result<PushResponse, TransportError> {
        self.check()?;
        let ops = req.ops.len();
        let result = self.inner.push(req).await;
        let outcome = result.as_ref().map(|_| ()).map_err(|e| e.to_string());
        self.pushes.lock().unwrap().push((ops, outcome));
        result
    }

    async fn pull(&self, req: PullRequest) -> Result<PullResponse, TransportError> {
        self.check()?;
        self.inner.pull(req).await
    }

    async fn snapshot(&self) -> Result<SnapshotResponse, TransportError> {
        self.check()?;
        self.inner.snapshot().await
    }

    async fn events(&self) -> EventStream {
        self.inner.events().await
    }
}

#[tokio::test]
async fn a_backlog_too_large_for_one_request_is_delivered_in_several() {
    let core = new_core();
    let base = serve(core.clone()).await;
    let link = Switched::on(HttpTransport::new(&base).bearer("token-a"));
    let a = SyncEngine::builder()
        .store(MemoryStore::new())
        .transport_arc(link.clone())
        .config(test_config())
        .spawn()
        .await
        .unwrap();
    wait_until!("first contact", a.status() == SyncStatus::Synced);

    // The connection goes, and six records of 400 KiB are written without
    // it. Each is within the validator's 512 KiB cap; together they come
    // to 2.4 MiB, more than the router accepts in one request body.
    link.switch(false);
    let body = "x".repeat(400 * 1024);
    for n in 0..6 {
        a.put("docs", format!("d{n}"), json!({ "body": body }))
            .await
            .unwrap();
    }
    assert_eq!(a.status().pending(), 6);

    link.switch(true);
    wait_until!(
        format!("the backlog to drain; pushes so far: {:?}", link.pushes()),
        a.status() == SyncStatus::Synced
    );

    // Two of these records fit the engine's default 1 MiB request budget,
    // three do not: three requests, none of them refused.
    assert_eq!(link.pushes(), [(2, Ok(())), (2, Ok(())), (2, Ok(()))]);
    // Applied once each, in the order they were written.
    for n in 0..6u64 {
        let stored = core
            .store()
            .get("ws-http", "docs", &format!("d{n}"))
            .await
            .unwrap()
            .expect("delivered");
        assert_eq!(stored.seq, n + 1);
        assert_eq!(stored.data["body"].as_str().map(str::len), Some(body.len()));
    }
    assert_eq!(core.store().meta("ws-http").await.unwrap().cursor, 6);

    a.shutdown().await;
}

#[tokio::test]
async fn bad_token_is_unauthorized() {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let base = serve(core).await;
    let transport = HttpTransport::new(&base).bearer("wrong");
    match transport.snapshot().await {
        Err(TransportError::Unauthorized) => {}
        other => panic!("expected Unauthorized, got {other:?}"),
    }
}

#[tokio::test]
async fn stale_generation_maps_to_conflict() {
    let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
    let base = serve(core.clone()).await;
    // Bump the workspace to generation 2 behind the client's back.
    core.restore("ws-http", vec![]).await.unwrap();

    let transport = HttpTransport::new(&base).bearer("token-a");
    let req = conflux_core::types::PushRequest {
        client_id: "c1".into(),
        generation: 1, // stale
        ops: vec![],
    };
    match transport.push(req).await {
        Err(TransportError::StaleGeneration {
            server_generation: 2,
        }) => {}
        other => panic!("expected StaleGeneration(2), got {other:?}"),
    }
}

// ----- the wire, without the Rust client -----

#[tokio::test]
async fn the_push_endpoint_speaks_camel_case_json() {
    let core = new_core();
    let base = serve(core.clone()).await;

    let response = post_push(&base, "token-a", &push_body(1, "op-1", "t1")).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({
            "generation": 1,
            "outcomes": [{ "opId": "op-1", "result": { "kind": "applied", "seq": 1 } }]
        })
    );
    let stored = core.store().get("ws-http", "tasks", "t1").await.unwrap();
    assert_eq!(stored.unwrap().updated_at, 1024);
}

#[tokio::test]
async fn the_changes_endpoint_pages_with_since_and_limit() {
    let core = new_core();
    let base = serve(core).await;
    for n in 1..=3 {
        let body = push_body(1, &format!("op-{n}"), &format!("t{n}"));
        post_push(&base, "token-a", &body).await;
    }

    let page: Value = get(&base, "/v1/changes?since=1&limit=1", "token-a")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(
        page,
        json!({
            "generation": 1,
            "changes": [{
                "collection": "tasks",
                "id": "t2",
                "data": { "title": "raw" },
                "updatedAt": 1024,
                "seq": 2
            }],
            "cursor": 2,
            "hasMore": true
        })
    );

    // Both parameters are optional: from the beginning, a page of 500.
    let all: Value = get(&base, "/v1/changes", "token-a")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(all["changes"].as_array().unwrap().len(), 3);
    assert_eq!(
        (&all["cursor"], &all["hasMore"]),
        (&json!(3), &json!(false))
    );
}

#[tokio::test]
async fn the_changes_endpoint_caps_the_page_size() {
    let core = new_core();
    for n in 0..2_001 {
        let record = Record {
            collection: "tasks".into(),
            id: format!("t{n}"),
            data: json!({}),
            updated_at: 1,
            deleted: false,
            seq: 0,
        };
        core.store().apply("ws-http", record).await.unwrap();
    }
    let base = serve(core).await;

    let page: Value = get(&base, "/v1/changes?limit=1000000", "token-a")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(page["changes"].as_array().unwrap().len(), 2_000);
    assert_eq!(page["hasMore"], json!(true));
}

#[tokio::test]
async fn the_snapshot_endpoint_returns_live_records_and_a_cursor() {
    let core = new_core();
    let base = serve(core).await;
    post_push(&base, "token-a", &push_body(1, "op-1", "t1")).await;

    let snapshot: Value = get(&base, "/v1/snapshot", "token-b")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(snapshot["generation"], json!(1));
    assert_eq!(snapshot["cursor"], json!(1));
    assert_eq!(snapshot["records"][0]["id"], json!("t1"));
    // `deleted` is omitted for live records.
    assert_eq!(snapshot["records"][0].get("deleted"), None);
}

#[tokio::test]
async fn a_large_snapshot_has_the_same_shape_as_a_small_one() {
    // Past a few thousand records the server encodes the body off its
    // async threads; a client must not be able to tell.
    let core = new_core();
    let ops: Vec<Value> = (0..5_000)
        .map(|n| {
            json!({
                "opId": format!("op-{n}"),
                "collection": "tasks",
                "id": format!("t{n}"),
                "kind": "put",
                "data": { "title": format!("task {n}") },
                "updatedAt": 1024 + n,
                "generation": 1
            })
        })
        .collect();
    for batch in ops.chunks(200) {
        let request = json!({ "clientId": "raw-client", "generation": 1, "ops": batch });
        core.push("ws-http", serde_json::from_value(request).unwrap())
            .await
            .unwrap();
    }
    // One deleted record: a snapshot lists live records only.
    let delete = json!({ "clientId": "raw-client", "generation": 1, "ops": [{
        "opId": "op-delete", "collection": "tasks", "id": "t0", "kind": "delete",
        "updatedAt": 9_000, "generation": 1
    }] });
    core.push("ws-http", serde_json::from_value(delete).unwrap())
        .await
        .unwrap();
    let base = serve(core).await;

    let response = get(&base, "/v1/snapshot", "token-a").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["content-type"],
        "application/json",
        "same content type as every other JSON response"
    );
    let snapshot: Value = response.json().await.unwrap();
    assert_eq!(snapshot["generation"], json!(1));
    assert_eq!(snapshot["cursor"], json!(5_001));
    let records = snapshot["records"].as_array().unwrap();
    assert_eq!(records.len(), 4_999);
    let last = records
        .iter()
        .find(|record| record["id"] == json!("t4999"))
        .expect("every live record is present");
    assert_eq!(last["data"], json!({ "title": "task 4999" }));
    assert_eq!(last["seq"], json!(5_000));
    assert_eq!(last.get("deleted"), None);
}

// ----- a snapshot read in pages -----

/// A put or a delete of `tasks/<id>`, as a push of its own.
async fn write(core: &SyncCore<MemoryServerStore>, op_id: &str, id: &str, data: Option<Value>) {
    let kind = if data.is_some() { "put" } else { "delete" };
    let request = json!({ "clientId": "raw-client", "generation": 1, "ops": [{
        "opId": op_id, "collection": "tasks", "id": id, "kind": kind,
        "data": data, "updatedAt": 5_000, "generation": 1
    }] });
    let response = core
        .push("ws-http", serde_json::from_value(request).unwrap())
        .await
        .unwrap();
    assert!(
        matches!(
            response.outcomes[0].result,
            conflux_core::types::OpResult::Applied { .. }
        ),
        "{op_id}: {:?}",
        response.outcomes[0].result
    );
}

/// A payload of about 300 KiB: three to a page.
fn bulky(id: &str) -> Value {
    json!({ "id": id, "body": "x".repeat(300 * 1024) })
}

/// A workspace of `records` bulky records, `t1` (seq 1) onwards.
async fn bulky_workspace(records: usize) -> Arc<SyncCore<MemoryServerStore>> {
    let core = new_core();
    for n in 1..=records {
        let id = format!("t{n}");
        write(&core, &format!("seed-{n}"), &id, Some(bulky(&id))).await;
    }
    core
}

#[tokio::test]
async fn the_snapshot_endpoint_pages_with_after() {
    let base = serve(bulky_workspace(10).await).await;

    let mut after = 0;
    let mut ids = Vec::new();
    let mut sizes = Vec::new();
    loop {
        let response = get(&base, &format!("/v1/snapshot?after={after}"), "token-a").await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.bytes().await.unwrap();
        sizes.push(body.len());
        let page: Value = serde_json::from_slice(&body).unwrap();
        // The wire shape, spelled out.
        let mut keys: Vec<&str> = page
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(keys, ["cursor", "generation", "hasMore", "next", "records"]);
        assert_eq!(page["generation"], json!(1));
        if after == 0 {
            assert_eq!(page["cursor"], json!(10), "where the workspace stood");
        }
        for record in page["records"].as_array().unwrap() {
            ids.push(record["id"].as_str().unwrap().to_string());
        }
        after = page["next"].as_u64().unwrap();
        if page["hasMore"] == json!(false) {
            break;
        }
    }
    assert_eq!(ids, (1..=10).map(|n| format!("t{n}")).collect::<Vec<_>>());
    // Three megabytes of workspace, and no response over about one.
    assert_eq!(sizes.len(), 4);
    assert!(
        sizes.iter().all(|size| *size <= 1024 * 1024 + 256),
        "{sizes:?}"
    );

    // Asked without `after`, as a client older than paging asks, the
    // endpoint answers as it always did: everything, and no talk of pages.
    let whole: Value = get(&base, "/v1/snapshot", "token-a")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(whole["records"].as_array().unwrap().len(), 10);
    assert_eq!(whole["cursor"], json!(10));
    assert_eq!(whole.get("hasMore"), None);
    assert_eq!(whole.get("next"), None);

    // A position that is not a number is the client's mistake.
    let response = get(&base, "/v1/snapshot?after=soon", "token-a").await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

/// Writes to the workspace between the pages of a snapshot: before the
/// second page is served, before the third, and so on.
#[derive(Clone)]
struct Meddler {
    core: Arc<SyncCore<MemoryServerStore>>,
    later_pages: Arc<AtomicUsize>,
}

async fn meddle(
    axum::extract::State(meddler): axum::extract::State<Meddler>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let asked = request.uri().to_string();
    if asked.starts_with("/v1/snapshot?after=") && asked != "/v1/snapshot?after=0" {
        let core = &meddler.core;
        match meddler.later_pages.fetch_add(1, Ordering::SeqCst) {
            // The first page (t1, t2, t3) has been read.
            0 => {
                write(core, "m1", "t1", None).await; // read already: deleted
                write(core, "m2", "t2", Some(json!({ "v": 2 }))).await; // read already: rewritten
                write(core, "m3", "t12", None).await; // not read yet: deleted
                write(core, "m4", "t5", Some(json!({ "v": 2 }))).await; // next up: rewritten
                write(core, "m5", "t13", Some(json!({ "v": 1 }))).await; // new
            }
            1 => write(core, "m6", "t4", None).await, // read on the second page: deleted
            2 => write(core, "m7", "t14", Some(json!({ "v": 1 }))).await,
            _ => {}
        }
    }
    next.run(request).await
}

#[tokio::test]
async fn a_workspace_written_while_its_snapshot_is_read_is_read_exactly() {
    let core = bulky_workspace(12).await;
    let meddler = Meddler {
        core: core.clone(),
        later_pages: Arc::default(),
    };
    let app = router(core.clone(), Arc::new(SingleWorkspace("ws-http".into()))).layer(
        axum::middleware::from_fn_with_state(meddler.clone(), meddle),
    );
    let base = serve_app(app).await;

    let read = HttpTransport::new(&base).snapshot().await.unwrap();
    assert_eq!(
        meddler.later_pages.load(Ordering::SeqCst),
        3,
        "four pages, written to in between"
    );

    // What the server holds once the reading is over. No two pages were
    // read at the same moment, and still the result is this, to the seq.
    let mut now = core.snapshot("ws-http").await.unwrap();
    now.records.sort_by_key(|record| record.seq);
    assert_eq!((read.generation, read.cursor), (now.generation, now.cursor));
    assert_eq!(read.records, now.records);
    let ids: Vec<&str> = read.records.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(
        ids,
        ["t3", "t6", "t7", "t8", "t9", "t10", "t11", "t2", "t5", "t13", "t14"]
    );
}

/// What each response weighed, by request. (The event stream never ends,
/// so it is let through unmeasured.)
type Weighed = Arc<Mutex<Vec<(String, usize)>>>;

async fn weigh(
    axum::extract::State(weighed): axum::extract::State<Weighed>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let asked = request.uri().to_string();
    let response = next.run(request).await;
    if asked.starts_with("/v1/events") {
        return response;
    }
    let (parts, body) = response.into_parts();
    let bytes = axum::body::to_bytes(body, usize::MAX).await.unwrap();
    weighed.lock().unwrap().push((asked, bytes.len()));
    axum::response::Response::from_parts(parts, axum::body::Body::from(bytes))
}

#[tokio::test]
async fn a_replica_adopts_a_workspace_far_larger_than_any_response_it_is_sent() {
    let core = bulky_workspace(20).await;
    let weighed = Weighed::default();
    let app = router(core.clone(), Arc::new(SingleWorkspace("ws-http".into())))
        .layer(axum::middleware::from_fn_with_state(weighed.clone(), weigh));
    let base = serve_app(app).await;

    let replica = SyncEngine::builder()
        .store(MemoryStore::new())
        .transport(HttpTransport::new(&base))
        .config(test_config())
        .spawn()
        .await
        .unwrap();
    wait_until!(
        "the replica holds the workspace",
        replica.list("tasks").await.unwrap().len() == 20
    );
    wait_until!(
        "the replica settles",
        replica.status() == SyncStatus::Synced
    );
    let held = replica.get("tasks", "t20").await.unwrap().unwrap();
    assert_eq!(held.data, bulky("t20"));
    assert_eq!(held.seq, 20);

    // Six megabytes arrived, about one at a time.
    {
        let weighed = weighed.lock().unwrap();
        let pages: Vec<&(String, usize)> = weighed
            .iter()
            .filter(|(asked, _)| asked.starts_with("/v1/snapshot"))
            .collect();
        assert!(pages.len() >= 7, "{pages:?}");
        assert!(
            pages.iter().all(|(asked, _)| asked.contains("after=")),
            "the workspace was asked for in one piece: {pages:?}"
        );
        let heaviest = weighed.iter().map(|(_, size)| *size).max().unwrap();
        assert!(heaviest <= 1024 * 1024 + 256, "{weighed:?}");
    }

    // And the replica works from there like any other.
    replica
        .put("tasks", "mine", json!({ "v": 1 }))
        .await
        .unwrap();
    wait_until!(
        "the replica's write reaches the server",
        core.store()
            .get("ws-http", "tasks", "mine")
            .await
            .unwrap()
            .is_some()
    );
    replica.shutdown().await;
}

#[tokio::test]
async fn a_fenced_push_answers_409_with_the_current_generation() {
    let core = new_core();
    let base = serve(core.clone()).await;
    core.restore("ws-http", vec![]).await.unwrap();

    let response = post_push(&base, "token-a", &push_body(1, "op-1", "t1")).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({ "generation": 2 })
    );
    assert_eq!(
        core.store().get("ws-http", "tasks", "t1").await.unwrap(),
        None
    );
}

#[tokio::test]
async fn every_route_requires_a_known_bearer_token() {
    let base = serve(new_core()).await;
    let client = reqwest::Client::new();

    for path in ["/v1/changes", "/v1/snapshot", "/v1/events"] {
        let url = format!("{base}{path}");
        let attempts = [
            client.get(&url),                                     // no header
            client.get(&url).bearer_auth("not-a-token"),          // unknown token
            client.get(&url).header("authorization", "token-a"),  // no scheme
            client.get(&url).basic_auth("token-a", None::<&str>), // wrong scheme
        ];
        for attempt in attempts {
            let status = attempt.send().await.unwrap().status();
            assert_eq!(status, StatusCode::UNAUTHORIZED, "GET {path}");
        }
    }
    let push = client
        .post(format!("{base}/v1/push"))
        .json(&push_body(1, "op-1", "t1"))
        .send()
        .await
        .unwrap();
    assert_eq!(push.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn a_token_reaches_its_own_workspace_and_no_other() {
    let core = new_core();
    let base = serve(core).await;
    post_push(&base, "token-a", &push_body(1, "op-1", "private")).await;

    // The other replica of the same workspace sees it...
    let same: Value = get(&base, "/v1/snapshot", "token-b")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(same["records"].as_array().unwrap().len(), 1);
    // ...a token for another workspace sees an untouched one.
    let other: Value = get(&base, "/v1/snapshot", "token-other")
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(
        other,
        json!({ "generation": 1, "cursor": 0, "records": [] })
    );
}

#[tokio::test]
async fn the_development_authenticator_needs_no_token() {
    let base = serve_with(new_core(), SingleWorkspace("dev".into())).await;
    let response = reqwest::get(format!("{base}/v1/snapshot")).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn requests_that_do_not_parse_are_client_errors_not_server_errors() {
    let core = new_core();
    let base = serve(core.clone()).await;
    let client = reqwest::Client::new();

    let not_json = client
        .post(format!("{base}/v1/push"))
        .bearer_auth("token-a")
        .header("content-type", "application/json")
        .body("{ this is not json")
        .send()
        .await
        .unwrap();
    assert!(not_json.status().is_client_error(), "{}", not_json.status());

    // An op kind this server does not know: rejected whole, nothing stored.
    let mut unknown_kind = push_body(1, "op-1", "t1");
    unknown_kind["ops"][0]["kind"] = json!("upsert");
    let response = post_push(&base, "token-a", &unknown_kind).await;
    assert!(response.status().is_client_error(), "{}", response.status());

    let bad_query = get(&base, "/v1/changes?since=yesterday", "token-a").await;
    assert!(
        bad_query.status().is_client_error(),
        "{}",
        bad_query.status()
    );

    assert_eq!(core.store().meta("ws-http").await.unwrap().cursor, 0);
}

#[tokio::test]
async fn the_event_stream_is_server_sent_events_of_tagged_json() {
    let core = new_core();
    let base = serve(core.clone()).await;

    let response = get(&base, "/v1/events", "token-a").await;
    assert_eq!(response.status(), StatusCode::OK);
    let content_type = response.headers()["content-type"].to_str().unwrap();
    assert!(
        content_type.starts_with("text/event-stream"),
        "{content_type}"
    );

    // The subscription exists once the response has started, so these two
    // cannot be missed. The other workspace's restore must not show up.
    post_push(&base, "token-b", &push_body(1, "op-1", "t1")).await;
    core.restore("ws-other", vec![]).await.unwrap();
    core.restore("ws-http", vec![]).await.unwrap();

    let mut body = response.bytes_stream();
    let mut text = String::new();
    let read_two_events = async {
        while text.matches("\n\n").count() < 2 {
            let chunk = body.next().await.expect("stream stays open").unwrap();
            text.push_str(std::str::from_utf8(&chunk).unwrap());
        }
    };
    tokio::time::timeout(Duration::from_secs(10), read_two_events)
        .await
        .expect("two events within ten seconds");

    let events: Vec<Value> = text
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(|data| serde_json::from_str(data.trim()).unwrap())
        .collect();
    assert_eq!(
        events,
        [
            json!({ "type": "changed", "seq": 1 }),
            json!({ "type": "generationChanged", "generation": 2 })
        ]
    );
}

// ----- request size -----

/// What the router accepts in one request body: axum's default, which it
/// inherits. The module docs of `conflux_server::http` quote this number.
const BODY_LIMIT: usize = 2 * 1024 * 1024;

/// A well-formed push with no ops whose JSON body is exactly `len` bytes
/// (the client id is padded to size), so that only its size is in question.
fn push_body_of_len(len: usize) -> Vec<u8> {
    let sized = |client_id: String| {
        serde_json::to_vec(&json!({ "clientId": client_id, "generation": 1, "ops": [] })).unwrap()
    };
    let body = sized("c".repeat(len - sized(String::new()).len()));
    assert_eq!(body.len(), len);
    body
}

async fn post_raw_push(base: &str, body: Vec<u8>) -> reqwest::Response {
    reqwest::Client::new()
        .post(format!("{base}/v1/push"))
        .bearer_auth("token-a")
        .header("content-type", "application/json")
        .body(body)
        .send()
        .await
        .unwrap()
}

#[tokio::test]
async fn a_push_body_may_be_two_mebibytes_and_not_a_byte_more() {
    let base = serve(new_core()).await;

    let at_the_limit = post_raw_push(&base, push_body_of_len(BODY_LIMIT)).await;
    assert_eq!(at_the_limit.status(), StatusCode::OK);
    assert_eq!(
        at_the_limit.json::<Value>().await.unwrap(),
        json!({ "generation": 1, "outcomes": [] })
    );

    let over = post_raw_push(&base, push_body_of_len(BODY_LIMIT + 1)).await;
    assert_eq!(over.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn an_oversized_push_stores_nothing_and_reads_as_an_outage_to_the_client() {
    let core = new_core();
    let base = serve(core.clone()).await;

    // Ten ops of 256 KiB: every one within the validator's cap, the
    // request as a whole over the body limit.
    let ops: Vec<Value> = (0..10)
        .map(|n| {
            json!({
                "opId": format!("op-{n}"),
                "collection": "docs",
                "id": format!("d{n}"),
                "kind": "put",
                "data": { "body": "x".repeat(256 * 1024) },
                "updatedAt": 1024 + n,
                "generation": 1
            })
        })
        .collect();
    let request = json!({ "clientId": "raw-client", "generation": 1, "ops": ops });

    // To the engine that is an outage to retry, never a refusal: the same
    // status from a proxy must not cost the user their queue. It is the
    // engine's byte budget that keeps a push from getting here.
    let transport = HttpTransport::new(&base).bearer("token-a");
    let pushed = transport
        .push(serde_json::from_value(request).unwrap())
        .await;
    assert!(
        matches!(pushed, Err(TransportError::Unavailable(_))),
        "{pushed:?}"
    );
    // Not even the ops that would have fitted were applied.
    assert_eq!(core.store().meta("ws-http").await.unwrap().cursor, 0);
}

#[tokio::test]
async fn a_body_limit_layer_over_the_router_takes_effect() {
    let auth = || Arc::new(SingleWorkspace("dev".into()));

    // Raised: a body the bare router turns away is accepted.
    let roomy = router(new_core(), auth()).layer(DefaultBodyLimit::max(2 * BODY_LIMIT));
    let base = serve_app(roomy).await;
    let accepted = post_raw_push(&base, push_body_of_len(BODY_LIMIT + 1)).await;
    assert_eq!(accepted.status(), StatusCode::OK);

    // Lowered: a body the bare router accepts is turned away.
    let tight = router(new_core(), auth()).layer(DefaultBodyLimit::max(1024));
    let base = serve_app(tight).await;
    let refused = post_raw_push(&base, push_body_of_len(1025)).await;
    assert_eq!(refused.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let small = post_raw_push(&base, push_body_of_len(1024)).await;
    assert_eq!(small.status(), StatusCode::OK);
}

/// A store whose every call fails, standing in for a database outage.
struct DownStore;

fn down<T>() -> Result<T, ServerStoreError> {
    Err(ServerStoreError::Backend("database is down".into()))
}

#[async_trait]
impl ServerStore for DownStore {
    async fn meta(&self, _: &str) -> Result<WorkspaceMeta, ServerStoreError> {
        down()
    }
    async fn get(&self, _: &str, _: &str, _: &str) -> Result<Option<Record>, ServerStoreError> {
        down()
    }
    async fn apply(&self, _: &str, _: Record) -> Result<u64, ServerStoreError> {
        down()
    }
    async fn op_receipt(&self, _: &str, _: &str) -> Result<Option<u64>, ServerStoreError> {
        down()
    }
    async fn record_receipt(&self, _: &str, _: &str, _: u64) -> Result<(), ServerStoreError> {
        down()
    }
    async fn changes_since(
        &self,
        _: &str,
        _: u64,
        _: usize,
    ) -> Result<ChangePage, ServerStoreError> {
        down()
    }
    async fn snapshot(&self, _: &str) -> Result<(Vec<Record>, WorkspaceMeta), ServerStoreError> {
        down()
    }
    async fn replace_all(
        &self,
        _: &str,
        _: Vec<Record>,
    ) -> Result<WorkspaceMeta, ServerStoreError> {
        down()
    }
}

#[tokio::test]
async fn a_store_outage_is_a_500_which_clients_treat_as_offline() {
    let core = Arc::new(SyncCore::new(DownStore));
    let base = serve_with(core, SingleWorkspace("dev".into())).await;

    for path in ["/v1/changes", "/v1/snapshot"] {
        let response = get(&base, path, "any").await;
        assert_eq!(
            response.status(),
            StatusCode::INTERNAL_SERVER_ERROR,
            "{path}"
        );
        // No detail about the backend leaks to the client.
        assert_eq!(response.text().await.unwrap(), "");
    }
    let push = post_push(&base, "any", &push_body(1, "op-1", "t1")).await;
    assert_eq!(push.status(), StatusCode::INTERNAL_SERVER_ERROR);

    // Through the Rust client that is an outage to retry, never a refusal.
    let transport = HttpTransport::new(&base);
    assert!(matches!(
        transport.snapshot().await,
        Err(TransportError::Unavailable(_))
    ));
}
