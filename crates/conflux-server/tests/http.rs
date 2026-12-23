//! The HTTP layer, from both ends: real engines over HTTP + SSE against
//! the axum router, and raw requests that pin the wire format and status
//! codes independently of the Rust client.
//!
//! Every test binds its own server to an ephemeral localhost port; nothing
//! leaves the machine.

use async_trait::async_trait;
use conflux_client::{EngineConfig, MemoryStore, SyncEngine, SyncStatus};
use conflux_core::transport::{Transport, TransportError};
use conflux_core::types::Record;
use conflux_http::HttpTransport;
use conflux_server::http::{router, Authenticator, SingleWorkspace, StaticTokens};
use conflux_server::{
    ChangePage, MemoryServerStore, ServerStore, ServerStoreError, SyncCore, WorkspaceMeta,
};
use futures_util::StreamExt;
use reqwest::StatusCode;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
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
    let app = router(core, Arc::new(auth));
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

// ----- the wire, without the Rust client ------------------------------------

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
