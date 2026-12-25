//! `HttpTransport` against a scripted local server.
//!
//! The engine acts on the *variant* of a transport error (retry, back off,
//! adopt a snapshot), so what matters here is that every kind of response,
//! and every way of not getting one, lands in the right variant. The mock
//! is a plain axum router on an ephemeral localhost port. (The client is
//! exercised against the real server in `conflux-server/tests/http.rs`.)

use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, Sse};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use conflux_core::transport::{Transport, TransportError};
use conflux_core::types::{OpKind, OpResult, Operation, PullRequest, PushRequest, RemoteEvent};
use conflux_http::HttpTransport;
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Serve `app` on an ephemeral port and return its base URL.
async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    format!("http://{addr}")
}

/// A server whose three request endpoints all answer with `status` and
/// `body`, whatever they are asked.
async fn always(status: StatusCode, body: &'static str) -> String {
    let reply = move || async move { (status, body) };
    serve(
        Router::new()
            .route("/v1/push", post(reply))
            .route("/v1/changes", get(reply))
            .route("/v1/snapshot", get(reply)),
    )
    .await
}

fn a_push() -> PushRequest {
    PushRequest {
        client_id: "replica-1".into(),
        generation: 3,
        ops: vec![Operation {
            op_id: "op-1".into(),
            collection: "tasks".into(),
            id: "t1".into(),
            kind: OpKind::Put,
            data: Some(json!({ "title": "x" })),
            updated_at: 2048,
            generation: 3,
        }],
    }
}

fn a_pull() -> PullRequest {
    PullRequest { since: 7, limit: 3 }
}

/// Run all three calls and return their errors, which every test below
/// expects to be of one kind.
async fn all_errors(transport: &HttpTransport) -> Vec<TransportError> {
    vec![
        transport.push(a_push()).await.expect_err("push"),
        transport.pull(a_pull()).await.expect_err("pull"),
        transport.snapshot().await.expect_err("snapshot"),
    ]
}

// ----- requests -----

/// What the mock saw: one line per request.
type Seen = Arc<Mutex<Vec<String>>>;

fn auth_of(headers: &HeaderMap) -> String {
    headers
        .get("authorization")
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_else(|| "<none>".to_string())
}

/// A well-behaved server that records each request and answers it.
fn recording_server(seen: Seen) -> Router {
    async fn push(
        State(seen): State<Seen>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> Json<Value> {
        seen.lock().unwrap().push(format!(
            "POST /v1/push auth={} body={body}",
            auth_of(&headers)
        ));
        Json(json!({
            "generation": 3,
            "outcomes": [{ "opId": "op-1", "result": { "kind": "applied", "seq": 41 } }]
        }))
    }
    async fn changes(
        State(seen): State<Seen>,
        headers: HeaderMap,
        RawQuery(query): RawQuery,
    ) -> Json<Value> {
        seen.lock().unwrap().push(format!(
            "GET /v1/changes?{} auth={}",
            query.unwrap_or_default(),
            auth_of(&headers)
        ));
        Json(json!({
            "generation": 3,
            "changes": [{
                "collection": "tasks", "id": "t1", "data": { "title": "x" },
                "updatedAt": 2048, "seq": 8
            }],
            "cursor": 8,
            "hasMore": true
        }))
    }
    async fn snapshot(
        State(seen): State<Seen>,
        headers: HeaderMap,
        RawQuery(query): RawQuery,
    ) -> Json<Value> {
        seen.lock().unwrap().push(format!(
            "GET /v1/snapshot?{} auth={}",
            query.unwrap_or_default(),
            auth_of(&headers)
        ));
        Json(json!({ "generation": 3, "cursor": 8, "records": [], "hasMore": false, "next": 8 }))
    }
    Router::new()
        .route("/v1/push", post(push))
        .route("/v1/changes", get(changes))
        .route("/v1/snapshot", get(snapshot))
        .with_state(seen)
}

#[tokio::test]
async fn each_call_sends_the_documented_request_and_decodes_the_reply() {
    let seen = Seen::default();
    let base = serve(recording_server(seen.clone())).await;
    let transport = HttpTransport::new(&base).bearer("s3cret");

    let pushed = transport.push(a_push()).await.unwrap();
    assert_eq!(pushed.generation, 3);
    assert_eq!(pushed.outcomes[0].op_id, "op-1");
    assert_eq!(pushed.outcomes[0].result, OpResult::Applied { seq: 41 });

    let page = transport.pull(a_pull()).await.unwrap();
    assert_eq!(
        (page.cursor, page.has_more, page.changes.len()),
        (8, true, 1)
    );
    assert_eq!(page.changes[0].updated_at, 2048);

    let snapshot = transport.snapshot().await.unwrap();
    assert_eq!((snapshot.generation, snapshot.cursor), (3, 8));

    let seen = seen.lock().unwrap();
    let expected_body = json!({
        "clientId": "replica-1",
        "generation": 3,
        "ops": [{
            "opId": "op-1", "collection": "tasks", "id": "t1", "kind": "put",
            "data": { "title": "x" }, "updatedAt": 2048, "generation": 3
        }]
    });
    assert_eq!(
        *seen,
        [
            format!("POST /v1/push auth=Bearer s3cret body={expected_body}"),
            "GET /v1/changes?since=7&limit=3 auth=Bearer s3cret".to_string(),
            "GET /v1/snapshot?after=0 auth=Bearer s3cret".to_string(),
        ]
    );
}

// ----- snapshots, read in pages -----

/// Answers a request, given what was asked (`snapshot?after=0`) and how
/// many requests there have been, this one included.
type Script = Arc<dyn Fn(&str, usize) -> (StatusCode, Value) + Send + Sync>;

#[derive(Clone)]
struct Played {
    seen: Seen,
    script: Script,
}

/// A server whose snapshot and changes endpoints answer from `script`,
/// and note in `seen` what they were asked.
async fn scripted(
    seen: &Seen,
    script: impl Fn(&str, usize) -> (StatusCode, Value) + Send + Sync + 'static,
) -> String {
    async fn play(State(played): State<Played>, uri: axum::http::Uri) -> (StatusCode, Json<Value>) {
        let asked = uri.to_string().trim_start_matches("/v1/").to_string();
        let nth = {
            let mut seen = played.seen.lock().unwrap();
            seen.push(asked.clone());
            seen.len()
        };
        let (status, body) = (played.script)(&asked, nth);
        (status, Json(body))
    }
    let played = Played {
        seen: seen.clone(),
        script: Arc::new(script),
    };
    serve(
        Router::new()
            .route("/v1/changes", get(play))
            .route("/v1/snapshot", get(play))
            .with_state(played),
    )
    .await
}

fn live(id: &str, seq: u64) -> Value {
    json!({
        "collection": "tasks", "id": id, "data": { "written": seq },
        "updatedAt": 1000 + seq, "seq": seq
    })
}

fn gone(id: &str, seq: u64) -> Value {
    json!({
        "collection": "tasks", "id": id, "data": null,
        "updatedAt": 1000 + seq, "deleted": true, "seq": seq
    })
}

fn page(generation: u64, cursor: u64, records: Value, more: Option<u64>) -> (StatusCode, Value) {
    let (has_more, next) = match more {
        Some(next) => (true, next),
        None => (false, cursor),
    };
    let body = json!({
        "generation": generation, "cursor": cursor, "records": records,
        "hasMore": has_more, "next": next
    });
    (StatusCode::OK, body)
}

fn changes(generation: u64, cursor: u64, changes: Value, has_more: bool) -> (StatusCode, Value) {
    let body = json!({
        "generation": generation, "cursor": cursor, "changes": changes, "hasMore": has_more
    });
    (StatusCode::OK, body)
}

fn unscripted(asked: &str) -> (StatusCode, Value) {
    (
        StatusCode::IM_A_TEAPOT,
        json!({ "not in the script": asked }),
    )
}

/// What a snapshot holds, as `(id, seq)` in the order given.
fn held(snapshot: &conflux_core::types::SnapshotResponse) -> Vec<(&str, u64)> {
    snapshot
        .records
        .iter()
        .map(|record| (record.id.as_str(), record.seq))
        .collect()
}

#[tokio::test]
async fn a_snapshot_is_read_page_by_page_and_then_brought_up_to_the_present() {
    let seen = Seen::default();
    let base = scripted(&seen, |asked, _| match asked {
        // The workspace stood at 6 when the first page was read.
        "snapshot?after=0" => page(
            3,
            6,
            json!([live("a", 1), live("b", 2), live("c", 3)]),
            Some(3),
        ),
        // The feed has moved on by now (the page says so), but it has
        // been read up to where the workspace stood at the start.
        "snapshot?after=3" => page(3, 9, json!([live("d", 5), live("e", 6)]), Some(6)),
        // What happened meanwhile: a deleted, b rewritten, f created...
        "changes?since=6&limit=1000" => changes(
            3,
            9,
            json!([gone("a", 7), live("b", 8), live("f", 9)]),
            true,
        ),
        // ...and deleted again, and g created.
        "changes?since=9&limit=1000" => {
            changes(3, 11, json!([gone("f", 10), live("g", 11)]), false)
        }
        other => unscripted(other),
    })
    .await;

    let snapshot = HttpTransport::new(&base).snapshot().await.unwrap();
    assert_eq!((snapshot.generation, snapshot.cursor), (3, 11));
    assert_eq!(
        held(&snapshot),
        [("c", 3), ("d", 5), ("e", 6), ("b", 8), ("g", 11)]
    );
    assert_eq!(snapshot.records[3].data, json!({ "written": 8 }));
    assert_eq!(
        *seen.lock().unwrap(),
        [
            "snapshot?after=0",
            "snapshot?after=3",
            "changes?since=6&limit=1000",
            "changes?since=9&limit=1000",
        ]
    );
}

#[tokio::test]
async fn a_workspace_that_fits_one_page_takes_one_request() {
    let seen = Seen::default();
    let base = scripted(&seen, |asked, _| match asked {
        "snapshot?after=0" => page(3, 2, json!([live("a", 1), live("b", 2)]), None),
        other => unscripted(other),
    })
    .await;
    let snapshot = HttpTransport::new(&base).snapshot().await.unwrap();
    assert_eq!((snapshot.generation, snapshot.cursor), (3, 2));
    assert_eq!(held(&snapshot), [("a", 1), ("b", 2)]);
    assert_eq!(*seen.lock().unwrap(), ["snapshot?after=0"]);
}

#[tokio::test]
async fn a_server_older_than_paging_answers_with_the_whole_workspace_at_once() {
    // It does not know `after`, ignores it, and says nothing of pages.
    let seen = Seen::default();
    let base = scripted(&seen, |_, _| {
        let whole = json!({
            "generation": 3, "cursor": 40,
            "records": [live("a", 1), live("b", 17), live("c", 39)]
        });
        (StatusCode::OK, whole)
    })
    .await;
    let snapshot = HttpTransport::new(&base).snapshot().await.unwrap();
    assert_eq!((snapshot.generation, snapshot.cursor), (3, 40));
    assert_eq!(held(&snapshot), [("a", 1), ("b", 17), ("c", 39)]);
    assert_eq!(*seen.lock().unwrap(), ["snapshot?after=0"]);
}

#[tokio::test]
async fn a_snapshot_starts_over_when_the_workspace_is_replaced_under_it() {
    // Replaced between two pages.
    let seen = Seen::default();
    let base = scripted(&seen, |asked, nth| match (nth, asked) {
        (1, "snapshot?after=0") => page(3, 50, json!([live("old", 1)]), Some(10)),
        (2, "snapshot?after=10") => page(4, 3, json!([]), None),
        (3, "snapshot?after=0") => page(4, 3, json!([live("x", 2), live("y", 3)]), None),
        (_, other) => unscripted(other),
    })
    .await;
    let snapshot = HttpTransport::new(&base).snapshot().await.unwrap();
    assert_eq!((snapshot.generation, snapshot.cursor), (4, 3));
    assert_eq!(held(&snapshot), [("x", 2), ("y", 3)]);
    assert_eq!(seen.lock().unwrap().len(), 3);

    // Replaced after the last page, before the changes since were read.
    let seen = Seen::default();
    let base = scripted(&seen, |asked, nth| match (nth, asked) {
        (1, "snapshot?after=0") => page(3, 2, json!([live("old", 1), live("older", 2)]), Some(2)),
        (2, "changes?since=2&limit=1000") => changes(4, 1, json!([live("x", 1)]), false),
        (3, "snapshot?after=0") => page(4, 1, json!([live("x", 1)]), None),
        (_, other) => unscripted(other),
    })
    .await;
    let snapshot = HttpTransport::new(&base).snapshot().await.unwrap();
    assert_eq!((snapshot.generation, snapshot.cursor), (4, 1));
    assert_eq!(held(&snapshot), [("x", 1)]);
    assert_eq!(seen.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn a_workspace_replaced_on_every_reading_is_an_outage_not_an_endless_loop() {
    let seen = Seen::default();
    let base = scripted(&seen, |asked, nth| match asked {
        "snapshot?after=0" => page(nth as u64, 5, json!([live("a", 1)]), Some(5)),
        _ => changes(nth as u64, 5, json!([]), false),
    })
    .await;
    let error = HttpTransport::new(&base).snapshot().await.unwrap_err();
    assert!(matches!(error, TransportError::Unavailable(_)), "{error:?}");
    // Three readings of two requests each, and no more.
    assert_eq!(seen.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn a_snapshot_page_that_leads_nowhere_is_a_protocol_error() {
    let seen = Seen::default();
    let base = scripted(&seen, |asked, _| match asked {
        "snapshot?after=0" => page(3, 100, json!([live("a", 1)]), Some(5)),
        // More to come, it says, from where this page started.
        "snapshot?after=5" => page(3, 100, json!([]), Some(5)),
        other => unscripted(other),
    })
    .await;
    let error = HttpTransport::new(&base).snapshot().await.unwrap_err();
    assert!(matches!(error, TransportError::Protocol(_)), "{error:?}");
    assert_eq!(seen.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_snapshot_fails_as_a_whole_when_one_of_its_requests_does() {
    for failing in ["snapshot?after=3", "changes?since=6&limit=1000"] {
        let seen = Seen::default();
        let base = scripted(&seen, move |asked, _| match asked {
            failed if failed == failing => (StatusCode::BAD_GATEWAY, json!({})),
            "snapshot?after=0" => page(3, 6, json!([live("a", 1)]), Some(3)),
            "snapshot?after=3" => page(3, 6, json!([live("b", 6)]), None),
            other => unscripted(other),
        })
        .await;
        let error = HttpTransport::new(&base).snapshot().await.unwrap_err();
        assert!(matches!(error, TransportError::Unavailable(_)), "{error:?}");
    }
}

#[tokio::test]
async fn without_a_token_no_authorization_header_is_sent() {
    let seen = Seen::default();
    let base = serve(recording_server(seen.clone())).await;
    HttpTransport::new(&base).snapshot().await.unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        ["GET /v1/snapshot?after=0 auth=<none>"]
    );
}

#[tokio::test]
async fn the_base_url_may_carry_a_path_prefix_and_trailing_slashes() {
    let seen = Seen::default();
    let app = Router::new().nest("/api/sync", recording_server(seen.clone()));
    let base = serve(app).await;

    for spelling in ["/api/sync", "/api/sync/", "/api/sync///"] {
        let transport = HttpTransport::new(format!("{base}{spelling}"));
        transport.snapshot().await.unwrap();
    }
    assert_eq!(seen.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn a_custom_client_is_used_for_requests() {
    let seen = Seen::default();
    let base = serve(recording_server(seen.clone())).await;
    let mut headers = HeaderMap::new();
    headers.insert("authorization", "Custom scheme".parse().unwrap());
    let client = reqwest::Client::builder()
        .default_headers(headers)
        .build()
        .unwrap();

    HttpTransport::new(&base)
        .client(client)
        .snapshot()
        .await
        .unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        ["GET /v1/snapshot?after=0 auth=Custom scheme"]
    );
}

// ----- failures -----

#[tokio::test]
async fn rejected_credentials_are_unauthorized() {
    for status in [StatusCode::UNAUTHORIZED, StatusCode::FORBIDDEN] {
        let base = always(status, "").await;
        for error in all_errors(&HttpTransport::new(&base)).await {
            assert!(
                matches!(error, TransportError::Unauthorized),
                "{status}: {error:?}"
            );
        }
    }
}

#[tokio::test]
async fn any_other_error_status_is_an_outage() {
    // Server trouble, a proxy in the way, rate limiting, a wrong base URL:
    // none of them may cost the user queued work, so all mean "retry".
    for status in [
        StatusCode::INTERNAL_SERVER_ERROR,
        StatusCode::BAD_GATEWAY,
        StatusCode::SERVICE_UNAVAILABLE,
        StatusCode::TOO_MANY_REQUESTS,
        StatusCode::NOT_FOUND,
        StatusCode::BAD_REQUEST,
    ] {
        let base = always(status, "{}").await;
        for error in all_errors(&HttpTransport::new(&base)).await {
            assert!(
                matches!(&error, TransportError::Unavailable(why) if why.contains(status.as_str())),
                "{status}: {error:?}"
            );
        }
    }
}

#[tokio::test]
async fn a_conflict_carries_the_servers_generation() {
    let base = always(StatusCode::CONFLICT, r#"{"generation": 12}"#).await;
    let error = HttpTransport::new(&base).push(a_push()).await.unwrap_err();
    assert!(
        matches!(
            error,
            TransportError::StaleGeneration {
                server_generation: 12
            }
        ),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_conflict_without_a_generation_is_a_protocol_error() {
    // Some other piece of infrastructure answering 409: there is no
    // generation to adopt, so it must not be mistaken for the fence.
    for body in ["", "conflict", r#"{"error": "conflict"}"#] {
        let base = always(StatusCode::CONFLICT, body).await;
        let error = HttpTransport::new(&base).push(a_push()).await.unwrap_err();
        assert!(
            matches!(error, TransportError::Protocol(_)),
            "{body:?}: {error:?}"
        );
    }
}

#[tokio::test]
async fn a_success_with_the_wrong_body_is_a_protocol_error() {
    // A captive portal or a misconfigured proxy answering 200.
    for body in [
        "",
        "<html>Please sign in to the hotel Wi-Fi</html>",
        r#"{"unexpected": "shape"}"#,
    ] {
        let base = always(StatusCode::OK, body).await;
        for error in all_errors(&HttpTransport::new(&base)).await {
            assert!(
                matches!(error, TransportError::Protocol(_)),
                "{body:?}: {error:?}"
            );
        }
    }
}

#[tokio::test]
async fn an_unreachable_server_is_an_outage() {
    // Reserve a port, then close it: connecting is refused at once.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    drop(listener);

    for error in all_errors(&HttpTransport::new(&base)).await {
        assert!(matches!(error, TransportError::Unavailable(_)), "{error:?}");
    }
}

#[tokio::test]
async fn a_server_that_does_not_answer_in_time_is_an_outage() {
    let stalled = || async {
        std::future::pending::<()>().await;
    };
    let base = serve(Router::new().route("/v1/snapshot", get(stalled))).await;
    let impatient = reqwest::Client::builder()
        .timeout(Duration::from_millis(100))
        .build()
        .unwrap();

    let error = HttpTransport::new(&base)
        .client(impatient)
        .snapshot()
        .await
        .unwrap_err();
    assert!(matches!(error, TransportError::Unavailable(_)), "{error:?}");
}

// ----- the event stream -----

/// What the mock's `/v1/events` does on each successive connection.
#[derive(Clone)]
struct EventScript {
    connections: Arc<AtomicUsize>,
}

/// First connection: refused. Second: three events (one of them garbage),
/// then the server hangs up. Third and later: accepted, then silence.
async fn scripted_events(State(script): State<EventScript>) -> axum::response::Response {
    type Events = futures_util::stream::BoxStream<'static, Result<Event, Infallible>>;
    let stream: Events = match script.connections.fetch_add(1, Ordering::SeqCst) {
        0 => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
        1 => futures_util::stream::iter([
            r#"{"type":"changed","seq":5}"#,
            r#"{"type":"somethingFromTheFuture","detail":1}"#,
            "not json at all",
            r#"{"type":"generationChanged","generation":2}"#,
        ])
        .map(|data| Ok(Event::default().data(data)))
        .boxed(),
        _ => futures_util::stream::pending().boxed(),
    };
    Sse::new(stream).into_response()
}

#[tokio::test]
async fn the_event_stream_reconnects_and_announces_every_connection() {
    let script = EventScript {
        connections: Arc::new(AtomicUsize::new(0)),
    };
    let app = Router::new()
        .route("/v1/events", get(scripted_events))
        .with_state(script.clone());
    let base = serve(app).await;

    let mut events = HttpTransport::new(&base).events().await;
    let mut heard = Vec::new();
    let listen = async {
        while heard.len() < 4 {
            heard.push(events.next().await.expect("stream stays open"));
        }
    };
    // Two reconnect delays (1 s after the refusal, 1 s after the hang-up,
    // since a successful connection resets the backoff) plus slack.
    tokio::time::timeout(Duration::from_secs(20), listen)
        .await
        .expect("four events within twenty seconds");

    assert_eq!(
        heard,
        [
            // Nothing for the refused attempt; then, once connected:
            RemoteEvent::Connected,
            RemoteEvent::Changed { seq: 5 },
            // The two events it could not parse were skipped, not fatal.
            RemoteEvent::GenerationChanged { generation: 2 },
            // The server hung up; the client came back on its own.
            RemoteEvent::Connected,
        ]
    );
    assert_eq!(script.connections.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn the_event_stream_authenticates_like_every_other_request() {
    async fn events(headers: HeaderMap) -> axum::response::Response {
        if auth_of(&headers) != "Bearer s3cret" {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        let hello = futures_util::stream::iter([Ok::<_, Infallible>(
            Event::default().data(r#"{"type":"changed","seq":1}"#),
        )])
        .chain(futures_util::stream::pending());
        Sse::new(hello).into_response()
    }
    let base = serve(Router::new().route("/v1/events", get(events))).await;

    let mut stream = HttpTransport::new(&base).bearer("s3cret").events().await;
    let first_two = async { (stream.next().await, stream.next().await) };
    let heard = tokio::time::timeout(Duration::from_secs(10), first_two)
        .await
        .expect("events within ten seconds");
    assert_eq!(
        heard,
        (
            Some(RemoteEvent::Connected),
            Some(RemoteEvent::Changed { seq: 1 })
        )
    );
}

#[tokio::test]
async fn dropping_the_event_stream_closes_the_connection() {
    /// Tells the test when the server-side stream has been dropped, which
    /// is what the server sees when its client goes away.
    struct Hangup(Option<tokio::sync::oneshot::Sender<()>>);
    impl Drop for Hangup {
        fn drop(&mut self) {
            if let Some(tx) = self.0.take() {
                let _ = tx.send(());
            }
        }
    }
    type HangupSlot = Arc<Mutex<Option<Hangup>>>;

    async fn events(State(slot): State<HangupSlot>) -> axum::response::Response {
        // A stream that never yields, and owns the tell-tale.
        let hangup = slot.lock().unwrap().take();
        let silent = futures_util::stream::pending::<Result<Event, Infallible>>().map(move |ev| {
            let _keep = &hangup;
            ev
        });
        Sse::new(silent).into_response()
    }

    let (hung_up_tx, hung_up_rx) = tokio::sync::oneshot::channel();
    let slot: HangupSlot = Arc::new(Mutex::new(Some(Hangup(Some(hung_up_tx)))));
    let app = Router::new()
        .route("/v1/events", get(events))
        .with_state(slot);
    let base = serve(app).await;

    let mut stream = HttpTransport::new(&base).events().await;
    assert_eq!(stream.next().await, Some(RemoteEvent::Connected));

    // The server sends nothing, ever. Dropping the stream alone must be
    // enough for the background task to let go of its connection.
    drop(stream);
    tokio::time::timeout(Duration::from_secs(10), hung_up_rx)
        .await
        .expect("the connection to close within ten seconds")
        .expect("the server-side stream to be dropped");
}
