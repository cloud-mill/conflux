//! The HTTP face of a [`SyncCore`]: four endpoints under `/v1`.
//!
//! - `POST /v1/push` - apply a [`PushRequest`]; `409` with
//!   `{"generation": n}` when the client's generation is stale.
//! - `GET /v1/changes?since=&limit=` - the compacted changefeed.
//! - `GET /v1/snapshot?after=` - full live state, a page at a time.
//! - `GET /v1/events` - server-sent events; each message is one JSON
//!   [`RemoteEvent`](conflux_core::types::RemoteEvent).
//!
//! Authentication is pluggable: an [`Authenticator`] maps a bearer token to
//! a workspace id. Mount the router under your own middleware for anything
//! fancier. Restores are deliberately NOT exposed over HTTP; call
//! [`SyncCore::restore`] from your own admin surface.
//!
//! # Status codes
//!
//! | Status | Meaning | Client reaction |
//! | --- | --- | --- |
//! | 200 | Processed. For a push, per-op results are in the body. | Act on the body. |
//! | 401 | The [`Authenticator`] returned `None`. | Offline until credentials change. |
//! | 409 | Push fenced: `{"generation": n}`, nothing applied. | Adopt a snapshot, replay. |
//! | 413 | The push body is over the limit (see [Request size](#request-size)), nothing applied. | Treated as an outage. |
//! | 4xx (other) | The request did not parse (axum's extractor rejections). | Treated as an outage. |
//! | 500 | The store failed. | Treated as an outage; retried. |
//!
//! # Request size
//!
//! Three limits bound what a push can carry, and a deployment has to keep
//! them in order:
//!
//! | Limit | Set by | Default |
//! | --- | --- | --- |
//! | One record's payload | the validator ([`BasicValidator::max_bytes`](crate::BasicValidator)) | 512 KiB |
//! | One push, as a client builds it | `EngineConfig::push_bytes` in `conflux-client` | 1 MiB |
//! | One request body, as this router accepts it | axum's default body limit, which the router inherits | 2 MiB |
//!
//! Going over the first costs one op: it is answered `refused`, the client
//! archives it and its queue moves on. Going over the second costs one op
//! as well, without a round trip: the engine never builds a request above
//! its budget, so an op that fits no request is set aside on the replica,
//! archived exactly as a refused one is. Going over the last costs the
//! whole request: `413`, before a single op is read. A client cannot tell
//! that `413` from one a proxy made up, so it does what it does with every
//! odd status. It keeps the work and tries again later, with the same ops
//! at the head of its queue. The limits are therefore arranged so that a
//! conforming client never builds such a request:
//!
//! - **Push budget at or below the body limit**, and at or below the limit
//!   of any proxy in front of the server. The engine cuts its queue into
//!   requests of at most `push_bytes` and sends nothing larger.
//! - **Payload cap below the push budget**, by the few hundred bytes of op
//!   and request around a payload. Every record the validator admits then
//!   fits a push, and the validator's cap is the one limit an application
//!   ever meets, with a reason of the deployment's own wording.
//!
//! The body limit is still worth having with both rules kept. It is the
//! only one of the three that holds against a client that keeps no budget
//! of its own, and such a client is stranded by it: its request is turned
//! away every time it is sent.
//!
//! The defaults satisfy both rules. A deployment with larger records moves
//! all three limits together. To move the body limit, layer axum's own
//! setting over the router:
//!
//! ```
//! use axum::extract::DefaultBodyLimit;
//! use conflux_server::http::{router, SingleWorkspace};
//! use conflux_server::{MemoryServerStore, SyncCore};
//! use std::sync::Arc;
//!
//! let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
//! let auth = Arc::new(SingleWorkspace("dev".into()));
//! // Room for records of up to 4 MiB, with a validator to match and
//! // `push_bytes` raised to 8 MiB or less on the clients.
//! let app = router(core, auth).layer(DefaultBodyLimit::max(8 * 1024 * 1024));
//! # let _: axum::Router = app;
//! ```
//!
//! # Response size
//!
//! A page of changes ends at the `limit` the client asked for (capped here
//! at 2,000) or at about 1 MiB of records, whichever comes first, and says
//! so with `hasMore`. A client that pages until `hasMore` is false needs
//! to know nothing of either bound. A page carries at least one record
//! however large, so the largest page is about 1 MiB or one record.
//!
//! A snapshot is read in pages of the same size: `GET /v1/snapshot?after=0`
//! answers with the first, and each page says where the next one starts
//! ([`SnapshotPage`](conflux_core::types::SnapshotPage) has the whole
//! procedure). A replica asks for a snapshot when it starts empty and when
//! it has to repair itself, and however large the workspace, no response
//! it gets is larger than about 1 MiB or one record.
//!
//! Without `after` the endpoint answers as it did before paging: the whole
//! workspace read at one moment, in one response as large as its live
//! records together. Clients older than paging ask that way. While any are
//! in use, size the server's memory, and any proxy's response limits and
//! timeouts, for the largest workspace it is to carry.
//!
//! # Mounting it
//!
//! ```no_run
//! use std::collections::HashMap;
//! use std::sync::Arc;
//! use conflux_server::http::{router, StaticTokens};
//! use conflux_server::{MemoryServerStore, SyncCore};
//!
//! # async fn serve() -> Result<(), Box<dyn std::error::Error>> {
//! let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
//! let tokens = StaticTokens(HashMap::from([
//!     ("alice-laptop-token".to_string(), "alice".to_string()),
//!     ("alice-phone-token".to_string(), "alice".to_string()),
//!     ("bob-token".to_string(), "bob".to_string()),
//! ]));
//!
//! // Clients use `https://host/sync` as their base URL.
//! let app = axum::Router::new().nest("/sync", router(core, Arc::new(tokens)));
//! let listener = tokio::net::TcpListener::bind("0.0.0.0:8787").await?;
//! axum::serve(listener, app).await?;
//! # Ok(())
//! # }
//! ```

use crate::core::{PushError, SyncCore};
use crate::store::ServerStore;
use async_trait::async_trait;
use axum::extract::{Query, State};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use conflux_core::types::{PullRequest, PushRequest};
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::Arc;

/// Maps a bearer token to a workspace id; `None` means unauthorized.
///
/// The returned id is the only thing that scopes a request: two tokens
/// that map to the same id are two replicas of one workspace, and a token
/// can never reach a workspace other than the one it maps to.
#[async_trait]
pub trait Authenticator: Send + Sync + 'static {
    /// `bearer` is the token from an `Authorization: Bearer <token>`
    /// header, or `None` if the header is missing or of another scheme.
    async fn workspace(&self, bearer: Option<&str>) -> Option<String>;
}

/// Fixed token-to-workspace table (token is the key, workspace id the
/// value). Requests without a known token are unauthorized.
pub struct StaticTokens(pub HashMap<String, String>);

#[async_trait]
impl Authenticator for StaticTokens {
    async fn workspace(&self, bearer: Option<&str>) -> Option<String> {
        bearer.and_then(|t| self.0.get(t).cloned())
    }
}

/// Development only: every caller (token or not) shares one workspace,
/// whose id is the wrapped string.
pub struct SingleWorkspace(pub String);

#[async_trait]
impl Authenticator for SingleWorkspace {
    async fn workspace(&self, _bearer: Option<&str>) -> Option<String> {
        Some(self.0.clone())
    }
}

/// A snapshot with more records than this is encoded on the blocking
/// thread pool. Encoding (and then freeing) a large one takes long enough
/// that, done in the handler, it would stall every other request sharing
/// that async worker thread. Small ones are not worth the hand-over.
const INLINE_SNAPSHOT_RECORDS: usize = 2_000;

struct AppState<S: ServerStore> {
    core: Arc<SyncCore<S>>,
    auth: Arc<dyn Authenticator>,
}

/// Build the sync router. Nest or merge it into a larger app as needed.
///
/// A push body may be up to axum's default body limit (2 MiB). The router
/// does not set that limit itself, so a `DefaultBodyLimit` layer added to
/// it takes effect; the module docs say how the limit relates to the
/// validator's payload cap and the client's push budget. There is no rate
/// limiting; add a `tower` layer for that.
pub fn router<S: ServerStore>(core: Arc<SyncCore<S>>, auth: Arc<dyn Authenticator>) -> Router {
    let state = Arc::new(AppState { core, auth });
    Router::new()
        .route("/v1/push", post(push::<S>))
        .route("/v1/changes", get(changes::<S>))
        .route("/v1/snapshot", get(snapshot::<S>))
        .route("/v1/events", get(events::<S>))
        .with_state(state)
}

/// The token of a `Bearer` authorization header. The scheme is matched
/// exactly as clients send it ("Bearer", one space); anything else counts
/// as no token.
fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(axum::http::header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
}

async fn authorize<S: ServerStore>(
    state: &AppState<S>,
    headers: &HeaderMap,
) -> Result<String, StatusCode> {
    state
        .auth
        .workspace(bearer(headers))
        .await
        .ok_or(StatusCode::UNAUTHORIZED)
}

async fn push<S: ServerStore>(
    State(state): State<Arc<AppState<S>>>,
    headers: HeaderMap,
    Json(req): Json<PushRequest>,
) -> impl IntoResponse {
    let workspace = match authorize(&state, &headers).await {
        Ok(ws) => ws,
        Err(code) => return code.into_response(),
    };
    match state.core.push(&workspace, req).await {
        Ok(resp) => Json(resp).into_response(),
        Err(PushError::Stale { server_generation }) => (
            StatusCode::CONFLICT,
            Json(serde_json::json!({ "generation": server_generation })),
        )
            .into_response(),
        Err(PushError::Store(e)) => {
            tracing::error!(error = %e, "push failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

#[derive(Deserialize)]
struct ChangesParams {
    #[serde(default)]
    since: u64,
    #[serde(default = "default_limit")]
    limit: u32,
}

fn default_limit() -> u32 {
    500
}

async fn changes<S: ServerStore>(
    State(state): State<Arc<AppState<S>>>,
    headers: HeaderMap,
    Query(params): Query<ChangesParams>,
) -> impl IntoResponse {
    let workspace = match authorize(&state, &headers).await {
        Ok(ws) => ws,
        Err(code) => return code.into_response(),
    };
    // Cap what one request can make the server serialize; clients page.
    let req = PullRequest {
        since: params.since,
        limit: params.limit.min(2_000),
    };
    match state.core.pull(&workspace, req).await {
        Ok(resp) => Json(resp).into_response(),
        Err(e) => {
            tracing::error!(error = %e, "pull failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

#[derive(Deserialize)]
struct SnapshotParams {
    /// Present: one page, the live records past this position. Absent: the
    /// whole workspace in one response, as clients older than paging ask.
    after: Option<u64>,
}

async fn snapshot<S: ServerStore>(
    State(state): State<Arc<AppState<S>>>,
    headers: HeaderMap,
    Query(params): Query<SnapshotParams>,
) -> impl IntoResponse {
    let workspace = match authorize(&state, &headers).await {
        Ok(ws) => ws,
        Err(code) => return code.into_response(),
    };
    if let Some(after) = params.after {
        return match state.core.snapshot_page(&workspace, after).await {
            Ok(page) => Json(page).into_response(),
            Err(e) => {
                tracing::error!(error = %e, "snapshot page failed");
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        };
    }
    match state.core.snapshot(&workspace).await {
        Ok(resp) if resp.records.len() > INLINE_SNAPSHOT_RECORDS => {
            // Same bytes and headers as `Json` would produce.
            match tokio::task::spawn_blocking(move || serde_json::to_vec(&resp)).await {
                Ok(Ok(body)) => ([(CONTENT_TYPE, "application/json")], body).into_response(),
                Ok(Err(e)) => {
                    tracing::error!(error = %e, "snapshot could not be encoded");
                    StatusCode::INTERNAL_SERVER_ERROR.into_response()
                }
                Err(e) => {
                    tracing::error!(error = %e, "snapshot encoding task failed");
                    StatusCode::INTERNAL_SERVER_ERROR.into_response()
                }
            }
        }
        Ok(resp) => Json(resp).into_response(),
        Err(e) => {
            tracing::error!(error = %e, "snapshot failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        }
    }
}

async fn events<S: ServerStore>(
    State(state): State<Arc<AppState<S>>>,
    headers: HeaderMap,
) -> impl IntoResponse {
    let workspace = match authorize(&state, &headers).await {
        Ok(ws) => ws,
        Err(code) => return code.into_response(),
    };
    // Subscribed before the response starts, so nothing emitted after the
    // client sees its 200 can be missed. Events emitted earlier are not
    // replayed; the client's connect-time pull covers them.
    let subscription = state.core.subscribe(&workspace);
    let stream = futures_util::stream::unfold(subscription, |mut sub| async move {
        let ev = sub.recv().await?;
        let event = Event::default()
            .json_data(&ev)
            .unwrap_or_else(|_| Event::default().data("{}"));
        Some((Ok::<Event, std::convert::Infallible>(event), sub))
    });
    // Keep-alive comments stop idle proxies from closing the stream.
    Sse::new(stream)
        .keep_alive(KeepAlive::default())
        .into_response()
}
