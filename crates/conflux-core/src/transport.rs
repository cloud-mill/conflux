//! The transport contract: how a replica talks to its server.
//!
//! Implementations translate the four protocol calls onto a wire
//! (HTTP + SSE in `conflux-http`, direct calls in the server crate's
//! loopback transport, or anything an application brings).
//!
//! The engine learns everything it knows about the network from the
//! [`TransportError`] variant a call returns, so mapping failures onto the
//! right variant is most of the job:
//!
//! | Situation | Return | Engine reaction |
//! | --- | --- | --- |
//! | Unreachable, timeout, 5xx | [`TransportError::Unavailable`] | Offline; retry with backoff. |
//! | Push fenced by a restore | [`TransportError::StaleGeneration`] | Adopt a snapshot, rebase, retry at once. |
//! | Credentials rejected | [`TransportError::Unauthorized`] | Offline; retry at the slowest rate straight away. |
//! | Reply could not be parsed | [`TransportError::Protocol`] | Same as an outage. |
//!
//! Whatever the failure, queued work is kept: only an explicit per-op
//! outcome in a successful [`PushResponse`] ever removes an op. (A
//! successful response that answers none of the ops it was sent is treated
//! as an outage too.)
//!
//! # Slow calls
//!
//! The engine makes one call at a time and keeps capturing local writes
//! while it waits, so a slow call delays syncing, never the application.
//! It does not time calls out itself: a call that never returns stalls
//! syncing for good, so a transport should bound how long each one can
//! take.
//!
//! # A polling-only transport
//!
//! [`Transport::events`] has a default that never yields, so a transport
//! only has to provide the three request/response calls. Replicas then
//! converge on the engine's reconcile interval instead of live:
//!
//! ```
//! use async_trait::async_trait;
//! use conflux_core::transport::{Transport, TransportError};
//! use conflux_core::types::{
//!     PullRequest, PullResponse, PushRequest, PushResponse, SnapshotResponse,
//! };
//!
//! /// Stand-in for an RPC client of your own.
//! struct Rpc;
//! impl Rpc {
//!     async fn call<Req, Resp>(&self, _method: &str, _req: Req) -> Result<Resp, String> {
//!         Err("not connected".into())
//!     }
//! }
//!
//! struct RpcTransport(Rpc);
//!
//! #[async_trait]
//! impl Transport for RpcTransport {
//!     async fn push(&self, req: PushRequest) -> Result<PushResponse, TransportError> {
//!         self.0.call("push", req).await.map_err(TransportError::Unavailable)
//!     }
//!     async fn pull(&self, req: PullRequest) -> Result<PullResponse, TransportError> {
//!         self.0.call("pull", req).await.map_err(TransportError::Unavailable)
//!     }
//!     async fn snapshot(&self) -> Result<SnapshotResponse, TransportError> {
//!         self.0.call("snapshot", ()).await.map_err(TransportError::Unavailable)
//!     }
//!     // `events` keeps its default: no live invalidation.
//! }
//! ```

use crate::types::{
    PullRequest, PullResponse, PushRequest, PushResponse, RemoteEvent, SnapshotPage,
    SnapshotResponse,
};
use async_trait::async_trait;
use futures_core::Stream;
use std::pin::Pin;
use std::task::{Context, Poll};

/// A stream of live invalidation events.
pub type EventStream = Pin<Box<dyn Stream<Item = RemoteEvent> + Send>>;

/// Why a protocol call did not produce a response.
#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    /// Network trouble or a server-side outage: retry later with backoff.
    /// The engine treats this as "offline", never as data loss.
    #[error("server unavailable: {0}")]
    Unavailable(String),
    /// The workspace was replaced server-side; the request was fenced
    /// before anything was applied. Adopt via snapshot, rebase, retry.
    ///
    /// Return this ONLY when the server guarantees nothing from the request
    /// was applied: the engine relies on that to restamp frozen ops.
    #[error("stale workspace generation (server is at {server_generation})")]
    StaleGeneration {
        /// The generation the server is currently at.
        server_generation: u64,
    },
    /// Credentials rejected. The engine goes offline and keeps retrying,
    /// at its longest backoff from the first attempt; fixing credentials is
    /// the application's job.
    #[error("unauthorized")]
    Unauthorized,
    /// The reply could not be understood. Retried like an outage, since a
    /// malformed response must never cause queued work to be dropped.
    #[error("protocol error: {0}")]
    Protocol(String),
}

/// How a replica reaches its server.
///
/// One transport serves one replica of one workspace; which workspace is
/// decided by how the transport was built (a token, a path, a captured id),
/// never by the requests themselves.
#[async_trait]
pub trait Transport: Send + Sync + 'static {
    /// Deliver a batch of ops. A successful response carries one outcome
    /// per op; a request rejected by the generation fence returns
    /// [`TransportError::StaleGeneration`].
    ///
    /// The engine retries a failed push with the identical request, so the
    /// call must be safe to repeat: the server deduplicates by op id.
    async fn push(&self, req: PushRequest) -> Result<PushResponse, TransportError>;

    /// Fetch one page of the changefeed after `req.since`.
    async fn pull(&self, req: PullRequest) -> Result<PullResponse, TransportError>;

    /// Fetch the full live state of the workspace, in one piece.
    ///
    /// The engine asks for [`snapshot_page`](Self::snapshot_page) first
    /// and comes here only when it has to hold the whole snapshot in
    /// memory anyway (its store has no staging area). A transport that
    /// crosses a network should still fetch it in bounded pieces and put
    /// them together, as [`SnapshotWalk`](crate::snapshot::SnapshotWalk)
    /// does, so that no single response grows with the workspace.
    async fn snapshot(&self) -> Result<SnapshotResponse, TransportError>;

    /// Fetch one page of the workspace's live state: the records after
    /// position `after`, where 0 asks for the first page.
    /// [`SnapshotPage`] says how the pages fit together.
    ///
    /// This is what lets a replica take in a workspace larger than its
    /// memory: the engine hands each page to its store as it arrives.
    ///
    /// The default is for a transport that cannot page. It answers with
    /// the whole [`snapshot`](Self::snapshot) as a single, final page,
    /// whatever `after` is, which the engine adopts as it always has.
    async fn snapshot_page(&self, after: u64) -> Result<SnapshotPage, TransportError> {
        let _ = after;
        let whole = self.snapshot().await?;
        Ok(SnapshotPage {
            generation: whole.generation,
            cursor: whole.cursor,
            records: whole.records,
            has_more: false,
            next: whole.cursor,
        })
    }

    /// Live invalidation events. Implementations should emit
    /// [`RemoteEvent::Connected`] every time the underlying stream
    /// (re)connects, and reconnect internally with backoff. The default has
    /// no live events: the engine then converges on its reconcile interval.
    ///
    /// The engine calls this once, when it starts, and keeps the stream for
    /// its whole life. If the stream ends, the engine carries on in polling
    /// mode; it does not call `events` again.
    async fn events(&self) -> EventStream {
        Box::pin(NeverStream)
    }
}

/// A stream that never yields (polling-only transports).
struct NeverStream;

impl Stream for NeverStream {
    type Item = RemoteEvent;
    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Never registers the waker: nothing will ever wake this stream,
        // which is exactly "no events". Returning `Ready(None)` instead
        // would tell the engine the stream ended.
        Poll::Pending
    }
}
