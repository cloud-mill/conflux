//! # conflux-http
//!
//! HTTP + SSE [`Transport`] for Conflux clients, matching the reference
//! server's `/v1` endpoints (`conflux-server`'s `http::router`).
//!
//! ```no_run
//! use conflux_http::HttpTransport;
//!
//! let transport = HttpTransport::new("https://sync.example.com")
//!     .bearer("workspace-token");
//! ```
//!
//! The event stream reconnects internally with exponential backoff and
//! emits `Connected` on every (re)connect, which the engine uses to heal
//! outages immediately.
//!
//! # How responses map to transport errors
//!
//! The engine decides what to do from the error variant alone, so the
//! mapping is the whole contract of this crate:
//!
//! | Response | Result | What the engine does |
//! | --- | --- | --- |
//! | 2xx with the expected JSON | `Ok` | carries on |
//! | 2xx with anything else | [`TransportError::Protocol`] | offline, retries |
//! | 409 with `{"generation": n}` | [`TransportError::StaleGeneration`] | adopts a snapshot, replays |
//! | 401, 403 | [`TransportError::Unauthorized`] | offline, retries slowly |
//! | any other status (404, 429, 5xx, ...) | [`TransportError::Unavailable`] | offline, retries |
//! | no response (DNS, refused, timeout) | [`TransportError::Unavailable`] | offline, retries |
//!
//! Nothing here retries a request: retry policy belongs to the engine,
//! which knows what is safe to resend. Redirects are followed by `reqwest`
//! as usual.
//!
//! A `413` (request body too large) is one of the "other" statuses on
//! purpose. A proxy can answer it as easily as the server, so it is no
//! ground for dropping or reshaping queued work. The engine avoids it
//! instead of reacting to it: it keeps every push within
//! `EngineConfig::push_bytes`, which a deployment sets at or below the
//! smallest body limit on the way to the server.
//!
//! # Snapshots
//!
//! A workspace can be far larger than one response ought to be, so it is
//! read in pages of about 1 MiB: [`Transport::snapshot_page`] is one
//! `GET /v1/snapshot?after=`. The engine asks for the pages one at a time
//! and hands each to its store as it arrives, so a replica whose store has
//! a staging area (both built-in stores do) never holds more than a page
//! in memory, however large the workspace.
//!
//! [`Transport::snapshot`] is the same reading done here, with the pages
//! gathered in memory and returned whole. The engine falls back to it for
//! a store without a staging area. The procedure is
//! [`SnapshotWalk`]'s:
//!
//! 1. The first page carries the position the workspace stood at before
//!    any record was read.
//! 2. The pages are read up to that position. Records change meanwhile,
//!    so the pages are not one moment, but nothing in them is older than
//!    that position.
//! 3. The changes made since that position are read from `/v1/changes`
//!    and applied on top, deletions included, which brings the whole to
//!    one moment: the end of the changefeed.
//!
//! If the workspace is replaced on the way (a restore), the reading starts
//! over, three times at most. A workspace that fits one page takes one
//! request and no catching up. A server older than paging answers the
//! first request with the entire workspace, which reads as exactly that
//! case. The requests are made one after another and each has the full
//! request timeout, so a snapshot fails as a whole when one of them does,
//! and the engine asks again later.
//!
//! # Timeouts
//!
//! The built-in client allows 10 seconds to connect and 120 seconds per
//! request. Local writes do not wait for a request (the engine keeps
//! capturing them while one is in flight), but nothing else syncs until it
//! returns: on a connection that silently drops packets, that is how long
//! the engine takes to notice and go offline. Supply your own client with
//! [`HttpTransport::client`] to tighten it.
//!
//! # The event stream
//!
//! [`Transport::events`] spawns one background task per call. It holds a
//! long-lived `GET /v1/events` request open, forwards each well-formed
//! event, and silently skips events it cannot parse (a newer server may
//! send kinds this client does not know; missing one costs nothing, since
//! events only prompt a pull). When the connection ends or cannot be made,
//! for any reason including rejected credentials, it waits and tries
//! again: 1 s, 2 s, 4 s ... up to 30 s, starting over after each success.
//!
//! The task lives exactly as long as the stream it feeds: when the engine
//! shuts down and drops the stream, the task stops and its connection is
//! closed, whether it was connecting, idle or backing off at the time.

#![warn(missing_docs)]

use async_trait::async_trait;
use conflux_core::snapshot::{SnapshotStep, SnapshotWalk, Taken};
use conflux_core::transport::{EventStream, Transport, TransportError};
use conflux_core::types::{
    PullRequest, PullResponse, PushRequest, PushResponse, Record, RecordKey, RemoteEvent,
    SnapshotPage, SnapshotResponse,
};
use eventsource_stream::Eventsource;
use futures_util::StreamExt;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::time::Duration;

/// How often a snapshot is read from the start before giving up, when the
/// workspace is replaced while it is being read.
const SNAPSHOT_ATTEMPTS: usize = 3;

/// The `limit` of the reads that bring a gathered snapshot up to the
/// present. The server ends a page at about 1 MiB whatever is asked.
const CATCH_UP_LIMIT: u32 = 1_000;

/// A [`Transport`] over the reference HTTP API. Cheap to construct; holds
/// a connection pool, so build one per engine and let it live as long.
///
/// ```no_run
/// use conflux_http::HttpTransport;
/// use std::time::Duration;
///
/// // Mounted under a path prefix, with a client that gives up sooner than
/// // the default two minutes.
/// let client = reqwest::Client::builder()
///     .connect_timeout(Duration::from_secs(5))
///     .timeout(Duration::from_secs(20))
///     .build()?;
/// let transport = HttpTransport::new("https://api.example.com/sync")
///     .bearer("workspace-token")
///     .client(client);
/// # Ok::<(), reqwest::Error>(())
/// ```
pub struct HttpTransport {
    base: String,
    token: Option<String>,
    http: reqwest::Client,
}

impl HttpTransport {
    /// `base` is the URL prefix the sync router is mounted at (e.g.
    /// `https://api.example.com/sync`); the transport appends `/v1/...`.
    /// Trailing slashes are ignored.
    ///
    /// # Panics
    ///
    /// If the TLS backend cannot be initialised, which with the bundled
    /// `rustls` does not happen in practice.
    pub fn new(base: impl Into<String>) -> Self {
        let mut base = base.into();
        while base.ends_with('/') {
            base.pop();
        }
        Self {
            base,
            token: None,
            http: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(10))
                .timeout(Duration::from_secs(120))
                .build()
                .expect("reqwest client"),
        }
    }

    /// Send `Authorization: Bearer <token>` with every request, the event
    /// stream included. Without it no authorization header is sent.
    ///
    /// The token is fixed for the life of the transport. To rotate
    /// credentials, shut the engine down and spawn a new one on the same
    /// store with a new transport.
    pub fn bearer(mut self, token: impl Into<String>) -> Self {
        self.token = Some(token.into());
        self
    }

    /// Bring your own `reqwest::Client` (proxies, TLS config, timeouts,
    /// default headers). Its request timeout applies to pushes, pulls and
    /// snapshots; the event stream overrides it, since it is meant to stay
    /// open.
    pub fn client(mut self, client: reqwest::Client) -> Self {
        self.http = client;
        self
    }

    fn request(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let mut req = self.http.request(method, format!("{}{}", self.base, path));
        if let Some(token) = &self.token {
            req = req.bearer_auth(token);
        }
        req
    }

    /// One reading of the snapshot, page by page, gathered in memory.
    /// `None` if the workspace was replaced on the way, which makes what
    /// was read so far worthless.
    async fn gathered_snapshot(&self) -> Result<Option<SnapshotResponse>, TransportError> {
        let first = self.snapshot_page(0).await?;
        let mut walk = SnapshotWalk::new(&first);
        if walk.next_step().is_none() {
            // The whole workspace in one page. This is also what a server
            // older than paging answers, whatever the size.
            return Ok(Some(SnapshotResponse {
                generation: first.generation,
                cursor: first.cursor,
                records: first.records,
            }));
        }

        let mut records: HashMap<RecordKey, Record> = HashMap::new();
        // The newest version of each record wins and a deletion removes
        // it. Versions arrive oldest first; the check on `seq` is against
        // a server that sends them otherwise.
        let mut keep = |record: Record| match records.entry(record.key()) {
            Entry::Occupied(mut held) if held.get().seq <= record.seq => {
                if record.deleted {
                    held.remove();
                } else {
                    held.insert(record);
                }
            }
            Entry::Occupied(_) => {}
            Entry::Vacant(_) if record.deleted => {}
            Entry::Vacant(free) => {
                free.insert(record);
            }
        };
        first.records.into_iter().for_each(&mut keep);
        while let Some(step) = walk.next_step() {
            let (taken, batch) = match step {
                SnapshotStep::Page { after } => {
                    let page = self.snapshot_page(after).await?;
                    (walk.page(&page)?, page.records)
                }
                SnapshotStep::Changes { since } => {
                    let request = PullRequest {
                        since,
                        limit: CATCH_UP_LIMIT,
                    };
                    let changes = self.pull(request).await?;
                    (walk.changes(&changes), changes.changes)
                }
            };
            match taken {
                Taken::Keep => batch.into_iter().for_each(&mut keep),
                Taken::StartOver => return Ok(None),
            }
        }

        let mut records: Vec<Record> = records.into_values().collect();
        records.sort_unstable_by_key(|record| record.seq);
        Ok(Some(SnapshotResponse {
            generation: walk.generation(),
            cursor: walk.cursor(),
            records,
        }))
    }

    /// Turn a response (or the failure to get one) into the engine's
    /// vocabulary. See the table in the crate docs.
    async fn handle<T: serde::de::DeserializeOwned>(
        resp: Result<reqwest::Response, reqwest::Error>,
    ) -> Result<T, TransportError> {
        let resp = resp.map_err(|e| TransportError::Unavailable(e.to_string()))?;
        match resp.status() {
            s if s.is_success() => resp
                .json::<T>()
                .await
                .map_err(|e| TransportError::Protocol(e.to_string())),
            reqwest::StatusCode::CONFLICT => {
                #[derive(serde::Deserialize)]
                struct Stale {
                    generation: u64,
                }
                let stale = resp
                    .json::<Stale>()
                    .await
                    .map_err(|e| TransportError::Protocol(e.to_string()))?;
                Err(TransportError::StaleGeneration {
                    server_generation: stale.generation,
                })
            }
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN => {
                Err(TransportError::Unauthorized)
            }
            // Everything else, 4xx included, is "try again later": the
            // engine must never drop queued work because a proxy or a
            // misrouted request produced an odd status.
            s => Err(TransportError::Unavailable(format!("http status {s}"))),
        }
    }
}

#[async_trait]
impl Transport for HttpTransport {
    async fn push(&self, req: PushRequest) -> Result<PushResponse, TransportError> {
        let resp = self
            .request(reqwest::Method::POST, "/v1/push")
            .json(&req)
            .send()
            .await;
        Self::handle(resp).await
    }

    async fn pull(&self, req: PullRequest) -> Result<PullResponse, TransportError> {
        let resp = self
            .request(reqwest::Method::GET, "/v1/changes")
            .query(&[("since", req.since), ("limit", u64::from(req.limit))])
            .send()
            .await;
        Self::handle(resp).await
    }

    /// Reads the snapshot in pages and returns the whole of it, gathered
    /// in memory. See the crate docs ("Snapshots") for the procedure.
    async fn snapshot(&self) -> Result<SnapshotResponse, TransportError> {
        for _ in 0..SNAPSHOT_ATTEMPTS {
            if let Some(snapshot) = self.gathered_snapshot().await? {
                return Ok(snapshot);
            }
        }
        Err(TransportError::Unavailable(
            "the workspace was replaced each time its snapshot was being read".into(),
        ))
    }

    async fn snapshot_page(&self, after: u64) -> Result<SnapshotPage, TransportError> {
        let resp = self
            .request(reqwest::Method::GET, "/v1/snapshot")
            .query(&[("after", after)])
            .send()
            .await;
        Self::handle(resp).await
    }

    async fn events(&self) -> EventStream {
        let http = self.http.clone();
        let url = format!("{}/v1/events", self.base);
        let token = self.token.clone();
        let (tx, rx) = tokio::sync::mpsc::channel::<RemoteEvent>(32);
        tokio::spawn(async move {
            // Whatever the forwarder is in the middle of (connecting,
            // waiting on a quiet stream, backing off), it stops the moment
            // the engine drops its end; the connection closes with it.
            tokio::select! {
                _ = tx.closed() => {}
                _ = forward_events(&tx, http, url, token) => {}
            }
        });
        Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx))
    }
}

/// Keep an event stream open for as long as someone listens: connect,
/// forward, and reconnect with backoff when the connection ends. Returns
/// only when the receiver is gone.
async fn forward_events(
    tx: &tokio::sync::mpsc::Sender<RemoteEvent>,
    http: reqwest::Client,
    url: String,
    token: Option<String>,
) {
    let mut backoff = Duration::from_secs(1);
    loop {
        let mut req = http.get(&url);
        if let Some(token) = &token {
            req = req.bearer_auth(token);
        }
        // The SSE connection must outlive the client's default request
        // timeout.
        req = req.timeout(Duration::from_secs(24 * 60 * 60));
        match req.send().await {
            Ok(resp) if resp.status().is_success() => {
                // Announce every (re)connect: whatever happened while the
                // stream was down was not delivered, and this is the
                // engine's cue to pull.
                if tx.send(RemoteEvent::Connected).await.is_err() {
                    return;
                }
                backoff = Duration::from_secs(1);
                let mut stream = resp.bytes_stream().eventsource();
                while let Some(event) = stream.next().await {
                    match event {
                        Ok(event) => {
                            // Unparseable events are skipped, not fatal:
                            // see "The event stream" in the crate docs.
                            if let Ok(ev) = serde_json::from_str::<RemoteEvent>(&event.data) {
                                if tx.send(ev).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Err(_) => break,
                    }
                }
                tracing::debug!("event stream ended; reconnecting");
            }
            Ok(resp) => {
                tracing::debug!(status = %resp.status(), "event stream refused");
            }
            Err(e) => {
                tracing::debug!(error = %e, "event stream unreachable");
            }
        }
        tokio::time::sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
}
