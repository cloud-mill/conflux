//! An in-process transport: a [`Transport`] that calls a [`SyncCore`]
//! directly. Zero network, zero serialization.
//!
//! Two real uses beyond tests:
//! - embedded mode: ship client and server in one process (local-first apps
//!   that sync to their own background store);
//! - deterministic integration tests, with failure injection (`set_online`,
//!   `drop_next_push_response`) to exercise outage and retry paths.

use crate::core::SyncCore;
use crate::store::ServerStore;
use async_trait::async_trait;
use conflux_core::transport::{EventStream, Transport, TransportError};
use conflux_core::types::{
    PullRequest, PullResponse, PushRequest, PushResponse, RemoteEvent, SnapshotPage,
    SnapshotResponse,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::{mpsc, watch};

/// See the [module docs](self). One transport is one replica's link to one
/// workspace of the core; give each engine its own, so that their outages
/// can be simulated independently.
pub struct LoopbackTransport<S: ServerStore> {
    core: Arc<SyncCore<S>>,
    workspace: String,
    online: watch::Sender<bool>,
    drop_push_response: AtomicBool,
}

impl<S: ServerStore> LoopbackTransport<S> {
    /// A link to `workspace` on `core`, initially online.
    pub fn new(core: Arc<SyncCore<S>>, workspace: impl Into<String>) -> Self {
        let (online, _) = watch::channel(true);
        Self {
            core,
            workspace: workspace.into(),
            online,
            drop_push_response: AtomicBool::new(false),
        }
    }

    /// Simulate an outage (`false`) or recovery (`true`). Recovery emits
    /// `Connected` on the event stream, like a real reconnecting transport.
    ///
    /// While offline every call fails as unavailable and server events are
    /// dropped, not queued: as with a real connection, what happened
    /// during the outage is only learned by pulling afterwards.
    pub fn set_online(&self, online: bool) {
        // `send_replace`, not `send`: `send` refuses to store the value
        // while there are no receivers, and receivers only exist once an
        // engine has subscribed to `events`. An outage requested before
        // the engine starts must still take effect.
        self.online.send_replace(online);
    }

    /// Fail the next push AFTER the server has applied it (a lost
    /// response), to exercise idempotent retry. One-shot: the push after
    /// that behaves normally. A push fenced as stale does not consume it.
    pub fn drop_next_push_response(&self) {
        self.drop_push_response.store(true, Ordering::SeqCst);
    }

    fn check_online(&self) -> Result<(), TransportError> {
        if *self.online.borrow() {
            Ok(())
        } else {
            Err(TransportError::Unavailable("loopback offline".to_string()))
        }
    }
}

#[async_trait]
impl<S: ServerStore> Transport for LoopbackTransport<S> {
    async fn push(&self, req: PushRequest) -> Result<PushResponse, TransportError> {
        self.check_online()?;
        let resp = self
            .core
            .push(&self.workspace, req)
            .await
            .map_err(|e| match e {
                crate::core::PushError::Stale { server_generation } => {
                    TransportError::StaleGeneration { server_generation }
                }
                crate::core::PushError::Store(e) => TransportError::Unavailable(e.to_string()),
            })?;
        if self.drop_push_response.swap(false, Ordering::SeqCst) {
            return Err(TransportError::Unavailable("response lost".to_string()));
        }
        Ok(resp)
    }

    async fn pull(&self, req: PullRequest) -> Result<PullResponse, TransportError> {
        self.check_online()?;
        self.core
            .pull(&self.workspace, req)
            .await
            .map_err(|e| TransportError::Unavailable(e.to_string()))
    }

    async fn snapshot(&self) -> Result<SnapshotResponse, TransportError> {
        self.check_online()?;
        self.core
            .snapshot(&self.workspace)
            .await
            .map_err(|e| TransportError::Unavailable(e.to_string()))
    }

    async fn snapshot_page(&self, after: u64) -> Result<SnapshotPage, TransportError> {
        self.check_online()?;
        self.core
            .snapshot_page(&self.workspace, after)
            .await
            .map_err(|e| TransportError::Unavailable(e.to_string()))
    }

    async fn events(&self) -> EventStream {
        let mut core_events = self.core.subscribe(&self.workspace);
        let mut online = self.online.subscribe();
        let (tx, rx) = mpsc::channel::<RemoteEvent>(32);
        tokio::spawn(async move {
            let forward = async {
                // A stream opened while online starts with `Connected`,
                // like a real transport's first successful connect.
                if *online.borrow() && tx.send(RemoteEvent::Connected).await.is_err() {
                    return;
                }
                loop {
                    tokio::select! {
                        changed = online.changed() => {
                            // The transport itself was dropped.
                            if changed.is_err() {
                                return;
                            }
                            if *online.borrow()
                                && tx.send(RemoteEvent::Connected).await.is_err()
                            {
                                return;
                            }
                        }
                        ev = core_events.recv() => match ev {
                            Some(ev) => {
                                if *online.borrow() && tx.send(ev).await.is_err() {
                                    return;
                                }
                            }
                            // The core is gone.
                            None => return,
                        }
                    }
                }
            };
            // Stop as soon as the engine lets go of the stream, without
            // waiting for a next event to find that out: an idle forwarder
            // would otherwise keep its subscriptions for as long as the
            // workspace stays quiet.
            tokio::select! {
                _ = tx.closed() => {}
                _ = forward => {}
            }
        });
        Box::pin(tokio_stream::wrappers::ReceiverStream::new(rx))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::MemoryServerStore;
    use futures_util::StreamExt;

    #[tokio::test]
    async fn dropping_the_event_stream_stops_its_forwarder_without_waiting_for_an_event() {
        let core = Arc::new(SyncCore::new(MemoryServerStore::new()));
        let transport = LoopbackTransport::new(core, "ws");

        let mut events = transport.events().await;
        assert_eq!(events.next().await, Some(RemoteEvent::Connected));
        // The forwarder task holds the only receiver of the online flag.
        assert_eq!(transport.online.receiver_count(), 1);

        drop(events);
        // Nothing happens in the workspace, yet the task must end.
        while transport.online.receiver_count() > 0 {
            tokio::task::yield_now().await;
        }
    }
}
