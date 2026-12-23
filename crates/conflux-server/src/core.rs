//! Transport-independent protocol logic: push, pull, snapshot, restore.
//!
//! [`SyncCore`] is the actual server; the axum layer in [`crate::http`] and
//! the in-process [`crate::loopback::LoopbackTransport`] are both thin
//! shells around it. Embed it directly for single-process apps, or put any
//! transport you like in front of it.

use crate::policy::{BasicValidator, Lww, MergeOutcome, MergePolicy, Validator};
use crate::store::{ServerStore, ServerStoreError};
use conflux_core::hlc::MAX_STAMP;
use conflux_core::types::{
    OpOutcome, OpResult, PullRequest, PullResponse, PushRequest, PushResponse, Record, RemoteEvent,
    SnapshotResponse,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex, Weak};
use tokio::sync::{broadcast, Mutex as AsyncMutex};

/// How many undelivered events one workspace's channel holds. A subscriber
/// further behind than this loses the oldest ones, which is safe because an
/// event only says "pull", and any later event (or the client's own
/// reconcile timer) says it again. Kept small on purpose: the buffer is
/// allocated per subscribed workspace.
const EVENT_BUFFER: usize = 16;

/// One event channel per workspace that currently has subscribers.
type EventChannels = StdMutex<HashMap<String, broadcast::Sender<RemoteEvent>>>;

/// Why a push was not processed at all. (Per-op refusals and skips are not
/// errors; they are outcomes inside a successful [`PushResponse`].)
#[derive(Debug, thiserror::Error)]
pub enum PushError {
    /// The client's generation is stale: the whole request was fenced
    /// before anything was applied.
    #[error("stale generation (server is at {server_generation})")]
    Stale {
        /// The workspace's current generation, for the client to adopt.
        server_generation: u64,
    },
    /// The store failed part-way. Ops before the failure may have been
    /// applied; the client's retry is answered from their receipts.
    #[error(transparent)]
    Store(#[from] ServerStoreError),
}

/// An event tagged with the workspace it belongs to, for code that relays
/// the events of several workspaces over one channel of its own. The core
/// does not produce this type: [`SyncCore::subscribe`] is per workspace and
/// yields bare [`RemoteEvent`]s.
#[derive(Clone, Debug)]
pub struct WorkspaceEvent {
    /// The workspace the event belongs to.
    pub workspace: String,
    /// The invalidation signal itself.
    pub event: RemoteEvent,
}

/// The server: one instance serves any number of workspaces.
///
/// The core never creates or lists workspaces itself; it passes the name
/// it is given to the store (the reference store creates one on first use,
/// empty, at generation 1). Deciding which names a caller may use is the
/// job of whatever sits in front (see [`crate::http::Authenticator`]).
///
/// Writes to one workspace are serialized by a per-workspace lock held
/// across the whole push (or restore), so merge policies always see the
/// version they are about to replace. Different workspaces do not contend.
/// Share the core between handlers with an `Arc`.
pub struct SyncCore<S: ServerStore> {
    store: S,
    validator: Arc<dyn Validator>,
    merge: Arc<dyn MergePolicy>,
    /// A channel per subscribed workspace, so an event wakes only the
    /// subscribers it is for: the cost of a write does not grow with the
    /// number of clients connected to other workspaces. Entries are created
    /// by the first subscriber and removed with the last.
    events: Arc<EventChannels>,
    /// Per-workspace write locks, created on first use and never removed.
    locks: StdMutex<HashMap<String, Arc<AsyncMutex<()>>>>,
}

impl<S: ServerStore> SyncCore<S> {
    /// Defaults: [`BasicValidator`] and whole-record [`Lww`] merging.
    pub fn new(store: S) -> Self {
        Self::with(store, BasicValidator::default(), Lww::default())
    }

    /// A core with explicit policies.
    ///
    /// ```
    /// use conflux_server::{BasicValidator, FieldLww, MemoryServerStore, SyncCore};
    ///
    /// // Only two collections exist; concurrent edits merge field by field.
    /// let core = SyncCore::with(
    ///     MemoryServerStore::new(),
    ///     BasicValidator::with_collections(["tasks", "notes"]),
    ///     FieldLww::default(),
    /// );
    /// # let _ = core;
    /// ```
    pub fn with(store: S, validator: impl Validator, merge: impl MergePolicy) -> Self {
        Self {
            store,
            validator: Arc::new(validator),
            merge: Arc::new(merge),
            events: Arc::new(StdMutex::new(HashMap::new())),
            locks: StdMutex::new(HashMap::new()),
        }
    }

    /// Direct access to the store, for admin tooling and tests. Writing
    /// through it bypasses the workspace lock, validation, receipts and
    /// events: use [`Self::push`] and [`Self::restore`] for anything a
    /// client should notice.
    pub fn store(&self) -> &S {
        &self.store
    }

    fn write_lock(&self, workspace: &str) -> Arc<AsyncMutex<()>> {
        let mut locks = self.locks.lock().expect("lock table poisoned");
        // Looked up before inserting, so the common case allocates nothing.
        if let Some(lock) = locks.get(workspace) {
            return lock.clone();
        }
        locks.entry(workspace.to_string()).or_default().clone()
    }

    /// Subscribe to one workspace's invalidation events, from now on.
    pub fn subscribe(&self, workspace: &str) -> WorkspaceEvents {
        let mut channels = self.events.lock().expect("event table poisoned");
        // Subscribing under the table lock is what lets the last
        // subscriber's drop remove the entry without racing a new one.
        let rx = match channels.get(workspace) {
            Some(tx) => tx.subscribe(),
            None => {
                let (tx, rx) = broadcast::channel(EVENT_BUFFER);
                channels.insert(workspace.to_string(), tx);
                rx
            }
        };
        WorkspaceEvents {
            workspace: workspace.to_string(),
            rx: Some(rx),
            channels: Arc::downgrade(&self.events),
        }
    }

    fn emit(&self, workspace: &str, event: RemoteEvent) {
        // The sender is cloned out so that waking subscribers happens
        // outside the table lock. No entry means nobody is listening.
        let tx = self
            .events
            .lock()
            .expect("event table poisoned")
            .get(workspace)
            .cloned();
        if let Some(tx) = tx {
            let _ = tx.send(event);
        }
    }

    /// Apply a batch of client ops. Generation-fenced as a whole; then each
    /// op is answered individually: receipt replay, validation, merge.
    ///
    /// Before any policy runs, an op whose `updated_at` exceeds
    /// [`MAX_STAMP`] is refused: such a stamp is not valid in the protocol.
    ///
    /// A batch is not a transaction: ops are applied one by one, in order,
    /// and an earlier op's effect is visible to the merge of a later one.
    /// On success one `Changed` event is emitted, carrying the highest seq
    /// the batch produced (none if nothing was applied).
    ///
    /// # Errors
    ///
    /// [`PushError::Stale`] if `req.generation` is not the workspace's
    /// current generation (nothing was applied); [`PushError::Store`] if
    /// the store failed.
    pub async fn push(&self, workspace: &str, req: PushRequest) -> Result<PushResponse, PushError> {
        let lock = self.write_lock(workspace);
        let _guard = lock.lock().await;

        // The fence is checked under the write lock, so a restore cannot
        // slip in between the check and the first applied op.
        let meta = self.store.meta(workspace).await?;
        if req.generation != meta.generation {
            return Err(PushError::Stale {
                server_generation: meta.generation,
            });
        }

        let mut outcomes = Vec::with_capacity(req.ops.len());
        let mut max_seq = 0u64;
        for op in req.ops {
            // Idempotent replay: a lost response is answered from the receipt.
            // Checked before validation on purpose, so tightening the
            // validator later cannot turn an already-applied op into a
            // refusal on retry. Only applied ops have receipts; a skipped
            // or refused op is simply re-evaluated, which is why both
            // decisions are required to be deterministic.
            if let Some(seq) = self.store.op_receipt(workspace, &op.op_id).await? {
                outcomes.push(OpOutcome {
                    op_id: op.op_id,
                    result: OpResult::Applied { seq },
                });
                continue;
            }
            // A protocol rule, not a policy: no validator can switch it
            // off. A stamp beyond the valid range would otherwise be
            // stored, win every later comparison, and be handed to every
            // replica.
            if op.updated_at > MAX_STAMP {
                let reason = format!(
                    "timestamp {} is outside the valid range (at most {MAX_STAMP})",
                    op.updated_at
                );
                tracing::warn!(workspace, op = %op.key(), reason, "op refused");
                outcomes.push(OpOutcome {
                    op_id: op.op_id,
                    result: OpResult::Refused { reason },
                });
                continue;
            }
            if let Err(reason) = self.validator.validate(&op) {
                tracing::warn!(workspace, op = %op.key(), reason, "op refused");
                outcomes.push(OpOutcome {
                    op_id: op.op_id,
                    result: OpResult::Refused { reason },
                });
                continue;
            }
            let existing = self.store.get(workspace, &op.collection, &op.id).await?;
            match self.merge.merge(existing.as_ref(), &op) {
                MergeOutcome::Apply {
                    data,
                    updated_at,
                    deleted,
                } => {
                    let record = Record {
                        collection: op.collection.clone(),
                        id: op.id.clone(),
                        data,
                        updated_at,
                        deleted,
                        seq: 0,
                    };
                    // Row and receipt together, so that an op is never
                    // stored without the means to recognise its retry (as
                    // far as the store can make the pair atomic; see
                    // `ServerStore::apply_with_receipt`).
                    let seq = self
                        .store
                        .apply_with_receipt(workspace, record, &op.op_id)
                        .await?;
                    max_seq = max_seq.max(seq);
                    outcomes.push(OpOutcome {
                        op_id: op.op_id,
                        result: OpResult::Applied { seq },
                    });
                }
                MergeOutcome::Skip { reason } => {
                    outcomes.push(OpOutcome {
                        op_id: op.op_id,
                        result: OpResult::Skipped { reason },
                    });
                }
            }
        }
        // Signal after releasing the lock: a client woken by the event can
        // pull immediately without queueing behind this push.
        drop(_guard);

        if max_seq > 0 {
            self.emit(workspace, RemoteEvent::Changed { seq: max_seq });
        }
        Ok(PushResponse {
            generation: meta.generation,
            outcomes,
        })
    }

    /// Changes after a cursor (the compacted changefeed).
    ///
    /// Reads do not take the write lock, so a pull never waits behind a
    /// large push. The price is that generation and page are read in two
    /// steps: a restore landing in between yields a page labelled with the
    /// old generation. Clients tolerate that (their next pull or push sees
    /// the new generation and adopts a snapshot, replacing everything).
    ///
    /// A `limit` of 0 is treated as 1, so every non-final page makes
    /// progress.
    pub async fn pull(
        &self,
        workspace: &str,
        req: PullRequest,
    ) -> Result<PullResponse, ServerStoreError> {
        let meta = self.store.meta(workspace).await?;
        let page = self
            .store
            .changes_since(workspace, req.since, req.limit.max(1) as usize)
            .await?;
        Ok(PullResponse {
            generation: meta.generation,
            changes: page.changes,
            cursor: page.cursor,
            has_more: page.has_more,
        })
    }

    /// Full workspace state (live records only).
    ///
    /// Taken under the write lock: the records, cursor and generation
    /// describe one instant, with no push or restore half-applied. Clients
    /// rely on that to resume pulling exactly where the snapshot ends.
    pub async fn snapshot(&self, workspace: &str) -> Result<SnapshotResponse, ServerStoreError> {
        let lock = self.write_lock(workspace);
        let _guard = lock.lock().await;
        let (records, meta) = self.store.snapshot(workspace).await?;
        Ok(SnapshotResponse {
            generation: meta.generation,
            cursor: meta.cursor,
            records,
        })
    }

    /// Replace the workspace with restored state (e.g. from a backup). The
    /// generation bump makes every replica adopt the result through a
    /// snapshot; their queued pre-restore work is rebased and replayed
    /// client-side, deliberately. Returns the new generation.
    ///
    /// The `seq`, and any `deleted` rows, in `records` are taken as the
    /// store defines for `replace_all`: the reference store assigns fresh
    /// seqs and keeps tombstones as tombstones. Pass the output of an
    /// earlier snapshot to restore live state only.
    ///
    /// ```
    /// use conflux_server::{MemoryServerStore, SyncCore};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let core = SyncCore::new(MemoryServerStore::new());
    /// let backup = core.snapshot("workspace").await?.records;
    /// // ...later, roll the workspace back to that point:
    /// let generation = core.restore("workspace", backup).await?;
    /// assert_eq!(generation, 2);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn restore(
        &self,
        workspace: &str,
        records: Vec<Record>,
    ) -> Result<u64, ServerStoreError> {
        let lock = self.write_lock(workspace);
        let _guard = lock.lock().await;
        let meta = self.store.replace_all(workspace, records).await?;
        drop(_guard);
        tracing::info!(
            workspace,
            generation = meta.generation,
            "workspace restored"
        );
        self.emit(
            workspace,
            RemoteEvent::GenerationChanged {
                generation: meta.generation,
            },
        );
        Ok(meta.generation)
    }
}

/// A subscription to one workspace's events. Created by
/// [`SyncCore::subscribe`]; dropping it unsubscribes.
pub struct WorkspaceEvents {
    workspace: String,
    /// `Some` until the subscription is dropped.
    rx: Option<broadcast::Receiver<RemoteEvent>>,
    /// Weak, so that subscriptions do not keep the channels open once the
    /// core is gone: that is how [`Self::recv`] learns to return `None`.
    channels: Weak<EventChannels>,
}

impl WorkspaceEvents {
    /// Next event for this workspace. `None` when the core is gone.
    /// A subscriber that falls behind skips the oldest events, which is
    /// safe: events only signal, data flows through pulls.
    pub async fn recv(&mut self) -> Option<RemoteEvent> {
        let rx = self.rx.as_mut()?;
        loop {
            match rx.recv().await {
                Ok(event) => return Some(event),
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    }
}

impl Drop for WorkspaceEvents {
    fn drop(&mut self) {
        let Some(channels) = self.channels.upgrade() else {
            return;
        };
        // A poisoned table is still a valid map; a destructor must not panic.
        let mut channels = channels.lock().unwrap_or_else(|e| e.into_inner());
        // Unsubscribe under the lock, then drop the channel if that was its
        // last subscriber, so the table holds only workspaces someone is
        // listening to.
        self.rx = None;
        if channels
            .get(&self.workspace)
            .is_some_and(|tx| tx.receiver_count() == 0)
        {
            channels.remove(&self.workspace);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::MemoryServerStore;
    use conflux_core::types::{OpKind, Operation};

    fn put(op_id: &str, id: &str, updated_at: u64) -> PushRequest {
        PushRequest {
            client_id: "test".into(),
            generation: 1,
            ops: vec![Operation {
                op_id: op_id.into(),
                collection: "tasks".into(),
                id: id.into(),
                kind: OpKind::Put,
                data: Some(serde_json::json!({})),
                updated_at,
                generation: 1,
            }],
        }
    }

    fn channel_count<S: ServerStore>(core: &SyncCore<S>) -> usize {
        core.events.lock().unwrap().len()
    }

    #[tokio::test]
    async fn a_workspace_has_an_event_channel_only_while_someone_listens() {
        let core = SyncCore::new(MemoryServerStore::new());
        assert_eq!(channel_count(&core), 0);

        let first = core.subscribe("a");
        let second = core.subscribe("a");
        let other = core.subscribe("b");
        assert_eq!(channel_count(&core), 2);

        drop(first);
        assert_eq!(channel_count(&core), 2, "`a` still has a subscriber");
        drop(second);
        assert_eq!(channel_count(&core), 1);
        drop(other);
        assert_eq!(channel_count(&core), 0);

        // Pushing to a workspace nobody listens to creates no channel.
        core.push("a", put("op-1", "t1", 10)).await.unwrap();
        assert_eq!(channel_count(&core), 0);
    }

    #[tokio::test]
    async fn a_new_subscriber_after_the_last_one_left_still_hears_events() {
        let core = SyncCore::new(MemoryServerStore::new());
        drop(core.subscribe("a"));

        let mut events = core.subscribe("a");
        core.push("a", put("op-1", "t1", 10)).await.unwrap();
        assert_eq!(events.recv().await, Some(RemoteEvent::Changed { seq: 1 }));
    }

    #[tokio::test]
    async fn every_subscriber_of_a_workspace_hears_each_event() {
        let core = SyncCore::new(MemoryServerStore::new());
        let mut subscribers: Vec<_> = (0..5).map(|_| core.subscribe("a")).collect();
        core.push("a", put("op-1", "t1", 10)).await.unwrap();
        for events in &mut subscribers {
            assert_eq!(events.recv().await, Some(RemoteEvent::Changed { seq: 1 }));
        }
    }

    #[tokio::test]
    async fn a_subscription_outliving_the_core_is_dropped_cleanly() {
        let core = SyncCore::new(MemoryServerStore::new());
        let mut events = core.subscribe("a");
        drop(core);
        assert_eq!(events.recv().await, None);
        // And again: the closed state is stable.
        assert_eq!(events.recv().await, None);
        drop(events);
    }
}
