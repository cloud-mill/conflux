//! What the engine tells the application.
//!
//! Conflux is designed to run without user attention: every event here is
//! informational. Nothing ever requires a user decision to keep syncing.
//!
//! Two channels carry this information, with different delivery
//! guarantees:
//!
//! - [`SyncStatus`] through `SyncHandle::status` / `watch_status`: always
//!   the latest value, intermediate states may be skipped. Right for a
//!   status indicator.
//! - [`SyncEvent`] through `SyncHandle::events`: every event in order, to
//!   subscribers that keep up. Right for "re-render these records".
//!
//! ```no_run
//! # async fn demo(sync: conflux_client::SyncHandle) {
//! use conflux_client::SyncEvent;
//!
//! let mut events = sync.events();
//! while let Ok(event) = events.recv().await {
//!     match event {
//!         SyncEvent::Applied { keys } => println!("re-render {keys:?}"),
//!         SyncEvent::SnapshotApplied { .. } => println!("re-render everything"),
//!         SyncEvent::OpRefused { op, reason } => println!("{} refused: {reason}", op.key()),
//!         SyncEvent::Status(status) => println!("now {status:?}"),
//!         SyncEvent::OpSkipped { .. } => {}
//!     }
//! }
//! # }
//! ```

use conflux_core::types::{Operation, RecordKey};

/// Coarse replica state, suitable for a status chip.
///
/// Every variant except `Synced` carries the number of queued local ops.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SyncStatus {
    /// Queue empty and the replica has pulled clean.
    Synced,
    /// A sync cycle is running. Reported for the whole cycle, including
    /// while it waits on the network.
    Syncing {
        /// Local ops queued right now: it falls as batches are
        /// acknowledged and rises with writes made during the cycle.
        pending: usize,
    },
    /// Local work queued, waiting for the next flush.
    Pending {
        /// Local ops waiting to be sent.
        pending: usize,
    },
    /// Server unreachable; everything keeps working locally and heals on
    /// reconnect.
    Offline {
        /// Local ops held until the server is back (0 is possible: offline
        /// with nothing to send).
        pending: usize,
    },
}

impl SyncStatus {
    /// Queued local ops, whatever the state (0 when `Synced`).
    ///
    /// ```
    /// use conflux_client::SyncStatus;
    ///
    /// assert_eq!(SyncStatus::Offline { pending: 3 }.pending(), 3);
    /// assert_eq!(SyncStatus::Synced.pending(), 0);
    /// ```
    pub fn pending(&self) -> usize {
        match self {
            SyncStatus::Synced => 0,
            SyncStatus::Syncing { pending }
            | SyncStatus::Pending { pending }
            | SyncStatus::Offline { pending } => *pending,
        }
    }
}

/// Engine happenings, delivered on a broadcast channel.
#[derive(Clone, Debug)]
pub enum SyncEvent {
    /// The status changed. Emitted once per change, never repeated.
    Status(SyncStatus),
    /// Remote changes landed in the local store (re-render these).
    Applied {
        /// The records that changed, deletions included.
        keys: Vec<RecordKey>,
    },
    /// An op was given up on: the server refused it, or the engine set it
    /// aside unsent because no push could carry it (it alone is over
    /// `EngineConfig::push_bytes`, or its payload nests too deep). Its
    /// payload is archived in the recovery log and the queue keeps moving.
    OpRefused {
        /// The refused op, payload included.
        op: Operation,
        /// The validator's explanation, or the engine's for an op it did
        /// not send (those begin with "not sent").
        reason: String,
    },
    /// The merge policy skipped an op (e.g. a put lost to a tombstone).
    /// This event is the only trace of the op unless
    /// [`EngineConfig::archive_skipped`](crate::EngineConfig::archive_skipped)
    /// is on.
    OpSkipped {
        /// The skipped op, payload included.
        op: Operation,
        /// The merge policy's explanation.
        reason: String,
    },
    /// A snapshot replaced the replica (restore adoption or self-repair);
    /// `replayed` counts pre-restore ops rebased for replay.
    ///
    /// Any record may have changed or disappeared: re-read everything
    /// displayed. No per-record [`SyncEvent::Applied`] accompanies it.
    SnapshotApplied {
        /// The workspace generation the replica now mirrors.
        generation: u64,
        /// Queued ops that were rebased from another generation (0 for a
        /// bootstrap or a plain repair).
        replayed: usize,
    },
}
