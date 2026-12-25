//! # conflux-core
//!
//! Protocol types and extension traits shared by every Conflux component.
//!
//! Conflux replicates collections of JSON records between a local,
//! offline-first store and an authoritative server. This crate defines:
//!
//! - the wire protocol ([`types`]): records, operations, push/pull/snapshot
//!   shapes, and the live [`types::RemoteEvent`] invalidation events;
//! - the client-side storage contract ([`store::LocalStore`]);
//! - the transport contract ([`transport::Transport`]);
//! - the client-side conflict hook ([`resolver::Resolver`]);
//! - a hybrid logical clock ([`hlc::Hlc`]) for clock-skew-safe timestamps;
//! - field-wise last-writer-wins merging ([`merge`]);
//! - fractional ordering keys ([`ordering`]) for user-sortable lists.
//!
//! The crate has no IO and no async runtime dependency; concrete stores,
//! transports and the reference server live in sibling crates.
//!
//! # Where to start
//!
//! - Building an application? You want `conflux-client` (which re-exports
//!   this crate as `conflux_client::core`); come back here for the types
//!   that appear in its API.
//! - Persisting a replica somewhere new? Implement [`LocalStore`]; its
//!   module docs spell out which methods must be atomic and why.
//! - Carrying the protocol over something other than HTTP? Implement
//!   [`Transport`].
//! - Writing a client in another language? PROTOCOL.md in the repository
//!   root is the normative contract; [`types`] is its Rust rendering.
//!
//! The pure helpers are usable on their own, without any engine:
//!
//! ```
//! use conflux_core::hlc::Hlc;
//! use conflux_core::merge::{field_lww_merge, stamp_field_clocks};
//! use conflux_core::ordering::position_between;
//! use serde_json::json;
//!
//! // Skew-safe timestamps: strictly increasing even if the wall clock is not.
//! let clock = Hlc::new();
//! let first = clock.now_from_wall(1_700_000_000_000);
//! let second = clock.now_from_wall(1_699_999_999_000);
//! assert!(second > first);
//!
//! // Two replicas edit different fields of one record; both edits survive.
//! let base = json!({ "title": "draft", "done": false, "_f": { "title": 1, "done": 1 } });
//! let mut left = json!({ "title": "final", "done": false });
//! let mut right = json!({ "title": "draft", "done": true });
//! stamp_field_clocks(Some(&base), &mut left, first);
//! stamp_field_clocks(Some(&base), &mut right, second);
//! let merged = field_lww_merge(&left, &right).unwrap();
//! assert_eq!((&merged["title"], &merged["done"]), (&json!("final"), &json!(true)));
//!
//! // A sort key strictly between two neighbors, touching neither.
//! let between = position_between(Some("A"), Some("B")).unwrap();
//! assert!("A" < between.as_str() && between.as_str() < "B");
//! ```

#![warn(missing_docs)]

pub mod hlc;
pub mod merge;
pub mod ordering;
pub mod resolver;
pub mod snapshot;
pub mod store;
pub mod transport;
pub mod types;

pub use resolver::{PendingWins, Resolution, Resolver};
pub use snapshot::{SnapshotStep, SnapshotWalk};
pub use store::{LocalStore, PendingOp, StoreError};
pub use transport::{EventStream, Transport, TransportError};
pub use types::{
    OpKind, OpOutcome, OpResult, Operation, PullRequest, PullResponse, PushRequest, PushResponse,
    Record, RecordKey, RecoveryEntry, RecoveryKind, RemoteEvent, SnapshotPage, SnapshotResponse,
    SyncMeta, MAX_PAYLOAD_DEPTH,
};
