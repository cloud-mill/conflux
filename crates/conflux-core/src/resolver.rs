//! Client-side conflict resolution.
//!
//! A resolver is consulted in exactly one situation: a remote *put* arrives
//! for a record that still has queued local work. (Remote deletions always
//! apply - tombstones win - and records without pending ops apply remote
//! state directly; neither consults the resolver.)
//!
//! # How often that happens
//!
//! Seldom, with the engine in `conflux-client`: each of its sync cycles
//! drains the outbox *before* it pulls, so by the time remote rows arrive
//! there is normally no queued work left to collide with, and conflicts are
//! settled by the server's merge policy instead. The resolver comes into
//! play in two windows: the user edits a record while the pull that
//! delivers its remote version is in flight, or a flush was cut short
//! while the server stayed reachable (in practice: the local store failed
//! mid-flush). Treat it as what keeps the display sensible in those
//! windows, and put the policy you actually rely on in the server's
//! `MergePolicy`.
//!
//! # Writing one
//!
//! ```
//! use conflux_core::{Record, Resolution, Resolver};
//!
//! /// Remote wins for anything in the `settings` collection; local intent
//! /// stays visible everywhere else.
//! struct ServerOwnsSettings;
//!
//! impl Resolver for ServerOwnsSettings {
//!     fn resolve(&self, local: &Record, _remote: &Record) -> Resolution {
//!         if local.collection == "settings" {
//!             Resolution::AcceptRemote
//!         } else {
//!             Resolution::KeepLocal
//!         }
//!     }
//! }
//! ```

use crate::merge::field_lww_merge_at;
use crate::types::Record;
use serde_json::Value;

/// What to do with a remote version that collides with pending local work.
#[derive(Clone, Debug, PartialEq)]
pub enum Resolution {
    /// Keep showing local intent; the queued push will merge server-side
    /// and the post-flush pull brings back the authoritative result. This
    /// is the safe default: local edits never visually vanish.
    KeepLocal,
    /// Apply the remote version and drop queued (never in-flight) ops for
    /// this record: remote wins.
    AcceptRemote,
    /// Store this merged value locally AND rewrite the queued op to carry
    /// it, so what the user sees is what will be pushed.
    ///
    /// Only honored when the record's last queued op is an unsent put. If
    /// it is frozen (already sent once) or a delete, the engine falls back
    /// to [`Resolution::KeepLocal`]: a frozen payload must never change.
    Merge {
        /// The merged payload to display and push.
        data: Value,
        /// The HLC stamp the merged version carries.
        updated_at: u64,
    },
}

/// Decides between pending local work and an incoming remote version.
///
/// Implementations must be pure and fast: the engine calls this from its
/// single writer task, once per colliding row.
pub trait Resolver: Send + Sync + 'static {
    /// `local` is the record as the replica currently shows it (pending
    /// edits applied); `remote` is the incoming authoritative version.
    fn resolve(&self, local: &Record, remote: &Record) -> Resolution;
}

/// Default resolver: queued local intent stays visible until the server
/// merges it. Converges because the push bumps the record's changefeed
/// position, which redelivers the merged truth.
#[derive(Clone, Copy, Debug, Default)]
pub struct PendingWins;

impl Resolver for PendingWins {
    fn resolve(&self, _local: &Record, _remote: &Record) -> Resolution {
        Resolution::KeepLocal
    }
}

/// Field-wise merge for payloads carrying `_f` clocks (see [`crate::merge`]);
/// falls back to [`Resolution::KeepLocal`] for anything else. Pairs with the
/// server's field-merge policy so local and server merges agree.
///
/// ```
/// use conflux_core::resolver::{FieldLwwResolve, Resolution, Resolver};
/// use conflux_core::Record;
/// use serde_json::json;
///
/// let record = |data, updated_at| Record {
///     collection: "tasks".into(),
///     id: "t1".into(),
///     data,
///     updated_at,
///     deleted: false,
///     seq: 0,
/// };
/// // Locally the title was edited (clock 20); remotely the status (clock 21).
/// let local = record(
///     json!({ "title": "mine", "status": "open", "_f": { "title": 20, "status": 10 } }),
///     20,
/// );
/// let remote = record(
///     json!({ "title": "base", "status": "done", "_f": { "title": 10, "status": 21 } }),
///     21,
/// );
///
/// let Resolution::Merge { data, updated_at } = FieldLwwResolve.resolve(&local, &remote) else {
///     panic!("clocked payloads merge");
/// };
/// assert_eq!(data["title"], "mine");
/// assert_eq!(data["status"], "done");
/// assert_eq!(updated_at, 21);
/// ```
#[derive(Clone, Copy, Debug, Default)]
pub struct FieldLwwResolve;

impl Resolver for FieldLwwResolve {
    fn resolve(&self, local: &Record, remote: &Record) -> Resolution {
        // Argument order mirrors the server: there, the stored row is
        // `existing` and the pushed op is `incoming`. Once this replica's op
        // is pushed the remote row will be the stored one, so merging
        // "local into remote" here predicts the server's result, ties
        // included.
        match field_lww_merge_at(
            &remote.data,
            remote.updated_at,
            &local.data,
            local.updated_at,
        ) {
            Some(data) => Resolution::Merge {
                data,
                updated_at: local.updated_at.max(remote.updated_at),
            },
            None => Resolution::KeepLocal,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn record(data: Value, updated_at: u64) -> Record {
        Record {
            collection: "tasks".into(),
            id: "t1".into(),
            data,
            updated_at,
            deleted: false,
            seq: 0,
        }
    }

    #[test]
    fn pending_wins_always_keeps_local() {
        let local = record(json!({"v": "local"}), 1);
        let newer_remote = record(json!({"v": "remote"}), 99);
        assert_eq!(
            PendingWins.resolve(&local, &newer_remote),
            Resolution::KeepLocal
        );
    }

    #[test]
    fn field_resolver_merges_disjoint_field_edits() {
        let local = record(json!({"a": "L", "b": 0, "_f": {"a": 20, "b": 10}}), 20);
        let remote = record(json!({"a": 0, "b": "R", "_f": {"a": 10, "b": 30}}), 30);
        assert_eq!(
            FieldLwwResolve.resolve(&local, &remote),
            Resolution::Merge {
                data: json!({"a": "L", "b": "R", "_f": {"a": 20, "b": 30}}),
                updated_at: 30,
            }
        );
    }

    #[test]
    fn field_resolver_stamps_the_merge_with_the_newer_side() {
        let older_remote = record(json!({"a": 1, "_f": {"a": 5}}), 5);
        let local = record(json!({"a": 2, "_f": {"a": 40}}), 40);
        let Resolution::Merge { updated_at, .. } = FieldLwwResolve.resolve(&local, &older_remote)
        else {
            panic!("clocked payloads merge");
        };
        assert_eq!(updated_at, 40);
    }

    #[test]
    fn field_resolver_agrees_with_the_server_on_ties() {
        // Equal clocks, different values: the server will treat the pushed
        // local op as `incoming` and let it win, so the resolver must too.
        let local = record(json!({"a": "local", "_f": {"a": 7}}), 7);
        let remote = record(json!({"a": "remote", "_f": {"a": 7}}), 7);
        let Resolution::Merge { data, .. } = FieldLwwResolve.resolve(&local, &remote) else {
            panic!("clocked payloads merge");
        };
        assert_eq!(data["a"], "local");
        assert_eq!(
            Some(data),
            field_lww_merge_at(&remote.data, 7, &local.data, 7),
            "resolver and server-side merge must be the same function call"
        );
    }

    #[test]
    fn field_resolver_keeps_local_when_payloads_are_not_field_clocked() {
        let cases = [
            (json!({"a": 1}), json!({"a": 2})),               // no clocks
            (json!("text"), json!({"a": 2, "_f": {"a": 1}})), // local not an object
            (json!({"a": 2, "_f": {"a": 1}}), json!(null)),   // remote not an object
        ];
        for (local, remote) in cases {
            assert_eq!(
                FieldLwwResolve.resolve(&record(local, 1), &record(remote, 2)),
                Resolution::KeepLocal
            );
        }
    }
}
