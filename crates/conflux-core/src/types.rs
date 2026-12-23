//! Wire and storage types for the sync protocol.
//!
//! Everything that travels between client and server is defined here, kept
//! apart from engine logic so the protocol surface stays explicit. All wire
//! types serialize with camelCase field names for friendliness to non-Rust
//! clients; the unit tests at the bottom of this module pin the exact JSON
//! shapes, because changing one is a protocol break.
//!
//! Numeric safety: every `u64` that crosses the wire (sequence numbers,
//! HLC timestamps) stays below 2^53, so JavaScript clients can parse the
//! JSON without precision loss. See [`crate::hlc`] for the timestamp layout.
//!
//! ```
//! use conflux_core::{OpResult, RemoteEvent};
//! use serde_json::json;
//!
//! // Enums are internally tagged, so other languages can switch on one field.
//! assert_eq!(
//!     serde_json::to_value(OpResult::Applied { seq: 7 }).unwrap(),
//!     json!({ "kind": "applied", "seq": 7 }),
//! );
//! assert_eq!(
//!     serde_json::to_value(RemoteEvent::GenerationChanged { generation: 2 }).unwrap(),
//!     json!({ "type": "generationChanged", "generation": 2 }),
//! );
//! ```

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Identifies one record inside a workspace: a collection name plus the
/// record's id within that collection.
///
/// Keys order by collection, then id, so sorted key lists group by
/// collection.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordKey {
    /// The collection ("table") the record lives in.
    pub collection: String,
    /// The record's id, unique within its collection.
    pub id: String,
}

impl RecordKey {
    /// Build a key from anything string-like.
    ///
    /// ```
    /// use conflux_core::RecordKey;
    ///
    /// let key = RecordKey::new("tasks", "t1");
    /// assert_eq!(key.to_string(), "tasks/t1");
    /// ```
    pub fn new(collection: impl Into<String>, id: impl Into<String>) -> Self {
        Self {
            collection: collection.into(),
            id: id.into(),
        }
    }
}

/// Formats as `collection/id`. Meant for logs: ids may themselves contain
/// `/`, so the output is not a parseable encoding.
impl std::fmt::Display for RecordKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}/{}", self.collection, self.id)
    }
}

/// One version of a replicated record.
///
/// The payload is an arbitrary JSON value; Conflux makes no assumptions
/// about its shape beyond optional conventions (see [`crate::merge`]).
///
/// On the wire, `deleted` is omitted unless true and `seq` defaults to 0:
///
/// ```
/// use conflux_core::Record;
/// use serde_json::json;
///
/// let record: Record = serde_json::from_value(json!({
///     "collection": "tasks",
///     "id": "t1",
///     "data": { "title": "Ship it" },
///     "updatedAt": 1_024_000,
/// }))
/// .unwrap();
/// assert!(!record.deleted);
/// assert_eq!(record.seq, 0);
/// ```
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Record {
    /// The collection the record lives in.
    pub collection: String,
    /// The record's id within its collection.
    pub id: String,
    /// JSON payload; `Value::Null` on tombstones.
    pub data: Value,
    /// HLC timestamp of the write that produced this version.
    pub updated_at: u64,
    /// Tombstone marker: the record was deleted. Tombstones travel through
    /// the changefeed and snapshots are live-records-only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub deleted: bool,
    /// Changefeed position the server assigned to this version
    /// (0 = not yet acknowledged by a server).
    #[serde(default)]
    pub seq: u64,
}

impl Record {
    /// The record's identity (collection + id), cloned out of the record.
    pub fn key(&self) -> RecordKey {
        RecordKey::new(self.collection.clone(), self.id.clone())
    }

    /// A tombstone version of the given record: `deleted`, `null` payload,
    /// not yet acknowledged (`seq` 0).
    ///
    /// ```
    /// use conflux_core::Record;
    ///
    /// let gone = Record::tombstone("tasks", "t1", 42);
    /// assert!(gone.deleted && gone.data.is_null());
    /// ```
    pub fn tombstone(
        collection: impl Into<String>,
        id: impl Into<String>,
        updated_at: u64,
    ) -> Self {
        Self {
            collection: collection.into(),
            id: id.into(),
            data: Value::Null,
            updated_at,
            deleted: true,
            seq: 0,
        }
    }
}

/// What a queued local mutation does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum OpKind {
    /// Create the record or replace its payload.
    Put,
    /// Delete the record, leaving a tombstone server-side.
    Delete,
}

/// One local mutation as it travels to the server.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Operation {
    /// Idempotency key, generated by the client. Retrying after a lost
    /// response never re-applies: the server answers from its receipt.
    /// An op id is only interchangeable with its exact payload, so a queued
    /// op that has been sent once is frozen and never rewritten.
    pub op_id: String,
    /// The collection of the record being mutated.
    pub collection: String,
    /// The id of the record being mutated.
    pub id: String,
    /// Whether this is a put or a delete.
    pub kind: OpKind,
    /// `Some` for puts, `None` for deletes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
    /// HLC timestamp stamped when the user made the edit.
    pub updated_at: u64,
    /// The workspace generation this mutation was recorded under, stamped
    /// atomically with the mutation itself. After a server-side restore the
    /// engine rebases queued work per op (never on a meta transition), so
    /// pre-restore edits replay onto the restored workspace deliberately.
    pub generation: u64,
}

impl Operation {
    /// The identity of the record this op mutates.
    pub fn key(&self) -> RecordKey {
        RecordKey::new(self.collection.clone(), self.id.clone())
    }
}

/// A batch of operations pushed to the server.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PushRequest {
    /// Stable id of the pushing replica.
    pub client_id: String,
    /// The generation the client believes the workspace is at. A mismatch
    /// fences the whole request ([`crate::transport::TransportError::StaleGeneration`])
    /// before anything is applied.
    pub generation: u64,
    /// The ops to apply, in the order the user made them.
    pub ops: Vec<Operation>,
}

/// Per-op outcomes of a push. The request-level generation fence means a
/// response always refers to the generation the client sent.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PushResponse {
    /// The workspace generation the batch was applied under.
    pub generation: u64,
    /// One outcome per pushed op, in request order.
    pub outcomes: Vec<OpOutcome>,
}

/// The server's answer for one pushed op.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OpOutcome {
    /// The [`Operation::op_id`] this outcome answers.
    pub op_id: String,
    /// What the server did with the op.
    pub result: OpResult,
}

/// What the server did with one op. Every variant is a final
/// acknowledgement: the client removes the op from its outbox.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "kind")]
pub enum OpResult {
    /// Stored (possibly after a server-side merge) at this changefeed
    /// position. A replayed duplicate answers with its original position.
    Applied {
        /// The changefeed position of the stored version.
        seq: u64,
    },
    /// Acknowledged but not applied: the merge policy preferred existing
    /// state (an older LWW stamp, a put against a tombstone). The client
    /// drops the op and repairs its replica from a snapshot.
    Skipped {
        /// Human-readable explanation from the merge policy.
        reason: String,
    },
    /// Rejected by the server validator. The client archives the op into
    /// its local recovery log and never retries it; the queue keeps moving.
    Refused {
        /// Human-readable explanation from the validator.
        reason: String,
    },
}

/// Incremental catch-up request: changes after `since`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PullRequest {
    /// The replica's cursor: return versions with `seq` strictly greater.
    pub since: u64,
    /// Maximum number of rows in the page.
    pub limit: u32,
}

/// A page of the changefeed. The feed is compacted: it carries the latest
/// version of each record (tombstones included), ordered by `seq`, so cost
/// is proportional to what changed rather than to history length.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PullResponse {
    /// The workspace generation the page was read at. A value different
    /// from the replica's means the workspace was replaced; the page must
    /// be discarded in favor of a snapshot.
    pub generation: u64,
    /// Latest record versions with `seq > since`, ordered by `seq`.
    pub changes: Vec<Record>,
    /// The cursor to resume from; committed with the rows it describes.
    pub cursor: u64,
    /// Whether another page follows immediately.
    pub has_more: bool,
}

/// Full workspace state: live records only (no tombstones), plus the cursor
/// and generation they were read at.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotResponse {
    /// The workspace generation the snapshot belongs to.
    pub generation: u64,
    /// The changefeed high-water mark the snapshot includes: pulling from
    /// here continues exactly where the snapshot ends.
    pub cursor: u64,
    /// Every live record of the workspace.
    pub records: Vec<Record>,
}

/// Live invalidation events. Events only signal; data always flows through
/// the pull path, so missed or dropped events are recovered by the next
/// signal, reconnect, or the periodic reconcile.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "type")]
pub enum RemoteEvent {
    /// Synthesized by transports when the event stream (re)connects. The
    /// engine flushes and pulls immediately, so an outage heals the moment
    /// the server is back rather than a retry period later.
    Connected,
    /// The changefeed advanced to at least `seq`.
    Changed {
        /// The highest changefeed position the signalled write reached.
        seq: u64,
    },
    /// The workspace was replaced server-side (a restore); clients adopt it
    /// through a full snapshot.
    GenerationChanged {
        /// The workspace's new generation.
        generation: u64,
    },
}

/// Replica metadata persisted by the local store.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncMeta {
    /// Stable id of this replica, generated once by the store.
    pub client_id: String,
    /// Pull cursor: everything up to and including this seq is applied.
    pub since: u64,
    /// The workspace generation this replica mirrors.
    pub generation: u64,
}

/// Why a recovery entry was written.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RecoveryKind {
    /// The server validator refused these ops; they were unqueued so the
    /// engine keeps flowing, and their full payload is preserved here.
    Refused,
    /// The merge policy skipped these ops (e.g. a put lost to a tombstone).
    Skipped,
    /// Pre-restore work was rebased onto a restored workspace and replayed;
    /// `replaced` archives the restored rows the replay overlaid, so the
    /// replay never destroys the only copy of the state it replaces.
    RestoreReplay,
}

/// The quiet paper trail of autonomous recovery: whenever the engine
/// resolves trouble on its own instead of demanding the user's attention,
/// the full payload lands here. Local-only, never synced.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecoveryEntry {
    /// Wall-clock milliseconds when the entry was written.
    pub at_ms: u64,
    /// Why the entry was written.
    pub kind: RecoveryKind,
    /// Server-provided reason, when there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The ops that were refused, skipped, or replayed.
    pub ops: Vec<Operation>,
    /// RestoreReplay only: the restored rows the replay overlaid.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replaced: Vec<Record>,
}

#[cfg(test)]
mod tests {
    //! Wire-format pins. These shapes are the protocol (see PROTOCOL.md):
    //! a failure here means non-Rust clients and deployed peers would break.

    use super::*;
    use serde_json::json;

    fn put_op() -> Operation {
        Operation {
            op_id: "op-1".into(),
            collection: "tasks".into(),
            id: "t1".into(),
            kind: OpKind::Put,
            data: Some(json!({ "title": "x" })),
            updated_at: 1_024,
            generation: 3,
        }
    }

    #[test]
    fn record_is_camel_case_and_omits_false_deleted() {
        let record = Record {
            collection: "tasks".into(),
            id: "t1".into(),
            data: json!({ "title": "x" }),
            updated_at: 1_024,
            deleted: false,
            seq: 9,
        };
        assert_eq!(
            serde_json::to_value(&record).unwrap(),
            json!({
                "collection": "tasks",
                "id": "t1",
                "data": { "title": "x" },
                "updatedAt": 1_024,
                "seq": 9
            })
        );
    }

    #[test]
    fn tombstone_carries_deleted_and_null_data() {
        let wire = serde_json::to_value(Record::tombstone("tasks", "t1", 5)).unwrap();
        assert_eq!(
            wire,
            json!({
                "collection": "tasks",
                "id": "t1",
                "data": null,
                "updatedAt": 5,
                "deleted": true,
                "seq": 0
            })
        );
        let back: Record = serde_json::from_value(wire).unwrap();
        assert_eq!(back, Record::tombstone("tasks", "t1", 5));
    }

    #[test]
    fn record_requires_its_stamp() {
        // `deleted` and `seq` have defaults; the HLC stamp does not, since a
        // record without one cannot take part in LWW.
        let missing_stamp = json!({ "collection": "c", "id": "i", "data": {} });
        assert!(serde_json::from_value::<Record>(missing_stamp).is_err());
    }

    #[test]
    fn put_operation_shape_round_trips() {
        let wire = serde_json::to_value(put_op()).unwrap();
        assert_eq!(
            wire,
            json!({
                "opId": "op-1",
                "collection": "tasks",
                "id": "t1",
                "kind": "put",
                "data": { "title": "x" },
                "updatedAt": 1_024,
                "generation": 3
            })
        );
        assert_eq!(serde_json::from_value::<Operation>(wire).unwrap(), put_op());
    }

    #[test]
    fn delete_operation_omits_data() {
        let op = Operation {
            kind: OpKind::Delete,
            data: None,
            ..put_op()
        };
        let wire = serde_json::to_value(&op).unwrap();
        assert_eq!(wire["kind"], "delete");
        assert!(wire.get("data").is_none());
        assert_eq!(serde_json::from_value::<Operation>(wire).unwrap(), op);
    }

    #[test]
    fn null_payload_deserializes_like_an_absent_one() {
        // `"data": null` deserializes to `None`, exactly like an absent
        // field: a put of JSON null cannot be told apart from a put without
        // data on the wire. The server validator refuses the latter, so
        // null payloads are effectively reserved for tombstones.
        let mut wire = serde_json::to_value(put_op()).unwrap();
        wire["data"] = Value::Null;
        assert_eq!(
            serde_json::from_value::<Operation>(wire).unwrap().data,
            None
        );
    }

    #[test]
    fn op_results_are_tagged_by_kind() {
        let cases = [
            (
                OpResult::Applied { seq: 4 },
                json!({ "kind": "applied", "seq": 4 }),
            ),
            (
                OpResult::Skipped {
                    reason: "older".into(),
                },
                json!({ "kind": "skipped", "reason": "older" }),
            ),
            (
                OpResult::Refused {
                    reason: "too big".into(),
                },
                json!({ "kind": "refused", "reason": "too big" }),
            ),
        ];
        for (result, wire) in cases {
            assert_eq!(serde_json::to_value(&result).unwrap(), wire);
            assert_eq!(serde_json::from_value::<OpResult>(wire).unwrap(), result);
        }
    }

    #[test]
    fn unknown_result_kind_is_an_error_not_a_guess() {
        // A reply the client cannot understand must fail to parse, so the
        // transport reports a protocol error and the op stays queued.
        let unknown = json!({ "kind": "exploded", "seq": 1 });
        assert!(serde_json::from_value::<OpResult>(unknown).is_err());
    }

    #[test]
    fn remote_events_are_tagged_by_type() {
        let cases = [
            (RemoteEvent::Connected, json!({ "type": "connected" })),
            (
                RemoteEvent::Changed { seq: 12 },
                json!({ "type": "changed", "seq": 12 }),
            ),
            (
                RemoteEvent::GenerationChanged { generation: 2 },
                json!({ "type": "generationChanged", "generation": 2 }),
            ),
        ];
        for (event, wire) in cases {
            assert_eq!(serde_json::to_value(&event).unwrap(), wire);
            assert_eq!(serde_json::from_value::<RemoteEvent>(wire).unwrap(), event);
        }
    }

    #[test]
    fn push_and_pull_envelopes_are_camel_case() {
        let push = PushRequest {
            client_id: "replica-1".into(),
            generation: 2,
            ops: vec![],
        };
        assert_eq!(
            serde_json::to_value(&push).unwrap(),
            json!({ "clientId": "replica-1", "generation": 2, "ops": [] })
        );

        let outcome = OpOutcome {
            op_id: "op-1".into(),
            result: OpResult::Applied { seq: 1 },
        };
        assert_eq!(
            serde_json::to_value(&outcome).unwrap(),
            json!({ "opId": "op-1", "result": { "kind": "applied", "seq": 1 } })
        );

        let page = PullResponse {
            generation: 1,
            changes: vec![],
            cursor: 8,
            has_more: true,
        };
        assert_eq!(
            serde_json::to_value(&page).unwrap(),
            json!({ "generation": 1, "changes": [], "cursor": 8, "hasMore": true })
        );
    }

    #[test]
    fn recovery_entry_omits_empty_optionals() {
        let entry = RecoveryEntry {
            at_ms: 1,
            kind: RecoveryKind::RestoreReplay,
            reason: None,
            ops: vec![put_op()],
            replaced: vec![],
        };
        let wire = serde_json::to_value(&entry).unwrap();
        assert_eq!(wire["kind"], "restoreReplay");
        assert_eq!(wire["atMs"], 1);
        assert!(wire.get("reason").is_none());
        assert!(wire.get("replaced").is_none());
        // Stores persist entries as JSON, so the round trip must be exact.
        assert_eq!(
            serde_json::from_value::<RecoveryEntry>(wire).unwrap(),
            entry
        );
    }

    #[test]
    fn record_keys_order_by_collection_then_id() {
        let mut keys = [
            RecordKey::new("tasks", "b"),
            RecordKey::new("notes", "z"),
            RecordKey::new("tasks", "a"),
        ];
        keys.sort();
        let rendered: Vec<String> = keys.iter().map(ToString::to_string).collect();
        assert_eq!(rendered, ["notes/z", "tasks/a", "tasks/b"]);
    }

    #[test]
    fn keys_of_records_and_ops_agree() {
        let record = Record::tombstone("tasks", "t1", 1);
        assert_eq!(record.key(), put_op().key());
    }
}
