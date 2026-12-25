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

/// The deepest a payload may nest arrays and objects inside one another.
/// A scalar has depth 0, `{}` and `[]` have depth 1, `{"a": [1]}` has
/// depth 2.
///
/// The bound exists because JSON parsers stop at some depth (`serde_json`
/// at 128 levels for a whole document) and a payload always travels and
/// rests inside other JSON: a push, a pull page, a snapshot, a recovery
/// entry. A payload deeper than the parser allows can be written and then
/// never read back, by the store that holds it or by the replicas it is
/// sent to. One limit that every part enforces keeps such a payload from
/// getting in: a server refuses the op, and the client engine refuses the
/// write.
pub const MAX_PAYLOAD_DEPTH: usize = 100;

/// Whether `value` nests arrays and objects more than `max` levels deep.
/// See [`MAX_PAYLOAD_DEPTH`] for how depth is counted.
///
/// Walks the value with a stack of its own, so a value nested deeper than
/// the call stack could follow is measured like any other.
///
/// ```
/// use conflux_core::types::nests_deeper_than;
/// use serde_json::json;
///
/// assert!(!nests_deeper_than(&json!("flat"), 0));
/// assert!(!nests_deeper_than(&json!({ "tags": ["a", "b"] }), 2));
/// assert!(nests_deeper_than(&json!({ "tags": ["a", "b"] }), 1));
/// ```
pub fn nests_deeper_than(value: &Value, max: usize) -> bool {
    // Each entry is a value and the number of containers around it.
    let mut open: Vec<(&Value, usize)> = vec![(value, 0)];
    while let Some((value, around)) = open.pop() {
        let depth = around + 1;
        match value {
            Value::Array(items) => {
                if depth > max {
                    return true;
                }
                open.extend(items.iter().map(|item| (item, depth)));
            }
            Value::Object(fields) => {
                if depth > max {
                    return true;
                }
                open.extend(fields.values().map(|field| (field, depth)));
            }
            _ => {}
        }
    }
    false
}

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

/// One page of a snapshot that is read in pages (`GET /v1/snapshot?after=`).
///
/// A workspace can be far larger than one response ought to be. Read in
/// pages it comes as the live records of the changefeed in `seq` order, a
/// bounded amount at a time. The pages are not one instant: records can
/// change while they are being read. What makes the result sound is the
/// `cursor` of the **first** page, which was taken before any record was
/// read. Every record a client ends up holding is at least as new as that
/// position, so catching up from it through the changefeed, which also
/// brings the deletions made meanwhile, leaves the client exactly where
/// the server is.
///
/// A client therefore:
///
/// 1. asks for the page after `0` and keeps its `cursor` and `generation`;
/// 2. while the page says `has_more` and its `next` is below that cursor,
///    asks for the page after `next`, keeping the latest version of each
///    record. A page with another `generation` means the workspace was
///    replaced under way: start over;
/// 3. unless the first page was the only one, applies the changefeed from
///    the kept cursor to its end.
///
/// A first page that says `has_more: false` is the whole workspace, exact
/// as of its `cursor`, and step 3 has nothing to do. A reply in the older
/// single-response form ([`SnapshotResponse`]) reads as exactly that,
/// since both of the fields it lacks default to "no more".
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SnapshotPage {
    /// The workspace generation the page was read at.
    pub generation: u64,
    /// On the first page, the changefeed position to catch up from once
    /// every page has been read. Later pages carry the position at the
    /// time they were read, which a client has no use for.
    pub cursor: u64,
    /// The live records this page covers, in `seq` order. May be empty
    /// while `has_more` is set (a stretch of the feed that held only
    /// deletions).
    pub records: Vec<Record>,
    /// Whether the changefeed went on past `next` when the page was read.
    #[serde(default)]
    pub has_more: bool,
    /// Where the next page starts: the value to pass as `after`.
    #[serde(default)]
    pub next: u64,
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
    /// The server validator refused these ops, or the client could not
    /// send them at all (too large for any push, or nested too deep); they
    /// were unqueued so the engine keeps flowing, and their full payload
    /// is preserved here.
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

    // ----- payload depth -----

    /// A payload nested exactly `depth` levels, arrays and objects in
    /// turn.
    fn nested(depth: usize) -> Value {
        // Built by moving, not with `json!`: the macro copies what it is
        // given, one stack frame per level.
        let mut value = json!("leaf");
        for level in 0..depth {
            value = if level % 2 == 0 {
                Value::Array(vec![value])
            } else {
                Value::Object([("in".to_string(), value)].into_iter().collect())
            };
        }
        value
    }

    #[test]
    fn depth_counts_the_containers_around_the_innermost_value() {
        for scalar in [json!(null), json!(7), json!("text"), json!(true)] {
            assert!(!nests_deeper_than(&scalar, 0));
        }
        for empty in [json!({}), json!([])] {
            assert!(nests_deeper_than(&empty, 0));
            assert!(!nests_deeper_than(&empty, 1));
        }
        for depth in 1..=6 {
            assert!(nests_deeper_than(&nested(depth), depth - 1));
            assert!(!nests_deeper_than(&nested(depth), depth));
        }
        // The deepest branch decides, wherever it sits.
        let lopsided = json!({ "a": 1, "b": [[["deep"]]], "c": { "d": 2 } });
        assert!(nests_deeper_than(&lopsided, 3));
        assert!(!nests_deeper_than(&lopsided, 4));
    }

    #[test]
    fn a_value_nested_deeper_than_the_call_stack_is_still_measured() {
        let abyss = nested(200_000);
        assert!(nests_deeper_than(&abyss, MAX_PAYLOAD_DEPTH));
        assert!(!nests_deeper_than(&abyss, 200_000));
        // Dropping it would recurse once per level.
        std::mem::forget(abyss);
    }

    #[test]
    fn a_payload_at_the_depth_limit_can_be_read_back_from_every_envelope() {
        // The point of the limit: whatever carries a conforming payload
        // can be parsed again, as text, by the same JSON library.
        let data = nested(MAX_PAYLOAD_DEPTH);
        let op = Operation {
            data: Some(data.clone()),
            ..put_op()
        };
        let record = Record {
            collection: "tasks".into(),
            id: "t1".into(),
            data,
            updated_at: 1024,
            deleted: false,
            seq: 1,
        };

        fn survives<T: Serialize + serde::de::DeserializeOwned>(value: &T) {
            let text = serde_json::to_string(value).unwrap();
            let read_back: T = serde_json::from_str(&text).expect("parses");
            assert_eq!(serde_json::to_string(&read_back).unwrap(), text);
        }
        survives(&PushRequest {
            client_id: "c".into(),
            generation: 1,
            ops: vec![op.clone()],
        });
        survives(&PullResponse {
            generation: 1,
            changes: vec![record.clone()],
            cursor: 1,
            has_more: false,
        });
        survives(&SnapshotResponse {
            generation: 1,
            cursor: 1,
            records: vec![record.clone()],
        });
        survives(&RecoveryEntry {
            at_ms: 1,
            kind: RecoveryKind::RestoreReplay,
            reason: None,
            ops: vec![op],
            replaced: vec![record],
        });
    }
}
