//! Field-level writes: change some fields of a record, leave the rest.
//!
//! [`SyncHandle::put`](crate::SyncHandle::put) writes the payload the caller
//! hands over, whole. That is exactly right when the caller made the
//! payload, and a trap when the caller has been *holding* it: a form the
//! user opened a minute ago, a shape on a canvas. If another replica's
//! change to the record has arrived in the meantime, putting the held copy
//! back writes the old values of every field over it.
//!
//! In a field-merged collection the damage outlives the local replica. The
//! engine stamps field clocks by comparing a put against what the replica
//! shows when the put is captured, so the stale fields look like fresh
//! edits, get the newest clocks, and win on the server too. The other
//! replica's edit is gone everywhere, with no conflict ever reported.
//!
//! A [`Patch`] names only the fields the user changed. The engine applies
//! it to the record the replica holds at the moment of capture, inside the
//! task that owns all replica writes, so nothing can slip in between the
//! read and the write. Fields the patch does not name keep their values and
//! their clocks. That holds for a record that has no clocks yet, too: its
//! untouched fields are dated by the version they came from, not by the
//! patch, so two replicas that each make the first patch to a different
//! field keep both, and a stale copy of a field never overwrites a newer
//! one.
//!
//! ```
//! use conflux_client::{MemoryStore, Patch, SyncEngine};
//! use conflux_server::{LoopbackTransport, MemoryServerStore, SyncCore};
//! use serde_json::json;
//! use std::sync::Arc;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let server = Arc::new(SyncCore::new(MemoryServerStore::new()));
//! let sync = SyncEngine::builder()
//!     .store(MemoryStore::new())
//!     .transport(LoopbackTransport::new(server, "demo"))
//!     .spawn()
//!     .await?;
//!
//! sync.put("tasks", "t1", json!({ "title": "Ship it", "draft": true })).await?;
//!
//! let changes = Patch::new().set("done", json!(true)).remove("draft");
//! assert!(sync.patch("tasks", "t1", changes).await?);
//! let task = sync.get("tasks", "t1").await?.expect("still there");
//! assert_eq!(task.data, json!({ "title": "Ship it", "done": true }));
//!
//! // Nothing to change, nothing queued.
//! let same = Patch::new().set("done", json!(true));
//! assert!(!sync.patch("tasks", "t1", same).await?);
//! // A patch edits a record; it never creates one.
//! let orphan = Patch::new().set("done", json!(true));
//! assert!(!sync.patch("tasks", "no-such-task", orphan).await?);
//! # sync.shutdown().await;
//! # Ok(())
//! # }
//! ```
//!
//! On the wire a patch is an ordinary put of the resulting payload: the
//! protocol knows nothing of patches, and a server needs no support for
//! them.

use conflux_core::merge::FIELD_CLOCKS_KEY;
use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// The changes one [`SyncHandle::patch`](crate::SyncHandle::patch) makes to
/// a record: top-level fields to set, and top-level fields to remove.
///
/// ```
/// use conflux_client::Patch;
/// use serde_json::{json, Value};
///
/// let patch = Patch::new()
///     .set("status", json!("done"))
///     .set("due", Value::Null) // null is a value like any other...
///     .remove("draft"); // ...and removing a field is not setting it to null
/// assert!(!patch.is_empty());
/// ```
///
/// A field named twice keeps the last instruction given for it. Like the
/// field merge it serves, a patch is shallow: a nested object is one value,
/// replaced whole.
///
/// The reserved `_f` member, where a field-merged record keeps its clocks,
/// cannot be patched. Naming it is ignored.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Patch {
    /// `Some` sets the field to the value; `None` removes the field.
    changes: BTreeMap<String, Option<Value>>,
}

impl Patch {
    /// A patch that changes nothing yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set `field` to `value`, adding the field if the record lacks it.
    pub fn set(mut self, field: impl Into<String>, value: Value) -> Self {
        self.change(field.into(), Some(value));
        self
    }

    /// Remove `field` from the record.
    pub fn remove(mut self, field: impl Into<String>) -> Self {
        self.change(field.into(), None);
        self
    }

    /// Whether the patch names no field at all.
    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }

    fn change(&mut self, field: String, to: Option<Value>) {
        if field != FIELD_CLOCKS_KEY {
            self.changes.insert(field, to);
        }
    }

    /// Apply the patch to a record's fields. Returns whether any field now
    /// differs: setting a field to the value it already has, or removing
    /// one that is not there, is not a change.
    pub(crate) fn apply(&self, fields: &mut Map<String, Value>) -> bool {
        let mut changed = false;
        for (field, to) in &self.changes {
            match to {
                Some(value) => {
                    if fields.get(field) != Some(value) {
                        fields.insert(field.clone(), value.clone());
                        changed = true;
                    }
                }
                None => changed |= fields.remove(field).is_some(),
            }
        }
        changed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fields(value: Value) -> Map<String, Value> {
        value.as_object().expect("an object").clone()
    }

    #[test]
    fn a_patch_sets_and_removes_only_the_fields_it_names() {
        let mut record = fields(json!({ "title": "a", "note": "n", "draft": true }));
        let changed = Patch::new()
            .set("title", json!("b"))
            .set("tags", json!(["x"]))
            .remove("draft")
            .apply(&mut record);
        assert!(changed);
        assert_eq!(
            Value::Object(record),
            json!({ "title": "b", "note": "n", "tags": ["x"] })
        );
    }

    #[test]
    fn a_patch_that_would_leave_every_field_as_it_is_reports_no_change() {
        let before = fields(json!({ "title": "a", "due": null }));
        let mut record = before.clone();
        let same = Patch::new()
            .set("title", json!("a"))
            .set("due", Value::Null)
            .remove("never-there");
        assert!(!same.apply(&mut record));
        assert!(!Patch::new().apply(&mut record));
        assert_eq!(record, before);
    }

    #[test]
    fn null_is_a_value_and_a_removal_is_not_a_null() {
        let mut record = fields(json!({ "due": "friday", "owner": "sam" }));
        assert!(Patch::new()
            .set("due", Value::Null)
            .remove("owner")
            .apply(&mut record));
        assert_eq!(Value::Object(record.clone()), json!({ "due": null }));
        // Setting an absent field to null adds it: that is a change.
        assert!(Patch::new().set("owner", Value::Null).apply(&mut record));
        assert_eq!(Value::Object(record), json!({ "due": null, "owner": null }));
    }

    #[test]
    fn the_last_instruction_for_a_field_is_the_one_that_counts() {
        let mut record = fields(json!({ "title": "a" }));
        let patch = Patch::new()
            .remove("title")
            .set("title", json!("b"))
            .set("note", json!("n"))
            .remove("note");
        assert!(patch.apply(&mut record));
        assert_eq!(Value::Object(record), json!({ "title": "b" }));
    }

    #[test]
    fn the_reserved_clock_member_cannot_be_named() {
        let clocks = json!({ "title": 7 });
        let mut record = fields(json!({ "title": "a", "_f": clocks }));
        let patch = Patch::new().set("_f", json!({ "title": 999 }));
        assert!(patch.is_empty());
        assert!(!patch.apply(&mut record));
        assert!(Patch::new().remove("_f").is_empty());
        assert_eq!(record["_f"], clocks);
    }

    #[test]
    fn a_nested_object_is_replaced_whole() {
        let mut record = fields(json!({ "size": { "w": 1, "h": 2 } }));
        assert!(Patch::new()
            .set("size", json!({ "w": 3 }))
            .apply(&mut record));
        assert_eq!(Value::Object(record), json!({ "size": { "w": 3 } }));
    }
}
