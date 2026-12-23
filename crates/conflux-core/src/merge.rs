//! Field-wise last-writer-wins merging.
//!
//! Whole-record LWW loses data when two replicas edit *different fields* of
//! the same record concurrently. Field-wise merge fixes that with one
//! convention: an object payload may carry a `_f` map of per-field HLC
//! clocks (field name to the stamp of its last change). Records without
//! `_f` are untouched by this module, so the convention is opt-in per
//! collection.
//!
//! The same pure function serves both sides: the server's
//! field-merge policy and the client's field-merge resolver, so a merge
//! computed locally agrees with the one the server will compute.
//!
//! # Properties worth knowing
//!
//! - **Shallow.** "Field" means a top-level key. A nested object is one
//!   value: concurrent edits inside it are whole-value LWW.
//! - **Order-independent when clocks differ.** Per field the merge keeps the
//!   larger clock, so replicas that receive the same clocked edits in any
//!   order agree. The two exceptions are equal clocks carrying different
//!   values and fields no clock names; both go to `incoming`, which makes
//!   the result depend on arrival order. HLC stamps make equal clocks from
//!   different replicas unlikely, not impossible.
//! - **Removal is an edit.** A clock with no value records that the field
//!   was removed at that time, so a removal can win or lose like any write.
//!   Removed-field clocks are kept forever (they are the field's tombstone).
//!
//! ```
//! use conflux_core::merge::{field_lww_merge, stamp_field_clocks};
//! use serde_json::json;
//!
//! // Both replicas start from the same version of a task.
//! let base = json!({ "title": "a", "status": "open", "_f": { "title": 10, "status": 10 } });
//!
//! // Replica 1 retitles it at time 20; replica 2 closes it at time 21.
//! let mut retitled = json!({ "title": "b", "status": "open" });
//! stamp_field_clocks(Some(&base), &mut retitled, 20);
//! let mut closed = json!({ "title": "a", "status": "done" });
//! stamp_field_clocks(Some(&base), &mut closed, 21);
//!
//! // Whichever arrives second, both edits survive.
//! let merged = field_lww_merge(&retitled, &closed).unwrap();
//! assert_eq!(merged, field_lww_merge(&closed, &retitled).unwrap());
//! assert_eq!(
//!     merged,
//!     json!({ "title": "b", "status": "done", "_f": { "title": 20, "status": 21 } })
//! );
//! ```

use serde_json::{Map, Value};
use std::collections::BTreeMap;

/// The payload key holding per-field clocks.
pub const FIELD_CLOCKS_KEY: &str = "_f";

/// The `_f` map of an object payload. Entries that are not unsigned
/// integers are dropped rather than rejected: a malformed clock degrades
/// that one field to "unclocked" instead of failing the whole merge.
fn clocks_of(obj: &Map<String, Value>) -> BTreeMap<String, u64> {
    let mut out = BTreeMap::new();
    if let Some(Value::Object(m)) = obj.get(FIELD_CLOCKS_KEY) {
        for (k, v) in m {
            if let Some(ts) = v.as_u64() {
                out.insert(k.clone(), ts);
            }
        }
    }
    out
}

/// Merge `incoming` into `existing`, field by field. For every field named
/// by either clock map, the side with the newer clock supplies the value
/// (absence included: a newer clock with no value means the field was
/// removed). Ties go to `incoming`. Fields no clock names are taken from
/// `incoming` when present, otherwise kept.
///
/// Returns `None` when either payload is not an object or neither carries
/// `_f` clocks; callers should fall back to whole-record policy.
pub fn field_lww_merge(existing: &Value, incoming: &Value) -> Option<Value> {
    let (Value::Object(e), Value::Object(i)) = (existing, incoming) else {
        return None;
    };
    let e_clocks = clocks_of(e);
    let i_clocks = clocks_of(i);
    if e_clocks.is_empty() && i_clocks.is_empty() {
        return None;
    }

    let mut merged = Map::new();
    let mut merged_clocks: BTreeMap<String, u64> = BTreeMap::new();

    // Every field either side knows about: present values AND clock-only
    // entries (a clock without a value is a recorded removal).
    let mut fields: Vec<&String> = e
        .keys()
        .chain(i.keys())
        .chain(e_clocks.keys())
        .chain(i_clocks.keys())
        .filter(|k| k.as_str() != FIELD_CLOCKS_KEY)
        .collect();
    fields.sort();
    fields.dedup();

    for field in fields {
        let ec = e_clocks.get(field).copied();
        let ic = i_clocks.get(field).copied();
        let (value, clock) = match (ec, ic) {
            // Both sides have a clock: newer wins; ties go to incoming.
            (Some(ec), Some(ic)) => {
                if ic >= ec {
                    (i.get(field), ic.max(ec))
                } else {
                    (e.get(field), ec)
                }
            }
            (None, Some(ic)) => (i.get(field), ic),
            (Some(ec), None) => (e.get(field), ec),
            // Unclocked on both sides: incoming wins when present.
            (None, None) => {
                if let Some(v) = i.get(field) {
                    merged.insert(field.clone(), v.clone());
                } else if let Some(v) = e.get(field) {
                    merged.insert(field.clone(), v.clone());
                }
                continue;
            }
        };
        // `value` is `None` when the winning side removed the field: the
        // value is dropped but its clock is kept, so the removal keeps
        // winning against older writes that arrive later.
        if let Some(v) = value {
            merged.insert(field.clone(), v.clone());
        }
        merged_clocks.insert(field.clone(), clock);
    }

    if !merged_clocks.is_empty() {
        let clocks: Map<String, Value> = merged_clocks
            .into_iter()
            .map(|(k, v)| (k, Value::from(v)))
            .collect();
        merged.insert(FIELD_CLOCKS_KEY.to_string(), Value::Object(clocks));
    }
    Some(Value::Object(merged))
}

/// Stamp `_f` clocks onto `next` before queueing a put: fields that changed
/// (or disappeared) relative to `previous` get the fresh stamp `now`;
/// unchanged fields carry their previous clock forward. "Unchanged"
/// includes a field that was already absent: a removal keeps the stamp of
/// the edit that made it, so later edits to other fields do not re-assert
/// it. With no previous version, every field is stamped `now`. No-op when
/// `next` is not an object.
///
/// Any `_f` map already present in `next` is replaced: clocks are derived
/// from the diff against `previous`, never taken from the caller.
///
/// ```
/// use conflux_core::merge::stamp_field_clocks;
/// use serde_json::json;
///
/// let previous = json!({ "title": "a", "note": "n", "_f": { "title": 3, "note": 4 } });
/// let mut next = json!({ "title": "b" }); // retitled, note removed
/// stamp_field_clocks(Some(&previous), &mut next, 9);
/// assert_eq!(next, json!({ "title": "b", "_f": { "title": 9, "note": 9 } }));
/// ```
pub fn stamp_field_clocks(previous: Option<&Value>, next: &mut Value, now: u64) {
    let Value::Object(next_obj) = next else {
        return;
    };
    let prev_obj = match previous {
        Some(Value::Object(p)) => Some(p),
        _ => None,
    };
    let prev_clocks = prev_obj.map(clocks_of).unwrap_or_default();

    let mut clocks: BTreeMap<String, u64> = BTreeMap::new();
    for (field, value) in next_obj.iter() {
        if field == FIELD_CLOCKS_KEY {
            continue;
        }
        let unchanged = prev_obj.is_some_and(|p| p.get(field) == Some(value));
        if unchanged {
            clocks.insert(
                field.clone(),
                prev_clocks.get(field).copied().unwrap_or(now),
            );
        } else {
            clocks.insert(field.clone(), now);
        }
    }
    // Fields absent from `next`. Two different situations look alike here:
    // a field this edit removes (present before: stamp the removal `now`)
    // and a field that was already gone (only its clock remains: the
    // removal happened earlier and keeps the stamp it got then). Stamping
    // the second kind `now` would let an edit to some other field override
    // a concurrent re-add of this one.
    if let Some(p) = prev_obj {
        for field in p.keys().chain(prev_clocks.keys()) {
            if field == FIELD_CLOCKS_KEY || next_obj.contains_key(field) {
                continue;
            }
            let removed_at = if p.contains_key(field) {
                now
            } else {
                prev_clocks.get(field).copied().unwrap_or(now)
            };
            clocks.insert(field.clone(), removed_at);
        }
    }

    let clocks: Map<String, Value> = clocks
        .into_iter()
        .map(|(k, v)| (k, Value::from(v)))
        .collect();
    next_obj.insert(FIELD_CLOCKS_KEY.to_string(), Value::Object(clocks));
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn concurrent_edits_to_different_fields_both_survive() {
        let base = json!({"title": "a", "status": "open", "_f": {"title": 10, "status": 10}});
        let mut left = json!({"title": "LEFT", "status": "open"});
        stamp_field_clocks(Some(&base), &mut left, 20);
        let mut right = json!({"title": "a", "status": "done"});
        stamp_field_clocks(Some(&base), &mut right, 21);

        // Server applies left, then merges right into it.
        let merged = field_lww_merge(&left, &right).expect("merges");
        assert_eq!(merged["title"], "LEFT");
        assert_eq!(merged["status"], "done");
        // And in the opposite arrival order the result agrees.
        let merged2 = field_lww_merge(&right, &left).expect("merges");
        assert_eq!(merged2["title"], "LEFT");
        assert_eq!(merged2["status"], "done");
    }

    #[test]
    fn newer_clock_wins_per_field() {
        let a = json!({"x": 1, "_f": {"x": 30}});
        let b = json!({"x": 2, "_f": {"x": 20}});
        let merged = field_lww_merge(&a, &b).expect("merges");
        assert_eq!(merged["x"], 1);
        assert_eq!(merged["_f"]["x"], 30);
    }

    #[test]
    fn field_removal_propagates_with_newer_clock() {
        let base = json!({"x": 1, "note": "n", "_f": {"x": 10, "note": 10}});
        let mut removal = json!({"x": 1});
        stamp_field_clocks(Some(&base), &mut removal, 50);
        let merged = field_lww_merge(&base, &removal).expect("merges");
        assert!(merged.get("note").is_none());
        assert_eq!(merged["_f"]["note"], 50);
    }

    #[test]
    fn unclocked_payloads_fall_back() {
        assert!(field_lww_merge(&json!({"a": 1}), &json!({"a": 2})).is_none());
        assert!(field_lww_merge(&json!("str"), &json!({"a": 2, "_f": {"a": 1}})).is_none());
    }

    #[test]
    fn stamping_without_previous_stamps_everything() {
        let mut v = json!({"a": 1, "b": 2});
        stamp_field_clocks(None, &mut v, 7);
        assert_eq!(v["_f"], json!({"a": 7, "b": 7}));
    }

    #[test]
    fn unchanged_fields_carry_their_clock_forward() {
        let prev = json!({"a": 1, "b": 2, "_f": {"a": 3, "b": 4}});
        let mut next = json!({"a": 1, "b": 99});
        stamp_field_clocks(Some(&prev), &mut next, 10);
        assert_eq!(next["_f"]["a"], 3);
        assert_eq!(next["_f"]["b"], 10);
    }

    // ----- field_lww_merge: the decision table --------------------------

    #[test]
    fn equal_clocks_go_to_incoming() {
        let existing = json!({"x": "old", "_f": {"x": 5}});
        let incoming = json!({"x": "new", "_f": {"x": 5}});
        let merged = field_lww_merge(&existing, &incoming).expect("merges");
        assert_eq!(merged["x"], "new");
        assert_eq!(merged["_f"]["x"], 5);
    }

    #[test]
    fn a_clock_on_one_side_only_beats_an_unclocked_value() {
        // Incoming is clocked, existing is not: incoming wins.
        let merged =
            field_lww_merge(&json!({"x": "plain"}), &json!({"x": "c", "_f": {"x": 1}})).unwrap();
        assert_eq!(merged, json!({"x": "c", "_f": {"x": 1}}));

        // Existing is clocked, incoming is not: existing is kept even though
        // incoming carries a value for the field.
        let merged =
            field_lww_merge(&json!({"x": "c", "_f": {"x": 1}}), &json!({"x": "plain"})).unwrap();
        assert_eq!(merged, json!({"x": "c", "_f": {"x": 1}}));
    }

    #[test]
    fn fields_no_clock_names_prefer_incoming_and_survive_absence() {
        let existing = json!({"clocked": 1, "both": "e", "only_e": "kept", "_f": {"clocked": 1}});
        let incoming = json!({"clocked": 1, "both": "i", "only_i": "added", "_f": {"clocked": 1}});
        let merged = field_lww_merge(&existing, &incoming).expect("merges");
        assert_eq!(merged["both"], "i");
        assert_eq!(merged["only_e"], "kept");
        assert_eq!(merged["only_i"], "added");
        // Unclocked fields stay unclocked.
        assert_eq!(merged["_f"], json!({"clocked": 1}));
    }

    #[test]
    fn merging_a_payload_with_itself_changes_nothing() {
        let v = json!({"a": 1, "b": [1, 2], "_f": {"a": 3, "b": 4, "gone": 9}});
        assert_eq!(field_lww_merge(&v, &v), Some(v));
    }

    #[test]
    fn a_removal_loses_to_a_newer_write_of_the_same_field() {
        let base = json!({"x": 1, "note": "n", "_f": {"x": 10, "note": 10}});
        let mut removal = json!({"x": 1});
        stamp_field_clocks(Some(&base), &mut removal, 20);
        let mut rewrite = json!({"x": 1, "note": "rewritten"});
        stamp_field_clocks(Some(&base), &mut rewrite, 30);

        for merged in [
            field_lww_merge(&removal, &rewrite).unwrap(),
            field_lww_merge(&rewrite, &removal).unwrap(),
        ] {
            assert_eq!(merged["note"], "rewritten");
            assert_eq!(merged["_f"]["note"], 30);
        }
    }

    #[test]
    fn nested_objects_are_single_values() {
        let base = json!({"meta": {"a": 1, "b": 1}, "_f": {"meta": 10}});
        let mut left = json!({"meta": {"a": 2, "b": 1}});
        stamp_field_clocks(Some(&base), &mut left, 20);
        let mut right = json!({"meta": {"a": 1, "b": 2}});
        stamp_field_clocks(Some(&base), &mut right, 21);
        // No deep merge: the newer whole value wins, the other edit is lost.
        let merged = field_lww_merge(&left, &right).unwrap();
        assert_eq!(merged["meta"], json!({"a": 1, "b": 2}));
    }

    #[test]
    fn malformed_clocks_degrade_to_unclocked() {
        // A non-numeric clock entry is ignored for that field only.
        let existing = json!({"x": "e", "y": "e", "_f": {"x": "soon", "y": 7}});
        let incoming = json!({"x": "i", "y": "i", "_f": {"y": 3}});
        let merged = field_lww_merge(&existing, &incoming).expect("merges");
        assert_eq!(merged["x"], "i"); // unclocked on both sides: incoming
        assert_eq!(merged["y"], "e"); // properly clocked: newer wins

        // A `_f` that is not an object carries no clocks at all.
        assert!(field_lww_merge(&json!({"a": 1, "_f": 5}), &json!({"a": 2})).is_none());
    }

    #[test]
    fn non_object_payloads_fall_back_on_either_side() {
        let clocked = json!({"a": 1, "_f": {"a": 1}});
        for other in [json!(null), json!(3), json!([1, 2]), json!("s")] {
            assert!(field_lww_merge(&clocked, &other).is_none());
            assert!(field_lww_merge(&other, &clocked).is_none());
        }
    }

    /// Every ordering of `items`.
    fn permutations<T: Clone>(items: &[T]) -> Vec<Vec<T>> {
        if items.len() <= 1 {
            return vec![items.to_vec()];
        }
        let mut out = Vec::new();
        for i in 0..items.len() {
            let mut rest = items.to_vec();
            let head = rest.remove(i);
            for mut tail in permutations(&rest) {
                tail.insert(0, head.clone());
                out.push(tail);
            }
        }
        out
    }

    #[test]
    fn distinctly_clocked_edits_converge_in_every_arrival_order() {
        // The convergence argument for field merge: with distinct clocks the
        // merge is a per-field max, so arrival order cannot matter.
        let base = json!({"a": 1, "b": 2, "c": 3, "_f": {"a": 10, "b": 10, "c": 10}});
        let edit = |next: Value, now: u64| {
            let mut next = next;
            stamp_field_clocks(Some(&base), &mut next, now);
            next
        };
        let edits = [
            edit(json!({"a": "x", "b": 2, "c": 3}), 20), // writes a
            edit(json!({"a": 1, "b": "y", "c": 3}), 21), // writes b
            edit(json!({"a": 1, "b": 2}), 22),           // removes c
            edit(json!({"a": "z", "b": 2, "c": 3}), 23), // writes a again, later
        ];
        let expected = json!({"a": "z", "b": "y", "_f": {"a": 23, "b": 21, "c": 22}});

        let orders = permutations(&edits);
        assert_eq!(orders.len(), 24);
        for order in orders {
            let merged = order.iter().fold(base.clone(), |acc, incoming| {
                field_lww_merge(&acc, incoming).expect("merges")
            });
            assert_eq!(merged, expected);
        }
    }

    // ----- stamp_field_clocks -------------------------------------------

    #[test]
    fn stamping_leaves_non_objects_alone() {
        for original in [json!(null), json!(7), json!("text"), json!([1, 2])] {
            let mut v = original.clone();
            stamp_field_clocks(Some(&json!({"a": 1})), &mut v, 9);
            assert_eq!(v, original);
        }
    }

    #[test]
    fn stamping_replaces_caller_supplied_clocks() {
        // An app that round-trips a record (reads it, edits it, writes it
        // back with the old `_f` still attached) must not smuggle stale or
        // forged clocks in.
        let prev = json!({"a": 1, "b": 2, "_f": {"a": 3, "b": 4}});
        let mut next = json!({"a": 1, "b": 5, "_f": {"a": 999, "b": 999, "ghost": 999}});
        stamp_field_clocks(Some(&prev), &mut next, 10);
        assert_eq!(next["_f"], json!({"a": 3, "b": 10}));
    }

    #[test]
    fn stamping_against_an_unclocked_or_non_object_previous() {
        // Previous exists but has no clocks: unchanged fields have nothing
        // to carry forward, so they are stamped now.
        let mut next = json!({"a": 1, "b": 2});
        stamp_field_clocks(Some(&json!({"a": 1, "b": 0})), &mut next, 8);
        assert_eq!(next["_f"], json!({"a": 8, "b": 8}));

        // Previous is not an object: same as no previous at all.
        let mut next = json!({"a": 1});
        stamp_field_clocks(Some(&json!("legacy")), &mut next, 8);
        assert_eq!(next["_f"], json!({"a": 8}));
    }

    /// Replica X: starts from `{a, note}`, removes `note` at 5, then makes an
    /// unrelated edit to `a` at 9. Returns the version after each step.
    fn remove_note_then_edit_a() -> (Value, Value) {
        let v1 = json!({"a": 1, "note": "n", "_f": {"a": 1, "note": 1}});
        let mut removed = json!({"a": 1});
        stamp_field_clocks(Some(&v1), &mut removed, 5);
        let mut edited = json!({"a": 2});
        stamp_field_clocks(Some(&removed), &mut edited, 9);
        (removed, edited)
    }

    #[test]
    fn a_removal_is_remembered_across_later_edits() {
        let (_, edited) = remove_note_then_edit_a();
        // The removal clock outlives the edit that made it, so a write of
        // `note` from before the removal can never resurrect the field.
        let stale = json!({"a": 1, "note": "old", "_f": {"a": 1, "note": 2}});
        for merged in [
            field_lww_merge(&edited, &stale).unwrap(),
            field_lww_merge(&stale, &edited).unwrap(),
        ] {
            assert!(merged.get("note").is_none());
            assert_eq!(merged["a"], 2);
        }
    }

    #[test]
    fn an_unrelated_edit_does_not_reassert_an_earlier_removal() {
        // X removed `note` at 5. Y, having seen the removal, writes `note`
        // again at 7. X then edits only `a` at 9. X never touched `note`
        // after 5, so Y's newer write must survive: an absent field is
        // "unchanged", not "removed just now".
        let (removed, edited) = remove_note_then_edit_a();
        assert_eq!(edited["_f"]["note"], removed["_f"]["note"]);

        let mut readded = json!({"a": 1, "note": "back"});
        stamp_field_clocks(Some(&removed), &mut readded, 7);
        let merged = field_lww_merge(&readded, &edited).unwrap();
        assert_eq!(merged["note"], "back");
    }
}
