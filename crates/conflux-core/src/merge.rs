//! Field-wise last-writer-wins merging.
//!
//! Whole-record LWW loses data when two replicas edit *different fields* of
//! the same record concurrently. Field-wise merge fixes that with one
//! convention: an object payload may carry a `_f` map of per-field HLC
//! clocks (field name to the stamp of its last change). Two payloads
//! without `_f` are left to the whole-record policy, so the convention is
//! opt-in per collection.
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
//! - **A payload without clocks is a whole-record write.** It was written
//!   in one piece at its version's stamp, so that stamp is the clock of
//!   every field in it, and of the absence of every field not in it. The
//!   functions that are told the stamps ([`field_lww_merge_at`],
//!   [`stamp_field_clocks_at`]) read it that way, which is what keeps a
//!   collection sound while some of its records, or some of its replicas,
//!   do not use clocks yet: a field one replica merely carried along never
//!   beats a newer write of that field, clocked or not. The functions
//!   without stamps cannot know when such a payload was written and treat
//!   its fields as never clocked.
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

/// The clock of a field that a write carried along without changing, when
/// nothing says when the field was last written. Lower than any real stamp,
/// so the field loses to every write that did change it.
const UNSTAMPED: u64 = 0;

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
///
/// This form knows the payloads only. When the stamps of the two versions
/// are at hand, use [`field_lww_merge_at`], which can also place a payload
/// that has no clocks.
pub fn field_lww_merge(existing: &Value, incoming: &Value) -> Option<Value> {
    merge_fields(existing, None, incoming, None)
}

/// [`field_lww_merge`] for two versions whose stamps are known: `existing`
/// was written at `existing_at` and `incoming` at `incoming_at` (the
/// `updated_at` of the record and of the op).
///
/// The difference is in how a payload without clocks is read. It is a
/// whole-record write, so each of its fields, and the absence of every
/// field it does not have, carries the stamp of its version. A field that
/// `incoming` only carried along therefore loses to a newer `existing`
/// written without clocks, and a newer whole-record write replaces older
/// clocked fields, where the form without stamps would let whichever side
/// has a clock win. The result names a clock for every field it compared,
/// so it is read the same way from then on.
///
/// Returns `None` in the same cases, and for two payloads that both carry
/// clocks the two forms agree.
///
/// ```
/// use conflux_core::merge::field_lww_merge_at;
/// use serde_json::json;
///
/// // Stored at time 30 by a replica that does not use clocks.
/// let existing = json!({ "title": "base", "note": "newer" });
/// // A replica that last saw the record as of time 10 retitles it at 40.
/// // It did not touch `note`, which keeps the clock of what it had seen.
/// let incoming = json!({ "title": "mine", "note": "older", "_f": { "title": 40, "note": 10 } });
///
/// let merged = field_lww_merge_at(&existing, 30, &incoming, 40).unwrap();
/// assert_eq!(
///     merged,
///     json!({ "title": "mine", "note": "newer", "_f": { "title": 40, "note": 30 } })
/// );
/// ```
pub fn field_lww_merge_at(
    existing: &Value,
    existing_at: u64,
    incoming: &Value,
    incoming_at: u64,
) -> Option<Value> {
    merge_fields(existing, Some(existing_at), incoming, Some(incoming_at))
}

/// The merge behind both public forms. A stamp is `None` when the caller
/// does not know when that version was written.
fn merge_fields(
    existing: &Value,
    existing_at: Option<u64>,
    incoming: &Value,
    incoming_at: Option<u64>,
) -> Option<Value> {
    let (Value::Object(e), Value::Object(i)) = (existing, incoming) else {
        return None;
    };
    let e_clocks = clocks_of(e);
    let i_clocks = clocks_of(i);
    if e_clocks.is_empty() && i_clocks.is_empty() {
        return None;
    }
    // A side without clocks was written whole, at its version's stamp.
    // That stamp then stands in for the clock of every field, present or
    // not. (A side with some clocks gets no such stand-in: a field it does
    // not name stays unclocked.)
    let e_whole = existing_at.filter(|_| e_clocks.is_empty());
    let i_whole = incoming_at.filter(|_| i_clocks.is_empty());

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
        let ec = e_clocks.get(field).copied().or(e_whole);
        let ic = i_clocks.get(field).copied().or(i_whole);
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
/// An unchanged field that had no clock before (the previous version was
/// written without `_f`, as every record is until its collection is field
/// merged) gets clock 0. This write did not touch the field, so it must not
/// look like an edit of it: any stamped write to that field, from any
/// replica, wins over a 0. Stamping it `now` instead would let the first
/// edit of one field quietly revert a concurrent edit of another.
/// [`stamp_field_clocks_at`] does better than 0 when it is told the stamp
/// of the previous version.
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
    stamp_fields(previous, None, next, now);
}

/// [`stamp_field_clocks`] against a previous version whose stamp is known:
/// `previous` is the payload and the `updated_at` of the record the write
/// replaces.
///
/// The stamp matters when the previous payload carries no clocks. It was
/// then written whole at that stamp, which is exactly how old every field
/// of it is, so an unchanged field inherits that stamp where the form
/// without it has to fall back on 0. Two things follow that 0 cannot give:
/// an edit this replica made earlier, before clocks were in use, still
/// outranks older versions of that field when the two writes travel as
/// one; and a field merely carried along is outranked by any later write
/// of it, with or without clocks.
///
/// ```
/// use conflux_core::merge::stamp_field_clocks_at;
/// use serde_json::json;
///
/// // Written without clocks at time 7.
/// let previous = json!({ "title": "a", "note": "n" });
/// let mut next = json!({ "title": "b", "note": "n" });
/// stamp_field_clocks_at(Some((&previous, 7)), &mut next, 9);
/// assert_eq!(next["_f"], json!({ "title": 9, "note": 7 }));
/// ```
pub fn stamp_field_clocks_at(previous: Option<(&Value, u64)>, next: &mut Value, now: u64) {
    let (previous, previous_at) = previous.unzip();
    stamp_fields(previous, previous_at, next, now);
}

/// The stamping behind both public forms. `previous_at` is `None` when the
/// caller does not know when the previous version was written.
fn stamp_fields(previous: Option<&Value>, previous_at: Option<u64>, next: &mut Value, now: u64) {
    let Value::Object(next_obj) = next else {
        return;
    };
    let prev_obj = match previous {
        Some(Value::Object(p)) => Some(p),
        _ => None,
    };
    let prev_clocks = prev_obj.map(clocks_of).unwrap_or_default();
    // What an unchanged field without a clock inherits. A previous version
    // with no clocks at all was written whole at its stamp; one that has
    // clocks for some fields says nothing about the others.
    let unclocked = previous_at
        .filter(|_| prev_clocks.is_empty())
        .unwrap_or(UNSTAMPED);

    let mut clocks: BTreeMap<String, u64> = BTreeMap::new();
    for (field, value) in next_obj.iter() {
        if field == FIELD_CLOCKS_KEY {
            continue;
        }
        let unchanged = prev_obj.is_some_and(|p| p.get(field) == Some(value));
        if unchanged {
            // No previous clock means nobody has stamped this field yet,
            // and this write is not the one to claim it.
            clocks.insert(
                field.clone(),
                prev_clocks.get(field).copied().unwrap_or(unclocked),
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

    // ----- field_lww_merge: the decision table -----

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

    // ----- stamp_field_clocks -----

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
        // Previous exists but has no clocks: the field this write changed
        // is stamped now, and the one it merely carried along is not
        // claimed as an edit.
        let mut next = json!({"a": 1, "b": 2});
        stamp_field_clocks(Some(&json!({"a": 1, "b": 0})), &mut next, 8);
        assert_eq!(next["_f"], json!({"a": 0, "b": 8}));

        // A previous version with clocks for some fields only: the same
        // rule, field by field.
        let mut next = json!({"a": 1, "b": 2, "c": 3});
        stamp_field_clocks(
            Some(&json!({"a": 1, "b": 2, "c": 3, "_f": {"a": 5}})),
            &mut next,
            8,
        );
        assert_eq!(next["_f"], json!({"a": 5, "b": 0, "c": 0}));

        // Previous is not an object: same as no previous at all.
        let mut next = json!({"a": 1});
        stamp_field_clocks(Some(&json!("legacy")), &mut next, 8);
        assert_eq!(next["_f"], json!({"a": 8}));
    }

    #[test]
    fn first_edits_of_different_fields_of_an_unclocked_record_both_survive() {
        // The record predates field merging: no `_f`. Two replicas each
        // change one field of it, concurrently. Neither write may claim
        // the field it did not touch, whichever arrives first.
        let base = json!({"title": "base", "status": "open", "note": "n"});
        let mut retitled = json!({"title": "new", "status": "open", "note": "n"});
        stamp_field_clocks(Some(&base), &mut retitled, 20);
        let mut closed = json!({"title": "base", "status": "done", "note": "n"});
        stamp_field_clocks(Some(&base), &mut closed, 21);

        let expected = json!({
            "title": "new", "status": "done", "note": "n",
            "_f": {"title": 20, "status": 21, "note": 0}
        });
        for [first, second] in [[&retitled, &closed], [&closed, &retitled]] {
            // The server holds the unclocked record and merges each write
            // into it as it arrives.
            let after_first = field_lww_merge(&base, first).expect("merges");
            let merged = field_lww_merge(&after_first, second).expect("merges");
            assert_eq!(merged, expected);
        }
    }

    // ----- versions whose stamps are known -----

    #[test]
    fn stamping_against_a_version_without_clocks_inherits_its_stamp() {
        // The previous version was written whole at 7. The field this
        // write changes is stamped now; the one it carries along is as old
        // as that version, and the one it drops is removed now.
        let previous = json!({"a": 1, "b": 0, "gone": true});
        let mut next = json!({"a": 1, "b": 2});
        stamp_field_clocks_at(Some((&previous, 7)), &mut next, 9);
        assert_eq!(next["_f"], json!({"a": 7, "b": 9, "gone": 9}));

        // A version that has clocks is read by them alone. Its stamp says
        // nothing about a field they leave out, which stays unclaimed.
        let previous = json!({"a": 1, "b": 2, "c": 3, "_f": {"a": 5}});
        let mut next = json!({"a": 1, "b": 2, "c": 4});
        stamp_field_clocks_at(Some((&previous, 7)), &mut next, 9);
        assert_eq!(next["_f"], json!({"a": 5, "b": 0, "c": 9}));

        // No previous version, or one that is not an object: all new.
        for previous in [None, Some((&json!("legacy"), 7))] {
            let mut next = json!({"a": 1});
            stamp_field_clocks_at(previous, &mut next, 9);
            assert_eq!(next["_f"], json!({"a": 9}));
        }
    }

    #[test]
    fn with_clocks_on_both_sides_the_stamps_change_nothing() {
        let a = json!({"x": 1, "y": 1, "gone": 1, "_f": {"x": 5, "y": 2, "gone": 3}});
        let b = json!({"x": 2, "y": 2, "_f": {"x": 4, "y": 6, "gone": 4}});
        for (existing, incoming) in [(&a, &b), (&b, &a)] {
            let plain = field_lww_merge(existing, incoming);
            assert!(plain.is_some());
            for (existing_at, incoming_at) in [(0, 0), (1, 100), (100, 1)] {
                assert_eq!(
                    field_lww_merge_at(existing, existing_at, incoming, incoming_at),
                    plain
                );
            }
        }
        // Two versions without clocks are still not this module's to merge.
        assert_eq!(
            field_lww_merge_at(&json!({"x": 1}), 5, &json!({"x": 2}), 6),
            None
        );
    }

    #[test]
    fn a_version_without_clocks_is_a_whole_record_write_at_its_stamp() {
        let whole = json!({"title": "whole", "note": "n"});
        let clocked = json!({"title": "edit", "extra": 1, "_f": {"title": 20, "extra": 20}});

        // Stored without clocks, then a clocked write arrives. Written at
        // 10, the stored version is older than the edit of `title` and
        // than the new field; written at 30, it is newer than both, and
        // its not having `extra` is as much a part of it as its title.
        assert_eq!(
            field_lww_merge_at(&whole, 10, &clocked, 20).unwrap(),
            json!({
                "title": "edit", "note": "n", "extra": 1,
                "_f": {"title": 20, "note": 10, "extra": 20}
            })
        );
        assert_eq!(
            field_lww_merge_at(&whole, 30, &clocked, 20).unwrap(),
            json!({
                "title": "whole", "note": "n",
                "_f": {"title": 30, "note": 30, "extra": 30}
            })
        );

        // The other way round: a write without clocks arrives over a
        // clocked version. The same two outcomes, by the same rule.
        assert_eq!(
            field_lww_merge_at(&clocked, 20, &whole, 10).unwrap(),
            json!({
                "title": "edit", "note": "n", "extra": 1,
                "_f": {"title": 20, "note": 10, "extra": 20}
            })
        );
        assert_eq!(
            field_lww_merge_at(&clocked, 20, &whole, 30).unwrap(),
            json!({
                "title": "whole", "note": "n",
                "_f": {"title": 30, "note": 30, "extra": 30}
            })
        );

        // Without the stamps there is nothing to place the unclocked side
        // by, and the side with a clock wins wherever it has one.
        assert_eq!(
            field_lww_merge(&whole, &clocked).unwrap()["title"],
            json!("edit")
        );
    }

    /// A replica that field-merges holds a copy from time 10. Another
    /// replica, which writes whole records, changes `note` at 30. The first
    /// then edits `title` only. Its copy of `note` is stale, and it never
    /// touched it.
    #[test]
    fn a_field_carried_along_never_overwrites_a_newer_whole_record_write() {
        let seen = json!({"title": "base", "note": "old"});
        let stored = json!({"title": "base", "note": "new"});
        for edited_at in [20, 40] {
            let mut edit = json!({"title": "mine", "note": "old"});
            stamp_field_clocks_at(Some((&seen, 10)), &mut edit, edited_at);
            let merged = field_lww_merge_at(&stored, 30, &edit, edited_at).unwrap();
            assert_eq!(merged["note"], "new", "edited at {edited_at}");
            // The title goes to whichever write of it is the later one.
            let title = if edited_at > 30 { "mine" } else { "base" };
            assert_eq!(merged["title"], title, "edited at {edited_at}");
        }
    }

    /// A replica wrote the whole record at 15, before its collection was
    /// field merged, and has not sent it. After the switch it edits one
    /// field at 25, and the two writes travel as one op. The first write
    /// must not be forgotten for want of a clock.
    #[test]
    fn an_unsent_write_from_before_the_clocks_keeps_its_place_in_time() {
        let unsent = json!({"title": "mine", "note": "n"});
        let mut edit = json!({"title": "mine", "note": "edited"});
        stamp_field_clocks_at(Some((&unsent, 15)), &mut edit, 25);
        assert_eq!(edit["_f"], json!({"title": 15, "note": 25}));

        // Against the version the server had before: both fields arrive.
        let before = json!({"title": "base", "note": "n"});
        let merged = field_lww_merge_at(&before, 10, &edit, 25).unwrap();
        assert_eq!(
            (&merged["title"], &merged["note"]),
            (&json!("mine"), &json!("edited"))
        );

        // Against a version written in between, the earlier write loses
        // as it would have under whole-record LWW, and the later wins.
        let between = json!({"title": "theirs", "note": "n"});
        let merged = field_lww_merge_at(&between, 20, &edit, 25).unwrap();
        assert_eq!(
            (&merged["title"], &merged["note"]),
            (&json!("theirs"), &json!("edited"))
        );
    }

    #[test]
    fn first_edits_of_an_unclocked_record_both_survive_by_stamp_as_well() {
        let base = json!({"title": "base", "status": "open", "note": "n"});
        let mut retitled = json!({"title": "new", "status": "open", "note": "n"});
        stamp_field_clocks_at(Some((&base, 10)), &mut retitled, 20);
        let mut closed = json!({"title": "base", "status": "done", "note": "n"});
        stamp_field_clocks_at(Some((&base, 10)), &mut closed, 21);

        let expected = json!({
            "title": "new", "status": "done", "note": "n",
            "_f": {"title": 20, "status": 21, "note": 10}
        });
        for [(first, first_at), (second, second_at)] in [
            [(&retitled, 20), (&closed, 21)],
            [(&closed, 21), (&retitled, 20)],
        ] {
            let after_first = field_lww_merge_at(&base, 10, first, first_at).unwrap();
            let merged =
                field_lww_merge_at(&after_first, first_at.max(10), second, second_at).unwrap();
            assert_eq!(merged, expected);
        }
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
