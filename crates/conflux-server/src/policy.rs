//! Pluggable server-side policies: validation and merging.
//!
//! Both run inside a push, per op, in this order: the [`Validator`] decides
//! whether the op may be stored at all (a "no" is `refused`), then the
//! [`MergePolicy`] decides how it combines with the record's current
//! version (a "no" is `skipped`). The distinction matters to clients:
//! refused ops are archived in their recovery log, skipped ones are by
//! default just dropped.
//!
//! | Policy | Concurrent puts to one record | Put after a delete |
//! | --- | --- | --- |
//! | [`ArrivalOrder`] | last to arrive wins | recreates the record |
//! | [`Lww`] (default) | newest HLC stamp wins, ties to the later arrival | skipped, unless `resurrect` |
//! | [`FieldLww`] | merged field by field when either version carries `_f` clocks, else as [`Lww`] | skipped, unless `resurrect` |
//!
//! Deletes always apply, under every built-in policy.
//!
//! A custom policy is one function. This one makes a collection
//! append-only:
//!
//! ```
//! use conflux_core::types::{OpKind, Operation, Record};
//! use conflux_server::{Lww, MergeOutcome, MergePolicy};
//!
//! struct AppendOnlyAudit;
//!
//! impl MergePolicy for AppendOnlyAudit {
//!     fn merge(&self, existing: Option<&Record>, incoming: &Operation) -> MergeOutcome {
//!         if incoming.collection != "audit" {
//!             return Lww::default().merge(existing, incoming);
//!         }
//!         if existing.is_some() || incoming.kind == OpKind::Delete {
//!             return MergeOutcome::Skip { reason: "audit entries are immutable".into() };
//!         }
//!         Lww::default().merge(existing, incoming)
//!     }
//! }
//! ```

use conflux_core::hlc::{system_now_ms, Hlc};
use conflux_core::merge::field_lww_merge_at;
use conflux_core::types::{OpKind, Operation, Record};
use serde_json::Value;
use std::collections::HashSet;
use std::time::Duration;

// ----- validation -----

/// Decides whether an op is acceptable at all. A refusal is terminal for
/// the op (the client archives it into its recovery log), so validators
/// should refuse only what must never be stored - size bombs, unknown
/// collections, malformed shapes - and let merge policies handle the rest.
pub trait Validator: Send + Sync + 'static {
    /// `Ok` to let the op through to the merge policy; `Err` with a reason
    /// the client will see (and archive) to refuse it.
    fn validate(&self, op: &Operation) -> Result<(), String>;
}

/// Default validator: any collection (or an allowlist), payloads up to a
/// size cap.
///
/// It does not look at timestamps. [`SyncCore`](crate::SyncCore) itself
/// refuses stamps outside the protocol's range, but inside that range
/// `updatedAt` is accepted as sent, which under the LWW policies means a
/// client with a far-future clock wins every conflict it takes part in.
/// Pair this validator with [`MaxClockSkew`] if clients are not trusted to
/// keep sane clocks.
#[derive(Clone, Debug)]
pub struct BasicValidator {
    /// Largest accepted payload, measured as serialized JSON bytes
    /// (default 512 KiB). A payload of exactly this size passes.
    pub max_bytes: usize,
    /// `None` = any collection.
    pub collections: Option<HashSet<String>>,
}

impl Default for BasicValidator {
    fn default() -> Self {
        Self {
            max_bytes: 512 * 1024,
            collections: None,
        }
    }
}

impl BasicValidator {
    /// The default size cap, restricted to the named collections.
    ///
    /// ```
    /// use conflux_server::BasicValidator;
    ///
    /// let validator = BasicValidator::with_collections(["tasks", "notes"]);
    /// assert!(validator.collections.unwrap().contains("notes"));
    /// ```
    pub fn with_collections<I: IntoIterator<Item = S>, S: Into<String>>(collections: I) -> Self {
        Self {
            collections: Some(collections.into_iter().map(Into::into).collect()),
            ..Self::default()
        }
    }
}

impl Validator for BasicValidator {
    fn validate(&self, op: &Operation) -> Result<(), String> {
        if op.collection.is_empty() || op.id.is_empty() {
            return Err("empty collection or id".to_string());
        }
        if let Some(allowed) = &self.collections {
            if !allowed.contains(&op.collection) {
                return Err(format!("unknown collection {:?}", op.collection));
            }
        }
        if op.kind == OpKind::Put && op.data.is_none() {
            return Err("put without data".to_string());
        }
        if let Some(data) = &op.data {
            let size = serde_json::to_vec(data)
                .map(|v| v.len())
                .unwrap_or(usize::MAX);
            if size > self.max_bytes {
                return Err(format!(
                    "payload of {size} bytes exceeds cap {}",
                    self.max_bytes
                ));
            }
        }
        Ok(())
    }
}

/// A validator from a plain function.
///
/// ```
/// use conflux_core::types::Operation;
/// use conflux_server::{FnValidator, MemoryServerStore, Lww, SyncCore};
///
/// let no_drafts = FnValidator(|op: &Operation| {
///     if op.id.starts_with("draft-") {
///         Err("drafts stay on the device".to_string())
///     } else {
///         Ok(())
///     }
/// });
/// let core = SyncCore::with(MemoryServerStore::new(), no_drafts, Lww::default());
/// # let _ = core;
/// ```
pub struct FnValidator<F>(pub F);

impl<F> Validator for FnValidator<F>
where
    F: Fn(&Operation) -> Result<(), String> + Send + Sync + 'static,
{
    fn validate(&self, op: &Operation) -> Result<(), String> {
        (self.0)(op)
    }
}

/// Refuses ops stamped further ahead of this server's wall clock than a
/// tolerance allows.
///
/// Stamps are hybrid logical clocks: a replica that *sees* a stamp from
/// the future ratchets its own clock past it, and so does every replica
/// that sees one of its writes. One device with a badly wrong clock can
/// therefore pull a whole workspace into the future, where "last writer"
/// no longer tracks real time. This validator stops such a stamp at the
/// door.
///
/// The cost is borne by the offending client: its writes are refused (and
/// kept in its recovery log) for as long as its clock is ahead by more
/// than the tolerance. Choose a tolerance comfortably above ordinary clock
/// drift; minutes, not seconds.
///
/// Unlike the other validators this one depends on *when* an op arrives:
/// an op refused today may be accepted when retried after its stamp has
/// come within reach. That is harmless (a refusal is final for the client
/// that receives it, and a retry only happens when the refusal was never
/// received), but it does mean refusals here are not replayable facts.
///
/// Combine it with another validator by putting both in a tuple:
///
/// ```
/// use conflux_server::{BasicValidator, Lww, MaxClockSkew, MemoryServerStore, SyncCore};
/// use std::time::Duration;
///
/// let validator = (
///     BasicValidator::default(),
///     MaxClockSkew::new(Duration::from_secs(10 * 60)),
/// );
/// let core = SyncCore::with(MemoryServerStore::new(), validator, Lww::default());
/// # let _ = core;
/// ```
pub struct MaxClockSkew {
    tolerance_ms: u64,
    now_ms: Box<dyn Fn() -> u64 + Send + Sync>,
}

impl MaxClockSkew {
    /// Measured against the system clock.
    pub fn new(tolerance: Duration) -> Self {
        Self::with_clock(tolerance, system_now_ms)
    }

    /// Measured against `now_ms`, a wall clock in milliseconds since the
    /// Unix epoch. For tests, and for servers that keep their own time.
    pub fn with_clock(
        tolerance: Duration,
        now_ms: impl Fn() -> u64 + Send + Sync + 'static,
    ) -> Self {
        Self {
            tolerance_ms: u64::try_from(tolerance.as_millis()).unwrap_or(u64::MAX),
            now_ms: Box::new(now_ms),
        }
    }
}

impl Validator for MaxClockSkew {
    fn validate(&self, op: &Operation) -> Result<(), String> {
        let now_ms = (self.now_ms)();
        let stamp_ms = Hlc::wall_ms(op.updated_at);
        let ahead_ms = stamp_ms.saturating_sub(now_ms);
        if ahead_ms > self.tolerance_ms {
            return Err(format!(
                "timestamp is {ahead_ms} ms ahead of the server clock (tolerance {} ms)",
                self.tolerance_ms
            ));
        }
        Ok(())
    }
}

/// Two validators as one: an op must pass both, and the first refusal is
/// the one reported. Nest tuples to combine more.
impl<A: Validator, B: Validator> Validator for (A, B) {
    fn validate(&self, op: &Operation) -> Result<(), String> {
        self.0.validate(op)?;
        self.1.validate(op)
    }
}

// ----- merging -----

/// What a merge policy decided for one incoming op.
#[derive(Clone, Debug, PartialEq)]
pub enum MergeOutcome {
    /// Store this value (possibly merged) as the record's next version.
    Apply {
        /// The payload to store (`Value::Null` for a tombstone).
        data: Value,
        /// The stamp the new version carries. Policies should never lower
        /// a record's stamp, or later LWW comparisons stop being monotone.
        updated_at: u64,
        /// Whether the new version is a tombstone.
        deleted: bool,
    },
    /// Keep existing state; acknowledge the op as skipped. Deterministic
    /// for the same existing state, so lost-response retries agree.
    Skip {
        /// Shown to the client in its `skipped` outcome.
        reason: String,
    },
}

/// Decides how an incoming op combines with the record's current version.
/// Runs under the workspace write lock: pure decision, no IO.
pub trait MergePolicy: Send + Sync + 'static {
    /// `existing` is the record's current version, tombstones included
    /// (`None` if the id has never been written); `incoming` has already
    /// passed validation.
    ///
    /// Do not read anything into `existing.seq`. A push decides all its
    /// ops before it stores any, so when two ops of one push touch the
    /// same record, the second is merged against the version the first
    /// produced, which has no changefeed position yet: its `seq` is 0.
    /// Every other field is what will be stored. A version that came from
    /// the store carries its real seq, which is never 0.
    fn merge(&self, existing: Option<&Record>, incoming: &Operation) -> MergeOutcome;
}

fn apply_put(incoming: &Operation) -> MergeOutcome {
    MergeOutcome::Apply {
        data: incoming.data.clone().unwrap_or(Value::Null),
        updated_at: incoming.updated_at,
        deleted: false,
    }
}

fn apply_delete(existing: Option<&Record>, incoming: &Operation) -> MergeOutcome {
    // Deletions always win; the tombstone's stamp outranks what it buried
    // so later LWW comparisons stay consistent.
    let updated_at = existing
        .map(|e| e.updated_at)
        .unwrap_or(0)
        .max(incoming.updated_at);
    MergeOutcome::Apply {
        data: Value::Null,
        updated_at,
        deleted: true,
    }
}

/// Simplest policy: ops apply in arrival order, deletes may be overwritten
/// by later puts (no tombstone-wins). Fine for single-writer workspaces.
#[derive(Clone, Copy, Debug, Default)]
pub struct ArrivalOrder;

impl MergePolicy for ArrivalOrder {
    fn merge(&self, existing: Option<&Record>, incoming: &Operation) -> MergeOutcome {
        match incoming.kind {
            OpKind::Put => apply_put(incoming),
            OpKind::Delete => apply_delete(existing, incoming),
        }
    }
}

/// Whole-record last-writer-wins by HLC stamp, with tombstone-wins:
/// a put against a deleted record is skipped (recreate under a fresh id),
/// unless `resurrect` is set.
///
/// Equal stamps go to the incoming op: the comparison is "skip only if
/// strictly older", so that an op re-applied after a lost receipt, or a
/// replica's two writes in one HLC tick, are never skipped against
/// themselves.
#[derive(Clone, Copy, Debug, Default)]
pub struct Lww {
    /// Let a put recreate a deleted record (subject to the usual stamp
    /// comparison against the tombstone). Off by default.
    pub resurrect: bool,
}

impl MergePolicy for Lww {
    fn merge(&self, existing: Option<&Record>, incoming: &Operation) -> MergeOutcome {
        match incoming.kind {
            OpKind::Delete => apply_delete(existing, incoming),
            OpKind::Put => {
                if let Some(e) = existing {
                    if e.deleted && !self.resurrect {
                        return MergeOutcome::Skip {
                            reason: "tombstone-wins".to_string(),
                        };
                    }
                    if incoming.updated_at < e.updated_at {
                        return MergeOutcome::Skip {
                            reason: "older than existing version".to_string(),
                        };
                    }
                }
                apply_put(incoming)
            }
        }
    }
}

/// Field-wise LWW for payloads carrying `_f` clocks (concurrent edits to
/// different fields of one record all survive); everything else falls back
/// to the wrapped whole-record [`Lww`]. Pair with the client's
/// `FieldLwwResolve` so local and server merges agree.
///
/// A field-merged put is never skipped for being old: every field is
/// judged by its own clock, so an op whose record-level stamp is behind
/// can still contribute the fields it changed most recently.
///
/// When only one of the two versions carries clocks, the other is taken
/// for what it is, a whole-record write made at its `updated_at`, and that
/// stamp is the clock of each of its fields. A collection can therefore be
/// moved to field merging while records, and replicas, from before the
/// move are still around: a put without clocks wins the fields it is newer
/// for and loses the rest, and a field that a clocked put merely carried
/// along never overwrites a newer value.
#[derive(Clone, Copy, Debug, Default)]
pub struct FieldLww {
    /// Used when neither version carries `_f` clocks (or a payload is not
    /// a JSON object), and for its `resurrect` setting.
    pub fallback: Lww,
}

impl MergePolicy for FieldLww {
    fn merge(&self, existing: Option<&Record>, incoming: &Operation) -> MergeOutcome {
        match incoming.kind {
            OpKind::Delete => apply_delete(existing, incoming),
            OpKind::Put => {
                let Some(e) = existing else {
                    return apply_put(incoming);
                };
                if e.deleted && !self.fallback.resurrect {
                    return MergeOutcome::Skip {
                        reason: "tombstone-wins".to_string(),
                    };
                }
                let incoming_data = incoming.data.as_ref().unwrap_or(&Value::Null);
                match field_lww_merge_at(&e.data, e.updated_at, incoming_data, incoming.updated_at)
                {
                    Some(merged) => MergeOutcome::Apply {
                        data: merged,
                        updated_at: e.updated_at.max(incoming.updated_at),
                        deleted: false,
                    },
                    None => self.fallback.merge(existing, incoming),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn op(kind: OpKind, data: Option<Value>, updated_at: u64) -> Operation {
        Operation {
            op_id: "op-1".into(),
            collection: "tasks".into(),
            id: "t1".into(),
            kind,
            data,
            updated_at,
            generation: 1,
        }
    }

    fn put(data: Value, updated_at: u64) -> Operation {
        op(OpKind::Put, Some(data), updated_at)
    }

    fn delete(updated_at: u64) -> Operation {
        op(OpKind::Delete, None, updated_at)
    }

    fn row(data: Value, updated_at: u64) -> Record {
        Record {
            collection: "tasks".into(),
            id: "t1".into(),
            data,
            updated_at,
            deleted: false,
            seq: 7,
        }
    }

    fn tombstone(updated_at: u64) -> Record {
        Record {
            deleted: true,
            ..row(Value::Null, updated_at)
        }
    }

    fn applied(data: Value, updated_at: u64) -> MergeOutcome {
        MergeOutcome::Apply {
            data,
            updated_at,
            deleted: false,
        }
    }

    fn is_skip(outcome: &MergeOutcome, why: &str) -> bool {
        matches!(outcome, MergeOutcome::Skip { reason } if reason.contains(why))
    }

    // ----- validation -----

    #[test]
    fn the_basic_validator_accepts_ordinary_ops() {
        let v = BasicValidator::default();
        assert_eq!(v.validate(&put(json!({ "title": "x" }), 1)), Ok(()));
        assert_eq!(v.validate(&delete(1)), Ok(()));
        // Payloads need not be objects.
        assert_eq!(v.validate(&put(json!([1, 2, 3]), 1)), Ok(()));
    }

    #[test]
    fn the_basic_validator_refuses_malformed_ops() {
        let v = BasicValidator::default();

        let mut no_collection = put(json!({}), 1);
        no_collection.collection.clear();
        assert!(v.validate(&no_collection).is_err());

        let mut no_id = delete(1);
        no_id.id.clear();
        assert!(v.validate(&no_id).is_err());

        let put_without_data = op(OpKind::Put, None, 1);
        assert_eq!(
            v.validate(&put_without_data),
            Err("put without data".to_string())
        );
    }

    #[test]
    fn the_size_cap_is_inclusive_and_counts_serialized_bytes() {
        // `"aaaa"` serializes to six bytes: four letters and two quotes.
        let six_bytes = put(json!("aaaa"), 1);
        let exact = BasicValidator {
            max_bytes: 6,
            collections: None,
        };
        let one_short = BasicValidator {
            max_bytes: 5,
            collections: None,
        };
        assert_eq!(exact.validate(&six_bytes), Ok(()));
        let refusal = one_short.validate(&six_bytes).unwrap_err();
        assert!(refusal.contains('6') && refusal.contains('5'), "{refusal}");
        // A delete carries no payload, so the cap cannot apply to it.
        assert_eq!(one_short.validate(&delete(1)), Ok(()));
    }

    #[test]
    fn a_collection_allowlist_applies_to_deletes_too() {
        let v = BasicValidator::with_collections(["notes"]);
        let mut in_notes = put(json!({}), 1);
        in_notes.collection = "notes".into();
        assert_eq!(v.validate(&in_notes), Ok(()));
        // "tasks" is not on the list.
        assert!(v.validate(&put(json!({}), 1)).is_err());
        assert!(v.validate(&delete(1)).is_err());
    }

    #[test]
    fn clock_skew_is_measured_against_the_servers_clock() {
        // The server's clock reads 1,000,000 ms; ten seconds of tolerance.
        let v = MaxClockSkew::with_clock(Duration::from_secs(10), || 1_000_000);
        let stamped_at = |wall_ms: u64| put(json!({}), Hlc::new().now_from_wall(wall_ms));

        // The past, the present and the tolerated future all pass...
        for wall_ms in [0, 999_999, 1_000_000, 1_010_000] {
            assert_eq!(v.validate(&stamped_at(wall_ms)), Ok(()), "{wall_ms}");
        }
        // ...one millisecond more does not, and the refusal says by how much.
        let refusal = v.validate(&stamped_at(1_010_001)).unwrap_err();
        assert!(
            refusal.contains("10001 ms ahead") && refusal.contains("10000 ms"),
            "{refusal}"
        );
        // Deletes carry stamps too.
        assert!(v.validate(&delete(u64::MAX >> 11)).is_err());
        // The counter bits of a stamp are not time and do not count.
        let busy_millisecond = put(json!({}), (1_010_000 << 10) | 0x3ff);
        assert_eq!(v.validate(&busy_millisecond), Ok(()));
    }

    #[test]
    fn clock_skew_tolerances_too_large_to_measure_allow_everything() {
        let v = MaxClockSkew::with_clock(Duration::MAX, || 0);
        assert_eq!(v.validate(&put(json!({}), u64::MAX)), Ok(()));
    }

    #[test]
    fn a_pair_of_validators_requires_both_and_reports_the_first_refusal() {
        let size = BasicValidator {
            max_bytes: 4,
            collections: None,
        };
        let skew = MaxClockSkew::with_clock(Duration::ZERO, || 0);
        let both = (size, skew);

        let fine = put(json!(1), 0);
        let too_big = put(json!("too big"), 0);
        let too_new = put(json!(1), 5 << 10);
        let both_wrong = put(json!("too big"), 5 << 10);

        assert_eq!(both.validate(&fine), Ok(()));
        assert!(both.validate(&too_big).unwrap_err().contains("exceeds cap"));
        assert!(both.validate(&too_new).unwrap_err().contains("ahead"));
        assert!(both
            .validate(&both_wrong)
            .unwrap_err()
            .contains("exceeds cap"));
    }

    #[test]
    fn a_function_is_a_validator() {
        let v = FnValidator(|op: &Operation| {
            if op.updated_at == 0 {
                Err("unstamped".to_string())
            } else {
                Ok(())
            }
        });
        assert_eq!(v.validate(&delete(0)), Err("unstamped".to_string()));
        assert_eq!(v.validate(&delete(1)), Ok(()));
    }

    // ----- merging -----

    #[test]
    fn every_policy_stores_a_put_to_a_new_id_as_sent() {
        let incoming = put(json!({ "title": "new" }), 5);
        let expected = applied(json!({ "title": "new" }), 5);
        assert_eq!(ArrivalOrder.merge(None, &incoming), expected);
        assert_eq!(Lww::default().merge(None, &incoming), expected);
        assert_eq!(FieldLww::default().merge(None, &incoming), expected);
    }

    #[test]
    fn every_policy_applies_a_delete_and_never_lowers_the_stamp() {
        let policies: [&dyn MergePolicy; 3] =
            [&ArrivalOrder, &Lww::default(), &FieldLww::default()];
        for policy in policies {
            // A delete "from the past" still wins, but the tombstone keeps
            // the newer stamp so later comparisons stay monotone.
            assert_eq!(
                policy.merge(Some(&row(json!({}), 9)), &delete(3)),
                MergeOutcome::Apply {
                    data: Value::Null,
                    updated_at: 9,
                    deleted: true
                }
            );
            assert_eq!(
                policy.merge(Some(&row(json!({}), 3)), &delete(9)),
                MergeOutcome::Apply {
                    data: Value::Null,
                    updated_at: 9,
                    deleted: true
                }
            );
            // Deleting something the server never saw leaves a tombstone,
            // so a put still in flight from another replica is dealt with.
            assert_eq!(
                policy.merge(None, &delete(4)),
                MergeOutcome::Apply {
                    data: Value::Null,
                    updated_at: 4,
                    deleted: true
                }
            );
        }
    }

    #[test]
    fn arrival_order_ignores_stamps_and_tombstones() {
        let old_put = put(json!({ "v": "late arrival" }), 1);
        let expected = applied(json!({ "v": "late arrival" }), 1);
        assert_eq!(
            ArrivalOrder.merge(Some(&row(json!({ "v": "newer" }), 9)), &old_put),
            expected
        );
        assert_eq!(ArrivalOrder.merge(Some(&tombstone(9)), &old_put), expected);
    }

    #[test]
    fn lww_skips_only_strictly_older_puts() {
        let existing = row(json!({ "v": "current" }), 5);
        let policy = Lww::default();

        assert!(is_skip(
            &policy.merge(Some(&existing), &put(json!({ "v": "old" }), 4)),
            "older"
        ));
        // A tie goes to the arrival: retried and same-tick ops must not be
        // skipped against themselves.
        assert_eq!(
            policy.merge(Some(&existing), &put(json!({ "v": "tie" }), 5)),
            applied(json!({ "v": "tie" }), 5)
        );
        assert_eq!(
            policy.merge(Some(&existing), &put(json!({ "v": "new" }), 6)),
            applied(json!({ "v": "new" }), 6)
        );
    }

    #[test]
    fn lww_keeps_deleted_ids_deleted_unless_told_otherwise() {
        let much_newer = put(json!({ "v": "back" }), 99);
        assert!(is_skip(
            &Lww::default().merge(Some(&tombstone(5)), &much_newer),
            "tombstone"
        ));

        let resurrecting = Lww { resurrect: true };
        assert_eq!(
            resurrecting.merge(Some(&tombstone(5)), &much_newer),
            applied(json!({ "v": "back" }), 99)
        );
        // Resurrection still respects the clock: a put older than the
        // delete was made without knowing about it, and stays dead.
        assert!(is_skip(
            &resurrecting.merge(Some(&tombstone(5)), &put(json!({}), 4)),
            "older"
        ));
    }

    #[test]
    fn field_lww_merges_clocked_payloads_and_takes_the_later_stamp() {
        let existing = row(
            json!({ "title": "server", "done": false, "_f": { "title": 9, "done": 2 } }),
            9,
        );
        // An op that is older overall, but whose `done` edit is the newest.
        let incoming = put(
            json!({ "title": "stale", "done": true, "_f": { "title": 1, "done": 5 } }),
            5,
        );
        assert_eq!(
            FieldLww::default().merge(Some(&existing), &incoming),
            applied(
                json!({ "title": "server", "done": true, "_f": { "title": 9, "done": 5 } }),
                9
            )
        );
        // Whole-record LWW would have thrown the op away.
        assert!(is_skip(
            &Lww::default().merge(Some(&existing), &incoming),
            "older"
        ));
    }

    #[test]
    fn field_lww_falls_back_to_whole_record_rules_without_clocks() {
        let policy = FieldLww::default();
        let plain = row(json!({ "title": "plain" }), 5);

        // Neither side carries clocks: plain last-writer-wins.
        assert!(is_skip(
            &policy.merge(Some(&plain), &put(json!({ "title": "in" }), 4)),
            "older"
        ));
        assert_eq!(
            policy.merge(Some(&plain), &put(json!({ "title": "in" }), 6)),
            applied(json!({ "title": "in" }), 6)
        );

        // A payload that is not an object has no fields to merge by.
        let clocked = row(json!({ "title": "clocked", "_f": { "title": 5 } }), 5);
        assert!(is_skip(
            &policy.merge(Some(&clocked), &put(json!("scalar"), 4)),
            "older"
        ));
    }

    #[test]
    fn a_row_without_clocks_is_a_whole_record_write_at_its_stamp() {
        // A collection adopting field clocks: the stored row predates them,
        // so each of its fields is exactly as old as the row.
        let policy = FieldLww::default();
        let unclocked = row(json!({ "title": "before", "done": false }), 5);

        // A field edited after the row was written wins. What the row
        // keeps is clocked with the row's stamp from here on.
        let newer = put(json!({ "title": "after", "_f": { "title": 6 } }), 6);
        assert_eq!(
            policy.merge(Some(&unclocked), &newer),
            applied(
                json!({ "title": "after", "done": false, "_f": { "title": 6, "done": 5 } }),
                6
            )
        );

        // A field edited before it loses. The op is still applied, not
        // skipped: its other fields are judged on their own.
        let older = put(json!({ "title": "after", "_f": { "title": 4 } }), 4);
        assert_eq!(
            policy.merge(Some(&unclocked), &older),
            applied(
                json!({ "title": "before", "done": false, "_f": { "title": 5, "done": 5 } }),
                5
            )
        );

        // A field the op only carried along has the clock of the copy its
        // replica held, and never beats a row written since.
        let carried = put(
            json!({ "title": "after", "done": true, "_f": { "title": 6, "done": 3 } }),
            6,
        );
        assert_eq!(
            policy.merge(Some(&unclocked), &carried),
            applied(
                json!({ "title": "after", "done": false, "_f": { "title": 6, "done": 5 } }),
                6
            )
        );
    }

    #[test]
    fn a_put_without_clocks_is_a_whole_record_write_too() {
        // A replica that does not field-merge the collection writes to a
        // row that has clocks. Its put replaces what it is newer than, and
        // that includes fields it does not have.
        let policy = FieldLww::default();
        let clocked = row(
            json!({ "title": "t", "done": true, "_f": { "title": 4, "done": 8 } }),
            8,
        );

        let plain = put(json!({ "title": "plain", "done": false }), 6);
        assert_eq!(
            policy.merge(Some(&clocked), &plain),
            applied(
                json!({ "title": "plain", "done": true, "_f": { "title": 6, "done": 8 } }),
                8
            )
        );

        let without_title = put(json!({ "done": false }), 9);
        assert_eq!(
            policy.merge(Some(&clocked), &without_title),
            applied(json!({ "done": false, "_f": { "title": 9, "done": 9 } }), 9)
        );

        // Older than every field the row has a clock for: those stay. A
        // field the row has never heard of is taken, at the put's stamp.
        let stale = put(json!({ "title": "stale", "extra": 1 }), 3);
        assert_eq!(
            policy.merge(Some(&clocked), &stale),
            applied(
                json!({
                    "title": "t", "done": true, "extra": 1,
                    "_f": { "title": 4, "done": 8, "extra": 3 }
                }),
                8
            )
        );
    }

    #[test]
    fn field_lww_takes_its_tombstone_rule_from_the_fallback() {
        let incoming = put(json!({ "title": "back", "_f": { "title": 9 } }), 9);
        assert!(is_skip(
            &FieldLww::default().merge(Some(&tombstone(5)), &incoming),
            "tombstone"
        ));

        let resurrecting = FieldLww {
            fallback: Lww { resurrect: true },
        };
        // A tombstone has no fields to merge with, so the put replaces it.
        assert_eq!(
            resurrecting.merge(Some(&tombstone(5)), &incoming),
            applied(json!({ "title": "back", "_f": { "title": 9 } }), 9)
        );
    }

    #[test]
    fn decisions_are_deterministic() {
        // The server re-evaluates a skipped op when its response was lost,
        // so asking twice must give the same answer.
        let existing = row(json!({ "v": 1 }), 5);
        let incoming = put(json!({ "v": 0 }), 4);
        let policies: [&dyn MergePolicy; 3] =
            [&ArrivalOrder, &Lww::default(), &FieldLww::default()];
        for policy in policies {
            assert_eq!(
                policy.merge(Some(&existing), &incoming),
                policy.merge(Some(&existing), &incoming)
            );
        }
    }
}
