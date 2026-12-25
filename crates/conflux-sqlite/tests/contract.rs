//! The `LocalStore` contract, as one suite run against every implementation
//! that ships with Conflux.
//!
//! Each function in [`checks`] states one obligation from the trait's
//! documentation (`conflux_core::store`) and verifies it through the trait
//! alone. The engine's guarantees assume all of them, so a store that
//! passes here can be dropped under the engine with confidence.
//!
//! # Checking your own store
//!
//! Copy this file next to your implementation and add one line at the
//! bottom:
//!
//! ```ignore
//! contract_suite!(my_store, (MyStore::connect_for_tests(), ()));
//! ```
//!
//! The expression is evaluated once per test and yields a fresh, empty
//! store plus anything that must stay alive as long as it does (a temp
//! directory, a container handle; `()` if nothing).

use conflux_client::MemoryStore;
use conflux_core::hlc::MAX_STAMP;
use conflux_core::store::{LocalStore, PendingOp, StoreError};
use conflux_core::types::{
    OpKind, Operation, Record, RecordKey, RecoveryEntry, RecoveryKind, SyncMeta, MAX_PAYLOAD_DEPTH,
};
use conflux_sqlite::SqliteStore;
use serde_json::{json, Value};

fn record(collection: &str, id: &str, data: Value) -> Record {
    Record {
        collection: collection.into(),
        id: id.into(),
        data,
        updated_at: 100,
        deleted: false,
        seq: 0,
    }
}

fn task(id: &str, data: Value) -> Record {
    record("tasks", id, data)
}

fn put_op(op_id: &str, id: &str, data: Value) -> Operation {
    Operation {
        op_id: op_id.into(),
        collection: "tasks".into(),
        id: id.into(),
        kind: OpKind::Put,
        data: Some(data),
        updated_at: 100,
        generation: 1,
    }
}

fn delete_op(op_id: &str, id: &str) -> Operation {
    Operation {
        op_id: op_id.into(),
        collection: "tasks".into(),
        id: id.into(),
        kind: OpKind::Delete,
        data: None,
        updated_at: 100,
        generation: 1,
    }
}

/// Capture a put the way the engine does: record and op together.
async fn capture(store: &dyn LocalStore, op_id: &str, id: &str, data: Value) {
    store
        .apply_local(&task(id, data.clone()), &put_op(op_id, id, data))
        .await
        .unwrap();
}

async fn outbox(store: &dyn LocalStore) -> Vec<PendingOp> {
    store.pending_ops(usize::MAX).await.unwrap()
}

/// The outbox as `(op id, in flight)` pairs, in queue order.
async fn queue(store: &dyn LocalStore) -> Vec<(String, bool)> {
    outbox(store)
        .await
        .into_iter()
        .map(|p| (p.op.op_id, p.inflight))
        .collect()
}

/// A payload nested exactly `depth` levels.
fn nested(depth: usize) -> Value {
    let mut value = json!("leaf");
    for _ in 0..depth {
        value = Value::Array(vec![value]);
    }
    value
}

fn ids(names: &[&str]) -> Vec<String> {
    names.iter().map(|s| s.to_string()).collect()
}

mod checks {
    use super::*;

    // ----- identity and metadata -----

    pub async fn a_fresh_store_is_empty_and_has_an_identity(store: &dyn LocalStore) {
        let meta = store.meta().await.unwrap();
        assert!(!meta.client_id.is_empty());
        assert_eq!((meta.since, meta.generation), (0, 0));
        // The identity is assigned once, not per call.
        assert_eq!(store.meta().await.unwrap(), meta);

        assert_eq!(store.get_record("tasks", "t1").await.unwrap(), None);
        assert!(store.list_records("tasks").await.unwrap().is_empty());
        assert!(outbox(store).await.is_empty());
        assert_eq!(store.pending_count().await.unwrap(), 0);
        assert!(store.pending_keys().await.unwrap().is_empty());
        assert!(store.recovery_entries().await.unwrap().is_empty());
    }

    pub async fn set_meta_overwrites_identity_and_position(store: &dyn LocalStore) {
        let provisioned = SyncMeta {
            client_id: "replica-from-backup".into(),
            since: 77,
            generation: 4,
        };
        store.set_meta(&provisioned).await.unwrap();
        assert_eq!(store.meta().await.unwrap(), provisioned);
    }

    // ----- the record cache -----

    pub async fn records_round_trip_unchanged(store: &dyn LocalStore) {
        let payloads = [
            json!({ "title": "plain", "done": false, "n": 3 }),
            json!({ "nested": { "list": [1, "two", null, { "deep": true }] } }),
            json!({ "text": "quotes ' \" and a backslash \\ and a newline \n" }),
            json!({ "unicode": "naïve café 日本語 🚀" }),
            json!({ "big": 18_446_744_073_709_551_615u64, "small": -9_007_199_254_740_993i64 }),
            json!({ "float": 0.1 }),
            json!({}),
            json!([1, 2, 3]),
            json!("a bare string"),
            json!(42),
            Value::Null,
        ];
        for (n, data) in payloads.into_iter().enumerate() {
            let sent = task(&format!("t{n}"), data);
            store.put_record(&sent).await.unwrap();
            let got = store.get_record("tasks", &sent.id).await.unwrap();
            assert_eq!(got, Some(sent));
        }
    }

    pub async fn names_are_opaque_strings(store: &dyn LocalStore) {
        // Collection names and ids come from applications and, through the
        // changefeed, from other clients. Nothing about them is special.
        let names = [
            "with space",
            "semi;colon",
            "quote'; DROP TABLE records; --",
            "percent%and_underscore",
            "slash/and\\backslash",
            "ünïcödé-🔑",
            "",
        ];
        for name in names {
            let sent = record(name, name, json!({ "name": name }));
            store.put_record(&sent).await.unwrap();
            assert_eq!(store.get_record(name, name).await.unwrap(), Some(sent));
        }
        // `%` and `_` are not wildcards: no other collection matches.
        assert_eq!(
            store
                .list_records("percent%and_underscore")
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(store.list_records("%").await.unwrap().is_empty());
        // Ids are case-sensitive.
        store.put_record(&task("Mixed", json!(1))).await.unwrap();
        assert_eq!(store.get_record("tasks", "mixed").await.unwrap(), None);
    }

    pub async fn stamps_and_seqs_use_the_full_u64_range(store: &dyn LocalStore) {
        // HLC stamps are `wall_ms << 10 | counter`: present-day values are
        // around 2^51, and nothing in the protocol caps them below 2^64.
        for (n, value) in [0, 1, 1 << 51, i64::MAX as u64, 1 << 63, u64::MAX]
            .into_iter()
            .enumerate()
        {
            let mut sent = task(&format!("t{n}"), json!({}));
            sent.updated_at = value;
            sent.seq = value;
            store.put_record(&sent).await.unwrap();
            let got = store.get_record("tasks", &sent.id).await.unwrap().unwrap();
            assert_eq!((got.updated_at, got.seq), (value, value));

            let mut op = put_op(&format!("op{n}"), &sent.id, json!({}));
            op.updated_at = value;
            op.generation = value;
            store.apply_local(&sent, &op).await.unwrap();
            assert_eq!(outbox(store).await[n].op, op);
        }
        store.apply_remote(&[], u64::MAX).await.unwrap();
        assert_eq!(store.meta().await.unwrap().since, u64::MAX);
    }

    pub async fn a_later_write_replaces_the_record(store: &dyn LocalStore) {
        store
            .put_record(&task("t1", json!({ "v": 1 })))
            .await
            .unwrap();
        let mut newer = task("t1", json!({ "v": 2 }));
        newer.updated_at = 200;
        newer.seq = 9;
        store.put_record(&newer).await.unwrap();

        assert_eq!(store.get_record("tasks", "t1").await.unwrap(), Some(newer));
        assert_eq!(store.list_records("tasks").await.unwrap().len(), 1);
    }

    pub async fn listing_is_scoped_to_one_collection(store: &dyn LocalStore) {
        store
            .put_record(&record("tasks", "a", json!(1)))
            .await
            .unwrap();
        store
            .put_record(&record("tasks", "b", json!(2)))
            .await
            .unwrap();
        // The same id in another collection is another record.
        store
            .put_record(&record("notes", "a", json!(3)))
            .await
            .unwrap();

        let mut tasks: Vec<String> = store
            .list_records("tasks")
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.id)
            .collect();
        tasks.sort();
        assert_eq!(tasks, ["a", "b"]);
        assert_eq!(
            store.get_record("notes", "a").await.unwrap().unwrap().data,
            json!(3)
        );
        assert!(store.list_records("nothing-here").await.unwrap().is_empty());
    }

    pub async fn a_tombstone_removes_the_row_on_every_write_path(store: &dyn LocalStore) {
        let tombstone = |id: &str| Record::tombstone("tasks", id, 200);
        for id in ["direct", "remote", "local", "snapshot"] {
            store.put_record(&task(id, json!({}))).await.unwrap();
        }

        store.put_record(&tombstone("direct")).await.unwrap();
        store.apply_remote(&[tombstone("remote")], 5).await.unwrap();
        store
            .apply_local(&tombstone("local"), &delete_op("op-1", "local"))
            .await
            .unwrap();
        for id in ["direct", "remote", "local"] {
            assert_eq!(store.get_record("tasks", id).await.unwrap(), None, "{id}");
        }
        // Deleting what is not there is not an error.
        store.put_record(&tombstone("never-existed")).await.unwrap();

        // A snapshot never legitimately contains one, but if it does it
        // must not become a visible row either.
        store
            .replace_with_snapshot(&[tombstone("snapshot"), task("kept", json!({}))], 2, 9)
            .await
            .unwrap();
        let left = store.list_records("tasks").await.unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].id, "kept");
        assert!(!left[0].deleted);
    }

    // ----- remote changes and snapshots -----

    pub async fn remote_changes_and_their_cursor_land_together(store: &dyn LocalStore) {
        let mut a = task("a", json!({ "v": 1 }));
        a.seq = 41;
        let mut b = task("b", json!({ "v": 1 }));
        b.seq = 42;
        store
            .apply_remote(&[a.clone(), b.clone()], 42)
            .await
            .unwrap();

        assert_eq!(store.get_record("tasks", "a").await.unwrap(), Some(a));
        assert_eq!(store.get_record("tasks", "b").await.unwrap(), Some(b));
        let meta = store.meta().await.unwrap();
        assert_eq!((meta.since, meta.generation), (42, 0));

        // An empty page still moves the cursor (the server's high-water
        // mark can be ahead of the last row it sent), and touches nothing
        // else. The outbox is never involved.
        capture(store, "op-1", "mine", json!({})).await;
        store.apply_remote(&[], 50).await.unwrap();
        assert_eq!(store.meta().await.unwrap().since, 50);
        assert_eq!(store.list_records("tasks").await.unwrap().len(), 3);
        assert_eq!(queue(store).await, [("op-1".to_string(), false)]);
    }

    pub async fn a_snapshot_replaces_the_cache_and_nothing_else(store: &dyn LocalStore) {
        store.put_record(&task("stale", json!({}))).await.unwrap();
        store
            .put_record(&record("notes", "stale", json!({})))
            .await
            .unwrap();
        capture(store, "op-1", "pending", json!({ "mine": true })).await;
        store.mark_inflight(&ids(&["op-1"])).await.unwrap();
        let entry = RecoveryEntry {
            at_ms: 1,
            kind: RecoveryKind::Skipped,
            reason: None,
            ops: vec![],
            replaced: vec![],
        };
        store.add_recovery(&entry).await.unwrap();
        let identity = store.meta().await.unwrap().client_id;

        let mut fresh = task("fresh", json!({ "from": "server" }));
        fresh.seq = 12;
        store
            .replace_with_snapshot(&[fresh.clone()], 3, 12)
            .await
            .unwrap();

        // Every collection's rows are gone, including the row of the
        // record with queued work: putting that back is the engine's job.
        assert_eq!(store.list_records("tasks").await.unwrap(), [fresh]);
        assert!(store.list_records("notes").await.unwrap().is_empty());
        assert_eq!(
            store.meta().await.unwrap(),
            SyncMeta {
                client_id: identity,
                since: 12,
                generation: 3
            }
        );
        // Queued work, its frozen marks and the paper trail are untouched.
        assert_eq!(queue(store).await, [("op-1".to_string(), true)]);
        assert_eq!(store.recovery_entries().await.unwrap(), [entry]);

        // Adopting an empty workspace empties the cache.
        store.replace_with_snapshot(&[], 4, 12).await.unwrap();
        assert!(store.list_records("tasks").await.unwrap().is_empty());
        assert_eq!(store.meta().await.unwrap().generation, 4);
    }

    // ----- a snapshot staged page by page -----
    //
    // Staging is optional: a store that has no staging area says so when
    // asked to begin, and then there is nothing more to check.

    pub async fn a_staged_snapshot_is_out_of_sight_until_it_replaces_the_cache(
        store: &dyn LocalStore,
    ) {
        store.put_record(&task("stale", json!({}))).await.unwrap();
        store
            .put_record(&record("notes", "stale", json!({})))
            .await
            .unwrap();
        capture(store, "op-1", "pending", json!({ "mine": true })).await;
        store.mark_inflight(&ids(&["op-1"])).await.unwrap();
        let entry = RecoveryEntry {
            at_ms: 1,
            kind: RecoveryKind::Skipped,
            reason: None,
            ops: vec![],
            replaced: vec![],
        };
        store.add_recovery(&entry).await.unwrap();
        let before = store.meta().await.unwrap();
        let mut cache = store.list_records("tasks").await.unwrap();
        cache.sort_by(|a, b| a.id.cmp(&b.id));

        if !store.begin_staged_snapshot().await.unwrap() {
            return;
        }
        let mut fresh = task("fresh", json!({ "from": "server" }));
        fresh.seq = 12;
        // The whole range of both numbers survives the staging area too.
        let mut note = record("notes", "fresh", json!([1, "two", null]));
        (note.updated_at, note.seq) = (MAX_STAMP, u64::MAX);
        store.stage_snapshot(&[fresh.clone()]).await.unwrap();
        store.stage_snapshot(&[note.clone()]).await.unwrap();

        // Nothing has happened as far as a reader can tell...
        let mut seen = store.list_records("tasks").await.unwrap();
        seen.sort_by(|a, b| a.id.cmp(&b.id));
        assert_eq!(seen, cache);
        assert_eq!(store.get_record("tasks", "fresh").await.unwrap(), None);
        assert_eq!(store.meta().await.unwrap(), before);
        // ...while the engine can look at what is on its way, and only at
        // that: the cache is not the staging area.
        assert_eq!(
            store.staged_record("tasks", "fresh").await.unwrap(),
            Some(fresh.clone())
        );
        assert_eq!(
            store.staged_record("notes", "fresh").await.unwrap(),
            Some(note.clone())
        );
        assert_eq!(store.staged_record("tasks", "stale").await.unwrap(), None);

        store.replace_with_staged_snapshot(3, 12).await.unwrap();

        // As after `replace_with_snapshot`: every collection's rows are
        // replaced, and nothing else has changed.
        assert_eq!(store.list_records("tasks").await.unwrap(), [fresh]);
        assert_eq!(store.list_records("notes").await.unwrap(), [note]);
        assert_eq!(
            store.meta().await.unwrap(),
            SyncMeta {
                client_id: before.client_id,
                since: 12,
                generation: 3
            }
        );
        assert_eq!(queue(store).await, [("op-1".to_string(), true)]);
        assert_eq!(store.recovery_entries().await.unwrap(), [entry]);
        // The store goes on working on the adopted records.
        store.put_record(&task("later", json!({}))).await.unwrap();
        assert_eq!(store.list_records("tasks").await.unwrap().len(), 2);
    }

    pub async fn staging_keeps_the_last_version_handed_in_and_drops_deletions(
        store: &dyn LocalStore,
    ) {
        if !store.begin_staged_snapshot().await.unwrap() {
            return;
        }
        let version = |id: &str, n: u64| {
            let mut record = task(id, json!({ "version": n }));
            record.seq = n;
            record
        };
        store
            .stage_snapshot(&[version("a", 1), version("b", 2), version("c", 3)])
            .await
            .unwrap();
        // A later page: `a` again, `b` deleted, and `d` twice in one page.
        let mut gone = version("b", 5);
        gone.deleted = true;
        store
            .stage_snapshot(&[version("a", 4), gone, version("d", 6), version("d", 7)])
            .await
            .unwrap();
        // A page may be empty (a stretch of the feed that held deletions).
        store.stage_snapshot(&[]).await.unwrap();
        // A deletion of something never staged is nothing to object to.
        let mut never = version("never", 8);
        never.deleted = true;
        store.stage_snapshot(&[never]).await.unwrap();

        assert_eq!(
            store.staged_record("tasks", "a").await.unwrap(),
            Some(version("a", 4))
        );
        assert_eq!(store.staged_record("tasks", "b").await.unwrap(), None);

        store.replace_with_staged_snapshot(1, 8).await.unwrap();
        let mut adopted = store.list_records("tasks").await.unwrap();
        adopted.sort_by(|a, b| a.id.cmp(&b.id));
        assert_eq!(adopted, [version("a", 4), version("c", 3), version("d", 7)]);
    }

    /// An empty staging area must never be taken for an empty workspace:
    /// that would wipe the replica.
    pub async fn a_staged_snapshot_is_adopted_once_and_only_after_it_was_begun(
        store: &dyn LocalStore,
    ) {
        let kept = task("kept", json!({ "n": 1 }));
        store
            .replace_with_snapshot(std::slice::from_ref(&kept), 1, 4)
            .await
            .unwrap();
        if !store.begin_staged_snapshot().await.unwrap() {
            return;
        }
        // Begun, then begun again: the first reading was abandoned, and
        // what it staged is gone.
        store
            .stage_snapshot(&[task("abandoned", json!({}))])
            .await
            .unwrap();
        assert!(store.begin_staged_snapshot().await.unwrap());
        assert_eq!(
            store.staged_record("tasks", "abandoned").await.unwrap(),
            None
        );
        let adopted = task("adopted", json!({ "n": 2 }));
        store
            .stage_snapshot(std::slice::from_ref(&adopted))
            .await
            .unwrap();
        store.replace_with_staged_snapshot(2, 9).await.unwrap();

        // Used up. Nothing can be staged or adopted until the next begin,
        // and trying changes nothing: the cache is what was adopted.
        assert!(store.replace_with_staged_snapshot(3, 20).await.is_err());
        assert!(store.stage_snapshot(&[kept]).await.is_err());
        assert!(store.staged_record("tasks", "adopted").await.is_err());
        assert_eq!(store.list_records("tasks").await.unwrap(), [adopted]);
        let meta = store.meta().await.unwrap();
        assert_eq!((meta.generation, meta.since), (2, 9));

        // A snapshot of an empty workspace is begun like any other, and
        // then it does empty the cache.
        assert!(store.begin_staged_snapshot().await.unwrap());
        store.replace_with_staged_snapshot(4, 21).await.unwrap();
        assert!(store.list_records("tasks").await.unwrap().is_empty());
        assert_eq!(store.meta().await.unwrap().generation, 4);
    }

    pub async fn staged_stamps_count_towards_the_mark(store: &dyn LocalStore) {
        if !store.begin_staged_snapshot().await.unwrap() {
            return;
        }
        let stamped = |id: &str, updated_at: u64, deleted: bool| Record {
            updated_at,
            deleted,
            ..task(id, json!({}))
        };
        store
            .stage_snapshot(&[
                stamped("a", 5_000, false),
                // A deletion leaves no row, and its stamp counts all the same.
                stamped("b", 7_000, true),
                // Not a clock reading: stored, and not counted.
                stamped("c", MAX_STAMP + 1, false),
            ])
            .await
            .unwrap();
        store.replace_with_staged_snapshot(1, 3).await.unwrap();
        assert_eq!(store.max_stamp().await.unwrap(), 7_000);
        let far = store.get_record("tasks", "c").await.unwrap().unwrap();
        assert_eq!(far.updated_at, MAX_STAMP + 1);
    }

    // ----- capture and the outbox -----

    pub async fn a_capture_writes_the_record_and_queues_the_op(store: &dyn LocalStore) {
        let data = json!({ "title": "captured" });
        let op = put_op("op-1", "t1", data.clone());
        store
            .apply_local(&task("t1", data.clone()), &op)
            .await
            .unwrap();

        assert_eq!(
            store.get_record("tasks", "t1").await.unwrap().unwrap().data,
            data
        );
        assert_eq!(
            outbox(store).await,
            [PendingOp {
                op,
                inflight: false
            }]
        );
        assert_eq!(store.pending_count().await.unwrap(), 1);
        assert_eq!(
            store.pending_keys().await.unwrap(),
            [RecordKey::new("tasks", "t1")]
        );
    }

    pub async fn edits_to_one_record_coalesce_into_its_queued_op(store: &dyn LocalStore) {
        capture(store, "op-1", "t1", json!({ "v": 1 })).await;
        capture(store, "op-other", "t2", json!({})).await;

        // A second edit arrives with its own op id, a later stamp and a
        // newer generation.
        let mut second = put_op("op-2", "t1", json!({ "v": 2 }));
        second.updated_at = 250;
        second.generation = 6;
        store
            .apply_local(&task("t1", json!({ "v": 2 })), &second)
            .await
            .unwrap();

        // Still two ops, and t1's is still first in line under its
        // original id: only what would be sent has changed.
        let queued = outbox(store).await;
        assert_eq!(queued.len(), 2);
        assert_eq!(
            queued[0].op,
            Operation {
                op_id: "op-1".into(),
                ..second
            }
        );
        assert_eq!(queued[1].op.op_id, "op-other");
        assert_eq!(
            store.get_record("tasks", "t1").await.unwrap().unwrap().data,
            json!({ "v": 2 })
        );
    }

    pub async fn coalescing_follows_the_latest_kind(store: &dyn LocalStore) {
        // put, then delete: one delete, with no leftover payload.
        capture(store, "op-1", "t1", json!({ "v": 1 })).await;
        store
            .apply_local(
                &Record::tombstone("tasks", "t1", 100),
                &delete_op("op-2", "t1"),
            )
            .await
            .unwrap();
        let queued = outbox(store).await;
        assert_eq!(queued.len(), 1);
        assert_eq!(
            (&queued[0].op.op_id, queued[0].op.kind, &queued[0].op.data),
            (&"op-1".to_string(), OpKind::Delete, &None)
        );
        assert_eq!(store.get_record("tasks", "t1").await.unwrap(), None);

        // ...then put again: one put.
        capture(store, "op-3", "t1", json!({ "v": 3 })).await;
        let queued = outbox(store).await;
        assert_eq!(queued.len(), 1);
        assert_eq!(
            (queued[0].op.kind, &queued[0].op.data),
            (OpKind::Put, &Some(json!({ "v": 3 })))
        );
        assert!(store.get_record("tasks", "t1").await.unwrap().is_some());
    }

    pub async fn a_frozen_op_is_never_coalesced_into(store: &dyn LocalStore) {
        capture(store, "op-1", "t1", json!({ "v": 1 })).await;
        store.mark_inflight(&ids(&["op-1"])).await.unwrap();
        let frozen = outbox(store).await[0].clone();
        assert!(frozen.inflight);

        // The next edit must queue behind the frozen op, not alter it.
        capture(store, "op-2", "t1", json!({ "v": 2 })).await;
        // And the one after that coalesces into the new, unfrozen op.
        capture(store, "op-3", "t1", json!({ "v": 3 })).await;

        let queued = outbox(store).await;
        assert_eq!(queued.len(), 2);
        assert_eq!(queued[0], frozen, "the sent op is byte-for-byte unchanged");
        assert_eq!(
            (
                queued[1].op.op_id.as_str(),
                &queued[1].op.data,
                queued[1].inflight
            ),
            ("op-2", &Some(json!({ "v": 3 })), false)
        );
        // One record, two ops: counted twice, listed once.
        assert_eq!(store.pending_count().await.unwrap(), 2);
        assert_eq!(store.pending_keys().await.unwrap().len(), 1);
    }

    pub async fn a_record_with_no_queued_op_starts_a_new_one(store: &dyn LocalStore) {
        capture(store, "op-1", "t1", json!({ "v": 1 })).await;
        store.remove_ops(&ids(&["op-1"])).await.unwrap();
        capture(store, "op-2", "t1", json!({ "v": 2 })).await;
        assert_eq!(queue(store).await, [("op-2".to_string(), false)]);
    }

    pub async fn the_outbox_is_first_in_first_out(store: &dyn LocalStore) {
        for n in 0..5 {
            capture(store, &format!("op-{n}"), &format!("t{n}"), json!({})).await;
        }
        // Re-editing an early record does not move it to the back.
        capture(store, "op-late", "t1", json!({ "edited": true })).await;

        let order: Vec<String> = queue(store).await.into_iter().map(|(id, _)| id).collect();
        assert_eq!(order, ["op-0", "op-1", "op-2", "op-3", "op-4"]);

        // The limit takes from the front.
        let first_two = store.pending_ops(2).await.unwrap();
        assert_eq!(first_two.len(), 2);
        assert_eq!(first_two[1].op.op_id, "op-1");
        assert!(store.pending_ops(0).await.unwrap().is_empty());
        assert_eq!(store.pending_ops(5).await.unwrap().len(), 5);
        assert_eq!(store.pending_ops(6).await.unwrap().len(), 5);
    }

    pub async fn freezing_marks_exactly_the_named_ops(store: &dyn LocalStore) {
        for n in 0..3 {
            capture(store, &format!("op-{n}"), &format!("t{n}"), json!({})).await;
        }
        store
            .mark_inflight(&ids(&["op-0", "op-2", "no-such-op"]))
            .await
            .unwrap();
        assert_eq!(
            queue(store).await,
            [
                ("op-0".to_string(), true),
                ("op-1".to_string(), false),
                ("op-2".to_string(), true)
            ]
        );
        // Freezing is idempotent, and an empty batch is fine.
        store.mark_inflight(&ids(&["op-0"])).await.unwrap();
        store.mark_inflight(&[]).await.unwrap();
        assert_eq!(queue(store).await.iter().filter(|(_, f)| *f).count(), 2);
    }

    pub async fn removing_takes_exactly_the_named_ops(store: &dyn LocalStore) {
        for n in 0..4 {
            capture(
                store,
                &format!("op-{n}"),
                &format!("t{n}"),
                json!({ "n": n }),
            )
            .await;
        }
        store.mark_inflight(&ids(&["op-1", "op-2"])).await.unwrap();

        store
            .remove_ops(&ids(&["op-1", "no-such-op"]))
            .await
            .unwrap();
        assert_eq!(
            queue(store).await,
            [
                ("op-0".to_string(), false),
                ("op-2".to_string(), true),
                ("op-3".to_string(), false)
            ]
        );
        // Acknowledging an op says nothing about the record: it stays.
        assert!(store.get_record("tasks", "t1").await.unwrap().is_some());

        store.remove_ops(&[]).await.unwrap();
        store
            .remove_ops(&ids(&["op-0", "op-2", "op-3"]))
            .await
            .unwrap();
        assert!(outbox(store).await.is_empty());
        assert_eq!(store.pending_count().await.unwrap(), 0);
        assert!(store.pending_keys().await.unwrap().is_empty());
    }

    pub async fn a_rebase_restamps_the_generation_and_nothing_else(store: &dyn LocalStore) {
        for n in 0..3 {
            capture(
                store,
                &format!("op-{n}"),
                &format!("t{n}"),
                json!({ "n": n }),
            )
            .await;
        }
        // A fenced push is rejected whole, so frozen ops are rebased too.
        store.mark_inflight(&ids(&["op-0"])).await.unwrap();
        let before = outbox(store).await;

        store
            .set_op_generations(&ids(&["op-0", "op-1", "no-such-op"]), 7)
            .await
            .unwrap();

        let after = outbox(store).await;
        for (was, is) in before.iter().zip(&after) {
            let expected_generation = if was.op.op_id == "op-2" { 1 } else { 7 };
            assert_eq!(
                *is,
                PendingOp {
                    op: Operation {
                        generation: expected_generation,
                        ..was.op.clone()
                    },
                    inflight: was.inflight
                }
            );
        }
    }

    pub async fn a_queued_op_can_be_rewritten_but_a_frozen_one_cannot(store: &dyn LocalStore) {
        capture(store, "op-queued", "t1", json!({ "v": 1 })).await;
        capture(store, "op-frozen", "t2", json!({ "v": 1 })).await;
        store.mark_inflight(&ids(&["op-frozen"])).await.unwrap();
        let frozen = outbox(store).await[1].clone();

        store
            .rewrite_op("op-queued", json!({ "merged": true }), 300)
            .await
            .unwrap();
        let rewritten = &outbox(store).await[0];
        assert_eq!(
            (&rewritten.op.data, rewritten.op.updated_at),
            (&Some(json!({ "merged": true })), 300)
        );
        // Identity, kind, generation and place in line are not the
        // rewrite's to change. Nor is the record: that is a separate call.
        assert_eq!(
            (
                rewritten.op.op_id.as_str(),
                rewritten.op.kind,
                rewritten.op.generation
            ),
            ("op-queued", OpKind::Put, 1)
        );
        assert_eq!(
            store.get_record("tasks", "t1").await.unwrap().unwrap().data,
            json!({ "v": 1 })
        );

        // The server may already hold a receipt for the frozen op's exact
        // payload. Refusing loudly beats silently sending something else.
        let refused = store
            .rewrite_op("op-frozen", json!({ "merged": true }), 300)
            .await;
        assert!(
            matches!(refused, Err(StoreError::Backend(_))),
            "{refused:?}"
        );
        assert_eq!(outbox(store).await[1], frozen);

        // The op was acknowledged in the meantime: nothing to rewrite.
        store
            .rewrite_op("no-such-op", json!({}), 300)
            .await
            .unwrap();
        assert_eq!(outbox(store).await.len(), 2);
    }

    // ----- the recovery log -----

    pub async fn the_recovery_log_keeps_entries_in_order_until_cleared(store: &dyn LocalStore) {
        let refused = RecoveryEntry {
            at_ms: 1_700_000_000_000,
            kind: RecoveryKind::Refused,
            reason: Some("payload of 9 bytes exceeds cap 4".into()),
            ops: vec![put_op("op-1", "t1", json!({ "big": "payload" }))],
            replaced: vec![],
        };
        let replay = RecoveryEntry {
            at_ms: 1_700_000_000_001,
            kind: RecoveryKind::RestoreReplay,
            reason: None,
            ops: vec![delete_op("op-2", "t2"), put_op("op-3", "t3", json!([1, 2]))],
            replaced: vec![task("t3", json!({ "restored": true }))],
        };
        store.add_recovery(&refused).await.unwrap();
        store.add_recovery(&replay).await.unwrap();
        // The same content twice is two entries: the log does not dedupe.
        store.add_recovery(&refused).await.unwrap();

        assert_eq!(
            store.recovery_entries().await.unwrap(),
            [refused.clone(), replay, refused]
        );
        // Reading does not consume.
        assert_eq!(store.recovery_entries().await.unwrap().len(), 3);

        store.clear_recovery().await.unwrap();
        assert!(store.recovery_entries().await.unwrap().is_empty());
        store.clear_recovery().await.unwrap();

        // The log is independent of everything else in the store.
        capture(store, "op-9", "t9", json!({})).await;
        store.clear_recovery().await.unwrap();
        assert_eq!(store.pending_count().await.unwrap(), 1);
    }

    // ----- what the engine remembers across restarts -----

    pub async fn the_stamp_mark_counts_every_write_and_never_drops(store: &dyn LocalStore) {
        let stamped = |id: &str, updated_at: u64| Record {
            updated_at,
            ..task(id, json!({}))
        };
        assert_eq!(store.max_stamp().await.unwrap(), 0);

        store.put_record(&stamped("t1", 100)).await.unwrap();
        assert_eq!(store.max_stamp().await.unwrap(), 100);

        // A deletion leaves no row behind, and is exactly the stamp a
        // replica must not forget: its next edit of that id has to outrank
        // the tombstone the server still holds.
        store
            .apply_remote(&[Record::tombstone("tasks", "t1", 500)], 1)
            .await
            .unwrap();
        assert_eq!(store.get_record("tasks", "t1").await.unwrap(), None);
        assert_eq!(store.max_stamp().await.unwrap(), 500);

        // A capture counts, by its record and by its op.
        let op = Operation {
            updated_at: 600,
            ..put_op("op-1", "t2", json!({}))
        };
        store.apply_local(&stamped("t2", 600), &op).await.unwrap();
        assert_eq!(store.max_stamp().await.unwrap(), 600);

        // So does a rewrite, which restamps an op without a record write.
        store.rewrite_op("op-1", json!({}), 700).await.unwrap();
        assert_eq!(store.max_stamp().await.unwrap(), 700);

        // A snapshot replaces every row. What it brings counts; what it
        // removes is not forgotten.
        store
            .replace_with_snapshot(&[stamped("t3", 50)], 1, 9)
            .await
            .unwrap();
        assert_eq!(store.max_stamp().await.unwrap(), 700);
        store
            .replace_with_snapshot(&[stamped("t3", 900)], 1, 9)
            .await
            .unwrap();
        assert_eq!(store.max_stamp().await.unwrap(), 900);

        // Nothing lowers it: not an older write, not an emptied outbox.
        store.put_record(&stamped("t3", 1)).await.unwrap();
        store.remove_ops(&ids(&["op-1"])).await.unwrap();
        assert_eq!(store.max_stamp().await.unwrap(), 900);
    }

    pub async fn stamps_beyond_the_valid_range_do_not_count_towards_the_mark(
        store: &dyn LocalStore,
    ) {
        let stamped = |id: &str, updated_at: u64| Record {
            updated_at,
            ..task(id, json!({}))
        };
        store.put_record(&stamped("sane", 100)).await.unwrap();

        // A record like this can only come from a misbehaving peer. It is
        // stored as sent, but it is not a clock reading: counting it would
        // hide every real stamp this replica has seen.
        for (id, absurd) in [("a", MAX_STAMP + 1), ("b", u64::MAX)] {
            let record = stamped(id, absurd);
            store.put_record(&record).await.unwrap();
            assert_eq!(
                store.get_record("tasks", id).await.unwrap(),
                Some(record.clone())
            );
            let op = Operation {
                updated_at: absurd,
                ..put_op(&format!("op-{id}"), id, json!({}))
            };
            store.apply_local(&record, &op).await.unwrap();
            store.apply_remote(&[record], 1).await.unwrap();
        }
        assert_eq!(store.max_stamp().await.unwrap(), 100);

        // The largest valid stamp itself does count.
        store.put_record(&stamped("last", MAX_STAMP)).await.unwrap();
        assert_eq!(store.max_stamp().await.unwrap(), MAX_STAMP);
    }

    pub async fn the_repair_flag_stays_as_set_whatever_else_happens(store: &dyn LocalStore) {
        assert!(!store.repair_pending().await.unwrap());

        store.set_repair_pending(true).await.unwrap();
        // Setting it twice is not an error.
        store.set_repair_pending(true).await.unwrap();
        assert!(store.repair_pending().await.unwrap());

        // The flag is cleared by the engine, once its repair has succeeded,
        // and by nothing else: not by the writes a failed attempt may have
        // got through first.
        let meta = SyncMeta {
            since: 5,
            generation: 2,
            ..store.meta().await.unwrap()
        };
        store.set_meta(&meta).await.unwrap();
        store
            .replace_with_snapshot(&[task("t1", json!({}))], 2, 5)
            .await
            .unwrap();
        capture(store, "op-1", "t1", json!({})).await;
        store.remove_ops(&ids(&["op-1"])).await.unwrap();
        store.clear_recovery().await.unwrap();
        assert!(store.repair_pending().await.unwrap());
        // And it is not part of the replica's position.
        assert_eq!(store.meta().await.unwrap(), meta);

        store.set_repair_pending(false).await.unwrap();
        assert!(!store.repair_pending().await.unwrap());
    }

    // ----- payload depth -----

    /// The deepest payload the protocol allows comes back from every place
    /// a store keeps payloads in: the record cache, the outbox, and the
    /// recovery log, where it sits inside an entry.
    pub async fn a_payload_at_the_depth_limit_round_trips(store: &dyn LocalStore) {
        let data = nested(MAX_PAYLOAD_DEPTH);
        capture(store, "op-1", "deep", data.clone()).await;
        let row = store.get_record("tasks", "deep").await.unwrap();
        assert_eq!(row.expect("kept").data, data);
        let queued = outbox(store).await;
        assert_eq!(queued[0].op.data, Some(data.clone()));

        let entry = RecoveryEntry {
            at_ms: 1,
            kind: RecoveryKind::Refused,
            reason: None,
            ops: vec![queued[0].op.clone()],
            replaced: vec![task("deep", data)],
        };
        store.add_recovery(&entry).await.unwrap();
        assert_eq!(store.recovery_entries().await.unwrap(), [entry]);
    }

    /// Past that limit a store may take a local write or turn it away.
    /// What it must not do is take it and then be unable to read it: one
    /// unreadable row stops the queue and fails every listing.
    pub async fn a_store_keeps_nothing_it_cannot_hand_out_again(store: &dyn LocalStore) {
        capture(store, "op-1", "a", json!({})).await;
        let deep = nested(MAX_PAYLOAD_DEPTH + 100);

        let captured = store
            .apply_local(
                &task("deep", deep.clone()),
                &put_op("op-2", "deep", deep.clone()),
            )
            .await;
        let row = store.get_record("tasks", "deep").await.unwrap();
        let queued = outbox(store).await;
        match captured {
            Ok(()) => {
                assert_eq!(row.expect("kept").data, deep);
                assert_eq!(queued.len(), 2);
                assert_eq!(queued[1].op.data, Some(deep.clone()));
            }
            Err(StoreError::Backend(_)) => {
                assert_eq!(row, None, "a refused capture writes nothing");
                assert_eq!(queued.len(), 1);
            }
        }

        let written = store.put_record(&task("plain", deep.clone())).await;
        let row = store.get_record("tasks", "plain").await.unwrap();
        match written {
            Ok(()) => assert_eq!(row.expect("kept").data, deep),
            Err(StoreError::Backend(_)) => assert_eq!(row, None),
        }

        // Either way everything can still be read.
        assert!(store
            .list_records("tasks")
            .await
            .unwrap()
            .iter()
            .any(|r| r.id == "a"));
        assert_eq!(outbox(store).await[0].op.op_id, "op-1");
    }

    // ----- concurrent reads -----

    /// The application reads the store directly while the engine writes
    /// it. A capture is one atomic step, so no reader may ever catch a
    /// record without its op or an op without its record.
    pub async fn readers_never_see_half_a_capture(store: &dyn LocalStore) {
        const CAPTURES: usize = 150;

        let writer = async {
            for n in 0..CAPTURES {
                capture(
                    store,
                    &format!("op-{n}"),
                    &format!("t{n}"),
                    json!({ "n": n }),
                )
                .await;
            }
        };
        // Ops seen first, records looked up afterwards: the writer only
        // adds, so every record must be there by then.
        let op_then_record = async {
            while store.pending_count().await.unwrap() < CAPTURES {
                for key in store.pending_keys().await.unwrap() {
                    let row = store.get_record(&key.collection, &key.id).await.unwrap();
                    assert!(row.is_some(), "queued op for {key} without its record");
                }
            }
        };
        // And the other way round.
        let record_then_op = async {
            loop {
                let rows = store.list_records("tasks").await.unwrap();
                let queued = store.pending_keys().await.unwrap();
                for row in &rows {
                    assert!(
                        queued.contains(&row.key()),
                        "record {} without its queued op",
                        row.id
                    );
                }
                if rows.len() == CAPTURES {
                    break;
                }
            }
        };
        tokio::join!(writer, op_then_record, record_then_op);
        assert_eq!(store.pending_count().await.unwrap(), CAPTURES);
    }
}

/// Instantiate every check in [`checks`] as a test, for one store.
/// `$fixture` evaluates to `(store, guard)`.
macro_rules! contract_suite {
    ($module:ident, $fixture:expr) => {
        contract_suite!(@each $module, $fixture;
            a_fresh_store_is_empty_and_has_an_identity,
            set_meta_overwrites_identity_and_position,
            records_round_trip_unchanged,
            a_payload_at_the_depth_limit_round_trips,
            a_store_keeps_nothing_it_cannot_hand_out_again,
            names_are_opaque_strings,
            stamps_and_seqs_use_the_full_u64_range,
            a_later_write_replaces_the_record,
            listing_is_scoped_to_one_collection,
            a_tombstone_removes_the_row_on_every_write_path,
            remote_changes_and_their_cursor_land_together,
            a_snapshot_replaces_the_cache_and_nothing_else,
            a_staged_snapshot_is_out_of_sight_until_it_replaces_the_cache,
            staging_keeps_the_last_version_handed_in_and_drops_deletions,
            a_staged_snapshot_is_adopted_once_and_only_after_it_was_begun,
            staged_stamps_count_towards_the_mark,
            a_capture_writes_the_record_and_queues_the_op,
            edits_to_one_record_coalesce_into_its_queued_op,
            coalescing_follows_the_latest_kind,
            a_frozen_op_is_never_coalesced_into,
            a_record_with_no_queued_op_starts_a_new_one,
            the_outbox_is_first_in_first_out,
            freezing_marks_exactly_the_named_ops,
            removing_takes_exactly_the_named_ops,
            a_rebase_restamps_the_generation_and_nothing_else,
            a_queued_op_can_be_rewritten_but_a_frozen_one_cannot,
            the_recovery_log_keeps_entries_in_order_until_cleared,
            the_stamp_mark_counts_every_write_and_never_drops,
            stamps_beyond_the_valid_range_do_not_count_towards_the_mark,
            the_repair_flag_stays_as_set_whatever_else_happens,
            readers_never_see_half_a_capture,
        );
    };
    // A check that exists but is not listed above is reported by the
    // compiler as dead code, so the list cannot silently fall behind.
    (@each $module:ident, $fixture:expr; $($check:ident),* $(,)?) => {
        mod $module {
            use super::*;
            $(
                #[tokio::test]
                async fn $check() {
                    let (store, _guard) = $fixture;
                    checks::$check(&store).await;
                }
            )*
        }
    };
}

contract_suite!(memory, (MemoryStore::new(), ()));

contract_suite!(
    sqlite_in_memory,
    (SqliteStore::open_in_memory().unwrap(), ())
);

contract_suite!(sqlite_file, {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteStore::open(dir.path().join("replica.db")).unwrap();
    (store, dir)
});
