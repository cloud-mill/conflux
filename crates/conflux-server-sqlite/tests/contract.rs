//! The `ServerStore` contract, as one suite run against every
//! implementation that ships with Conflux.
//!
//! Each function in [`checks`] states one obligation from the trait's
//! documentation (`conflux_server::store`) and verifies it through the
//! trait alone. `SyncCore` and every replica behind it assume all of them,
//! so a store that passes here can be put under a server with confidence.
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
//!
//! The suite cannot see durability: that a store still passes after it is
//! closed and opened again is checked per implementation (`store.rs` here).

use conflux_core::types::{Record, MAX_PAYLOAD_DEPTH};
use conflux_server::{ChangePage, MemoryServerStore, ServerStore, WorkspaceMeta};
use conflux_server_sqlite::SqliteServerStore;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};

const WS: &str = "ws";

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

/// A task whose payload and stamp say which version it is.
fn task(id: &str, version: u64) -> Record {
    Record {
        updated_at: version,
        ..record("tasks", id, json!({ "version": version }))
    }
}

fn meta(generation: u64, cursor: u64) -> WorkspaceMeta {
    WorkspaceMeta { generation, cursor }
}

/// A page as `(id, seq)` pairs, in the order it came.
fn ids(page: &ChangePage) -> Vec<(&str, u64)> {
    page.changes
        .iter()
        .map(|r| (r.id.as_str(), r.seq))
        .collect()
}

/// Follow the changefeed from `since` to its end, `limit` rows at a time.
/// Returns every row seen and the cursor the last page handed out.
async fn drain(store: &dyn ServerStore, mut since: u64, limit: usize) -> (Vec<Record>, u64) {
    let mut seen = Vec::new();
    loop {
        let page = store.changes_since(WS, since, limit).await.unwrap();
        assert!(page.cursor >= since, "a cursor went backwards");
        assert!(page.changes.len() <= limit, "a page exceeded its limit");
        since = page.cursor;
        seen.extend(page.changes);
        if !page.has_more {
            return (seen, since);
        }
    }
}

mod checks {
    use super::*;

    // ----- a new workspace -----

    pub async fn an_untouched_workspace_is_empty_at_generation_one(store: &dyn ServerStore) {
        // Asked twice: looking at a workspace is not what creates it, and
        // must not move anything.
        for _ in 0..2 {
            assert_eq!(store.meta(WS).await.unwrap(), meta(1, 0));
            assert_eq!(store.get(WS, "tasks", "t1").await.unwrap(), None);
            assert_eq!(store.op_receipt(WS, "op-1").await.unwrap(), None);
            let page = store.changes_since(WS, 0, 10).await.unwrap();
            assert!(page.changes.is_empty() && !page.has_more);
            assert_eq!(page.cursor, 0);
            let (records, at) = store.snapshot(WS).await.unwrap();
            assert!(records.is_empty());
            assert_eq!(at, meta(1, 0));
        }
    }

    // ----- rows -----

    pub async fn apply_assigns_increasing_seqs_and_overrides_the_callers(store: &dyn ServerStore) {
        let mut sent = task("a", 1);
        sent.seq = 999;
        assert_eq!(store.apply(WS, sent).await.unwrap(), 1);
        assert_eq!(store.apply(WS, task("b", 1)).await.unwrap(), 2);
        assert_eq!(store.apply(WS, task("a", 2)).await.unwrap(), 3);

        let a = store.get(WS, "tasks", "a").await.unwrap().unwrap();
        assert_eq!((a.seq, a.updated_at), (3, 2));
        assert_eq!(store.meta(WS).await.unwrap(), meta(1, 3));
    }

    pub async fn records_round_trip_unchanged(store: &dyn ServerStore) {
        let payloads = [
            json!({ "title": "plain", "done": false, "n": 3 }),
            json!({ "nested": { "list": [1, "two", null, { "deep": true }] } }),
            json!({ "text": "quotes ' \" and a backslash \\ and a newline \n" }),
            json!({ "unicode": "naïve café 日本語 🚀" }),
            json!({ "big": 18_446_744_073_709_551_615u64, "small": -9_007_199_254_740_993i64 }),
            json!({ "float": 0.1 }),
            json!({ "_f": { "title": 1_024 }, "title": "field clocks are payload too" }),
            json!({}),
            json!([1, 2, 3]),
            json!("a bare string"),
            json!(42),
            Value::Null,
        ];
        for (n, data) in payloads.into_iter().enumerate() {
            let mut sent = record("tasks", &format!("t{n}"), data);
            sent.seq = store.apply(WS, sent.clone()).await.unwrap();
            let got = store.get(WS, "tasks", &sent.id).await.unwrap();
            assert_eq!(got, Some(sent));
        }
        // The feed and the snapshot hand out the same rows as `get`.
        let (fed, _) = drain(store, 0, 5).await;
        let (mut live, _) = store.snapshot(WS).await.unwrap();
        live.sort_by_key(|r| r.seq);
        assert_eq!(fed, live);
        for row in fed {
            assert_eq!(
                store.get(WS, "tasks", &row.id).await.unwrap(),
                Some(row.clone())
            );
        }
    }

    pub async fn a_payload_at_the_depth_limit_round_trips(store: &dyn ServerStore) {
        // The deepest payload the protocol allows, and so the deepest a
        // push can hand a store.
        let mut data = json!("leaf");
        for level in 0..MAX_PAYLOAD_DEPTH {
            data = if level % 2 == 0 {
                Value::Array(vec![data])
            } else {
                Value::Object([("in".to_string(), data)].into_iter().collect())
            };
        }
        let mut sent = record("tasks", "deep", data);
        sent.seq = store.apply(WS, sent.clone()).await.unwrap();
        assert_eq!(
            store.get(WS, "tasks", "deep").await.unwrap(),
            Some(sent.clone())
        );
        let (fed, _) = drain(store, 0, 5).await;
        assert_eq!(fed, [sent.clone()]);
        let (live, _) = store.snapshot(WS).await.unwrap();
        assert_eq!(live, [sent]);
    }

    pub async fn a_store_keeps_nothing_it_cannot_hand_out_again(store: &dyn ServerStore) {
        // Deeper than the protocol allows. A store may take such a payload
        // or turn it away; what it must not do is take it and then fail to
        // read it, because one unreadable row breaks every pull and every
        // snapshot of its workspace.
        store.apply(WS, task("a", 1)).await.unwrap();
        let mut data = json!("leaf");
        for _ in 0..MAX_PAYLOAD_DEPTH + 100 {
            data = Value::Array(vec![data]);
        }
        let deep = record("tasks", "deep", data);
        match store.apply(WS, deep.clone()).await {
            Ok(seq) => {
                let got = store.get(WS, "tasks", "deep").await.unwrap().expect("kept");
                assert_eq!(got, Record { seq, ..deep });
                assert_eq!(store.meta(WS).await.unwrap(), meta(1, 2));
            }
            Err(_) => {
                assert_eq!(store.get(WS, "tasks", "deep").await.unwrap(), None);
                assert_eq!(store.meta(WS).await.unwrap(), meta(1, 1));
            }
        }
        // Either way the workspace can still be read, by every path.
        let (fed, cursor) = drain(store, 0, 5).await;
        let (live, at) = store.snapshot(WS).await.unwrap();
        assert_eq!(fed.len(), live.len());
        assert_eq!(cursor, at.cursor);
        assert!(fed.iter().any(|row| row.id == "a"));
    }

    pub async fn names_are_opaque_strings(store: &dyn ServerStore) {
        // Workspace ids come from an authenticator, collection names, ids
        // and op ids from clients. Nothing about any of them is special.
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
            let mut sent = record(name, name, json!({ "name": name }));
            sent.seq = store
                .apply_with_receipt(name, sent.clone(), name)
                .await
                .unwrap();
            assert_eq!(store.get(name, name, name).await.unwrap(), Some(sent));
            assert_eq!(store.op_receipt(name, name).await.unwrap(), Some(1));
            assert_eq!(store.meta(name).await.unwrap(), meta(1, 1));
        }
        // `%` and `_` are not wildcards: no other workspace matches.
        assert_eq!(store.meta("%").await.unwrap(), meta(1, 0));
        assert_eq!(store.op_receipt("%", "%").await.unwrap(), None);
        assert!(store
            .snapshot("percent_and_underscore")
            .await
            .unwrap()
            .0
            .is_empty());
        // Names are case-sensitive, in every position.
        store
            .apply(WS, record("Tasks", "Mixed", json!(1)))
            .await
            .unwrap();
        assert_eq!(store.get(WS, "tasks", "Mixed").await.unwrap(), None);
        assert_eq!(store.get(WS, "Tasks", "mixed").await.unwrap(), None);
        assert_eq!(store.get("WS", "Tasks", "Mixed").await.unwrap(), None);
        assert!(store.get(WS, "Tasks", "Mixed").await.unwrap().is_some());
    }

    pub async fn stamps_use_the_full_u64_range(store: &dyn ServerStore) {
        // `SyncCore` refuses stamps above `MAX_STAMP` before they reach a
        // store, but a store is also written by restores and admin tools;
        // it must hand back what it was given.
        let values = [0, 1, 1 << 51, i64::MAX as u64, 1 << 63, u64::MAX];
        for (n, value) in values.into_iter().enumerate() {
            let id = format!("t{n}");
            let mut sent = record("tasks", &id, json!({}));
            sent.updated_at = value;
            store.apply(WS, sent).await.unwrap();
            let got = store.get(WS, "tasks", &id).await.unwrap().unwrap();
            assert_eq!(got.updated_at, value);

            // A receipt records whatever seq it is given.
            let op = format!("op{n}");
            store.record_receipt(WS, &op, value).await.unwrap();
            assert_eq!(store.op_receipt(WS, &op).await.unwrap(), Some(value));
        }
        let (fed, _) = drain(store, 0, 100).await;
        let stamps: Vec<u64> = fed.iter().map(|r| r.updated_at).collect();
        assert_eq!(stamps, values);
    }

    pub async fn the_same_id_in_two_collections_is_two_records(store: &dyn ServerStore) {
        store.apply(WS, task("x", 1)).await.unwrap();
        let mut note = task("x", 2);
        note.collection = "notes".into();
        store.apply(WS, note).await.unwrap();

        let in_tasks = store.get(WS, "tasks", "x").await.unwrap().unwrap();
        let in_notes = store.get(WS, "notes", "x").await.unwrap().unwrap();
        assert_eq!((in_tasks.updated_at, in_notes.updated_at), (1, 2));
        assert_eq!(
            store.changes_since(WS, 0, 10).await.unwrap().changes.len(),
            2
        );
        assert_eq!(store.snapshot(WS).await.unwrap().0.len(), 2);
    }

    // ----- the changefeed -----

    pub async fn the_changefeed_is_compacted_to_the_latest_version_of_each_record(
        store: &dyn ServerStore,
    ) {
        for version in 1..=5 {
            store.apply(WS, task("busy", version)).await.unwrap();
        }
        store.apply(WS, task("quiet", 1)).await.unwrap();

        // Six writes, two rows: a replica starting from zero fetches each
        // record once, at its current seq.
        let page = store.changes_since(WS, 0, 100).await.unwrap();
        assert_eq!(ids(&page), [("busy", 5), ("quiet", 6)]);
        assert_eq!(page.changes[0].data, json!({ "version": 5 }));

        // A replica that had seen seq 3 (an old version of `busy`) is sent
        // the current one.
        let page = store.changes_since(WS, 3, 100).await.unwrap();
        assert_eq!(ids(&page), [("busy", 5), ("quiet", 6)]);
        // One that had seen the current one is not sent it again.
        let page = store.changes_since(WS, 5, 100).await.unwrap();
        assert_eq!(ids(&page), [("quiet", 6)]);
    }

    pub async fn paging_hands_out_cursors_that_never_skip_a_row(store: &dyn ServerStore) {
        for id in ["a", "b", "c", "d", "e"] {
            store.apply(WS, task(id, 1)).await.unwrap();
        }

        let first = store.changes_since(WS, 0, 2).await.unwrap();
        assert_eq!(ids(&first), [("a", 1), ("b", 2)]);
        assert!(first.has_more);
        assert_eq!(first.cursor, 2, "a full page vouches only for its rows");

        let second = store.changes_since(WS, first.cursor, 2).await.unwrap();
        assert_eq!(ids(&second), [("c", 3), ("d", 4)]);
        assert!(second.has_more);

        let last = store.changes_since(WS, second.cursor, 2).await.unwrap();
        assert_eq!(ids(&last), [("e", 5)]);
        assert!(!last.has_more);
        assert_eq!(last.cursor, 5);

        // Caught up: an empty page at the same cursor, however often asked.
        for _ in 0..2 {
            let idle = store.changes_since(WS, last.cursor, 2).await.unwrap();
            assert!(idle.changes.is_empty() && !idle.has_more);
            assert_eq!(idle.cursor, 5);
        }
    }

    pub async fn a_page_that_exactly_drains_the_feed_reports_no_more(store: &dyn ServerStore) {
        store.apply(WS, task("a", 1)).await.unwrap();
        store.apply(WS, task("b", 1)).await.unwrap();
        let page = store.changes_since(WS, 0, 2).await.unwrap();
        assert_eq!(page.changes.len(), 2);
        assert!(!page.has_more);
        assert_eq!(page.cursor, 2);
    }

    pub async fn the_final_page_advances_past_seqs_that_compaction_left_empty(
        store: &dyn ServerStore,
    ) {
        // Seqs 1 to 4 all belonged to one record; only 4 still has a row.
        for version in 1..=4 {
            store.apply(WS, task("a", version)).await.unwrap();
        }
        let page = store.changes_since(WS, 0, 10).await.unwrap();
        assert_eq!(ids(&page), [("a", 4)]);
        assert_eq!(page.cursor, 4);
        // A replica that stopped at an emptied seq is not left there.
        let page = store.changes_since(WS, 2, 10).await.unwrap();
        assert_eq!(ids(&page), [("a", 4)]);
        assert_eq!(page.cursor, 4);
    }

    pub async fn a_page_never_vouches_for_rows_it_did_not_return(store: &dyn ServerStore) {
        for id in ["a", "b", "c"] {
            store.apply(WS, task(id, 1)).await.unwrap();
        }
        // `SyncCore` never asks for an empty page, but a store asked for
        // one must not claim the rows it held back.
        let none = store.changes_since(WS, 0, 0).await.unwrap();
        assert!(none.changes.is_empty());
        assert!(none.has_more);
        assert_eq!(none.cursor, 0);
        let none = store.changes_since(WS, 1, 0).await.unwrap();
        assert!(none.changes.is_empty() && none.has_more);
        assert_eq!(none.cursor, 1);
        // With nothing held back, an empty page is simply the end.
        let end = store.changes_since(WS, 3, 0).await.unwrap();
        assert!(end.changes.is_empty() && !end.has_more);
        assert_eq!(end.cursor, 3);
    }

    pub async fn an_unbounded_limit_returns_everything(store: &dyn ServerStore) {
        for n in 0..25 {
            store.apply(WS, task(&format!("t{n}"), 1)).await.unwrap();
        }
        let page = store.changes_since(WS, 0, usize::MAX).await.unwrap();
        assert_eq!(page.changes.len(), 25);
        assert!(!page.has_more);
        assert_eq!(page.cursor, 25);
        let seqs: Vec<u64> = page.changes.iter().map(|r| r.seq).collect();
        assert_eq!(seqs, (1..=25).collect::<Vec<u64>>());
    }

    pub async fn a_cursor_from_the_future_is_never_pulled_backwards(store: &dyn ServerStore) {
        // What a replica of a workspace that has since been lost and
        // recreated would send. The store cannot serve it, but it must not
        // rewind it either, nor fall over on the largest cursors there are.
        store.apply(WS, task("a", 1)).await.unwrap();
        for since in [40, i64::MAX as u64, i64::MAX as u64 + 1, u64::MAX] {
            for limit in [0, 1, 10, usize::MAX] {
                let page = store.changes_since(WS, since, limit).await.unwrap();
                assert!(page.changes.is_empty(), "since {since}, limit {limit}");
                assert!(!page.has_more, "since {since}, limit {limit}");
                assert_eq!(page.cursor, since, "limit {limit}");
            }
        }
        // The store itself is none the worse for having been asked.
        assert_eq!(store.meta(WS).await.unwrap(), meta(1, 1));
        assert_eq!(store.apply(WS, task("b", 1)).await.unwrap(), 2);
    }

    // ----- tombstones and snapshots -----

    pub async fn tombstones_stay_in_the_changefeed_but_not_in_snapshots(store: &dyn ServerStore) {
        store.apply(WS, task("kept", 1)).await.unwrap();
        store.apply(WS, task("gone", 1)).await.unwrap();
        store
            .apply(WS, Record::tombstone("tasks", "gone", 2))
            .await
            .unwrap();

        // Replicas that hold the record must hear about its deletion...
        let page = store.changes_since(WS, 0, 10).await.unwrap();
        assert_eq!(ids(&page), [("kept", 1), ("gone", 3)]);
        assert!(page.changes[1].deleted);
        assert!(page.changes[1].data.is_null());
        let gone = store.get(WS, "tasks", "gone").await.unwrap().unwrap();
        assert!(gone.deleted);
        assert_eq!((gone.updated_at, gone.seq), (2, 3));

        // ...while a replica starting from a snapshot has nothing to delete.
        let (records, at) = store.snapshot(WS).await.unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].id, "kept");
        assert!(!records[0].deleted);
        // The snapshot's cursor still covers the tombstone's seq, so the
        // replica does not pull it afterwards either.
        assert_eq!(at, meta(1, 3));
    }

    pub async fn a_deleted_record_can_be_written_again(store: &dyn ServerStore) {
        // Whether a put may follow a delete is the merge policy's call
        // (`Lww { resurrect }`); the store stores what it is told.
        store.apply(WS, task("a", 1)).await.unwrap();
        store
            .apply(WS, Record::tombstone("tasks", "a", 2))
            .await
            .unwrap();
        assert!(store.snapshot(WS).await.unwrap().0.is_empty());

        store.apply(WS, task("a", 3)).await.unwrap();
        let back = store.get(WS, "tasks", "a").await.unwrap().unwrap();
        assert!(!back.deleted);
        assert_eq!((&back.data, back.seq), (&json!({ "version": 3 }), 3));
        assert_eq!(
            store.snapshot(WS).await.unwrap().0,
            std::slice::from_ref(&back)
        );
        // Still one row in the feed, the live one.
        assert_eq!(
            store.changes_since(WS, 0, 10).await.unwrap().changes,
            [back]
        );
    }

    pub async fn a_snapshot_is_the_live_rows_and_where_they_were_read(store: &dyn ServerStore) {
        for id in ["a", "b", "c"] {
            store.apply(WS, task(id, 1)).await.unwrap();
        }
        store.apply(WS, task("a", 2)).await.unwrap();
        store
            .apply(WS, Record::tombstone("tasks", "b", 2))
            .await
            .unwrap();

        let (mut records, at) = store.snapshot(WS).await.unwrap();
        assert_eq!(at, store.meta(WS).await.unwrap());
        assert_eq!(at, meta(1, 5));
        records.sort_by(|x, y| x.id.cmp(&y.id));
        let seen: Vec<(&str, u64, u64)> = records
            .iter()
            .map(|r| (r.id.as_str(), r.updated_at, r.seq))
            .collect();
        assert_eq!(seen, [("a", 2, 4), ("c", 1, 3)]);
        // Pulling from the snapshot's cursor finds nothing more.
        let page = store.changes_since(WS, at.cursor, 10).await.unwrap();
        assert!(page.changes.is_empty() && !page.has_more);
    }

    // ----- receipts -----

    pub async fn receipts_are_remembered_per_workspace(store: &dyn ServerStore) {
        store.record_receipt(WS, "op-1", 7).await.unwrap();
        assert_eq!(store.op_receipt(WS, "op-1").await.unwrap(), Some(7));
        assert_eq!(store.op_receipt(WS, "op-2").await.unwrap(), None);
        assert_eq!(store.op_receipt("other", "op-1").await.unwrap(), None);
        // A receipt is not a row: nothing entered the changefeed.
        assert_eq!(store.meta(WS).await.unwrap(), meta(1, 0));
        assert!(store
            .changes_since(WS, 0, 10)
            .await
            .unwrap()
            .changes
            .is_empty());
    }

    pub async fn a_row_and_its_receipt_are_stored_as_one_step(store: &dyn ServerStore) {
        store.apply(WS, task("t0", 1)).await.unwrap();

        let seq = store
            .apply_with_receipt(WS, task("t1", 1), "op-1")
            .await
            .unwrap();
        // Numbered like any other write, and receipted at that number.
        assert_eq!(seq, 2);
        assert_eq!(store.get(WS, "tasks", "t1").await.unwrap().unwrap().seq, 2);
        assert_eq!(store.op_receipt(WS, "op-1").await.unwrap(), Some(2));
        assert_eq!(store.op_receipt("other", "op-1").await.unwrap(), None);
    }

    pub async fn a_receipt_outlives_the_version_it_was_given_for(store: &dyn ServerStore) {
        // The op's row is overwritten, then deleted. Its retry must still
        // be answered with the seq it was applied at.
        store
            .apply_with_receipt(WS, task("a", 1), "op-1")
            .await
            .unwrap();
        store
            .apply_with_receipt(WS, task("a", 2), "op-2")
            .await
            .unwrap();
        store
            .apply_with_receipt(WS, Record::tombstone("tasks", "a", 3), "op-3")
            .await
            .unwrap();
        for (op, seq) in [("op-1", 1), ("op-2", 2), ("op-3", 3)] {
            assert_eq!(store.op_receipt(WS, op).await.unwrap(), Some(seq));
        }
    }

    pub async fn many_receipts_are_all_remembered(store: &dyn ServerStore) {
        for n in 0..300u64 {
            store
                .apply_with_receipt(WS, task("a", n), &format!("op-{n}"))
                .await
                .unwrap();
        }
        for n in [0, 1, 255, 256, 257, 299] {
            assert_eq!(
                store.op_receipt(WS, &format!("op-{n}")).await.unwrap(),
                Some(n + 1)
            );
        }
        assert_eq!(store.op_receipt(WS, "op-300").await.unwrap(), None);
    }

    // ----- restores -----

    pub async fn a_batch_is_stored_in_order_each_write_with_its_receipt(store: &dyn ServerStore) {
        store.apply(WS, task("t0", 1)).await.unwrap();

        let seqs = store
            .apply_batch(
                WS,
                vec![
                    (task("a", 1), "op-1".to_string()),
                    (task("b", 1), "op-2".to_string()),
                    (Record::tombstone("tasks", "t0", 2), "op-3".to_string()),
                ],
            )
            .await
            .unwrap();
        // Numbered like any other writes, in the order given, and each
        // receipted at its own number.
        assert_eq!(seqs, [2, 3, 4]);
        for (op, id, seq) in [("op-1", "a", 2), ("op-2", "b", 3), ("op-3", "t0", 4)] {
            assert_eq!(store.op_receipt(WS, op).await.unwrap(), Some(seq));
            assert_eq!(store.get(WS, "tasks", id).await.unwrap().unwrap().seq, seq);
        }
        assert!(store.get(WS, "tasks", "t0").await.unwrap().unwrap().deleted);
        assert_eq!(store.meta(WS).await.unwrap(), meta(1, 4));
        assert_eq!(store.op_receipt("other", "op-1").await.unwrap(), None);
        // The next write carries on from where the batch ended.
        assert_eq!(store.apply(WS, task("c", 1)).await.unwrap(), 5);
    }

    pub async fn a_batch_that_writes_one_record_twice_keeps_its_last_version(
        store: &dyn ServerStore,
    ) {
        let seqs = store
            .apply_batch(
                WS,
                vec![
                    (task("a", 1), "op-1".to_string()),
                    (task("b", 1), "op-2".to_string()),
                    (task("a", 2), "op-3".to_string()),
                ],
            )
            .await
            .unwrap();
        assert_eq!(seqs, [1, 2, 3]);
        // Each op keeps the seq it was applied at, superseded or not...
        assert_eq!(store.op_receipt(WS, "op-1").await.unwrap(), Some(1));
        assert_eq!(store.op_receipt(WS, "op-3").await.unwrap(), Some(3));
        // ...and the feed holds the record once, at its latest version.
        let page = store.changes_since(WS, 0, 10).await.unwrap();
        assert_eq!(ids(&page), [("b", 2), ("a", 3)]);
        assert_eq!(page.changes[1].data, json!({ "version": 2 }));
        assert_eq!(page.cursor, 3);
    }

    pub async fn a_large_batch_is_stored_whole(store: &dyn ServerStore) {
        const OPS: u64 = 500;
        let writes = (1..=OPS)
            .map(|n| (task(&format!("t{n}"), n), format!("op-{n}")))
            .collect();
        let seqs = store.apply_batch(WS, writes).await.unwrap();
        assert_eq!(seqs, (1..=OPS).collect::<Vec<_>>());
        let (seen, last) = drain(store, 0, 64).await;
        assert_eq!(seen.len() as u64, OPS);
        assert_eq!(last, OPS);
        for n in [1, OPS / 2, OPS] {
            assert_eq!(
                store.op_receipt(WS, &format!("op-{n}")).await.unwrap(),
                Some(n)
            );
        }
    }

    pub async fn replace_all_bumps_the_generation_and_keeps_seqs_rising(store: &dyn ServerStore) {
        for id in ["a", "b", "c"] {
            store.apply(WS, task(id, 1)).await.unwrap();
        }
        store.record_receipt(WS, "op-1", 3).await.unwrap();

        let restored = store.replace_all(WS, vec![task("a", 1)]).await.unwrap();
        assert_eq!(restored, meta(2, 4));
        assert_eq!(store.meta(WS).await.unwrap(), restored);

        // The restored row is numbered after everything that came before,
        // so no existing cursor can already be past it.
        let a = store.get(WS, "tasks", "a").await.unwrap().unwrap();
        assert_eq!(a.seq, 4);
        assert_eq!(store.get(WS, "tasks", "b").await.unwrap(), None);
        // A replica that was caught up before the restore is handed it.
        let page = store.changes_since(WS, 3, 10).await.unwrap();
        assert_eq!(ids(&page), [("a", 4)]);
        // Receipts describe the discarded timeline; they must not survive.
        assert_eq!(store.op_receipt(WS, "op-1").await.unwrap(), None);

        // Restoring to nothing still moves the generation, not the seqs.
        let emptied = store.replace_all(WS, vec![]).await.unwrap();
        assert_eq!(emptied, meta(3, 4));
        let page = store.changes_since(WS, 0, 10).await.unwrap();
        assert!(page.changes.is_empty());
        assert_eq!(page.cursor, 4, "an idle client still advances");
        assert_eq!(store.snapshot(WS).await.unwrap(), (vec![], meta(3, 4)));

        // And writing carries on from there.
        assert_eq!(store.apply(WS, task("d", 1)).await.unwrap(), 5);
        assert_eq!(store.meta(WS).await.unwrap(), meta(3, 5));
    }

    pub async fn restored_rows_get_fresh_seqs_whatever_they_carried(store: &dyn ServerStore) {
        for n in 0..10 {
            store.apply(WS, task(&format!("old{n}"), 1)).await.unwrap();
        }
        // A backup carries the seqs of its own time: stale, in no
        // particular order, and here even one from the future.
        let mut backup = vec![task("x", 1), task("y", 1), task("z", 1)];
        backup[0].seq = 2;
        backup[1].seq = 9_999;
        backup[2].seq = 1;
        let restored = store.replace_all(WS, backup).await.unwrap();
        assert_eq!(restored, meta(2, 13));

        let (fed, cursor) = drain(store, 0, 2).await;
        assert_eq!(cursor, 13);
        let mut seqs: Vec<u64> = fed.iter().map(|r| r.seq).collect();
        seqs.sort_unstable();
        assert_eq!(seqs, [11, 12, 13]);
        let names: BTreeSet<&str> = fed.iter().map(|r| r.id.as_str()).collect();
        assert_eq!(names, BTreeSet::from(["x", "y", "z"]));
        // Nothing of the replaced rows is left, in the feed or by key.
        assert_eq!(store.get(WS, "tasks", "old3").await.unwrap(), None);
    }

    pub async fn a_restore_of_a_new_workspace_starts_it_at_generation_two(store: &dyn ServerStore) {
        // Provisioning a workspace from an export goes through the same
        // door as any other restore.
        let restored = store
            .replace_all(WS, vec![task("a", 1), task("b", 1)])
            .await
            .unwrap();
        assert_eq!(restored, meta(2, 2));
        assert_eq!(store.snapshot(WS).await.unwrap().0.len(), 2);
    }

    // ----- workspaces -----

    pub async fn workspaces_do_not_share_rows_receipts_or_counters(store: &dyn ServerStore) {
        store
            .apply_with_receipt("one", task("a", 1), "op-1")
            .await
            .unwrap();
        store.apply("one", task("b", 1)).await.unwrap();
        store.replace_all("one", vec![]).await.unwrap();

        assert_eq!(store.apply("two", task("a", 1)).await.unwrap(), 1);
        store.record_receipt("two", "op-1", 1).await.unwrap();
        assert_eq!(store.meta("two").await.unwrap(), meta(1, 1));
        assert_eq!(store.meta("one").await.unwrap(), meta(2, 2));
        assert_eq!(store.get("one", "tasks", "a").await.unwrap(), None);
        assert!(store.get("two", "tasks", "a").await.unwrap().is_some());

        // A restore of one workspace leaves the other's receipts alone.
        store.replace_all("one", vec![task("z", 1)]).await.unwrap();
        assert_eq!(store.op_receipt("two", "op-1").await.unwrap(), Some(1));
        assert_eq!(store.snapshot("two").await.unwrap().0.len(), 1);
        // A workspace whose name merely starts like another's is another.
        assert_eq!(store.meta("on").await.unwrap(), meta(1, 0));
        assert_eq!(store.meta("one ").await.unwrap(), meta(1, 0));
    }

    // ----- concurrent use -----

    /// `SyncCore` serializes the writes of one workspace, but admin tools
    /// and other workspaces do not queue behind its lock. However calls
    /// overlap, a seq is issued once.
    pub async fn concurrent_writers_never_share_a_seq(store: &dyn ServerStore) {
        const WRITERS: u64 = 6;
        const EACH: u64 = 40;

        let writer = |w: u64| async move {
            let mut issued = Vec::new();
            for n in 0..EACH {
                // Ten records, rewritten over and over.
                let row = task(&format!("r{}", (w + n) % 10), n);
                let op = format!("{w}-{n}");
                let seq = store.apply_with_receipt(WS, row, &op).await.unwrap();
                assert_eq!(store.op_receipt(WS, &op).await.unwrap(), Some(seq));
                issued.push(seq);
            }
            issued
        };
        let (a, b, c, d, e, f) = tokio::join!(
            writer(0),
            writer(1),
            writer(2),
            writer(3),
            writer(4),
            writer(5)
        );

        let mut issued: Vec<u64> = [a, b, c, d, e, f].concat();
        issued.sort_unstable();
        // One seq per write: none lost, none handed out twice.
        assert_eq!(issued, (1..=WRITERS * EACH).collect::<Vec<u64>>());
        assert_eq!(store.meta(WS).await.unwrap(), meta(1, WRITERS * EACH));

        let (fed, cursor) = drain(store, 0, 3).await;
        assert_eq!(cursor, WRITERS * EACH);
        assert_eq!(fed.len(), 10, "one row per record");
        assert!(fed.windows(2).all(|pair| pair[0].seq < pair[1].seq));
    }

    /// A replica pages through the feed while others write. Each record
    /// here is written once, so the replica must end up having been sent
    /// every one of them exactly once. A store that reads a page and the
    /// cursor it hands out at two different instants fails this: the
    /// cursor then covers a row the page did not contain.
    pub async fn a_reader_following_the_feed_misses_nothing_while_others_write(
        store: &dyn ServerStore,
    ) {
        const ROWS: usize = 300;
        let writing = AtomicBool::new(true);

        let writer = async {
            for n in 0..ROWS {
                store.apply(WS, task(&format!("t{n}"), 1)).await.unwrap();
            }
            writing.store(false, Ordering::SeqCst);
        };
        let reader = async {
            let mut seen: Vec<Record> = Vec::new();
            let mut since = 0;
            loop {
                // Read the flag first: a page fetched after the last write
                // is the complete rest of the feed.
                let last_round = !writing.load(Ordering::SeqCst);
                let (rows, cursor) = drain(store, since, 7).await;
                since = cursor;
                seen.extend(rows);
                if last_round {
                    return seen;
                }
                tokio::task::yield_now().await;
            }
        };
        let ((), seen) = tokio::join!(writer, reader);

        let seqs: Vec<u64> = seen.iter().map(|r| r.seq).collect();
        assert_eq!(seqs, (1..=ROWS as u64).collect::<Vec<u64>>());
    }

    /// A row and the receipt of the op that wrote it are one step: no
    /// reader may find the row and be told its op was never applied. That
    /// would send the op's retry through the merge a second time.
    pub async fn no_reader_sees_a_row_without_its_receipt(store: &dyn ServerStore) {
        const WRITES: u64 = 200;
        let writing = AtomicBool::new(true);

        let writer = async {
            for n in 0..WRITES {
                let op = format!("op-{n}");
                let row = record("tasks", &format!("t{}", n % 5), json!({ "op": op }));
                store.apply_with_receipt(WS, row, &op).await.unwrap();
            }
            writing.store(false, Ordering::SeqCst);
        };
        let reader = async {
            let mut checked = 0;
            loop {
                let last_round = !writing.load(Ordering::SeqCst);
                for row in store.changes_since(WS, 0, 10).await.unwrap().changes {
                    let op = row.data["op"].as_str().unwrap();
                    assert_eq!(
                        store.op_receipt(WS, op).await.unwrap(),
                        Some(row.seq),
                        "row {} is stored but its op {op} has no receipt",
                        row.id
                    );
                    checked += 1;
                }
                if last_round {
                    return checked;
                }
                tokio::task::yield_now().await;
            }
        };
        let ((), checked) = tokio::join!(writer, reader);
        assert!(checked >= 5);
    }

    /// The meta a snapshot comes with is the one its records were read at.
    /// Every write here adds one live record, so the two must always
    /// agree: a snapshot at cursor `n` holds exactly `n` records.
    pub async fn a_snapshot_taken_while_others_write_is_of_one_instant(store: &dyn ServerStore) {
        const ROWS: usize = 200;
        let writing = AtomicBool::new(true);

        let writer = async {
            for n in 0..ROWS {
                store.apply(WS, task(&format!("t{n}"), 1)).await.unwrap();
            }
            writing.store(false, Ordering::SeqCst);
        };
        let reader = async {
            loop {
                let last_round = !writing.load(Ordering::SeqCst);
                let (records, at) = store.snapshot(WS).await.unwrap();
                assert_eq!(records.len() as u64, at.cursor);
                assert!(records.iter().all(|r| r.seq <= at.cursor));
                if last_round {
                    return records.len();
                }
                tokio::task::yield_now().await;
            }
        };
        let ((), last) = tokio::join!(writer, reader);
        assert_eq!(last, ROWS);
    }
}

/// Instantiate every check in [`checks`] as a test, for one store.
/// `$fixture` evaluates to `(store, guard)`.
macro_rules! contract_suite {
    ($module:ident, $fixture:expr) => {
        contract_suite!(@each $module, $fixture;
            an_untouched_workspace_is_empty_at_generation_one,
            apply_assigns_increasing_seqs_and_overrides_the_callers,
            records_round_trip_unchanged,
            a_payload_at_the_depth_limit_round_trips,
            a_store_keeps_nothing_it_cannot_hand_out_again,
            names_are_opaque_strings,
            stamps_use_the_full_u64_range,
            the_same_id_in_two_collections_is_two_records,
            the_changefeed_is_compacted_to_the_latest_version_of_each_record,
            paging_hands_out_cursors_that_never_skip_a_row,
            a_page_that_exactly_drains_the_feed_reports_no_more,
            the_final_page_advances_past_seqs_that_compaction_left_empty,
            a_page_never_vouches_for_rows_it_did_not_return,
            an_unbounded_limit_returns_everything,
            a_cursor_from_the_future_is_never_pulled_backwards,
            tombstones_stay_in_the_changefeed_but_not_in_snapshots,
            a_deleted_record_can_be_written_again,
            a_snapshot_is_the_live_rows_and_where_they_were_read,
            receipts_are_remembered_per_workspace,
            a_row_and_its_receipt_are_stored_as_one_step,
            a_receipt_outlives_the_version_it_was_given_for,
            many_receipts_are_all_remembered,
            a_batch_is_stored_in_order_each_write_with_its_receipt,
            a_batch_that_writes_one_record_twice_keeps_its_last_version,
            a_large_batch_is_stored_whole,
            replace_all_bumps_the_generation_and_keeps_seqs_rising,
            restored_rows_get_fresh_seqs_whatever_they_carried,
            a_restore_of_a_new_workspace_starts_it_at_generation_two,
            workspaces_do_not_share_rows_receipts_or_counters,
            concurrent_writers_never_share_a_seq,
            a_reader_following_the_feed_misses_nothing_while_others_write,
            no_reader_sees_a_row_without_its_receipt,
            a_snapshot_taken_while_others_write_is_of_one_instant,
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

contract_suite!(memory, (MemoryServerStore::new(), ()));

contract_suite!(
    sqlite_in_memory,
    (SqliteServerStore::open_in_memory().unwrap(), ())
);

contract_suite!(sqlite_file, {
    let dir = tempfile::tempdir().unwrap();
    let store = SqliteServerStore::open(dir.path().join("server.db")).unwrap();
    (store, dir)
});
