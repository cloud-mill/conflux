//! An in-memory [`LocalStore`]: the reference implementation of the storage
//! contract, used in tests, examples, and apps that do not need durability.
//! `conflux-sqlite` provides the durable equivalent.

use async_trait::async_trait;
use conflux_core::hlc::MAX_STAMP;
use conflux_core::store::{LocalStore, PendingOp, StoreError};
use conflux_core::types::{Operation, Record, RecordKey, RecoveryEntry, SyncMeta};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

#[derive(Debug)]
struct Inner {
    records: HashMap<RecordKey, Record>,
    outbox: Vec<PendingOp>,
    recovery: Vec<RecoveryEntry>,
    meta: SyncMeta,
    /// High-water mark of every stamp written, including those of
    /// tombstones and of ops that have since left the outbox.
    max_stamp: u64,
    repair_pending: bool,
    /// A snapshot that is arriving page by page, out of sight until it
    /// takes the place of `records`. `None` when none has been begun.
    staging: Option<HashMap<RecordKey, Record>>,
}

/// In-memory store. Share it by wrapping it in an `Arc` (see
/// `SyncEngineBuilder::store_arc`); the engine and the application then
/// see the same state.
///
/// Everything lives behind one mutex, which makes every contract method
/// trivially atomic. Nothing survives the process: a restart is a fresh
/// replica with a new client id, and anything still queued is lost. Use
/// `conflux-sqlite` when that matters.
///
/// It has a staging area for snapshots like any durable store, so an
/// engine running on it takes a large snapshot in page by page, the way
/// it would on disk. That keeps the two stores alike under test; it saves
/// no memory here, where the staging area is memory too.
///
/// ```
/// use conflux_client::core::LocalStore;
/// use conflux_client::MemoryStore;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let store = MemoryStore::new();
/// let meta = store.meta().await?;
/// // A fresh replica: nothing pulled yet, no server contact yet.
/// assert_eq!((meta.since, meta.generation), (0, 0));
/// # Ok(())
/// # }
/// ```
#[derive(Debug)]
pub struct MemoryStore {
    inner: Mutex<Inner>,
}

impl MemoryStore {
    /// An empty replica with a freshly generated client id.
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                records: HashMap::new(),
                outbox: Vec::new(),
                recovery: Vec::new(),
                meta: SyncMeta {
                    client_id: uuid::Uuid::new_v4().to_string(),
                    since: 0,
                    generation: 0,
                },
                max_stamp: 0,
                repair_pending: false,
                staging: None,
            }),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().expect("memory store poisoned")
    }
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl Inner {
    /// Raise the high-water mark. Stamps beyond the protocol's range are
    /// not clock readings and do not count.
    fn note_stamp(&mut self, stamp: u64) {
        if stamp <= MAX_STAMP {
            self.max_stamp = self.max_stamp.max(stamp);
        }
    }

    /// Write one record version: a tombstone removes the row, anything else
    /// replaces it. Either way its stamp counts towards the high-water
    /// mark, which is how a deletion is remembered after its row is gone.
    fn store_record(&mut self, record: &Record) {
        self.note_stamp(record.updated_at);
        let key = record.key();
        if record.deleted {
            self.records.remove(&key);
        } else {
            self.records.insert(key, record.clone());
        }
    }
}

#[async_trait]
impl LocalStore for MemoryStore {
    async fn get_record(&self, collection: &str, id: &str) -> Result<Option<Record>, StoreError> {
        Ok(self
            .lock()
            .records
            .get(&RecordKey::new(collection, id))
            .cloned())
    }

    async fn list_records(&self, collection: &str) -> Result<Vec<Record>, StoreError> {
        Ok(self
            .lock()
            .records
            .values()
            .filter(|r| r.collection == collection)
            .cloned()
            .collect())
    }

    async fn put_record(&self, record: &Record) -> Result<(), StoreError> {
        self.lock().store_record(record);
        Ok(())
    }

    async fn apply_remote(&self, changes: &[Record], cursor: u64) -> Result<(), StoreError> {
        let mut inner = self.lock();
        for record in changes {
            inner.store_record(record);
        }
        inner.meta.since = cursor;
        Ok(())
    }

    async fn replace_with_snapshot(
        &self,
        records: &[Record],
        generation: u64,
        cursor: u64,
    ) -> Result<(), StoreError> {
        let mut inner = self.lock();
        inner.records.clear();
        for record in records {
            inner.store_record(record);
        }
        inner.meta.generation = generation;
        inner.meta.since = cursor;
        Ok(())
    }

    async fn apply_local(&self, record: &Record, op: &Operation) -> Result<(), StoreError> {
        let mut inner = self.lock();
        inner.store_record(record);
        inner.note_stamp(op.updated_at);
        let key = op.key();
        // Coalesce into the record's last pending op when it is not frozen.
        // Only the LAST op for the key is considered: an earlier one is
        // necessarily in flight (per record, at most one unfrozen op, and it
        // is always the newest), and a frozen op is never rewritten.
        if let Some(last) = inner.outbox.iter_mut().rev().find(|p| p.op.key() == key) {
            if !last.inflight {
                last.op.kind = op.kind;
                last.op.data = op.data.clone();
                last.op.updated_at = op.updated_at;
                last.op.generation = op.generation;
                return Ok(());
            }
        }
        inner.outbox.push(PendingOp {
            op: op.clone(),
            inflight: false,
        });
        Ok(())
    }

    async fn pending_ops(&self, limit: usize) -> Result<Vec<PendingOp>, StoreError> {
        Ok(self.lock().outbox.iter().take(limit).cloned().collect())
    }

    async fn pending_count(&self) -> Result<usize, StoreError> {
        Ok(self.lock().outbox.len())
    }

    async fn pending_keys(&self) -> Result<Vec<RecordKey>, StoreError> {
        let mut keys: Vec<RecordKey> = self.lock().outbox.iter().map(|p| p.op.key()).collect();
        keys.sort();
        keys.dedup();
        Ok(keys)
    }

    async fn mark_inflight(&self, op_ids: &[String]) -> Result<(), StoreError> {
        let ids = id_set(op_ids);
        let mut inner = self.lock();
        for p in inner.outbox.iter_mut() {
            if ids.contains(p.op.op_id.as_str()) {
                p.inflight = true;
            }
        }
        Ok(())
    }

    async fn remove_ops(&self, op_ids: &[String]) -> Result<(), StoreError> {
        let ids = id_set(op_ids);
        self.lock()
            .outbox
            .retain(|p| !ids.contains(p.op.op_id.as_str()));
        Ok(())
    }

    async fn set_op_generations(
        &self,
        op_ids: &[String],
        generation: u64,
    ) -> Result<(), StoreError> {
        let ids = id_set(op_ids);
        let mut inner = self.lock();
        for p in inner.outbox.iter_mut() {
            if ids.contains(p.op.op_id.as_str()) {
                p.op.generation = generation;
            }
        }
        Ok(())
    }

    async fn rewrite_op(
        &self,
        op_id: &str,
        data: Value,
        updated_at: u64,
    ) -> Result<(), StoreError> {
        let mut inner = self.lock();
        if let Some(p) = inner.outbox.iter_mut().find(|p| p.op.op_id == op_id) {
            if p.inflight {
                return Err(StoreError::Backend(format!(
                    "op {op_id} is in flight and frozen"
                )));
            }
            p.op.data = Some(data);
            p.op.updated_at = updated_at;
            inner.note_stamp(updated_at);
        }
        Ok(())
    }

    async fn meta(&self) -> Result<SyncMeta, StoreError> {
        Ok(self.lock().meta.clone())
    }

    async fn set_meta(&self, meta: &SyncMeta) -> Result<(), StoreError> {
        self.lock().meta = meta.clone();
        Ok(())
    }

    async fn add_recovery(&self, entry: &RecoveryEntry) -> Result<(), StoreError> {
        self.lock().recovery.push(entry.clone());
        Ok(())
    }

    async fn recovery_entries(&self) -> Result<Vec<RecoveryEntry>, StoreError> {
        Ok(self.lock().recovery.clone())
    }

    async fn clear_recovery(&self) -> Result<(), StoreError> {
        self.lock().recovery.clear();
        Ok(())
    }

    async fn max_stamp(&self) -> Result<u64, StoreError> {
        Ok(self.lock().max_stamp)
    }

    async fn repair_pending(&self) -> Result<bool, StoreError> {
        Ok(self.lock().repair_pending)
    }

    async fn set_repair_pending(&self, pending: bool) -> Result<(), StoreError> {
        self.lock().repair_pending = pending;
        Ok(())
    }

    // A store in memory gains no room by staging. It does it all the same,
    // as the reference for the contract and so that tests of the engine
    // run the path a durable store takes.

    async fn begin_staged_snapshot(&self) -> Result<bool, StoreError> {
        self.lock().staging = Some(HashMap::new());
        Ok(true)
    }

    async fn stage_snapshot(&self, records: &[Record]) -> Result<(), StoreError> {
        let mut inner = self.lock();
        for record in records {
            inner.note_stamp(record.updated_at);
        }
        let staging = inner.staging.as_mut().ok_or_else(nothing_staged)?;
        for record in records {
            if record.deleted {
                staging.remove(&record.key());
            } else {
                staging.insert(record.key(), record.clone());
            }
        }
        Ok(())
    }

    async fn staged_record(
        &self,
        collection: &str,
        id: &str,
    ) -> Result<Option<Record>, StoreError> {
        let inner = self.lock();
        let staging = inner.staging.as_ref().ok_or_else(nothing_staged)?;
        Ok(staging.get(&RecordKey::new(collection, id)).cloned())
    }

    async fn replace_with_staged_snapshot(
        &self,
        generation: u64,
        cursor: u64,
    ) -> Result<(), StoreError> {
        let mut inner = self.lock();
        inner.records = inner.staging.take().ok_or_else(nothing_staged)?;
        inner.meta.generation = generation;
        inner.meta.since = cursor;
        Ok(())
    }
}

fn nothing_staged() -> StoreError {
    StoreError::Backend("no snapshot is being staged".into())
}

/// The ids of a batch as a set, so walking the outbox against a batch is
/// linear in the outbox instead of outbox x batch.
fn id_set(op_ids: &[String]) -> HashSet<&str> {
    op_ids.iter().map(String::as_str).collect()
}
