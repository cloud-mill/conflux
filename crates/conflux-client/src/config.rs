//! Engine tuning knobs. The defaults are meant for production use; tests
//! shrink the durations.

use std::collections::HashSet;
use std::time::Duration;

/// Tuning for one engine. Every field has a sensible default, so the usual
/// way to build one is struct-update syntax over [`EngineConfig::default`]:
///
/// ```
/// use conflux_client::EngineConfig;
/// use std::time::Duration;
///
/// let config = EngineConfig {
///     // Sync a little less eagerly on a metered connection.
///     flush_debounce: Duration::from_millis(250),
///     reconcile_interval: Duration::from_secs(900),
///     // Merge concurrent edits to different fields of a task.
///     field_merged: ["tasks".to_string()].into(),
///     ..EngineConfig::default()
/// };
/// assert_eq!(config.push_batch, 200);
/// ```
///
/// None of these affect correctness, only latency, batching and what gets
/// logged. `field_merged` is the exception that needs coordination: it only
/// has an effect when the server runs a field-merging policy (`FieldLww` in
/// `conflux-server`); against plain LWW the `_f` clocks are stored but
/// ignored.
#[derive(Clone, Debug)]
pub struct EngineConfig {
    /// Max ops per push request.
    pub push_batch: usize,
    /// Max changes per pull page.
    pub pull_limit: u32,
    /// Local writes are batched for this long before a flush starts, so a
    /// burst of edits travels as one push. Counted from the first write of
    /// the burst.
    pub flush_debounce: Duration,
    /// First retry delay after the server becomes unreachable; doubles up
    /// to `retry_max`. A transport `Connected` event short-circuits the
    /// wait entirely, so outages heal the moment the server is back.
    pub retry_initial: Duration,
    /// Ceiling for the retry delay. Also the delay used straight away when
    /// a push is rejected as unauthorized.
    pub retry_max: Duration,
    /// Belt-and-braces reconcile: even with no events and no local writes,
    /// the engine flushes and pulls this often. For transports without live
    /// events this is the only thing that brings remote changes in, so set
    /// it to the staleness you can accept.
    pub reconcile_interval: Duration,
    /// Collections whose object payloads get per-field `_f` clocks stamped
    /// on every put, enabling field-wise merge (see `conflux_core::merge`).
    pub field_merged: HashSet<String>,
    /// Also archive server-*skipped* puts into the recovery log (refused
    /// ops are always archived). Off by default: under plain LWW, losing a
    /// race is normal, not noteworthy.
    ///
    /// With this off, a put that loses (to a newer stamp, or to a tombstone)
    /// is reported once as [`SyncEvent::OpSkipped`](crate::SyncEvent::OpSkipped)
    /// and then gone. Turn it on if a lost edit must stay recoverable.
    pub archive_skipped: bool,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            push_batch: 200,
            pull_limit: 500,
            flush_debounce: Duration::from_millis(25),
            retry_initial: Duration::from_secs(1),
            retry_max: Duration::from_secs(30),
            reconcile_interval: Duration::from_secs(300),
            field_merged: HashSet::new(),
            archive_skipped: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_the_documented_production_values() {
        // The README's configuration table quotes these numbers.
        let c = EngineConfig::default();
        assert_eq!((c.push_batch, c.pull_limit), (200, 500));
        assert_eq!(c.flush_debounce, Duration::from_millis(25));
        assert_eq!(c.retry_initial, Duration::from_secs(1));
        assert_eq!(c.retry_max, Duration::from_secs(30));
        assert_eq!(c.reconcile_interval, Duration::from_secs(300));
        assert!(c.field_merged.is_empty());
        assert!(!c.archive_skipped);
        // A retry ramp that starts above its ceiling would never back off.
        assert!(c.retry_initial <= c.retry_max);
    }
}
