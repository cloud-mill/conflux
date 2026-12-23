//! A hybrid logical clock (HLC).
//!
//! Last-writer-wins needs timestamps that respect causality even when wall
//! clocks are skewed: after a replica has *seen* a remote write, its own
//! next write must outrank it. An HLC guarantees that by ratcheting past
//! every observed timestamp.
//!
//! Layout: a single `u64`, `wall_ms << 10 | counter`. The 10 counter bits
//! absorb same-millisecond writes (and borrow into the wall bits when they
//! overflow, which only moves the clock forward). The full value stays
//! below 2^53 until far beyond the year 2200, so JSON consumers in
//! JavaScript parse it losslessly.
//!
//! ```
//! use conflux_core::hlc::Hlc;
//!
//! let clock = Hlc::new();
//! let mine = clock.now_from_wall(1_000);
//!
//! // A peer whose wall clock runs far ahead writes; we see its stamp...
//! let theirs = Hlc::new().now_from_wall(9_000);
//! clock.observe(theirs);
//!
//! // ...so our next write outranks it, although our wall clock has not moved.
//! let next = clock.now_from_wall(1_001);
//! assert!(mine < theirs && theirs < next);
//! ```
//!
//! # Range and trust
//!
//! Valid stamps lie in `0..=`[`MAX_STAMP`] (2^53 - 1, the protocol's
//! limit). The clock never issues a stamp outside that range and never
//! ratchets to one: [`Hlc::observe`] ignores anything larger, so a corrupt
//! or hostile stamp cannot leave the clock without a successor.
//!
//! Inside the range the clock believes what it is shown. A peer whose wall
//! clock runs years ahead drags every replica that sees its writes forward
//! with it; the clocks stay monotone and causal, but stamps stop tracking
//! real time. Whoever accepts stamps from untrusted peers should bound
//! them against its own wall clock first (the reference server offers
//! `MaxClockSkew` for that).

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

/// Bits reserved for the same-millisecond counter.
pub const COUNTER_BITS: u32 = 10;

/// The largest valid stamp: 2^53 - 1, the largest integer every JSON
/// consumer (JavaScript included) parses exactly. With [`COUNTER_BITS`]
/// reserved for the counter, wall clocks reach it in the year 2248.
pub const MAX_STAMP: u64 = (1 << 53) - 1;

/// A monotone hybrid logical clock. Cheap to share: all methods take `&self`
/// and are safe to call from several threads at once.
///
/// The clock is in-memory only. A replica that wants monotonicity across
/// restarts must persist [`Hlc::last`] (or recover the largest stamp it
/// stored) and resume with [`Hlc::seeded`]; the sync engine does this from
/// `LocalStore::max_stamp`.
#[derive(Debug, Default)]
pub struct Hlc {
    last: AtomicU64,
}

impl Hlc {
    /// A clock that has issued and observed nothing yet.
    pub fn new() -> Self {
        Self {
            last: AtomicU64::new(0),
        }
    }

    /// Resume from a persisted timestamp (e.g. the largest stamp in the
    /// local store), so restarts never step backwards.
    ///
    /// ```
    /// use conflux_core::hlc::Hlc;
    ///
    /// let before_restart = Hlc::new().now_from_wall(5_000);
    /// // After the restart the wall clock reads earlier than before.
    /// let resumed = Hlc::seeded(before_restart);
    /// assert!(resumed.now_from_wall(4_000) > before_restart);
    /// ```
    ///
    /// A seed above [`MAX_STAMP`] is not a stamp this clock could have
    /// issued; it is ignored, exactly as [`Hlc::observe`] would.
    pub fn seeded(last: u64) -> Self {
        let clock = Self::new();
        clock.observe(last);
        clock
    }

    /// Next timestamp, given the current wall clock in milliseconds:
    /// `max(wall_ms << COUNTER_BITS, previous + 1)`. Strictly monotone per
    /// clock instance even if the wall clock stalls or jumps backwards.
    ///
    /// # At the limits
    ///
    /// Never panics and never wraps. A wall clock beyond the representable
    /// range counts as the last representable millisecond, and a clock that
    /// has reached [`MAX_STAMP`] keeps returning it (the one case in which
    /// two calls can return the same stamp).
    pub fn now_from_wall(&self, wall_ms: u64) -> u64 {
        // Clamp before shifting, or a huge wall clock would lose its high
        // bits and come out small.
        let candidate = wall_ms.min(MAX_STAMP >> COUNTER_BITS) << COUNTER_BITS;
        // `candidate - 1` rather than `candidate` on the right-hand side, so
        // one expression covers both cases: a wall clock that is ahead yields
        // exactly `candidate`, and one that is not yields `last + 1`.
        let next = |last: u64| {
            last.max(candidate.saturating_sub(1))
                .saturating_add(1)
                .min(MAX_STAMP)
        };
        let prev = self
            .last
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |last| Some(next(last)))
            .expect("fetch_update closure always returns Some");
        // `fetch_update` hands back the value it replaced; recompute what it
        // stored. Under contention the closure may run several times, but
        // only the successful attempt's input is returned, so this matches.
        next(prev)
    }

    /// Ratchet past a remote timestamp: the causality half of clock-skew
    /// safety. Call this for every remote stamp applied to the replica.
    /// Stamps at or behind the clock are ignored; it never moves backwards.
    ///
    /// Stamps above [`MAX_STAMP`] are ignored too. They are not valid in
    /// the protocol, and following one would pin the clock at its ceiling.
    ///
    /// ```
    /// use conflux_core::hlc::{Hlc, MAX_STAMP};
    ///
    /// let clock = Hlc::new();
    /// clock.observe(u64::MAX);
    /// assert_eq!(clock.last(), 0);
    /// clock.observe(MAX_STAMP);
    /// assert_eq!(clock.last(), MAX_STAMP);
    /// ```
    pub fn observe(&self, remote: u64) {
        if remote <= MAX_STAMP {
            self.last.fetch_max(remote, Ordering::SeqCst);
        }
    }

    /// The latest timestamp issued or observed.
    pub fn last(&self) -> u64 {
        self.last.load(Ordering::SeqCst)
    }

    /// Extract the wall-clock millisecond component of a timestamp.
    ///
    /// ```
    /// use conflux_core::hlc::Hlc;
    ///
    /// let stamp = Hlc::new().now_from_wall(1_700_000_000_000);
    /// assert_eq!(Hlc::wall_ms(stamp), 1_700_000_000_000);
    /// ```
    pub fn wall_ms(ts: u64) -> u64 {
        ts >> COUNTER_BITS
    }
}

/// Current wall clock in milliseconds since the Unix epoch (0 if the system
/// clock reads earlier than the epoch).
pub fn system_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::sync::Arc;

    #[test]
    fn monotone_within_one_millisecond() {
        let hlc = Hlc::new();
        let a = hlc.now_from_wall(1_000);
        let b = hlc.now_from_wall(1_000);
        let c = hlc.now_from_wall(1_000);
        assert!(a < b && b < c);
        assert_eq!(Hlc::wall_ms(a), 1_000);
    }

    #[test]
    fn survives_wall_clock_regression() {
        let hlc = Hlc::new();
        let a = hlc.now_from_wall(5_000);
        let b = hlc.now_from_wall(4_000); // wall clock jumped backwards
        assert!(b > a);
    }

    #[test]
    fn observed_remote_stamps_are_outranked() {
        let hlc = Hlc::new();
        let local = hlc.now_from_wall(1_000);
        let remote = (9_999u64 << COUNTER_BITS) + 7; // far ahead of our wall
        hlc.observe(remote);
        let next = hlc.now_from_wall(1_001);
        assert!(next > remote);
        assert!(next > local);
    }

    #[test]
    fn stays_within_js_safe_integers_for_centuries() {
        // Year ~2200 in unix ms.
        let far_future_ms: u64 = 7_260_000_000_000;
        assert!((far_future_ms << COUNTER_BITS) < (1u64 << 53));
    }

    #[test]
    fn a_wall_clock_that_is_ahead_is_used_exactly() {
        let hlc = Hlc::new();
        hlc.now_from_wall(1_000);
        // No counter residue from earlier stamps leaks into a fresh millisecond.
        assert_eq!(hlc.now_from_wall(5_000), 5_000 << COUNTER_BITS);
        assert_eq!(hlc.last(), 5_000 << COUNTER_BITS);
    }

    #[test]
    fn a_wall_clock_stuck_at_zero_still_advances() {
        // `system_now_ms` reports 0 for a pre-epoch system clock; stamps must
        // stay unique and increasing regardless.
        let hlc = Hlc::new();
        assert_eq!(hlc.now_from_wall(0), 1);
        assert_eq!(hlc.now_from_wall(0), 2);
    }

    #[test]
    fn seeded_clock_resumes_past_its_seed() {
        let seed = (5_000 << COUNTER_BITS) + 3;
        let hlc = Hlc::seeded(seed);
        assert_eq!(hlc.last(), seed);
        assert_eq!(hlc.now_from_wall(1), seed + 1);
    }

    #[test]
    fn observe_never_moves_the_clock_backwards() {
        let hlc = Hlc::new();
        let issued = hlc.now_from_wall(2_000);
        hlc.observe(issued - 500);
        assert_eq!(hlc.last(), issued);
        hlc.observe(issued);
        assert_eq!(hlc.now_from_wall(0), issued + 1);
    }

    #[test]
    fn counter_overflow_borrows_into_the_wall_bits() {
        // More writes in one millisecond than the counter can hold: the
        // clock runs ahead of the wall rather than repeating a stamp.
        let hlc = Hlc::new();
        let first = hlc.now_from_wall(1_000);
        let mut prev = first;
        for _ in 0..(1u64 << COUNTER_BITS) {
            let next = hlc.now_from_wall(1_000);
            assert!(next > prev);
            prev = next;
        }
        assert_eq!(Hlc::wall_ms(first), 1_000);
        assert_eq!(Hlc::wall_ms(prev), 1_001);
        // Once the wall catches up with the borrowed millisecond, the clock
        // still moves forward.
        assert!(hlc.now_from_wall(1_001) > prev);
    }

    #[test]
    fn stamps_outside_the_protocol_range_are_never_followed() {
        let clock = Hlc::new();
        let before = clock.now_from_wall(1_000);
        for absurd in [MAX_STAMP + 1, 1 << 60, u64::MAX] {
            clock.observe(absurd);
        }
        let after = clock.now_from_wall(1_000);
        assert_eq!(
            after,
            before + 1,
            "the clock carried on as if nothing happened"
        );

        // The same goes for a seed recovered from a damaged store.
        assert_eq!(Hlc::seeded(u64::MAX).last(), 0);
        assert_eq!(Hlc::seeded(MAX_STAMP).last(), MAX_STAMP);
    }

    #[test]
    fn the_clock_saturates_at_the_ceiling_instead_of_overflowing() {
        let clock = Hlc::seeded(MAX_STAMP - 2);
        assert_eq!(clock.now_from_wall(0), MAX_STAMP - 1);
        assert_eq!(clock.now_from_wall(0), MAX_STAMP);
        // No successor left: it stays put, and stays valid.
        assert_eq!(clock.now_from_wall(0), MAX_STAMP);
        assert_eq!(clock.now_from_wall(u64::MAX), MAX_STAMP);
        assert_eq!(clock.last(), MAX_STAMP);
    }

    #[test]
    fn a_wall_clock_beyond_the_range_is_clamped_not_wrapped() {
        // Shifting a huge wall clock left would drop its high bits and
        // yield a small stamp; it must count as "the far future" instead.
        let last_ms = MAX_STAMP >> COUNTER_BITS;
        for wall_ms in [last_ms + 1, 1 << 60, u64::MAX] {
            let stamp = Hlc::new().now_from_wall(wall_ms);
            assert_eq!(stamp, last_ms << COUNTER_BITS, "wall clock {wall_ms}");
            assert!(stamp <= MAX_STAMP);
        }
    }

    #[test]
    fn concurrent_callers_never_share_a_stamp() {
        const THREADS: usize = 8;
        const PER_THREAD: usize = 2_000;
        let hlc = Arc::new(Hlc::new());

        let handles: Vec<_> = (0..THREADS)
            .map(|t| {
                let hlc = Arc::clone(&hlc);
                std::thread::spawn(move || {
                    let mut stamps = Vec::with_capacity(PER_THREAD);
                    for i in 0..PER_THREAD {
                        // Mix issuing with observing, as an engine does.
                        if i % 7 == 0 {
                            hlc.observe((1_000 + t as u64) << COUNTER_BITS);
                        }
                        stamps.push(hlc.now_from_wall(1_000));
                    }
                    stamps
                })
            })
            .collect();

        let mut all = HashSet::new();
        for handle in handles {
            let stamps = handle.join().expect("clock thread panicked");
            // Each thread sees its own stamps strictly increase...
            assert!(stamps.windows(2).all(|w| w[0] < w[1]));
            all.extend(stamps);
        }
        // ...and no stamp was ever issued twice across threads.
        assert_eq!(all.len(), THREADS * PER_THREAD);
    }
}
