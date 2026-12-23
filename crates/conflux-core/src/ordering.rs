//! Fractional ordering keys.
//!
//! User-sortable lists (kanban columns, project order, outline trees) need
//! an order that survives concurrent edits without renumbering every row.
//! Fractional keys solve this: each row stores a short string, rows sort by
//! plain lexicographic comparison, and a new key can always be generated
//! strictly between any two existing keys, touching only the moved row.
//!
//! Keys are non-empty strings over a 62-character alphabet (`0-9A-Za-z`,
//! which is ordered under byte comparison) and never end with the minimum
//! digit `0` - that invariant is what guarantees a key can always be
//! generated between two neighbors. (Read a key as the fraction
//! `0.d1d2d3...` in base 62: a trailing zero would add nothing to the
//! value, and "the smallest key above 0" would have no room below it.)
//!
//! Store the key in the record's payload and sort by plain string
//! comparison:
//!
//! ```
//! use conflux_core::ordering::position_between;
//!
//! // Build a three-item list by appending.
//! let a = position_between(None, None)?;
//! let b = position_between(Some(&a), None)?;
//! let c = position_between(Some(&b), None)?;
//!
//! // Drag the last item between the first two: one key changes, one row syncs.
//! let c = position_between(Some(&a), Some(&b))?;
//! assert!(a < c && c < b);
//! # Ok::<(), conflux_core::ordering::OrderingError>(())
//! ```
//!
//! # Concurrency and growth
//!
//! Keys are generated from the neighbors a replica can see, so two replicas
//! inserting at the same spot concurrently produce the *same* key. Nothing
//! breaks - both rows keep it - but their relative order is then decided by
//! whatever the application uses as a tie-break. Sort by `(key, record id)`
//! to keep that order identical on every replica.
//!
//! Key length grows linearly with the number of insertions at one spot,
//! with a small constant: about one character per five insertions when
//! repeatedly prepending or splitting the same gap, one per thirty when
//! appending. Lists reordered by hand stay short; a workload that inserts
//! at the same position thousands of times should rebalance occasionally by
//! assigning fresh, evenly spaced keys.

/// The key alphabet, in byte order.
pub const DIGITS: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

/// Why a key could not be generated.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OrderingError {
    /// A bound is not a well-formed key (see [`is_valid_key`]). Carries the
    /// offending key.
    #[error("invalid ordering key {0:?}")]
    InvalidKey(String),
    /// Both bounds were given but `lower` does not sort strictly before
    /// `upper`, so nothing can lie between them.
    #[error("lower bound {lower:?} is not below upper bound {upper:?}")]
    InvalidBounds {
        /// The lower bound as given.
        lower: String,
        /// The upper bound as given.
        upper: String,
    },
}

fn digit_index(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'A'..=b'Z' => Some(b - b'A' + 10),
        b'a'..=b'z' => Some(b - b'a' + 36),
        _ => None,
    }
}

/// Whether `key` is a well-formed ordering key: non-empty, alphabet only,
/// no trailing minimum digit.
///
/// ```
/// use conflux_core::ordering::is_valid_key;
///
/// assert!(is_valid_key("V"));
/// assert!(is_valid_key("a0B")); // zeros are fine anywhere but the end
/// assert!(!is_valid_key("a0")); // trailing minimum digit
/// assert!(!is_valid_key("a-b")); // outside the alphabet
/// assert!(!is_valid_key(""));
/// ```
pub fn is_valid_key(key: &str) -> bool {
    !key.is_empty() && key.bytes().all(|b| digit_index(b).is_some()) && !key.ends_with('0')
}

fn to_indices(key: &str) -> Result<Vec<u8>, OrderingError> {
    if !is_valid_key(key) {
        return Err(OrderingError::InvalidKey(key.to_string()));
    }
    Ok(key
        .bytes()
        .map(|b| digit_index(b).expect("validated"))
        .collect())
}

fn from_indices(indices: &[u8]) -> String {
    indices
        .iter()
        .map(|&i| DIGITS[i as usize] as char)
        .collect()
}

const BASE: u16 = 62;
const MID: u8 = 31; // DIGITS[31] = 'V'

/// A digit sequence strictly between `a` and `b` (`b = None` means "no
/// upper bound"). Preconditions: `a < b` when both bound, neither has a
/// trailing zero. Mirrors the well-known fractional-indexing midpoint.
fn midpoint(a: &[u8], b: Option<&[u8]>) -> Vec<u8> {
    if let Some(b) = b {
        // Strip the longest common prefix (padding `a` with zeros).
        let mut n = 0;
        while n < b.len() && a.get(n).copied().unwrap_or(0) == b[n] {
            n += 1;
        }
        if n > 0 {
            let mut out = b[..n].to_vec();
            out.extend(midpoint(
                if n <= a.len() { &a[n..] } else { &[] },
                Some(&b[n..]),
            ));
            return out;
        }
    }
    // First digits now differ (an exhausted `a` reads as 0, an absent `b`
    // as one past the largest digit).
    let digit_a = u16::from(a.first().copied().unwrap_or(0));
    let digit_b = b.map_or(BASE, |b| u16::from(b[0]));
    if digit_b - digit_a > 1 {
        // Room for a whole digit in between: one character settles it.
        return vec![((digit_a + digit_b) / 2) as u8];
    }
    // Consecutive digits: no single digit fits between them.
    if let Some(b) = b {
        if b.len() > 1 {
            // `b` continues past its first digit, so that digit alone is a
            // proper prefix of `b` (strictly below it) and already above `a`.
            return vec![b[0]];
        }
    }
    // Otherwise keep `a`'s digit and find something above the rest of `a`
    // with no upper bound, which always exists.
    let mut out = vec![digit_a as u8];
    out.extend(midpoint(if a.is_empty() { &[] } else { &a[1..] }, None));
    out
}

/// Generate a key strictly between `lower` and `upper`.
///
/// - `(None, None)`: a first key.
/// - `(Some(a), None)`: a key after `a` (append to the end of a list).
/// - `(None, Some(b))`: a key before `b` (prepend).
/// - `(Some(a), Some(b))`: a key between two neighbors; requires `a < b`.
///
/// The result is always a valid key. Repeated insertion at the same spot
/// lengthens keys linearly but slowly (see the module docs).
///
/// # Errors
///
/// [`OrderingError::InvalidBounds`] when both bounds are given and `lower`
/// is not strictly below `upper`; [`OrderingError::InvalidKey`] when a
/// bound is not a well-formed key.
///
/// ```
/// use conflux_core::ordering::{position_between, OrderingError};
///
/// let first = position_between(None, None)?;
/// let before = position_between(None, Some(&first))?;
/// let after = position_between(Some(&first), None)?;
/// assert!(before < first && first < after);
///
/// assert!(matches!(
///     position_between(Some(&after), Some(&before)),
///     Err(OrderingError::InvalidBounds { .. })
/// ));
/// # Ok::<(), OrderingError>(())
/// ```
pub fn position_between(lower: Option<&str>, upper: Option<&str>) -> Result<String, OrderingError> {
    match (lower, upper) {
        (None, None) => Ok((DIGITS[MID as usize] as char).to_string()),
        (Some(a), None) => {
            let a = to_indices(a)?;
            // Shortest key greater than `a`: bump the first non-max digit.
            for (i, &d) in a.iter().enumerate() {
                if d < (BASE - 1) as u8 {
                    let mut out = a[..=i].to_vec();
                    out[i] = d + 1;
                    return Ok(from_indices(&out));
                }
            }
            let mut out = a;
            out.push(MID);
            Ok(from_indices(&out))
        }
        (None, Some(b)) => {
            let b = to_indices(b)?;
            Ok(from_indices(&midpoint(&[], Some(&b))))
        }
        (Some(a), Some(b)) => {
            if a >= b {
                return Err(OrderingError::InvalidBounds {
                    lower: a.to_string(),
                    upper: b.to_string(),
                });
            }
            let ai = to_indices(a)?;
            let bi = to_indices(b)?;
            Ok(from_indices(&midpoint(&ai, Some(&bi))))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn between(lower: Option<&str>, upper: Option<&str>) -> String {
        let key = position_between(lower, upper).expect("valid bounds");
        assert!(is_valid_key(&key), "generated invalid key {key:?}");
        if let Some(l) = lower {
            assert!(key.as_str() > l, "{key:?} not above {l:?}");
        }
        if let Some(u) = upper {
            assert!(key.as_str() < u, "{key:?} not below {u:?}");
        }
        key
    }

    #[test]
    fn basic_cases() {
        let first = between(None, None);
        let after = between(Some(&first), None);
        let before = between(None, Some(&first));
        between(Some(&before), Some(&first));
        between(Some(&first), Some(&after));
    }

    #[test]
    fn consecutive_digit_bounds() {
        between(Some("5"), Some("6"));
        between(Some("5z"), Some("6"));
        between(Some("5"), Some("51"));
        between(Some("A"), Some("A1"));
    }

    #[test]
    fn repeated_prepend_stays_ordered_and_valid() {
        let mut upper = between(None, None);
        for _ in 0..200 {
            upper = between(None, Some(&upper));
        }
    }

    #[test]
    fn repeated_append_stays_ordered_and_valid() {
        let mut lower = between(None, None);
        for _ in 0..200 {
            lower = between(Some(&lower), None);
        }
    }

    #[test]
    fn repeated_bisection_stays_ordered_and_valid() {
        let mut lower = between(None, None);
        let upper = between(Some(&lower), None);
        for _ in 0..200 {
            lower = between(Some(&lower), Some(&upper));
        }
        let mut hi = upper;
        let lo = between(None, None);
        for _ in 0..200 {
            hi = between(Some(&lo), Some(&hi));
        }
    }

    #[test]
    fn random_inserts_keep_total_order() {
        // Deterministic pseudo-random insertion positions.
        let mut keys = vec![between(None, None)];
        let mut state: u64 = 0x9E3779B97F4A7C15;
        for _ in 0..500 {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let slot = (state >> 33) as usize % (keys.len() + 1);
            let lower = if slot == 0 {
                None
            } else {
                Some(keys[slot - 1].clone())
            };
            let upper = keys.get(slot).cloned();
            let key = between(lower.as_deref(), upper.as_deref());
            keys.insert(slot, key);
        }
        for pair in keys.windows(2) {
            assert!(pair[0] < pair[1]);
        }
    }

    #[test]
    fn rejects_bad_input() {
        assert!(position_between(Some(""), None).is_err());
        assert!(position_between(Some("a0"), None).is_err()); // trailing zero
        assert!(position_between(Some("b"), Some("a")).is_err());
        assert!(position_between(Some("a"), Some("a")).is_err());
        assert!(position_between(Some("a!"), None).is_err());
    }

    #[test]
    fn errors_say_which_rule_was_broken() {
        assert_eq!(
            position_between(Some("b"), Some("a")),
            Err(OrderingError::InvalidBounds {
                lower: "b".into(),
                upper: "a".into()
            })
        );
        // An invalid upper bound is reported as such, in every position.
        assert_eq!(
            position_between(None, Some("x0")),
            Err(OrderingError::InvalidKey("x0".into()))
        );
        assert_eq!(
            position_between(Some("a"), Some("b~")),
            Err(OrderingError::InvalidKey("b~".into()))
        );
        // Non-ASCII input is rejected, not sliced mid-character.
        assert_eq!(
            position_between(Some("é"), None),
            Err(OrderingError::InvalidKey("é".into()))
        );
    }

    #[test]
    fn key_order_matches_byte_order_of_the_alphabet() {
        // The whole scheme rests on "digit order == byte order".
        assert!(DIGITS.windows(2).all(|w| w[0] < w[1]));
        for (i, &b) in DIGITS.iter().enumerate() {
            assert_eq!(digit_index(b), Some(i as u8));
        }
        assert_eq!(DIGITS[MID as usize], b'V');
    }

    #[test]
    fn every_pair_of_edge_case_keys_has_a_key_between() {
        // Exhaustive over all valid keys of up to three characters drawn
        // from the digits where the arithmetic has corners: the minimum,
        // its successor, the midpoint, and the two largest.
        let digits = ['0', '1', 'V', 'y', 'z'];
        let mut keys: Vec<String> = Vec::new();
        for &a in &digits {
            keys.push(a.to_string());
            for &b in &digits {
                keys.push(format!("{a}{b}"));
                for &c in &digits {
                    keys.push(format!("{a}{b}{c}"));
                }
            }
        }
        keys.retain(|k| is_valid_key(k));
        keys.sort();
        assert_eq!(keys.len(), 4 + 5 * 4 + 25 * 4);

        for (i, lower) in keys.iter().enumerate() {
            between(Some(lower), None);
            between(None, Some(lower));
            for upper in &keys[i + 1..] {
                between(Some(lower), Some(upper));
            }
        }
    }

    #[test]
    fn keys_grow_linearly_and_slowly_at_one_spot() {
        // Pins the growth rates quoted in the module docs, so a change to
        // the midpoint that silently makes keys balloon is caught.
        const N: usize = 1_000;
        let first = between(None, None);

        let mut key = first.clone();
        for _ in 0..N {
            key = between(Some(&key), None);
        }
        assert!(key.len() <= N / 25, "append grew to {} chars", key.len());

        let mut key = first.clone();
        for _ in 0..N {
            key = between(None, Some(&key));
        }
        assert!(key.len() <= N / 4, "prepend grew to {} chars", key.len());

        let upper = between(Some(&first), None);
        let mut key = first;
        for _ in 0..N {
            key = between(Some(&key), Some(&upper));
        }
        assert!(key.len() <= N / 4, "bisection grew to {} chars", key.len());
    }
}
