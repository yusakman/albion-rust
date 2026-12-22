//! Stable snapshot hashing and a bounded dedup set.
//!
//! Used to suppress the flood of identical market snapshots produced when a
//! capture is replayed (and `pktmon` logs each packet at several stack layers,
//! see `docs/PROTOCOL.md` §7) without permanently hiding a snapshot that later
//! becomes current again.

use std::collections::{HashSet, VecDeque};

/// FNV-1a 64-bit hash rendered as zero-padded lowercase hex.
#[must_use]
pub fn fnv1a64_hex(bytes: &[u8]) -> String {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

/// A bounded, insertion-ordered set of recently seen keys.
#[derive(Debug, Clone)]
pub struct Deduplicator {
    capacity: usize,
    order: VecDeque<String>,
    seen: HashSet<String>,
}

impl Deduplicator {
    /// Create a deduplicator holding at most `capacity` keys (minimum 1).
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            order: VecDeque::new(),
            seen: HashSet::new(),
        }
    }

    /// Record `key`, returning `true` when it had not been seen recently.
    pub fn observe(&mut self, key: impl Into<String>) -> bool {
        let key = key.into();
        if self.seen.contains(&key) {
            return false;
        }
        if self.order.len() >= self.capacity
            && let Some(oldest) = self.order.pop_front()
        {
            self.seen.remove(&oldest);
        }
        self.seen.insert(key.clone());
        self.order.push_back(key);
        true
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.seen.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.seen.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_is_stable() {
        assert_eq!(fnv1a64_hex(b"").len(), 16);
        assert_eq!(fnv1a64_hex(b"abc"), fnv1a64_hex(b"abc"));
        assert_ne!(fnv1a64_hex(b"abc"), fnv1a64_hex(b"abd"));
    }

    #[test]
    fn observe_reports_first_seen_only() {
        let mut dedup = Deduplicator::new(2);
        assert!(dedup.observe("a"));
        assert!(!dedup.observe("a"));
        assert!(dedup.observe("b"));
    }

    #[test]
    fn evicts_oldest_when_full() {
        let mut dedup = Deduplicator::new(2);
        assert!(dedup.observe("a"));
        assert!(dedup.observe("b"));
        assert!(dedup.observe("c"));
        // "a" was evicted, so it is treated as new again.
        assert!(dedup.observe("a"));
        assert!(dedup.len() <= 2);
    }
}
