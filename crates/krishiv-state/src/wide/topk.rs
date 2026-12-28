// SPDX-License-Identifier: Apache-2.0
//! Hot keys (S8 design D6): SpaceSaving over the keys' writes, `k` = 32 counters. A key's count
//! overestimates its true count by at most its `error`; every key with more than `total / k`
//! writes is among the counters.

use bytes::Bytes;

/// The counters [`TopK`] keeps by default.
pub const TOP_K: usize = 32;

/// One counter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HotKey {
    /// The key (its encoded prefix).
    pub key: Bytes,
    /// Its estimated writes (at most `error` above the true count).
    pub count: u64,
    /// The most `count` overestimates by.
    pub error: u64,
}

/// SpaceSaving with `k` counters.
#[derive(Debug, Clone)]
pub struct TopK {
    k: usize,
    counters: Vec<HotKey>,
    total: u64,
}

impl Default for TopK {
    fn default() -> Self {
        Self::new(TOP_K)
    }
}

impl TopK {
    /// `k` counters (at least one).
    #[must_use]
    pub fn new(k: usize) -> Self {
        Self {
            k: k.max(1),
            counters: Vec::new(),
            total: 0,
        }
    }

    /// Counts `weight` writes of `key`.
    pub fn observe(&mut self, key: &[u8], weight: u64) {
        self.total = self.total.saturating_add(weight);
        if let Some(c) = self.counters.iter_mut().find(|c| c.key.as_ref() == key) {
            c.count = c.count.saturating_add(weight);
            return;
        }
        if self.counters.len() < self.k {
            self.counters.push(HotKey {
                key: Bytes::copy_from_slice(key),
                count: weight,
                error: 0,
            });
            return;
        }
        if let Some(min) = self.counters.iter_mut().min_by_key(|c| c.count) {
            min.error = min.count;
            min.count = min.count.saturating_add(weight);
            min.key = Bytes::copy_from_slice(key);
        }
    }

    /// Writes counted since the last reset.
    #[must_use]
    pub fn total(&self) -> u64 {
        self.total
    }

    /// The counters, highest count first (ties by key).
    #[must_use]
    pub fn top(&self) -> Vec<HotKey> {
        let mut out = self.counters.clone();
        out.sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.key.cmp(&b.key)));
        out
    }

    /// Forgets every count.
    pub fn reset(&mut self) {
        self.counters.clear();
        self.total = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heavy_key_survives_many_light_ones() {
        let mut t = TopK::new(4);
        for i in 0..1000u32 {
            t.observe(b"hot", 1);
            t.observe(&i.to_be_bytes(), 1);
        }
        let top = t.top();
        assert_eq!(top[0].key.as_ref(), b"hot");
        assert!(top[0].count - top[0].error <= 1000 && top[0].count >= 1000);
        assert_eq!(t.total(), 2000);
    }

    #[test]
    fn exact_while_under_k() {
        let mut t = TopK::new(3);
        t.observe(b"a", 2);
        t.observe(b"b", 5);
        t.observe(b"a", 1);
        assert_eq!(
            t.top(),
            vec![
                HotKey {
                    key: Bytes::from_static(b"b"),
                    count: 5,
                    error: 0
                },
                HotKey {
                    key: Bytes::from_static(b"a"),
                    count: 3,
                    error: 0
                },
            ]
        );
        t.reset();
        assert!(t.top().is_empty());
    }
}
