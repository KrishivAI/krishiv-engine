// SPDX-License-Identifier: Apache-2.0
//! Row counts that tasks ack at a barrier, folded per epoch and over the run: a count is open
//! until its epoch ends, and an epoch that a restore abandons is counted again by its replay.
//! [`LateRowsTally`](crate::LateRowsTally) and the future-row counts are built on it.

use std::collections::BTreeMap;

use krishiv_types::stream::EpochId;

/// The counts of one query run, by key: those of each open epoch, and the totals of the epochs
/// that ended.
#[derive(Debug, Clone)]
pub(crate) struct RowTally<K> {
    open: BTreeMap<EpochId, BTreeMap<K, u64>>,
    totals: BTreeMap<K, u64>,
}

impl<K> Default for RowTally<K> {
    fn default() -> Self {
        Self {
            open: BTreeMap::new(),
            totals: BTreeMap::new(),
        }
    }
}

impl RowTally<()> {
    /// The single count of a restored query.
    pub(crate) fn restored_total(total: u64) -> Self {
        Self::restored((total > 0).then_some(((), total)).into_iter().collect())
    }
}

impl<K: Ord + Copy> RowTally<K> {
    /// A tally that goes on from `totals`, those of the manifest the query restarts from.
    pub(crate) fn restored(totals: BTreeMap<K, u64>) -> Self {
        Self {
            open: BTreeMap::new(),
            totals,
        }
    }

    /// Adds one ack's counts to `epoch`, which is open from its first ack on.
    pub(crate) fn record(&mut self, epoch: EpochId, counts: &[(K, u64)]) {
        let open = self.open.entry(epoch).or_default();
        for &(key, n) in counts {
            if n > 0 {
                let c = open.entry(key).or_default();
                *c = c.saturating_add(n);
            }
        }
    }

    /// Ends `epoch`: adds its counts to the totals and returns them with their sum, or `None`
    /// when it counted nothing or has already ended.
    pub(crate) fn end_epoch(&mut self, epoch: EpochId) -> Option<(BTreeMap<K, u64>, u64)> {
        let counts = self.open.remove(&epoch)?;
        if counts.is_empty() {
            return None;
        }
        let mut sum = 0u64;
        for (&key, &n) in &counts {
            let t = self.totals.entry(key).or_default();
            *t = t.saturating_add(n);
            sum = sum.saturating_add(n);
        }
        Some((counts, sum))
    }

    /// Drops the counts of an epoch that will not end.
    pub(crate) fn abandon_epoch(&mut self, epoch: EpochId) {
        self.open.remove(&epoch);
    }

    /// The totals of the ended epochs, for the keys that counted any.
    pub(crate) fn totals(&self) -> &BTreeMap<K, u64> {
        &self.totals
    }

    /// The sum of the totals.
    pub(crate) fn total(&self) -> u64 {
        self.totals.values().fold(0, |a, &n| a.saturating_add(n))
    }
}
