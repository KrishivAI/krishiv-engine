// SPDX-License-Identifier: Apache-2.0
//! Hot and wide keys per stateful operator: what each task saw in an epoch, and the epoch's fold.
//!
//! A task reports at the barrier, in its ack. The coordinator folds the acks of the epoch into one
//! [`KeyLoad`] per operator. The numbers describe one epoch only and are never persisted.

use std::collections::BTreeMap;

use bytes::Bytes;
use krishiv_state::wide::{BarrierReport, HotKey, TOP_K, WideKey};

use crate::propagate::StatefulOpId;

/// What the crate root re-exports from this module.
pub(crate) mod exports {
    pub use super::KeyLoad;
}

/// The hot and wide keys of one stateful operator in one epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyLoad {
    /// The operator.
    pub operator: StatefulOpId,
    /// Rows written to its state in the epoch.
    pub rows: u64,
    /// The most written keys, highest count first; at most [`TOP_K`].
    pub hot: Vec<HotKey>,
    /// Keys written in the epoch that are at or over a report limit, most bytes first; at most
    /// [`TOP_K`].
    pub wide: Vec<WideKey>,
}

impl KeyLoad {
    /// The load `report` found for `operator`.
    #[must_use]
    pub fn new(operator: StatefulOpId, report: BarrierReport) -> Self {
        let mut load = Self {
            operator,
            rows: report.rows,
            hot: report.hot,
            wide: report.wide,
        };
        load.trim();
        load
    }

    /// Orders the keys (ties by key, so the result does not depend on ack order) and keeps the top.
    fn trim(&mut self) {
        self.hot
            .sort_by(|a, b| b.count.cmp(&a.count).then_with(|| a.key.cmp(&b.key)));
        self.hot.truncate(TOP_K);
        self.wide
            .sort_by(|a, b| b.bytes.cmp(&a.bytes).then_with(|| a.prefix.cmp(&b.prefix)));
        self.wide.truncate(TOP_K);
    }
}

#[derive(Default)]
struct Merged {
    rows: u64,
    hot: BTreeMap<Bytes, HotKey>,
    wide: BTreeMap<Bytes, WideKey>,
}

/// One load per operator, by operator id. The counts of a key that several tasks report add up.
pub(crate) fn fold<'a>(loads: impl IntoIterator<Item = &'a KeyLoad>) -> Vec<KeyLoad> {
    let mut by_operator: BTreeMap<StatefulOpId, Merged> = BTreeMap::new();
    for load in loads {
        let merged = by_operator.entry(load.operator).or_default();
        merged.rows = merged.rows.saturating_add(load.rows);
        for key in &load.hot {
            merged
                .hot
                .entry(key.key.clone())
                .and_modify(|k| {
                    k.count = k.count.saturating_add(key.count);
                    k.error = k.error.saturating_add(key.error);
                })
                .or_insert_with(|| key.clone());
        }
        for key in &load.wide {
            merged
                .wide
                .entry(key.prefix.clone())
                .and_modify(|k| {
                    k.rows = k.rows.saturating_add(key.rows);
                    k.bytes = k.bytes.saturating_add(key.bytes);
                })
                .or_insert_with(|| key.clone());
        }
    }
    by_operator
        .into_iter()
        .map(|(operator, merged)| {
            let mut load = KeyLoad {
                operator,
                rows: merged.rows,
                hot: merged.hot.into_values().collect(),
                wide: merged.wide.into_values().collect(),
            };
            load.trim();
            load
        })
        .collect()
}

#[cfg(test)]
mod tests;
