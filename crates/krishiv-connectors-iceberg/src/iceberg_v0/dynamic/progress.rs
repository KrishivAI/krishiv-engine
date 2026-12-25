// SPDX-License-Identifier: Apache-2.0
//! What the sink reports in a progress event: how many tables are deferred, and the oldest one.

use std::collections::BTreeMap;

use super::tables::Waiting;

/// The sink's metrics, from the deferred tables. The oldest table is named only when there is one.
pub(crate) fn metrics(waiting: &[Waiting]) -> BTreeMap<String, String> {
    let mut metrics = BTreeMap::new();
    let mut put = |name: &str, value: String| metrics.insert(name.to_owned(), value);
    put("deferredTables", waiting.len().to_string());
    if let Some(oldest) = waiting.iter().min_by_key(|w| w.since_ms) {
        put("oldestDeferredTable", oldest.table.clone());
        put("oldestDeferredSinceMs", oldest.since_ms.to_string());
        put("oldestDeferredError", oldest.error.clone());
    }
    metrics
}

#[cfg(test)]
mod tests;
