// SPDX-License-Identifier: Apache-2.0
//! The partition filters a file scan admits under its row level, Spark's dynamic partition
//! pruning filters included (VS1a).

use std::sync::PoisonError;

use krishiv_io::runtime_filter::ScanFilter;

use super::FileScanSource;
use crate::error::{Result, internal};

impl FileScanSource {
    /// The partition filters the scan's row level admits
    /// ([`RowLevel::partition_runtime_filters`](krishiv_io::RowLevel::partition_runtime_filters)).
    /// Under a prefix a filter marked as Spark's dynamic partition pruning
    /// but not yet published is treated as absent and counted; in debug
    /// builds it is an internal error, so a scan that did not wait for its
    /// build fails a test instead of passing by timing.
    pub(super) fn admitted_partition_filters(&self) -> Result<Vec<(usize, ScanFilter)>> {
        let row_level = &self.request.row_level;
        let mut admitted = Vec::new();
        for (k, filter) in self.partition_filters() {
            let id = filter.filter().id();
            let dpp = self.runtime.is_spark_dpp(id);
            if !row_level.partition_runtime_filters(dpp) {
                continue;
            }
            if !row_level.runtime_filters() && unpublished(&filter) {
                if cfg!(debug_assertions) {
                    return Err(internal(format!(
                        "dynamic partition pruning filter {id} was not published when its scan started"
                    )));
                }
                self.metrics
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .dpp_filters_unready += 1;
                continue;
            }
            admitted.push((k, filter));
        }
        Ok(admitted)
    }
}

/// Whether `filter` is still waiting for its producer.
fn unpublished(filter: &ScanFilter) -> bool {
    matches!(
        filter.filter().published().snapshot,
        krishiv_io::FilterSnapshot::Pending
    )
}
