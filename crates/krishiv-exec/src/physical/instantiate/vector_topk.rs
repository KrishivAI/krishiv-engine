// SPDX-License-Identifier: Apache-2.0
//! The check on a scan's pushed vector top-k (ADR 0047): the source must
//! still promise what the plan was built on, so a scan never drops a row the
//! query needs.

use crate::error::{Result, internal};
use crate::operators::{PushedFilter, ScanPushdown, VectorTopKSupport};
use crate::physical::ScanNode;

/// Refuses a scan whose source no longer serves its vector top-k: as a
/// superset, unless the plan allows approximate rows.
pub(super) fn check(
    s: &ScanNode,
    factory: &dyn ScanPushdown,
    filters: &[PushedFilter],
) -> Result<()> {
    let Some(request) = &s.vector_top_k else {
        return Ok(());
    };
    // A filter the scan only helps with has a `Filter` above it, which could
    // drop candidates after the source chose them.
    if s.filter.as_ref().is_none_or(|f| f.exact) && s.runtime_filters.is_empty() {
        match factory.vector_top_k(request, filters) {
            VectorTopKSupport::Superset { .. } => return Ok(()),
            VectorTopKSupport::Approximate { .. } if request.approximate.is_some() => {
                return Ok(());
            }
            _ => {}
        }
    }
    Err(internal(format!(
        "scan {} has a vector top-k its source does not serve",
        s.id.0
    )))
}
