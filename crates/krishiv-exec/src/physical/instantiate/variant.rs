// SPDX-License-Identifier: Apache-2.0
//! The checks on a scan's pushed variant extractions (design 0.4-VS1 §3):
//! only a source that reads them may get them, so a scan never returns the
//! variant where the plan expects its extracted struct.

use crate::error::{Result, internal};
use crate::operators::ScanPushdown;
use crate::physical::ScanNode;

/// Refuses a scan with variant extractions its source does not read.
pub(super) fn check_scan(s: &ScanNode, factory: &dyn ScanPushdown) -> Result<()> {
    if s.scan.variant_requests.is_empty() || factory.supports_variant_requests() {
        return Ok(());
    }
    Err(internal(format!(
        "scan {} has variant extractions its source does not read",
        s.id.0
    )))
}

/// Refuses a late fetch over a scan with variant extractions: `take` reads
/// raw columns, so a deferred variant column would come back as the variant.
pub(super) fn check_late_fetch(scan: &ScanNode) -> Result<()> {
    if scan.scan.variant_requests.is_empty() {
        return Ok(());
    }
    Err(internal(
        "a late fetch over a scan with variant extractions".to_owned(),
    ))
}
