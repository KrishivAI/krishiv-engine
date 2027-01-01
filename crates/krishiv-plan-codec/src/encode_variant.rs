// SPDX-License-Identifier: Apache-2.0
//! The wire form of a scan's pushed variant extractions (feature `variant_scan_request`).

use std::cell::Cell;

use crate::encode::{column_path, spark_type};
use crate::error::{CodecError, Result};
use crate::proto as pb;

/// A scan's pushed extractions (feature `variant_scan_request`).
pub(crate) fn of_scan(
    node: &krishiv_exec::physical::ScanNode,
    nested: &Cell<bool>,
) -> Result<Vec<pb::VariantScanRequest>> {
    let requests = &node.scan.variant_requests;
    requests
        .iter()
        .map(|r| variant_request(r, nested))
        .collect()
}

/// One variant column's pushed extractions (feature `variant_scan_request`).
fn variant_request(
    r: &krishiv_io::VariantRequest,
    nested: &Cell<bool>,
) -> Result<pb::VariantScanRequest> {
    Ok(pb::VariantScanRequest {
        column: Some(column_path(&r.column)),
        fields: r
            .fields
            .iter()
            .map(|f| {
                let cast_error_for = match &f.kind {
                    krishiv_io::VariantFieldKind::Value => None,
                    krishiv_io::VariantFieldKind::CastErrorFor(sibling) => Some(sibling.clone()),
                    other => {
                        return Err(CodecError::Unsupported(format!(
                            "the variant field kind {other:?}"
                        )));
                    }
                };
                Ok(pb::VariantScanField {
                    cast_error_for,
                    path: f.path.clone(),
                    data_type: Some(spark_type(&f.data_type, nested)?),
                    fail_on_error: f.fail_on_error,
                    time_zone: f.time_zone.clone(),
                })
            })
            .collect::<Result<_>>()?,
    })
}
