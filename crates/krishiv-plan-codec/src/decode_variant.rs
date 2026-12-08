// SPDX-License-Identifier: Apache-2.0
//! A scan's pushed variant extractions from their wire form (feature
//! `variant_scan_request`; kept out of `decode.rs`, which is at the file-size cap).

use krishiv_io::ColumnPath;

use crate::decode::required;
use crate::error::Result;
use crate::proto as pb;

/// One variant column's pushed extractions (feature `variant_scan_request`).
pub(crate) fn variant_request(r: &pb::VariantScanRequest) -> Result<krishiv_io::VariantRequest> {
    Ok(krishiv_io::VariantRequest {
        column: ColumnPath(required(&r.column, "a variant column")?.parts.clone()),
        fields: r
            .fields
            .iter()
            .map(|f| {
                Ok(krishiv_io::VariantField {
                    kind: f
                        .cast_error_for
                        .as_ref()
                        .map_or(krishiv_io::VariantFieldKind::Value, |s| {
                            krishiv_io::VariantFieldKind::CastErrorFor(s.clone())
                        }),
                    path: f.path.clone(),
                    data_type: crate::decode::spark_type(required(
                        &f.data_type,
                        "a variant field type",
                    )?)?,
                    fail_on_error: f.fail_on_error,
                    time_zone: f.time_zone.clone(),
                })
            })
            .collect::<Result<_>>()?,
    })
}
