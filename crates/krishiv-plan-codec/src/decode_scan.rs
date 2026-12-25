// SPDX-License-Identifier: Apache-2.0
//! A scan node from its wire form: its filter, source, variant requests and runtime filters (kept out of `decode.rs`,
//! which is at the file-size cap).

use krishiv_exec::RowStageSettings;
use krishiv_exec::physical::{ScanFilter, ScanId, ScanNode, ScanRuntimeFilter};
use krishiv_io::{ColumnPath, FilterId};
use krishiv_plan::{Scan, TableVersion};

use crate::arrow::type_from;
use crate::decode::{Decoder, bound_column, layout, read_source, required};
use crate::error::Result;
use crate::proto as pb;

impl Decoder {
    pub(crate) fn scan(&self, s: &pb::ScanNode) -> Result<ScanNode> {
        let filter = s
            .filter
            .as_ref()
            .map(|f| {
                Ok(ScanFilter {
                    layout: layout(&f.layout),
                    predicate: self.expr_ref(f.predicate)?,
                    exact: f.exact,
                })
            })
            .transpose()?;
        let row_stage = required(&s.row_stage, "the row stage settings")?;
        Ok(ScanNode {
            id: ScanId(s.id),
            scan: Scan {
                source: read_source(required(&s.source, "a scan source")?)?,
                output: s.output.iter().map(bound_column).collect::<Result<_>>()?,
                version: s.version.map(TableVersion),
                variant_requests: s
                    .variant_requests
                    .iter()
                    .map(crate::decode_variant::variant_request)
                    .collect::<Result<_>>()?,
                approx_nearest: None,
            },
            projection: s
                .projection
                .iter()
                .map(|p| ColumnPath(p.parts.clone()))
                .collect(),
            filter,
            runtime_filters: s
                .runtime_filters
                .iter()
                .map(|f| {
                    Ok(ScanRuntimeFilter {
                        id: FilterId(f.id),
                        column: ColumnPath(required(&f.column, "a filter column")?.parts.clone()),
                        key_type: type_from(&f.key_type)?,
                        spark_dpp: f.spark_dpp,
                    })
                })
                .collect::<Result<_>>()?,
            row_stage: RowStageSettings {
                min_rows: row_stage.min_rows,
                max_pass_rate: row_stage.max_pass_rate,
            },
            row_id: s.row_id,
            decided: None,
            vector_top_k: s
                .vector_top_k
                .as_ref()
                .map(crate::decode_vector_topk::vector_top_k)
                .transpose()?
                .map(Box::new),
        })
    }
}
