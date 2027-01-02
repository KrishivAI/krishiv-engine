// SPDX-License-Identifier: Apache-2.0
//! A scan node from its wire form: its filter, source, variant requests and runtime filters (kept out of `decode.rs`,
//! which is at the file-size cap).

use krishiv_exec::RowStageSettings;
use krishiv_exec::physical::{ScanFilter, ScanId, ScanNode, ScanRuntimeFilter};
use krishiv_io::{ColumnPath, FilterId};
use krishiv_plan::{Canonical, Pin, ReadSource, Scan, TableVersion, TimeTravel};

use crate::arrow::type_from;
use crate::decode::{Decoder, bound_column, layout, required};
use crate::error::{CodecError, Result};
use crate::identity::{checked, decode_identity};
use crate::proto as pb;
use crate::secrets::SecretSlots;
use crate::source::decode_read_source;

/// The version a table is read at. A schema id (feature `pinned_schema`) says which schema that version is read
/// under, so one without a version is a damaged plan.
pub(crate) fn pin(version: Option<i64>, schema_id: Option<i32>) -> Result<Option<Pin>> {
    match (version, schema_id) {
        (None, Some(_)) => Err(CodecError::Corrupt(
            "a pinned schema without a table version".to_owned(),
        )),
        (version, schema_id) => Ok(version.map(|v| Pin {
            version: TableVersion(v),
            schema_id,
        })),
    }
}

/// The source of a written table, with the branch it commits to (feature `table_write_branch`).
pub(crate) fn write_source(table: &pb::TableRef, secrets: &SecretSlots<'_>) -> Result<ReadSource> {
    let source = decode_read_source(
        required(&table.source, "a written table's source")?,
        secrets,
    )?;
    match (&table.branch, &source) {
        (None, _) => Ok(source),
        (Some(name), ReadSource::Table { .. }) if !name.is_empty() => {
            Ok(source.with_time_travel(TimeTravel::Resolved(Canonical::Branch(name.clone()))))
        }
        (Some(_), _) => Err(CodecError::Corrupt(
            "a write branch without its name or its table".to_owned(),
        )),
    }
}

impl Decoder<'_> {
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
        let scan = checked(
            Scan {
                source: decode_read_source(required(&s.source, "a scan source")?, &self.secrets)?,
                output: s.output.iter().map(bound_column).collect::<Result<_>>()?,
                version: pin(s.version, s.schema_id)?,
                variant_requests: s
                    .variant_requests
                    .iter()
                    .map(crate::decode_variant::variant_request)
                    .collect::<Result<_>>()?,
                identity: decode_identity(s.identity.as_ref())?,
            },
            None,
        )?;
        Ok(ScanNode {
            id: ScanId(s.id),
            scan,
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
        })
    }
}
