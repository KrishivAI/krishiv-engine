// SPDX-License-Identifier: Apache-2.0
//! What a scan's planner facts record (P3-T073 missing statistics): its estimate and, when the provider
//! reported no statistics, the table's name; and the refusal of a read of only the corrupt record column.

use arrow_schema::SchemaRef;
use krishiv_common::error::{
    KrishivError, KrishivSchemaOnlyCorruptRecord, UnsupportedFeatureQueryOnlyCorruptRecordColumn,
};
use krishiv_io::ColumnPath;

use super::build::util::source_name;
use super::explain::NodeFacts;
use crate::operators::ScanPushdown;

/// The facts of a scan of `scan` whose provider reported statistics when `has_stats`, estimated at `estimated_rows` rows.
pub(super) fn of(scan: &krishiv_plan::Scan, has_stats: bool, estimated_rows: f64) -> NodeFacts {
    NodeFacts {
        estimated_rows: Some(estimated_rows),
        tables_without_stats: if has_stats {
            Vec::new()
        } else {
            vec![source_name(scan)]
        },
        ..NodeFacts::default()
    }
}

/// Spark's refusal of a read of only the corrupt record column. When `table` has no other data column,
/// its cause says so: usually the files are not JSON at all.
pub(super) fn only_corrupt_record(factory: &dyn ScanPushdown, table: &SchemaRef) -> KrishivError {
    let e = KrishivError::from(UnsupportedFeatureQueryOnlyCorruptRecordColumn {});
    let data = table
        .fields()
        .iter()
        .filter(|f| !factory.is_partition_column(&ColumnPath::new(f.name())));
    if data.count() == 1 {
        e.with_cause(KrishivSchemaOnlyCorruptRecord {}.into())
    } else {
        e
    }
}
