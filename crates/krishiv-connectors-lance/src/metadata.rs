// SPDX-License-Identifier: Apache-2.0
//! The hidden columns of a Lance table: where a row is, and the versions that wrote it.
//!
//! Names, order, types and nullability are lance-spark's. A query reads them by name; `*` leaves
//! them out.

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, Int64Array, RecordBatch, RecordBatchOptions};
use arrow_array_59::cast::AsArray;
use arrow_array_59::types::UInt64Type;
use arrow_schema::{DataType as ArrowType, Field, Schema, SchemaRef};
use krishiv_common::error::KrishivError;
use lance_core::{ROW_ADDR, ROW_CREATED_AT_VERSION, ROW_ID, ROW_LAST_UPDATED_AT_VERSION};
use lance_table_runtime::fragment::FragReadConfig;

use crate::error::internal;

const FRAGMENT_ID: &str = "_fragid";

/// A hidden column of every Lance table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MetadataColumn {
    /// The row's id: its address, unless the table has stable row ids.
    RowId,
    /// The fragment in the high 32 bits, the row's place in it in the low.
    RowAddress,
    Fragment,
    CreatedAt,
    LastUpdatedAt,
}

impl MetadataColumn {
    /// In the order lance-spark lists them.
    pub(crate) const ALL: [Self; 5] = [
        Self::RowId,
        Self::RowAddress,
        Self::Fragment,
        Self::CreatedAt,
        Self::LastUpdatedAt,
    ];

    /// Those a table with the columns of `schema` has: a column of the name hides one.
    pub(crate) fn hidden_in(schema: &Schema) -> Vec<Self> {
        let taken = |m: &Self| {
            let mut names = schema.fields().iter().map(|f| f.name());
            names.any(|n| n.eq_ignore_ascii_case(m.name()))
        };
        Self::ALL.into_iter().filter(|m| !taken(m)).collect()
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Fragment => FRAGMENT_ID,
            other => other.lance_name(),
        }
    }

    /// The column of a Lance batch it is made from.
    fn lance_name(self) -> &'static str {
        match self {
            Self::RowId => ROW_ID,
            Self::RowAddress | Self::Fragment => ROW_ADDR,
            Self::CreatedAt => ROW_CREATED_AT_VERSION,
            Self::LastUpdatedAt => ROW_LAST_UPDATED_AT_VERSION,
        }
    }

    pub(crate) fn field(self) -> Field {
        let (data_type, nullable) = match self {
            Self::RowId | Self::RowAddress => (ArrowType::Int64, false),
            Self::Fragment => (ArrowType::Int32, false),
            Self::CreatedAt | Self::LastUpdatedAt => (ArrowType::Int64, true),
        };
        Field::new(self.name(), data_type, nullable)
    }

    /// Whether Lance knows it only for a table with stable row ids.
    fn needs_stable_ids(self) -> bool {
        matches!(self, Self::CreatedAt | Self::LastUpdatedAt)
    }

    /// The column's values in `batch`, as Lance read it. Without stable row ids Lance keeps no row
    /// versions, and lance-spark shows 1 for every row (`DML.json`), also for one written later.
    fn values(self, batch: &arrow_array_59::RecordBatch) -> Result<ArrayRef, KrishivError> {
        let name = self.lance_name();
        let column = batch.column_by_name(name);
        if column.is_none() && self.needs_stable_ids() {
            return Ok(Arc::new(Int64Array::from_value(1, batch.num_rows())));
        }
        let read = column
            .and_then(|c| c.as_primitive_opt::<UInt64Type>())
            .ok_or_else(|| internal(&format!("a Lance batch has no {name}")))?;
        let too_large = |_| internal(&format!("a {name} of a Lance table is over 2^63"));
        Ok(match self {
            Self::Fragment => Arc::new(
                read.iter()
                    .map(|v| v.map(|v| i32::try_from(v >> 32)).transpose())
                    .collect::<Result<Int32Array, _>>()
                    .map_err(too_large)?,
            ),
            _ => Arc::new(
                read.iter()
                    .map(|v| v.map(i64::try_from).transpose())
                    .collect::<Result<Int64Array, _>>()
                    .map_err(too_large)?,
            ),
        })
    }
}

/// `config`, also reading what `columns` are made from. Lance refuses to read the versions of a
/// table without stable row ids (`stable`), so they are left out there.
pub(crate) fn reading(
    config: FragReadConfig,
    columns: &[MetadataColumn],
    stable: bool,
) -> FragReadConfig {
    let wants = |c: MetadataColumn| columns.contains(&c) && (stable || !c.needs_stable_ids());
    let address = config.with_row_address
        || wants(MetadataColumn::RowAddress)
        || wants(MetadataColumn::Fragment);
    config
        .with_row_id(wants(MetadataColumn::RowId))
        .with_row_address(address)
        .with_row_created_at_version(wants(MetadataColumn::CreatedAt))
        .with_row_last_updated_at_version(wants(MetadataColumn::LastUpdatedAt))
}

/// `schema` and then `columns`.
pub(crate) fn extended(schema: &SchemaRef, columns: &[MetadataColumn]) -> SchemaRef {
    if columns.is_empty() {
        return Arc::clone(schema);
    }
    let mut fields = schema.fields().to_vec();
    fields.extend(columns.iter().map(|c| Arc::new(c.field())));
    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

/// The values of `columns` in `batch`, as Lance read it.
pub(crate) fn taken(
    batch: &arrow_array_59::RecordBatch,
    columns: &[MetadataColumn],
) -> Result<Vec<ArrayRef>, KrishivError> {
    columns.iter().map(|c| c.values(batch)).collect()
}

/// `batch` without the columns Lance adds to those stored.
pub(crate) fn stored_only(
    batch: &arrow_array_59::RecordBatch,
) -> Result<arrow_array_59::RecordBatch, KrishivError> {
    let schema = batch.schema_ref();
    let kept: Vec<usize> = (0..schema.fields().len())
        .filter(|i| {
            let name = schema.field(*i).name();
            MetadataColumn::ALL.iter().all(|c| c.lance_name() != name)
        })
        .collect();
    batch.project(&kept).map_err(|e| internal(&e.to_string()))
}

/// `batch` and then `values`, in `schema`.
pub(crate) fn joined(
    batch: &RecordBatch,
    values: Vec<ArrayRef>,
    schema: &SchemaRef,
) -> Result<RecordBatch, KrishivError> {
    let mut columns = batch.columns().to_vec();
    columns.extend(values);
    let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
    RecordBatch::try_new_with_options(Arc::clone(schema), columns, &rows)
        .map_err(|e| internal(&format!("a Lance batch does not fit its schema: {e}")))
}
