// SPDX-License-Identifier: Apache-2.0
//! The address of a row for UPDATE, DELETE and MERGE: its partition path and its record key, which Hudi
//! stores with every row.
//!
//! [`Addressed`] adds it to a scan as the engine's row id columns. The address stands where another table
//! names a data file and is opaque to the engine; the position is always 0. Under the keyed merge the
//! versions of a row carry it as they carry any column, so what is left has the address of the row itself.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, Int64Array, RecordBatch, RecordBatchOptions, StringArray,
};
use arrow_cast::cast;
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef};
use futures::future::BoxFuture;
use hudi_core::index::HoodieKey;
use krishiv_common::error::KrishivError;
use krishiv_exec::planner::ROW_WRITE_COLUMN;
use krishiv_exec::{
    FilterPushdown, GlobalState, LocalState, PushedFilter, ROW_FILE_COLUMN, ROW_POSITION_COLUMN,
    ScanPushdown, ScanPushdowns, Source, TaskContext,
};
use krishiv_io::ColumnPath;
use krishiv_types::batch::Batch;

use crate::error::internal;

pub(crate) const PARTITION: &str = "_hoodie_partition_path";
pub(crate) const KEY: &str = "_hoodie_record_key";

/// Whether rows of `schema` have an address. Not when a column of the table has the name of one that a
/// row-level statement adds: the two could not be told apart.
pub(crate) fn has_address(schema: &Schema) -> bool {
    let added = [ROW_FILE_COLUMN, ROW_POSITION_COLUMN, ROW_WRITE_COLUMN];
    let taken = |name: &str| added.iter().any(|a| a.eq_ignore_ascii_case(name));
    [PARTITION, KEY]
        .iter()
        .all(|name| schema.field_with_name(name).is_ok())
        && !schema.fields().iter().any(|f| taken(f.name()))
}

/// The bytes of an address.
pub(crate) fn encode(partition: &str, key: &str) -> Vec<u8> {
    // The length first: both parts can hold any character.
    let length = u32::try_from(partition.len()).unwrap_or(u32::MAX);
    let mut out = Vec::with_capacity(4 + partition.len() + key.len());
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(partition.as_bytes());
    out.extend_from_slice(key.as_bytes());
    out
}

/// The key [`encode`] was given.
pub(crate) fn decode(address: &[u8]) -> Option<HoodieKey> {
    let (length, rest) = address.split_first_chunk::<4>()?;
    let length = usize::try_from(u32::from_be_bytes(*length)).ok()?;
    let (partition, key) = rest.split_at_checked(length)?;
    Some(HoodieKey {
        partition_path: std::str::from_utf8(partition).ok()?.to_owned(),
        record_key: std::str::from_utf8(key).ok()?.to_owned(),
    })
}

fn is_address(name: &str) -> bool {
    name == ROW_FILE_COLUMN || name == ROW_POSITION_COLUMN
}

fn address_fields(nullable: bool) -> [FieldRef; 2] {
    [
        Arc::new(Field::new(ROW_FILE_COLUMN, DataType::BinaryView, nullable)),
        Arc::new(Field::new(ROW_POSITION_COLUMN, DataType::Int64, nullable)),
    ]
}

/// A scan whose rows carry their address, as the last two columns.
pub(crate) struct Addressed {
    inner: Arc<dyn ScanPushdown>,
    schema: SchemaRef,
    /// Whether an address may be NULL: a version that deletes a row by position has no key.
    nullable: bool,
}

impl Addressed {
    pub(crate) fn new(inner: Arc<dyn ScanPushdown>, nullable: bool) -> Self {
        let table = inner.table_schema();
        let fields = table.fields().iter().cloned();
        let fields: Vec<FieldRef> = fields.chain(address_fields(nullable)).collect();
        Self {
            inner,
            schema: Arc::new(Schema::new(fields)),
            nullable,
        }
    }
}

impl ScanPushdown for Addressed {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn filter_pushdown(&self, filter: &PushedFilter) -> FilterPushdown {
        let _ = filter;
        FilterPushdown::Unsupported
    }

    fn build(&self, mut pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        pushdowns.filters.clear();
        let mut wanted: Vec<String> = Vec::new();
        match &pushdowns.projection {
            None => wanted.extend(self.schema.fields().iter().map(|f| f.name().clone())),
            Some(paths) => {
                for path in paths {
                    if !wanted.iter().any(|w| w == path.root()) {
                        wanted.push(path.root().to_owned());
                    }
                }
            }
        }
        if !wanted.iter().any(|w| is_address(w)) {
            return self.inner.build(pushdowns);
        }
        if let Some(paths) = &mut pushdowns.projection {
            paths.retain(|p| !is_address(p.root()));
            for name in [PARTITION, KEY] {
                if !paths.iter().any(|p| p.root() == name) {
                    paths.push(ColumnPath::new(name));
                }
            }
        }
        let inner = self.inner.build(pushdowns)?;
        let read = inner.schema();
        let [address, position] = address_fields(self.nullable);
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for name in &wanted {
            let (field, column) = match name.as_str() {
                ROW_FILE_COLUMN => (Arc::clone(&address), Column::Address),
                ROW_POSITION_COLUMN => (Arc::clone(&position), Column::Position),
                _ => {
                    let at = index_of(&read, name)?;
                    (Arc::clone(&read.fields()[at]), Column::Read(at))
                }
            };
            fields.push(field);
            columns.push(column);
        }
        Ok(Arc::new(AddressedSource {
            partition: index_of(&read, PARTITION)?,
            key: index_of(&read, KEY)?,
            inner,
            columns,
            schema: Arc::new(Schema::new(fields)),
        }))
    }
}

fn index_of(schema: &Schema, name: &str) -> Result<usize, KrishivError> {
    schema
        .index_of(name)
        .map_err(|_| internal(format!("the Hudi scan did not return {name}")))
}

enum Column {
    Read(usize),
    Address,
    Position,
}

struct AddressedSource {
    inner: Arc<dyn Source>,
    partition: usize,
    key: usize,
    columns: Vec<Column>,
    schema: SchemaRef,
}

impl AddressedSource {
    fn add(&self, batch: &RecordBatch) -> Result<RecordBatch, KrishivError> {
        let text = |at: usize| -> Result<StringArray, KrishivError> {
            let array = cast(batch.column(at), &DataType::Utf8)
                .map_err(|e| internal(format!("a Hudi meta column: {e}")))?;
            Ok(array.as_string::<i32>().clone())
        };
        let (partitions, keys) = (text(self.partition)?, text(self.key)?);
        let addresses = partitions.iter().zip(&keys);
        let addresses: BinaryViewArray = addresses
            .map(|(partition, key)| Some(encode(partition?, key?)))
            .collect();
        let positions: Int64Array = (0..batch.num_rows())
            .map(|row| addresses.is_valid(row).then_some(0))
            .collect();
        let addresses: ArrayRef = Arc::new(addresses);
        let positions: ArrayRef = Arc::new(positions);
        let columns = self.columns.iter().map(|column| match column {
            Column::Read(at) => Arc::clone(batch.column(*at)),
            Column::Address => Arc::clone(&addresses),
            Column::Position => Arc::clone(&positions),
        });
        let rows = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns.collect(), &rows)
            .map_err(|e| internal(format!("a Hudi row without its address: {e}")))
    }
}

impl Source for AddressedSource {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn global_state(&self, ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        self.inner.global_state(ctx)
    }

    fn max_parallelism(&self, global: &GlobalState) -> usize {
        self.inner.max_parallelism(global)
    }

    fn deterministic_split(&self, global: &GlobalState) -> Option<usize> {
        self.inner.deterministic_split(global)
    }

    fn partitions(&self, global: &GlobalState) -> usize {
        self.inner.partitions(global)
    }

    fn local_state(
        &self,
        ctx: &TaskContext,
        global: &GlobalState,
    ) -> krishiv_exec::Result<LocalState> {
        self.inner.local_state(ctx, global)
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, krishiv_exec::Result<Option<Batch>>> {
        Box::pin(async move {
            let Some(batch) = self.inner.get_data(local, global).await? else {
                return Ok(None);
            };
            let split = batch.split();
            let rows = self.add(&batch.into_parts().0)?;
            Ok(Some(Batch::new(rows).with_split(split)))
        })
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        self.inner.morsels_claimed(local)
    }

    fn single_partition(&self, global: &GlobalState) -> bool {
        self.inner.single_partition(global)
    }

    fn reports_positions(&self) -> bool {
        self.inner.reports_positions()
    }

    fn position(&self, local: &LocalState) -> Option<u64> {
        self.inner.position(local)
    }

    fn runtime_filters(&self) -> Vec<krishiv_io::FilterId> {
        self.inner.runtime_filters()
    }

    fn unmark_spark_dpp(&self, id: krishiv_io::FilterId) {
        self.inner.unmark_spark_dpp(id);
    }

    fn extra_metrics(&self) -> krishiv_exec::ExtraMetrics {
        self.inner.extra_metrics()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_gives_its_key_back() {
        for (partition, key) in [
            ("", "a"),
            ("city=sf/day=1", "id:1,ts:2"),
            ("p\u{0}", ""),
            ("ü", "é"),
        ] {
            let decoded = decode(&encode(partition, key)).unwrap();
            assert_eq!(
                (&*decoded.partition_path, &*decoded.record_key),
                (partition, key)
            );
        }
        for damaged in [
            &[][..],
            &[0, 0, 0],
            &[0, 0, 0, 9, b'a'],
            &[0, 0, 0, 1, 0xff],
        ] {
            assert!(decode(damaged).is_none());
        }
    }
}
