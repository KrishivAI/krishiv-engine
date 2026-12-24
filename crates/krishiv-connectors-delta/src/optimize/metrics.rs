// SPDX-License-Identifier: Apache-2.0
//! What `OPTIMIZE` and `REORG` report: delta-spark's `OptimizeMetrics` row and the commit's
//! `operationMetrics`.

use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, StructArray,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{ArrowError, DataType, Field, Fields, Schema, SchemaRef};

use super::plan::{Count, CubeCounts};

/// Deleted rows and vectors that a rewrite removed.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DvCounts {
    pub(crate) vectors: u64,
    pub(crate) rows: u64,
}

/// What one statement did, over all its commits.
#[derive(Debug, Clone, Default)]
pub(crate) struct Totals {
    /// The sizes of the files added.
    pub(crate) added: Vec<u64>,
    /// The sizes of the files removed.
    pub(crate) removed: Vec<u64>,
    pub(crate) dvs: DvCounts,
    pub(crate) partitions: u64,
    pub(crate) bins: u64,
    pub(crate) batches: u64,
    pub(crate) considered: u64,
    pub(crate) skipped: u64,
    /// Whether the statement is a `ZORDER BY`.
    pub(crate) z_order: bool,
    /// What clustering looked at and what it kept.
    pub(crate) cubes: Option<(CubeCounts, CubeCounts)>,
    pub(crate) start_ms: i64,
    pub(crate) parallelism: u64,
    pub(crate) table_columns: u64,
    pub(crate) columns_with_stats: u64,
}

fn long(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

fn sum(sizes: &[u64]) -> u64 {
    sizes.iter().fold(0, |n, s| n.saturating_add(*s))
}

/// The `operationMetrics` of one commit, as delta-spark's `OPTIMIZE` logs them.
pub(crate) fn operation_metrics(
    added: &[u64],
    removed: &[u64],
    dvs: DvCounts,
) -> Vec<(String, Option<String>)> {
    let mut sizes = added.to_vec();
    sizes.sort_unstable();
    let at = |i: usize| sizes.get(i).copied().unwrap_or(0);
    let n = sizes.len();
    [
        ("numAddedFiles", added.len() as u64),
        ("numRemovedFiles", removed.len() as u64),
        ("numAddedBytes", sum(added)),
        ("numRemovedBytes", sum(removed)),
        ("numDeletionVectorsRemoved", dvs.vectors),
        ("minFileSize", at(0)),
        ("p25FileSize", at(n / 4)),
        ("p50FileSize", at(n / 2)),
        ("p75FileSize", at(n * 3 / 4)),
        ("maxFileSize", at(n.saturating_sub(1))),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), Some(v.to_string())))
    .collect()
}

/// A struct's fields and one-row columns, in order.
#[derive(Default)]
struct Row {
    fields: Vec<Field>,
    columns: Vec<ArrayRef>,
}

impl Row {
    fn push(mut self, name: &str, nullable: bool, column: ArrayRef) -> Self {
        self.fields
            .push(Field::new(name, column.data_type().clone(), nullable));
        self.columns.push(column);
        self
    }

    fn long(self, name: &str, value: u64) -> Self {
        self.push(
            name,
            false,
            Arc::new(Int64Array::from_value(long(value), 1)),
        )
    }

    fn maybe_long(self, name: &str, value: Option<u64>) -> Self {
        self.push(
            name,
            true,
            Arc::new(Int64Array::from(vec![value.map(long)])),
        )
    }

    /// The row as one struct value; a null one when `valid` is false.
    fn finish(self, valid: bool) -> Result<ArrayRef, ArrowError> {
        let nulls = (!valid).then(|| NullBuffer::new_null(1));
        Ok(Arc::new(StructArray::try_new(
            Fields::from(self.fields),
            self.columns,
            nulls,
        )?))
    }
}

#[expect(
    clippy::cast_precision_loss,
    reason = "delta-spark divides the two longs as doubles"
)]
fn file_sizes(sizes: &[u64]) -> Result<ArrayRef, ArrowError> {
    let total = sum(sizes);
    let avg = if sizes.is_empty() {
        0.0
    } else {
        total as f64 / sizes.len() as f64
    };
    Row::default()
        .maybe_long("min", sizes.iter().min().copied())
        .maybe_long("max", sizes.iter().max().copied())
        .push("avg", false, Arc::new(Float64Array::from_value(avg, 1)))
        .long("totalFiles", sizes.len() as u64)
        .long("totalSize", total)
        .finish(true)
}

/// A `ZOrderFileStats` (`files` = `num`) or `ClusteringFileStats` (`files` = `numFiles`).
fn count(files: &str, count: Count) -> Result<ArrayRef, ArrowError> {
    Row::default()
        .long(files, count.files)
        .long("size", count.bytes)
        .finish(true)
}

fn z_order_stats(totals: &Totals) -> Result<ArrayRef, ArrowError> {
    let read = Count {
        files: totals.removed.len() as u64,
        bytes: sum(&totals.removed),
    };
    Row::default()
        .push(
            "strategyName",
            true,
            Arc::new(StringArray::from(vec!["all"])),
        )
        .push("inputCubeFiles", true, count("num", Count::default())?)
        .push("inputOtherFiles", true, count("num", read)?)
        .long("inputNumCubes", 0)
        .push("mergedFiles", true, count("num", read)?)
        .long("numOutputCubes", totals.partitions)
        .maybe_long("mergedNumCubes", None)
        .finish(totals.z_order)
}

fn clustering_stats(totals: &Totals) -> Result<ArrayRef, ArrowError> {
    let (input, output) = totals.cubes.clone().unwrap_or_default();
    let merged = Count {
        files: output.in_cubes.files + output.others.files,
        bytes: output.in_cubes.bytes.saturating_add(output.others.bytes),
    };
    Row::default()
        .push("inputZCubeFiles", true, count("numFiles", input.in_cubes)?)
        .push("inputOtherFiles", true, count("numFiles", input.others)?)
        .long("inputNumZCubes", input.cubes)
        .push("mergedFiles", true, count("numFiles", merged)?)
        .long("numOutputZCubes", totals.bins)
        .finish(totals.cubes.is_some())
}

/// The `OptimizeMetrics` struct, field by field in delta-spark's order.
fn metrics(totals: &Totals) -> Result<ArrayRef, ArrowError> {
    let parallelism = Row::default()
        .maybe_long("maxClusterActiveParallelism", None)
        .maybe_long("minClusterActiveParallelism", None)
        .maybe_long("maxSessionActiveParallelism", None)
        .maybe_long("minSessionActiveParallelism", None)
        .finish(false)?;
    let vectors = Row::default()
        .long("numDeletionVectorsRemoved", totals.dvs.vectors)
        .long("numDeletionVectorRowsRemoved", totals.dvs.rows)
        .finish(totals.dvs.vectors > 0)?;
    Row::default()
        .long("numFilesAdded", totals.added.len() as u64)
        .long("numFilesRemoved", totals.removed.len() as u64)
        .push("filesAdded", true, file_sizes(&totals.added)?)
        .push("filesRemoved", true, file_sizes(&totals.removed)?)
        .long("partitionsOptimized", totals.partitions)
        .push("zOrderStats", true, z_order_stats(totals)?)
        .push("clusteringStats", true, clustering_stats(totals)?)
        .long("numBins", totals.bins)
        .long("numBatches", totals.batches)
        .long("totalConsideredFiles", totals.considered)
        .long("totalFilesSkipped", totals.skipped)
        .push(
            "preserveInsertionOrder",
            false,
            Arc::new(BooleanArray::from(vec![false])),
        )
        .long("numFilesSkippedToReduceWriteAmplification", 0)
        .long("numBytesSkippedToReduceWriteAmplification", 0)
        .push(
            "startTimeMs",
            false,
            Arc::new(Int64Array::from_value(totals.start_ms, 1)),
        )
        .long("endTimeMs", 0)
        .long("totalClusterParallelism", totals.parallelism)
        .long("totalScheduledTasks", 0)
        .push("autoCompactParallelismStats", true, parallelism)
        .push("deletionVectorStats", true, vectors)
        .long("numTableColumns", totals.table_columns)
        .long("numTableColumnsWithStats", totals.columns_with_stats)
        .finish(true)
}

/// The statement's result: one row of the table's path and its metrics.
pub(crate) fn result(path: &str, totals: &Totals) -> Result<RecordBatch, ArrowError> {
    let metrics = metrics(totals)?;
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("path", DataType::Utf8, true),
        Field::new("metrics", metrics.data_type().clone(), true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec![path])), metrics],
    )
}

#[cfg(test)]
mod tests {
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int64Type;

    use super::*;

    #[test]
    fn percentiles_are_spark_positions() {
        let m = operation_metrics(&[733, 732], &[1], DvCounts::default());
        let get = |k: &str| {
            m.iter()
                .find(|(n, _)| n == k)
                .and_then(|(_, v)| v.clone())
                .unwrap()
        };
        assert_eq!(get("p25FileSize"), "732");
        assert_eq!(get("p50FileSize"), "733");
        assert_eq!(get("p75FileSize"), "733");
        assert_eq!(get("numAddedBytes"), "1465");
        assert_eq!(m.len(), 10);
    }

    #[test]
    fn an_empty_statement_has_null_sizes_and_no_optional_stats() {
        let batch = result("file:/t", &Totals::default()).unwrap();
        let row = batch.column(1).as_struct();
        assert_eq!(row.num_columns(), 22);
        let added = row.column_by_name("filesAdded").unwrap().as_struct();
        assert!(added.column_by_name("min").unwrap().is_null(0));
        let total = added.column_by_name("totalFiles").unwrap();
        assert_eq!(total.as_primitive::<Int64Type>().value(0), 0);
        for absent in ["zOrderStats", "clusteringStats", "deletionVectorStats"] {
            assert!(row.column_by_name(absent).unwrap().is_null(0), "{absent}");
        }
    }
}
