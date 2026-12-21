// SPDX-License-Identifier: Apache-2.0
//! The scan's global state fills a sorted-runs aggregate's key bounds cell
//! (design `P3-sortagg-morsel-runs.md` §2).

use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, Int32Array, Int64Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use krishiv_io::key_bounds::KeyBoundsRefusal;
use krishiv_io::{
    CmpOp, Collation, ColumnPath, FieldMapping, FileFormat, FileRef, FilterId, FilterSnapshot,
    FormatOptions, IoConfig, IoContext, IoScheduler, KeyFilterBuilder, KeyFilterOptions,
    PushdownExpr, RuntimeFilter, ScalarValue, ScanOptions, StoreId,
};
use krishiv_memory::{MemoryConfig, MemoryPool, SpillOwner, TreePool};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};

use super::FileScan;
use crate::operator::Source;
use crate::operators::{
    BoundsRefusal, FnPredicate, PushedFilter, RuntimeFilters, ScanPushdowns, SortedBounds,
    SortedBoundsTarget,
};
use crate::{
    ExecConfig, ExecutorConfig, OperatorId, QueryContext, QueryId, TaskContext, TokioExecutor,
    WorkloadClass,
};
use krishiv_io::parquet::ParquetFormat;
use krishiv_io::split::SplitConfig;

/// A file of `keys` as a column `k` of type `dt`, in row groups of `group`
/// rows; a key equal to `null` is written as NULL.
fn parquet(keys: &[i64], group: usize, dt: &DataType, null: Option<i64>) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new("k", dt.clone(), true)]));
    let value = |k: i64| (Some(k) != null).then_some(k);
    let keys: ArrayRef = match dt {
        DataType::Int32 => {
            Arc::new(Int32Array::from_iter(keys.iter().map(|&k| {
                value(k).map(|k| i32::try_from(k).unwrap_or(i32::MAX))
            })))
        }
        DataType::UInt32 => {
            Arc::new(UInt32Array::from_iter(keys.iter().map(|&k| {
                value(k).map(|k| u32::try_from(k).unwrap_or(u32::MAX))
            })))
        }
        _ => Arc::new(Int64Array::from_iter(keys.iter().map(|&k| value(k)))),
    };
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![keys])
        .unwrap_or_else(|e| unreachable!("{e}"));
    let o = FormatOptions::defaults(ParquetFormat.options());
    let mut enc =
        ParquetFormat::encoder_with(&schema, &o, |p| p.set_max_row_group_row_count(Some(group)))
            .unwrap_or_else(|e| unreachable!("{e}"));
    let mut bytes = Vec::new();
    enc.write(&batch).unwrap_or_else(|e| unreachable!("{e}"));
    while let Some(b) = enc.take_bytes() {
        bytes.extend_from_slice(&b);
    }
    bytes.extend_from_slice(&enc.finish().unwrap_or_else(|e| unreachable!("{e}")).tail);
    bytes
}

/// What one scan under test reads and how.
struct Case<'a> {
    /// The files' keys.
    files: &'a [&'a [i64]],
    /// Rows per row group.
    group: usize,
    /// The files' column type.
    file_type: DataType,
    /// The scan's column, `k` unless the files lack it.
    column: &'a str,
    /// How many files' footers are cached.
    cached: usize,
    mapping: FieldMapping,
    filters: Vec<PushedFilter>,
    /// A key written as NULL.
    null: Option<i64>,
    /// Each file's value of a partition column `p` (`p=<v>` directories).
    partitions: Option<&'a [i64]>,
    /// The scan's runtime filters.
    dynamic: RuntimeFilters,
}

impl<'a> Case<'a> {
    fn new(files: &'a [&'a [i64]], group: usize) -> Self {
        Self {
            files,
            group,
            file_type: DataType::Int64,
            column: "k",
            cached: files.len(),
            mapping: FieldMapping::ByName {
                case_sensitive: false,
            },
            filters: Vec::new(),
            null: None,
            partitions: None,
            dynamic: RuntimeFilters::default(),
        }
    }
}

/// `p = value` as a filter the scan prunes partitions by.
fn partition_equals(value: i64) -> PushedFilter {
    PushedFilter::typed(
        Arc::new(FnPredicate(|b: &RecordBatch| {
            Ok(BooleanArray::from(vec![true; b.num_rows()]))
        })),
        PushdownExpr::Cmp {
            column: ColumnPath::new("p"),
            op: CmpOp::Eq,
            value: ScalarValue::Int64(value),
            collation: Collation::Utf8Binary,
        },
    )
}

/// What the cell holds after the global state of `case`'s scan was made.
fn filled(case: Case<'_>) -> Arc<SortedBounds> {
    let (cell, global, _) = started(case);
    global.unwrap_or_else(|e| unreachable!("{e}"));
    cell
}

/// The cell, whether the global state was made, and the runtime filters
/// the scan says it applies.
fn started(case: Case<'_>) -> (Arc<SortedBounds>, crate::error::Result<()>, Vec<FilterId>) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap_or_else(|e| unreachable!("{e}"));
    let store = Arc::new(InMemory::new());
    let id = StoreId::new("memory://bounds");
    let sched = IoScheduler::new(IoConfig::default());
    sched.register_store(id.clone(), Arc::clone(&store) as Arc<dyn ObjectStore>);
    let io: IoContext = sched.context();
    let mut fields = vec![Field::new(
        if case.column == "p" { "k" } else { case.column },
        DataType::Int64,
        true,
    )];
    let partition = Arc::new(Field::new("p", DataType::Int64, true));
    if case.partitions.is_some() {
        fields.push(partition.as_ref().clone());
    }
    let schema = Arc::new(Schema::new(fields));
    let options = FormatOptions::defaults(ParquetFormat.options());
    let mut files = Vec::new();
    for (i, keys) in case.files.iter().enumerate() {
        let bytes = parquet(keys, case.group, &case.file_type, case.null);
        let path = match case.partitions {
            Some(values) => Path::from(format!("t/p={}/f{i}.parquet", values[i])),
            None => Path::from(format!("t/f{i}.parquet")),
        };
        files.push(rt.block_on(async {
            store
                .put(&path, bytes.into())
                .await
                .unwrap_or_else(|e| unreachable!("{e}"));
            let meta = store
                .head(&path)
                .await
                .unwrap_or_else(|e| unreachable!("{e}"));
            let file = FileRef::from_meta(id.clone(), &meta);
            if i < case.cached {
                io.read_metadata(
                    &ParquetFormat,
                    &file,
                    ScanOptions::default().needs,
                    &options,
                )
                .await
                .unwrap_or_else(|e| unreachable!("{e}"));
            }
            file
        }));
    }
    let scan = FileScan::new(
        Arc::new(ParquetFormat),
        io,
        schema,
        files,
        options,
        ScanOptions::default(),
        SplitConfig {
            max_partition_bytes: 1 << 30,
            open_cost_in_bytes: 0,
            min_partition_num: 1,
            max_partition_num: None,
        },
    );
    let scan = if case.partitions.is_some() {
        scan.with_partition_columns(vec![partition])
    } else {
        scan
    };
    let cell = Arc::new(SortedBounds::new());
    let source = scan
        .source(ScanPushdowns {
            mapping: case.mapping,
            filters: case.filters,
            dynamic: case.dynamic,
            sorted_bounds: Some(SortedBoundsTarget {
                column: ColumnPath::new(case.column),
                cell: Arc::clone(&cell),
            }),
            ..ScanPushdowns::default()
        })
        .unwrap_or_else(|e| unreachable!("{e}"));
    let root = TreePool::new(&MemoryConfig::default());
    let q = QueryContext::new(
        QueryId(1),
        WorkloadClass::Batch,
        ExecConfig::default(),
        root.child("q", None),
    );
    let exec =
        TokioExecutor::new(&ExecutorConfig::default()).unwrap_or_else(|e| unreachable!("{e}"));
    let ctx = TaskContext::new(q, exec, SpillOwner::new(), OperatorId(0), "op");
    let global = source.global_state(&ctx).map(drop);
    (cell, global, source.runtime_filters())
}

#[test]
fn sorted_row_groups_give_their_ranges() {
    // Row groups [1, 3], [3, 6], [7, 9]: they touch at 3 only.
    let cell = filled(Case::new(&[&[1, 2, 3, 3, 5, 6, 7, 8, 9]], 3));
    assert_eq!(
        cell.bounds().map(|b| b.ranges().to_vec()),
        Some(vec![(1, 3), (3, 6), (7, 9)])
    );
}

#[test]
fn files_in_any_order_give_ascending_ranges() {
    let cell = filled(Case::new(&[&[7, 8, 9], &[1, 2, 3]], 3));
    assert_eq!(
        cell.bounds().map(|b| b.ranges().to_vec()),
        Some(vec![(1, 3), (7, 9)])
    );
}

#[test]
fn overlapping_row_groups_prove_nothing() {
    let overlapping = Some(BoundsRefusal::Key(KeyBoundsRefusal::Overlapping));
    let cell = filled(Case::new(&[&[1, 5, 2, 6]], 2));
    assert!(cell.bounds().is_none());
    assert_eq!(cell.refusal(), overlapping);
    // Two files that interleave.
    let cell = filled(Case::new(&[&[1, 5], &[2, 6]], 2));
    assert_eq!(cell.refusal(), overlapping);
}

#[test]
fn a_predicate_leaves_no_row_group_out() {
    // `k > 8` prunes both overlapping row groups; readers prune on their
    // own, so the proof covers them all the same.
    let mut case = Case::new(&[&[1, 5, 2, 6, 9, 10]], 2);
    case.filters = vec![PushedFilter::typed(
        Arc::new(FnPredicate(|b: &RecordBatch| {
            Ok(BooleanArray::from(vec![true; b.num_rows()]))
        })),
        PushdownExpr::Cmp {
            column: ColumnPath::new("k"),
            op: CmpOp::Gt,
            value: ScalarValue::Int64(8),
            collation: Collation::Utf8Binary,
        },
    )];
    assert_eq!(
        filled(case).refusal(),
        Some(BoundsRefusal::Key(KeyBoundsRefusal::Overlapping))
    );
}

#[test]
fn an_uncached_footer_proves_nothing() {
    let mut case = Case::new(&[&[1, 2, 3], &[4, 5, 6]], 3);
    case.cached = 1;
    assert_eq!(filled(case).refusal(), Some(BoundsRefusal::FooterNotCached));
}

#[test]
fn another_file_type_proves_nothing() {
    let mut case = Case::new(&[&[1, 2, 3, 4]], 2);
    case.file_type = DataType::Int32;
    assert_eq!(filled(case).refusal(), Some(BoundsRefusal::TypeDiffers));
}

#[test]
fn a_file_without_the_column_proves_nothing() {
    let mut case = Case::new(&[&[1, 2, 3, 4]], 2);
    case.column = "other";
    assert_eq!(
        filled(case).refusal(),
        Some(BoundsRefusal::Key(KeyBoundsRefusal::MissingStatistics))
    );
}

#[test]
fn columns_mapped_by_id_prove_nothing() {
    let mut case = Case::new(&[&[1, 2, 3, 4]], 2);
    case.mapping = FieldMapping::FieldId;
    assert_eq!(filled(case).refusal(), Some(BoundsRefusal::MappedColumns));
}

#[test]
fn a_dropped_partition_leaves_its_files_out() {
    // The files' key ranges interleave; `p = 1` drops the second file, which
    // no reader opens, so the proof covers the first file only.
    let mut case = Case::new(&[&[1, 5], &[2, 6]], 2);
    case.partitions = Some(&[1, 2]);
    case.filters = vec![partition_equals(1)];
    assert_eq!(
        filled(case).bounds().map(|b| b.ranges().to_vec()),
        Some(vec![(1, 5)])
    );
}

#[test]
fn a_runtime_filter_on_the_partition_leaves_its_files_out() {
    // The same interleaving files; a published runtime filter on `p`
    // keeping only 1 drops the second file, so the proof holds.
    let mut case = Case::new(&[&[1, 5], &[2, 6]], 2);
    case.partitions = Some(&[1, 2]);
    let filter = Arc::new(RuntimeFilter::new(
        FilterId(1),
        ColumnPath::new("p"),
        DataType::Int64,
    ));
    let mut keys = KeyFilterBuilder::new(DataType::Int64, KeyFilterOptions::default())
        .unwrap_or_else(|| unreachable!("int64"));
    keys.add(&Int64Array::from(vec![1]), None)
        .unwrap_or_else(|e| unreachable!("{e}"));
    filter.publish(FilterSnapshot::Final(Arc::new(keys.finish())));
    case.dynamic = RuntimeFilters::new(vec![filter]);
    assert_eq!(
        filled(case).bounds().map(|b| b.ranges().to_vec()),
        Some(vec![(1, 5)])
    );
}

#[test]
fn a_kept_partition_keeps_its_files_in() {
    // No partition filter: both files are read and their ranges overlap.
    let mut case = Case::new(&[&[1, 5], &[2, 6]], 2);
    case.partitions = Some(&[1, 2]);
    assert_eq!(
        filled(case).refusal(),
        Some(BoundsRefusal::Key(KeyBoundsRefusal::Overlapping))
    );
}

#[test]
fn a_partition_column_key_proves_nothing() {
    // `p`'s values come from the path, not from the files' statistics.
    let mut case = Case::new(&[&[1, 2], &[3, 4]], 2);
    case.partitions = Some(&[1, 2]);
    case.column = "p";
    assert_eq!(filled(case).refusal(), Some(BoundsRefusal::TypeDiffers));
}

#[test]
fn an_all_null_row_group_is_skipped() {
    // Row groups [1, 2], NULLs only, [3, 4]: the writer stores no bounds for
    // the middle one and a null count equal to its rows.
    let mut case = Case::new(&[&[1, 2, 0, 0, 3, 4]], 2);
    case.null = Some(0);
    assert_eq!(
        filled(case).bounds().map(|b| b.ranges().to_vec()),
        Some(vec![(1, 2), (3, 4)])
    );
}

#[test]
fn an_unsigned_file_column_proves_nothing() {
    // A `UINT_32` column passes the equal-type test (it reads as `Int64`);
    // its statistics are inexact (`column_statistics`), which refuses it.
    let mut case = Case::new(&[&[1, 2, 3, 4]], 2);
    case.file_type = DataType::UInt32;
    assert_eq!(
        filled(case).refusal(),
        Some(BoundsRefusal::Key(KeyBoundsRefusal::MissingStatistics))
    );
}

/// A filter on `k` that may raise: the scan's row level is a prefix.
fn may_raise() -> PushedFilter {
    PushedFilter {
        rows: krishiv_io::RowLevel::Prefix(None),
        ..PushedFilter::typed(
            Arc::new(FnPredicate(|b: &RecordBatch| {
                Ok(BooleanArray::from(vec![true; b.num_rows()]))
            })),
            PushdownExpr::Constant(true),
        )
    }
}

/// A runtime filter on `p` keeping only 1, published when `publish`.
fn partition_filter(publish: bool) -> Arc<RuntimeFilter> {
    let filter = Arc::new(RuntimeFilter::new(
        FilterId(1),
        ColumnPath::new("p"),
        DataType::Int64,
    ));
    if publish {
        let mut keys = KeyFilterBuilder::new(DataType::Int64, KeyFilterOptions::default())
            .unwrap_or_else(|| unreachable!("int64"));
        keys.add(&Int64Array::from(vec![1]), None)
            .unwrap_or_else(|e| unreachable!("{e}"));
        filter.publish(FilterSnapshot::Final(Arc::new(keys.finish())));
    }
    filter
}

/// Interleaved files in partitions 1 and 2 under a conjunct that may raise,
/// with `filter` on `p`, marked as Spark's DPP when `dpp`.
fn prefix_case(filter: Arc<RuntimeFilter>, dpp: bool) -> Case<'static> {
    let mut case = Case::new(&[&[1, 5], &[2, 6]], 2);
    case.partitions = Some(&[1, 2]);
    case.filters = vec![may_raise()];
    case.dynamic = RuntimeFilters::new(vec![filter]);
    if dpp {
        case.dynamic.mark_spark_dpp(FilterId(1));
    }
    case
}

#[test]
fn spark_dpp_prunes_partitions_under_a_conjunct_that_may_raise() {
    // Spark prunes by DPP before listing files: the second file is never
    // opened, so the proof covers the first file only (design
    // 0.4-VS1-variant-shredding §4 item 2).
    let (cell, global, applied) = started(prefix_case(partition_filter(true), true));
    assert!(global.is_ok(), "{global:?}");
    assert_eq!(applied, vec![FilterId(1)]);
    assert_eq!(
        cell.bounds().map(|b| b.ranges().to_vec()),
        Some(vec![(1, 5)])
    );
}

#[test]
fn an_unmarked_partition_filter_prunes_nothing_under_a_conjunct_that_may_raise() {
    // Not Spark's DPP: Spark opens partition 2, so its rows reach the
    // conjunct; both files are read and their ranges overlap.
    let (cell, global, applied) = started(prefix_case(partition_filter(true), false));
    assert!(global.is_ok(), "{global:?}");
    assert!(applied.is_empty());
    assert_eq!(
        cell.refusal(),
        Some(BoundsRefusal::Key(KeyBoundsRefusal::Overlapping))
    );
}

#[test]
fn an_unmarked_filter_was_unmarked_by_the_runner() {
    // The runner takes the mark off a filter the scan does not wait for.
    let case = prefix_case(partition_filter(true), true);
    case.dynamic.unmark_spark_dpp(FilterId(1));
    assert!(!case.dynamic.is_spark_dpp(FilterId(1)));
    let (cell, _, applied) = started(case);
    assert!(applied.is_empty());
    assert_eq!(
        cell.refusal(),
        Some(BoundsRefusal::Key(KeyBoundsRefusal::Overlapping))
    );
}

#[test]
fn an_unpublished_spark_dpp_filter_fails_in_debug_builds() {
    // The scan should have waited for the build: in a debug build that is
    // an internal error, in a release build the filter is treated as
    // absent and counted.
    let (cell, global, _) = started(prefix_case(partition_filter(false), true));
    if cfg!(debug_assertions) {
        let err = global.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(err.contains("was not published"), "{err}");
    } else {
        assert!(global.is_ok(), "{global:?}");
        assert_eq!(
            cell.refusal(),
            Some(BoundsRefusal::Key(KeyBoundsRefusal::Overlapping))
        );
    }
}

#[test]
fn a_full_row_level_prunes_by_any_partition_filter() {
    // No conjunct may raise: an unmarked filter prunes, a pending one
    // simply prunes nothing yet.
    let mut case = prefix_case(partition_filter(true), false);
    case.filters = Vec::new();
    let (cell, global, applied) = started(case);
    assert!(global.is_ok(), "{global:?}");
    assert_eq!(applied, vec![FilterId(1)]);
    assert_eq!(
        cell.bounds().map(|b| b.ranges().to_vec()),
        Some(vec![(1, 5)])
    );
    let mut case = prefix_case(partition_filter(false), true);
    case.filters = Vec::new();
    let (cell, global, _) = started(case);
    assert!(global.is_ok(), "{global:?}");
    // A pending filter prunes nothing: both interleaving files are still
    // read, so the keys overlap (not an empty key set).
    assert!(cell.bounds().is_none());
    assert_eq!(
        cell.refusal(),
        Some(BoundsRefusal::Key(KeyBoundsRefusal::Overlapping))
    );
}
