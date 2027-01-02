// SPDX-License-Identifier: Apache-2.0
//! The engine reads tables that Spark 4.1.0 with Paimon 2.1.1 wrote (`tests/fixtures/spark-4.1.db`). The
//! expected rows and sums are what Spark read from the same tables.

use std::path::Path;

use arrow_array::cast::AsArray as _;
use arrow_array::types::{Float64Type, Int64Type};
use arrow_array::{Array as _, BooleanArray, RecordBatch};
use arrow_schema::DataType;
use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_exec::planner::TableProvider as _;
use krishiv_exec::{
    ExecConfig, ExecNode, ExecutorConfig, PipelineBuilder, Predicate, PushedFilter, QueryContext,
    QueryId, QueryRunner, ScanPushdowns, Source, TokioExecutor, WorkloadClass,
};
use krishiv_io::{ColumnPath, IoContext, PushdownExpr, ScalarValue, SettledLocalFileSystem};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_types::batch::Batch;

use super::*;
use crate::raw::RawScan;
use crate::{PaimonReadOptions, PaimonTable};

mod changes;
mod stream;
mod writes;
mod zones;

struct Leaf(Arc<dyn Source>);

impl ExecNode for Leaf {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> krishiv_exec::Result<()> {
        b.set_source(Arc::clone(&self.0)).map(drop)
    }
}

fn local() -> IoContext {
    let sched = IoScheduler::new(IoConfig::default());
    sched.register_store(
        StoreId::new("file"),
        Arc::new(SettledLocalFileSystem::new()),
    );
    sched.context()
}

async fn open_folder(folder: &Path, options: &[(&str, &str)]) -> Result<PaimonTable, KrishivError> {
    let options: BTreeMap<_, _> = options
        .iter()
        .map(|&(key, value)| (key.to_owned(), OptionValue::Plain(value.to_owned())))
        .collect();
    PaimonTable::open(
        local(),
        registry(),
        BTreeMap::new(),
        &url::Url::from_directory_path(folder).unwrap(),
        Arc::new(|_, _| false),
        &PaimonReadOptions::parse(&options)?,
    )
    .await
}

async fn open(name: &str, options: &[(&str, &str)]) -> Result<PaimonTable, KrishivError> {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/spark-4.1.db");
    open_folder(&folder.join(name), options).await
}

fn query() -> Arc<QueryContext> {
    let pool = TreePool::new(&MemoryConfig::default()).child("query", None);
    QueryContext::new(
        QueryId(1),
        WorkloadClass::Interactive,
        ExecConfig::default(),
        pool,
    )
}

/// Keeps every row: these tests filter what the scan returns by hand.
#[derive(Debug)]
struct Every;

impl Predicate for Every {
    fn evaluate(&self, batch: &RecordBatch) -> krishiv_exec::Result<BooleanArray> {
        Ok(BooleanArray::from(vec![true; batch.num_rows()]))
    }
}

/// `columns` of `table`; every column when `None`.
async fn run(table: &PaimonTable, columns: Option<&[&str]>) -> Result<Vec<Batch>, KrishivError> {
    run_filtered(table, columns, Vec::new()).await
}

async fn run_filtered(
    table: &PaimonTable,
    columns: Option<&[&str]>,
    filters: Vec<PushedFilter>,
) -> Result<Vec<Batch>, KrishivError> {
    let projection = columns.map(|columns| {
        let path = |c: &&str| ColumnPath(vec![(*c).to_owned()]);
        columns.iter().map(path).collect()
    });
    let source = table.scan()?.build(ScanPushdowns {
        projection,
        filters,
        partition_order: true,
        ..ScanPushdowns::default()
    })?;
    let schema = source.schema();
    let query = query();
    let runner = QueryRunner::new(TokioExecutor::new(&ExecutorConfig::default()).unwrap());
    let mut stream = runner
        .execute(Arc::new(Leaf(source)), Arc::clone(&query))
        .await?;
    let (mut batches, mut failed) = (Vec::new(), None);
    while let Some(next) = futures::StreamExt::next(&mut stream).await {
        match next {
            Ok(batch) => {
                assert_eq!(batch.data().schema(), schema);
                batches.push(batch);
            }
            Err(error) => failed = failed.or(Some(error)),
        }
    }
    query.finished().await;
    failed.map_or(Ok(batches), Err)
}

/// The rows of `table` and the sum of each of `columns`, nulls left out. The sums are far below 2^53.
async fn sums(table: &PaimonTable, columns: &[&str]) -> (usize, Vec<f64>) {
    let batches = run(table, Some(columns)).await.unwrap();
    let mut sums = vec![0.0; columns.len()];
    for batch in &batches {
        for (sum, column) in sums.iter_mut().zip(batch.data().columns()) {
            let column = arrow_cast::cast(column, &DataType::Float64).unwrap();
            *sum += column
                .as_primitive::<Float64Type>()
                .iter()
                .flatten()
                .sum::<f64>();
        }
    }
    (batches.iter().map(Batch::num_rows).sum(), sums)
}

#[tokio::test(flavor = "multi_thread")]
async fn tables_that_spark_wrote_read_as_spark_reads_them() {
    let expected: [(&str, &[&str], usize, &[f64]); 6] = [
        ("app", &["id", "amt"], 1500, &[1_124_250.0, 1_686_375.0]),
        ("pk", &["k", "n"], 1100, &[714_450.0, 6_066_300.0]),
        ("dv", &["k"], 1200, &[719_400.0]),
        ("pu", &["a", "b"], 3, &[30.0, 400.0]),
        ("agg", &["s", "m"], 2, &[33.0, 15.0]),
        ("ev", &["id", "z"], 3, &[6.0, 3_000_000_003.0]),
    ];
    for (name, columns, rows, want) in expected {
        let table = open(name, &[]).await.unwrap();
        assert_eq!(sums(&table, columns).await, (rows, want.to_vec()), "{name}");
        let all = run(&table, None).await.unwrap();
        assert_eq!(
            all.iter().map(Batch::num_rows).sum::<usize>(),
            rows,
            "{name}"
        );
        assert!(
            all.iter().all(|b| b.data().schema() == *table.schema()),
            "{name}"
        );
    }
}

/// Which splits of the fixture `name` the engine's own reader takes, all columns read.
async fn taken(name: &str) -> Vec<bool> {
    let opened = open(name, &[]).await.unwrap();
    let (table, _) = opened.inner.reopen(None).await.unwrap();
    let fields = table.schema().fields();
    let raw = RawScan::new(&table, fields, opened.schema(), None, name)
        .unwrap()
        .unwrap();
    let mut taken = Vec::new();
    for split in crate::table::plan(&table, None).await.unwrap() {
        taken.push(raw.takes(&table, &split).await.unwrap());
    }
    taken
}

#[tokio::test(flavor = "multi_thread")]
async fn only_splits_that_need_no_merge_go_to_our_own_reader() {
    // Appended rows, and files of an older schema.
    for name in ["app", "ev"] {
        let taken = taken(name).await;
        assert!(
            !taken.is_empty() && taken.iter().all(|t| *t),
            "{name}: {taken:?}"
        );
    }
    // Rows that the merge still has to combine.
    for name in ["pu", "agg"] {
        let taken = taken(name).await;
        assert!(
            !taken.is_empty() && taken.iter().all(|t| !*t),
            "{name}: {taken:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_option_names_an_older_snapshot() {
    let newest = open("pk", &[]).await.unwrap();
    let first = open("pk", &[("Scan.Snapshot-Id", "1")]).await.unwrap();
    assert_eq!(first.snapshot_id(), Some(1));
    assert!(newest.snapshot_id() > first.snapshot_id());
    assert_eq!(first.branch(), "main");
    assert_eq!(sums(&first, &["k"]).await, (1000, vec![499_500.0]));
    let missing = open("pk", &[("scan.snapshot-id", "999")])
        .await
        .unwrap_err();
    assert_eq!(
        missing.error_class(),
        ErrorClass::KrishivTimeTravelNotFound,
        "{missing}"
    );
    for selector in [
        ("scan.tag-name", "nope"),
        ("scan.timestamp-millis", "0"),
        ("scan.watermark", "9223372036854775807"),
    ] {
        let missing = open("pk", &[selector]).await.unwrap_err();
        assert_eq!(
            missing.error_class(),
            ErrorClass::KrishivTimeTravelNotFound,
            "{missing}"
        );
    }
    let branch = open("pk", &[("branch", "nope")]).await.unwrap_err();
    assert_eq!(
        branch.error_class(),
        ErrorClass::KrishivTimeTravelNotFound,
        "{branch}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scan_of_no_columns_still_counts_rows() {
    for (name, rows) in [("app", 1500), ("pk", 1100), ("dv", 1200)] {
        let table = open(name, &[]).await.unwrap();
        let batches = run(&table, Some(&[])).await.unwrap();
        assert_eq!(
            batches.iter().map(Batch::num_rows).sum::<usize>(),
            rows,
            "{name}"
        );
        assert!(batches.iter().all(|b| b.data().num_columns() == 0));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn columns_come_in_the_order_asked_for() {
    let table = open("app", &[]).await.unwrap();
    let batches = run(&table, Some(&["amt", "id"])).await.unwrap();
    let schema = batches[0].data().schema();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["amt", "id"]);
    assert!(batches.iter().all(|b| b.data().column(1).null_count() == 0));
}

#[tokio::test]
async fn a_folder_without_a_table_is_not_found() {
    let empty = tempfile::tempdir().unwrap();
    let error = open_folder(empty.path(), &[]).await.unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::PathNotFound, "{error}");
}

/// The (`k`, `n`) rows of `batches`, sorted.
fn pairs(batches: &[Batch]) -> Vec<(i64, i64)> {
    let ints = |b: &Batch, i: usize| {
        let column = arrow_cast::cast(b.data().column(i), &DataType::Int64).unwrap();
        column.as_primitive::<Int64Type>().values().to_vec()
    };
    let mut rows: Vec<_> = batches
        .iter()
        .flat_map(|b| ints(b, 0).into_iter().zip(ints(b, 1)))
        .collect();
    rows.sort_unstable();
    rows
}

/// The files that hold the replaced rows match the filter, the files that replace them do not.
#[tokio::test(flavor = "multi_thread")]
async fn a_filter_never_brings_a_replaced_row_back() {
    let columns = Some(&["k", "n"][..]);
    let old = open("pk", &[("scan.snapshot-id", "1")]).await.unwrap();
    let new = open("pk", &[]).await.unwrap();
    let old = pairs(&run(&old, columns).await.unwrap());
    let now = pairs(&run(&new, columns).await.unwrap());
    let kind = new
        .schema()
        .field_with_name("n")
        .unwrap()
        .data_type()
        .clone();
    let replaced: Vec<_> = old.iter().filter(|row| !now.contains(row)).collect();
    assert!(!replaced.is_empty());
    for &&(_, n) in replaced.iter().step_by(replaced.len().div_ceil(3)) {
        let value = match kind {
            DataType::Int32 => ScalarValue::Int32(i32::try_from(n).unwrap()),
            _ => ScalarValue::Int64(n),
        };
        let expr = PushdownExpr::eq(ColumnPath(vec!["n".to_owned()]), value);
        let filter = PushedFilter::typed(Arc::new(Every), expr);
        let read = pairs(&run_filtered(&new, columns, vec![filter]).await.unwrap());
        assert!(
            read.iter().all(|row| now.contains(row)),
            "a replaced row for n = {n}"
        );
        let want: Vec<_> = now.iter().filter(|row| row.1 == n).collect();
        let kept: Vec<_> = read.iter().filter(|row| row.1 == n).collect();
        assert_eq!(kept, want);
    }
}
