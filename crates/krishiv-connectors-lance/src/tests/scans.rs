// SPDX-License-Identifier: Apache-2.0
//! The engine reads tables that Lance wrote.

use std::collections::BTreeMap;
use std::sync::Mutex;

use arrow_array::cast::AsArray as _;
use arrow_array::types as engine;
use arrow_array_59 as a59;
use futures::StreamExt as _;
use futures::stream::BoxStream;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_exec::planner::TableProvider as _;
use krishiv_exec::{
    ExecConfig, ExecNode, FnPredicate, PipelineBuilder, PushedFilter, QueryContext, QueryId,
    QueryRunner, ScanPushdowns, Source, TokioExecutor, WorkloadClass,
};
use krishiv_io::{CmpOp, Collation, ColumnPath, PushdownExpr, RowLevel, ScalarValue};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use krishiv_types::batch::Batch;
use lance_core::utils::deletion::DeletionVector;
use lance_table::format::BasePath;
use lance_table::io::deletion::write_deletion_file;
use lance_table::transaction::{Operation, Transaction};
use lance_table_runtime::CommitBuilder;
use lance_table_runtime::blob::{BlobArrayBuilder, BlobFieldOptions, blob_field_with_options};
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};

use super::*;
use crate::{LanceLocation, LanceReadOptions, LanceRef, LanceTable};

mod alters;
mod indexes;
mod metadata;
mod streams;
mod writes;

struct Leaf(Arc<dyn Source>);

impl ExecNode for Leaf {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> krishiv_exec::Result<()> {
        b.set_source(Arc::clone(&self.0)).map(drop)
    }
}

fn nowhere() -> ElsewhereCheck {
    Arc::new(|_, _| false)
}

fn local() -> IoContext {
    context(SettledLocalFileSystem::new())
}

async fn plan(
    folder: &Path,
    at: LanceRef,
    elsewhere: ElsewhereCheck,
) -> Result<LanceTable, KrishivError> {
    plan_in(local(), folder, at, elsewhere).await
}

/// [`plan`], reading through `io`.
async fn plan_in(
    io: IoContext,
    folder: &Path,
    at: LanceRef,
    elsewhere: ElsewhereCheck,
) -> Result<LanceTable, KrishivError> {
    LanceTable::open(
        LanceLocation::new(
            io,
            Arc::new(StoreRegistry::new(Arc::new(Config::default()))),
            BTreeMap::new(),
            LanceCaches::with_capacity(1 << 20, 1 << 20),
            url(folder).parse().unwrap(),
            elsewhere,
        ),
        &LanceReadOptions {
            at,
            batch_size: None,
        },
    )
    .await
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

/// `columns` of `table`, read by `query`; every column when `None`.
async fn run(
    table: &LanceTable,
    columns: Option<&[&[&str]]>,
    query: &Arc<QueryContext>,
) -> Result<Vec<Batch>, KrishivError> {
    let projection = columns.map(|columns| {
        let path = |c: &&[&str]| ColumnPath(c.iter().map(|&n| n.to_owned()).collect());
        columns.iter().map(path).collect()
    });
    let pushdowns = ScanPushdowns {
        projection,
        ..ScanPushdowns::default()
    };
    run_with(table, pushdowns, query).await
}

/// `table` read with `pushdowns` by `query`.
async fn run_with(
    table: &LanceTable,
    pushdowns: ScanPushdowns,
    query: &Arc<QueryContext>,
) -> Result<Vec<Batch>, KrishivError> {
    let source = table.scan()?.build(ScanPushdowns {
        partition_order: true,
        ..pushdowns
    })?;
    let schema = source.schema();
    let runner = QueryRunner::new(TokioExecutor::deterministic(2).unwrap());
    let mut stream = runner
        .execute(Arc::new(Leaf(source)), Arc::clone(query))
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

/// Column `a` of the whole table, sorted: drivers finish units in any order.
async fn numbers(table: &LanceTable) -> Result<Vec<i64>, KrishivError> {
    let batches = run(table, Some(&[&["a"]]), &query()).await?;
    let mut all: Vec<i64> = batches
        .iter()
        .flat_map(|b| {
            b.data()
                .column(0)
                .as_primitive::<engine::Int64Type>()
                .values()
        })
        .copied()
        .collect();
    all.sort_unstable();
    Ok(all)
}

async fn write(folder: &Path, batch: RecordBatch) -> Table {
    append(&lance_session(&local(), folder), &url(folder), batch)
        .await
        .unwrap()
}

/// Columns `a` bigint, `s` struct<x int, y string> and `b` string, with nulls.
fn mixed() -> RecordBatch {
    let x = Field::new("x", DataType::Int32, true);
    let y = Field::new("y", DataType::Utf8, true);
    let s = a59::StructArray::from(vec![
        (
            Arc::new(x),
            Arc::new(a59::Int32Array::from(vec![Some(1), None, Some(3)])) as a59::ArrayRef,
        ),
        (
            Arc::new(y),
            Arc::new(a59::StringArray::from(vec!["p", "q", "r"])) as a59::ArrayRef,
        ),
    ]);
    RecordBatch::try_from_iter_with_nullable([
        (
            "a",
            Arc::new(Int64Array::from(vec![10, 11, 12])) as a59::ArrayRef,
            false,
        ),
        ("s", Arc::new(s) as a59::ArrayRef, true),
        (
            "b",
            Arc::new(a59::StringArray::from(vec![Some("é"), None, Some("")])) as a59::ArrayRef,
            true,
        ),
    ])
    .unwrap()
}

#[tokio::test]
async fn reads_the_columns_that_are_asked_for() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), mixed()).await;
    let table = plan(dir.path(), LanceRef::Latest, nowhere()).await.unwrap();
    assert!(!table.schema().field(0).is_nullable());

    let all = run(&table, Some(&[&["a"], &["s"], &["b"]]), &query())
        .await
        .unwrap();
    let [all] = all.as_slice() else {
        panic!("{} batches", all.len())
    };
    assert_eq!(all.data().schema(), *table.schema());
    let b = all.data().column(2).as_string_view();
    assert_eq!(b.iter().collect::<Vec<_>>(), [Some("é"), None, Some("")]);

    // The order asked for, and one field of the struct.
    let some = run(&table, Some(&[&["b"], &["s", "x"], &["a"]]), &query())
        .await
        .unwrap();
    let data = some.first().unwrap().data();
    let schema = data.schema();
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["b", "s", "a"]);
    let s = data.column(1).as_struct();
    assert_eq!(s.column_names(), ["x"]);
    let x = s.column(0).as_primitive::<engine::Int32Type>();
    assert_eq!(x.iter().collect::<Vec<_>>(), [Some(1), None, Some(3)]);

    // `COUNT(*)`.
    let none = run(&table, Some(&[]), &query()).await.unwrap();
    assert_eq!(none.iter().map(Batch::num_rows).sum::<usize>(), 3);
    assert!(none.iter().all(|b| b.data().num_columns() == 0));
}

#[tokio::test]
async fn a_unit_is_read_whole_and_its_batches_carry_its_index() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), batch(0..600_000)).await;
    write(dir.path(), batch(600_000..600_010)).await;
    let table = plan(dir.path(), LanceRef::Latest, nowhere()).await.unwrap();
    assert_eq!(table.scan_units(), Some(4));
    assert_eq!(table.statistics().unwrap().rows, 600_010);

    let mut units: BTreeMap<u32, Vec<i64>> = BTreeMap::new();
    for batch in run(&table, None, &query()).await.unwrap() {
        let a = batch
            .data()
            .column(0)
            .as_primitive::<engine::Int64Type>()
            .values()
            .to_vec();
        units.entry(batch.split().unwrap()).or_default().extend(a);
    }
    let starts = [0, 262_144, 524_288, 600_000, 600_010];
    assert_eq!(units.len(), 4);
    for ((unit, rows), bounds) in units.iter().zip(starts.windows(2)) {
        let (start, end) = (bounds[0], bounds[1]);
        assert!(rows.iter().copied().eq(start..end), "unit {unit}");
    }
}

/// Makes a branch as Lance does: its entry, and a first version that points at
/// the table's files.
async fn branch(table: &Table, folder: &Path, name: &str, version: u64) {
    table.branches().create(name, version, None).await.unwrap();
    let clone = Operation::Clone {
        is_shallow: true,
        ref_name: None,
        ref_version: version,
        ref_path: table.uri().to_owned(),
        branch_name: Some(name.to_owned()),
    };
    let uri = table.branch_location().find_branch(Some(name)).unwrap().uri;
    CommitBuilder::new(uri.as_str())
        .with_session(lance_session(&local(), folder))
        .execute(Transaction::new(version, clone, None))
        .await
        .unwrap();
}

#[tokio::test]
async fn versions_tags_and_branches() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), batch(0..2)).await;
    let table = write(dir.path(), batch(2..4)).await;
    table.tags().create("one", 1_u64).await.unwrap();
    branch(&table, dir.path(), "b2", 1).await;

    let read = async |at| numbers(&plan(dir.path(), at, nowhere()).await?).await;
    assert_eq!(read(LanceRef::Latest).await.unwrap(), [0, 1, 2, 3]);
    assert_eq!(read(LanceRef::Version(1)).await.unwrap(), [0, 1]);
    assert_eq!(read(LanceRef::Tag("one".into())).await.unwrap(), [0, 1]);
    assert_eq!(read(LanceRef::Branch("b2".into())).await.unwrap(), [0, 1]);
    for missing in [
        LanceRef::Version(9),
        LanceRef::Tag("b2".into()),
        LanceRef::Branch("one".into()),
        LanceRef::Branch("../b2".into()),
        LanceRef::Tag("a b".into()),
    ] {
        let error = read(missing.clone()).await.unwrap_err();
        assert_eq!(
            error.error_class(),
            ErrorClass::KrishivTimeTravelNotFound,
            "{missing:?}: {error}"
        );
    }
    for at in [LanceRef::Latest, LanceRef::Timestamp(0)] {
        let error = plan(&dir.path().join("none"), at, nowhere())
            .await
            .unwrap_err();
        assert_eq!(error.error_class(), ErrorClass::PathNotFound, "{error}");
    }
}

#[tokio::test]
async fn a_timestamp_reads_the_version_it_falls_in() {
    let dir = tempfile::tempdir().unwrap();
    // More versions than one page of the version list holds.
    let mut table = write(dir.path(), batch(0..1)).await;
    for i in 1..40 {
        table = write(dir.path(), batch(i..i + 1)).await;
    }
    let versions = table.versions().await.unwrap();
    assert_eq!(versions.len(), 40);
    let read = async |micros| {
        numbers(&plan(dir.path(), LanceRef::Timestamp(micros), nowhere()).await?).await
    };
    let rows = |version: u64| (0..i64::try_from(version).unwrap()).collect::<Vec<_>>();
    for (i, version) in versions.iter().enumerate().step_by(13) {
        // The first whole microsecond the version exists at.
        let nanos = version.timestamp.timestamp_nanos_opt().unwrap();
        let micros = nanos.div_euclid(1000) + i64::from(nanos.rem_euclid(1000) > 0);
        let next = versions.get(i + 1).map(|next| next.timestamp);
        if next.is_none_or(|next| next.timestamp_micros() > micros) {
            assert_eq!(read(micros).await.unwrap(), rows(version.version));
        }
    }
    assert_eq!(read(i64::MAX).await.unwrap(), rows(40));
    let first = versions[0].timestamp.timestamp_micros();
    let error = read(first - 1).await.unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivTimeTravelNotFound,
        "{error}"
    );
}

/// Commits a deletion of the rows at `positions` of the only fragment.
async fn delete(table: &Table, positions: &[u32]) {
    let mut fragment = table.get_fragments()[0].metadata().clone();
    fragment.deletion_file = write_deletion_file(
        &table.branch_location().path,
        fragment.id,
        table.version_id(),
        &DeletionVector::from_iter(positions.iter().copied()),
        &table.object_store(None).await.unwrap(),
        0,
    )
    .await
    .unwrap();
    let delete = Operation::Delete {
        updated_fragments: vec![fragment],
        deleted_fragment_ids: Vec::new(),
        predicate: "true".to_owned(),
    };
    let version = table.version_id();
    CommitBuilder::new(table)
        .execute(Transaction::new(version, delete, None))
        .await
        .unwrap();
}

#[tokio::test]
async fn deleted_rows_are_not_read() {
    let dir = tempfile::tempdir().unwrap();
    delete(&write(dir.path(), batch(0..10)).await, &[3, 4, 9]).await;

    let table = plan(dir.path(), LanceRef::Latest, nowhere()).await.unwrap();
    assert_eq!(table.statistics().unwrap().rows, 7);
    assert_eq!(numbers(&table).await.unwrap(), [0, 1, 2, 5, 6, 7, 8]);
    let counted = run(&table, Some(&[]), &query()).await.unwrap();
    assert_eq!(counted.iter().map(Batch::num_rows).sum::<usize>(), 7);
}

type Asked = Arc<Mutex<Vec<ObjectPath>>>;

/// Local files, with a record of every path that is asked for.
#[derive(Debug)]
struct Recorder {
    files: SettledLocalFileSystem,
    asked: Asked,
}

impl Recorder {
    fn local() -> (IoContext, Asked) {
        let asked = Asked::default();
        let store = Self {
            files: SettledLocalFileSystem::new(),
            asked: Arc::clone(&asked),
        };
        (context(store), asked)
    }

    fn note(&self, path: &ObjectPath) {
        self.asked.lock().unwrap().push(path.clone());
    }
}

impl std::fmt::Display for Recorder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Recorder({})", self.files)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Recorder {
    async fn put_opts(
        &self,
        path: &ObjectPath,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.note(path);
        self.files.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &ObjectPath,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.note(path);
        self.files.put_multipart_opts(path, options).await
    }

    async fn get_opts(
        &self,
        path: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.note(path);
        self.files.get_opts(path, options).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<ObjectPath>>,
    ) -> BoxStream<'static, object_store::Result<ObjectPath>> {
        let asked = Arc::clone(&self.asked);
        let noted = paths.inspect_ok(move |path| asked.lock().unwrap().push(path.clone()));
        self.files.delete_stream(noted.boxed())
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.note(prefix.unwrap_or(&ObjectPath::default()));
        self.files.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.note(prefix.unwrap_or(&ObjectPath::default()));
        self.files.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.note(from);
        self.note(to);
        self.files.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn data_in_another_folder_needs_permission() {
    let (own, other) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let prefix = format!("file:{}/", other.path().display());
    let allowed: ElsewhereCheck =
        Arc::new(move |place, _| format!("{place}/").starts_with(&prefix));
    let base = BasePath::new(1, url(other.path()), None, false);
    let params = WriteParams {
        data_storage_version: Some(LanceFileVersion::V2_3),
        session: Some(session_allowing(&local(), own.path(), Arc::clone(&allowed))),
        ..Default::default()
    }
    .with_initial_bases(vec![base])
    .with_target_bases(vec![1]);
    let rows = batch(0..5);
    let schema = rows.schema();
    InsertBuilder::new(url(own.path()).as_str())
        .with_params(&params)
        .execute_stream(RecordBatchIterator::new([Ok(rows)], schema))
        .await
        .unwrap();
    assert!(!own.path().join("data").exists());

    let below = |folder: &Path| {
        let folder = ObjectPath::from_absolute_path(folder).unwrap();
        move |path: &ObjectPath| path.prefix_matches(&folder)
    };
    let (in_own, in_other) = (below(own.path()), below(other.path()));

    let (io, asked) = Recorder::local();
    let table = plan_in(io, own.path(), LanceRef::Latest, allowed)
        .await
        .unwrap();
    assert_eq!(numbers(&table).await.unwrap(), [0, 1, 2, 3, 4]);
    let asked = asked.lock().unwrap().clone();
    assert!(asked.iter().any(&in_own) && asked.iter().any(&in_other));
    assert!(asked.iter().all(|p| in_own(p) || in_other(p)), "{asked:?}");

    let (io, asked) = Recorder::local();
    let refused = async {
        let table = plan_in(io, own.path(), LanceRef::Latest, nowhere()).await?;
        numbers(&table).await
    };
    let error = refused.await.unwrap_err();
    let asked = asked.lock().unwrap().clone();
    assert!(!asked.is_empty() && asked.iter().all(in_own), "{asked:?}");
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivInsufficientPermissions,
        "{error}"
    );
}

#[tokio::test]
async fn a_table_replaced_after_planning_is_an_error() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    write(&folder, batch(0..3)).await;
    let table = plan(&folder, LanceRef::Latest, nowhere()).await.unwrap();
    std::fs::remove_dir_all(&folder).unwrap();
    write(&folder, batch(100..103)).await;
    let error = numbers(&table).await.unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivTimeTravelNotFound,
        "{error}"
    );
}

#[tokio::test]
async fn a_cancelled_query_reads_nothing() {
    let dir = tempfile::tempdir().unwrap();
    write(dir.path(), batch(0..3)).await;
    let table = plan(dir.path(), LanceRef::Latest, nowhere()).await.unwrap();
    let query = query();
    query.cancel();
    let error = run(&table, None, &query).await.err().map(|e| e.to_string());
    assert_eq!(error, Some(query.cancellation().to_string()));
}

/// Writes `rows` as a table of the file `version`.
async fn write_as(folder: &Path, rows: RecordBatch, version: LanceFileVersion) {
    let params = WriteParams {
        data_storage_version: Some(version),
        session: Some(lance_session(&local(), folder)),
        ..Default::default()
    };
    let schema = rows.schema();
    InsertBuilder::new(url(folder).as_str())
        .with_params(&params)
        .execute_stream(RecordBatchIterator::new([Ok(rows)], schema))
        .await
        .unwrap();
}

/// Writes `blobs`, one column `data`, as a table of the file `version` and reads it back.
async fn blobs_read(
    field: Field,
    blobs: a59::ArrayRef,
    version: LanceFileVersion,
) -> Vec<Vec<Option<Vec<u8>>>> {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![field]));
    let rows = RecordBatch::try_new(schema, vec![blobs]).unwrap();
    write_as(dir.path(), rows, version).await;

    let table = plan(dir.path(), LanceRef::Latest, nowhere()).await.unwrap();
    assert_eq!(
        table.schema().field(0).data_type(),
        &arrow_schema::DataType::BinaryView
    );
    let read = run(&table, None, &query()).await.unwrap();
    let blobs = |b: &Batch| {
        let data = b.data().column(0).as_binary_view();
        data.iter().map(|v| v.map(<[u8]>::to_vec)).collect()
    };
    read.iter().map(blobs).collect()
}

#[tokio::test]
async fn blobs_are_read_as_binary() {
    let marked = Field::new("data", DataType::LargeBinary, true)
        .with_metadata([("lance-encoding:blob".to_owned(), "true".to_owned())].into());
    let blobs: a59::LargeBinaryArray = [Some(&b"one"[..]), None, Some(&b""[..])]
        .into_iter()
        .collect();
    let read = blobs_read(marked, Arc::new(blobs), LanceFileVersion::V2_1).await;
    assert_eq!(read, [[Some(b"one".to_vec()), None, Some(Vec::new())]]);
}

#[tokio::test]
async fn blobs_of_file_version_2_2_are_read_wherever_they_are_stored() {
    let options = BlobFieldOptions::default()
        .with_inline_size_threshold(8)
        .with_dedicated_size_threshold(64.try_into().unwrap());
    // In the data file, in a file many blobs share, and in a file of its own.
    let values = [
        Some(vec![1_u8; 4]),
        Some(vec![2; 40]),
        None,
        Some(vec![3; 200]),
        Some(Vec::new()),
    ];
    let mut blobs = BlobArrayBuilder::new(values.len());
    for value in &values {
        match value {
            Some(bytes) => blobs.push_bytes(bytes),
            None => blobs.push_null(),
        }
        .unwrap();
    }
    let field = blob_field_with_options("data", true, options);
    let read = blobs_read(field, blobs.finish().unwrap(), LanceFileVersion::V2_2).await;
    // The long blob does not fit in a batch with the others.
    assert_eq!(read, [&values[..3], &values[3..]]);
}

/// Writes ten thousand rows of `a` (NULL where it is 7) and `t`, 500 bytes of text.
async fn write_wide(folder: &Path) -> Table {
    let a: Int64Array = (0..10_000).map(|a| (a != 7).then_some(a)).collect();
    let t: a59::StringArray = (0..10_000).map(|a| Some(format!("{a:0500}"))).collect();
    let batch = RecordBatch::try_from_iter_with_nullable([
        ("a", Arc::new(a) as a59::ArrayRef, true),
        ("t", Arc::new(t) as a59::ArrayRef, true),
    ]);
    write(folder, batch.unwrap()).await
}

async fn wide(folder: &Path) -> LanceTable {
    write_wide(folder).await;
    plan(folder, LanceRef::Latest, nowhere()).await.unwrap()
}

/// `a op value`, dropping rows by `rows`.
fn on_a(op: CmpOp, value: i64, rows: RowLevel) -> PushedFilter {
    // The scan reads `expr`; it never runs the predicate itself.
    let unused = FnPredicate(|batch: &arrow_array::RecordBatch| {
        Ok(arrow_array::BooleanArray::from(vec![
            false;
            batch.num_rows()
        ]))
    });
    PushedFilter {
        expr: Some(PushdownExpr::Cmp {
            column: ColumnPath(vec!["a".to_owned()]),
            op,
            value: ScalarValue::Int64(value),
            collation: Collation::Utf8Binary,
        }),
        rows,
        ..PushedFilter::opaque(Arc::new(unused))
    }
}

/// The values of `a` the scan returns with `filter` pushed; each row's `t` is checked against it.
async fn kept(table: &LanceTable, filter: PushedFilter) -> Vec<Option<i64>> {
    let pushdowns = ScanPushdowns {
        filters: vec![filter],
        ..ScanPushdowns::default()
    };
    let mut all = Vec::new();
    for batch in run_with(table, pushdowns, &query()).await.unwrap() {
        let batch = batch.data();
        let a = batch.column(0).as_primitive::<engine::Int64Type>();
        let t = arrow_cast::cast(batch.column(1), &arrow_schema::DataType::Utf8).unwrap();
        for (a, t) in a.iter().zip(t.as_string::<i32>()) {
            assert_eq!(t.unwrap().parse::<i64>().unwrap(), a.unwrap_or(7));
            all.push(a);
        }
    }
    all
}

#[tokio::test]
async fn a_selective_filter_reads_only_the_rows_that_match() {
    let dir = tempfile::tempdir().unwrap();
    let table = wide(dir.path()).await;
    let equal = |a| on_a(CmpOp::Eq, a, RowLevel::Full);
    assert_eq!(kept(&table, equal(5_000)).await, [Some(5_000)]);
    assert!(kept(&table, equal(-1)).await.is_empty());
    let low = on_a(CmpOp::Lt, 10, RowLevel::Full);
    let expected = [0, 1, 2, 3, 4, 5, 6, 8, 9].map(Some);
    assert_eq!(kept(&table, low).await, expected);
}

#[tokio::test]
async fn a_filter_that_keeps_many_rows_leaves_the_scan_whole() {
    let dir = tempfile::tempdir().unwrap();
    let table = wide(dir.path()).await;
    let half = on_a(CmpOp::Lt, 5_000, RowLevel::Full);
    assert_eq!(kept(&table, half).await.len(), 10_000);
}

#[tokio::test]
async fn rows_a_conjunct_may_raise_on_are_kept() {
    let dir = tempfile::tempdir().unwrap();
    let table = wide(dir.path()).await;
    let raising = on_a(CmpOp::Eq, 5_000, RowLevel::Prefix(None));
    assert_eq!(kept(&table, raising).await.len(), 10_000);
    let prefix = on_a(CmpOp::Eq, 3, RowLevel::Full).expr;
    let after = on_a(CmpOp::Eq, 5_000, RowLevel::Prefix(prefix));
    assert_eq!(kept(&table, after).await, [Some(3)]);
}

#[tokio::test]
async fn a_scan_of_the_filter_column_alone_reads_it_once() {
    let dir = tempfile::tempdir().unwrap();
    let table = wide(dir.path()).await;
    let pushdowns = ScanPushdowns {
        projection: Some(vec![ColumnPath(vec!["a".to_owned()])]),
        filters: vec![on_a(CmpOp::Eq, 5_000, RowLevel::Full)],
        ..ScanPushdowns::default()
    };
    let batches = run_with(&table, pushdowns, &query()).await.unwrap();
    assert_eq!(batches.iter().map(Batch::num_rows).sum::<usize>(), 10_000);
}

#[tokio::test]
async fn a_filter_finds_its_rows_past_deleted_ones() {
    let dir = tempfile::tempdir().unwrap();
    delete(&write_wide(dir.path()).await, &[0, 1, 4, 100]).await;
    let table = plan(dir.path(), LanceRef::Latest, nowhere()).await.unwrap();
    let low = on_a(CmpOp::Lt, 10, RowLevel::Full);
    assert_eq!(kept(&table, low).await, [2, 3, 5, 6, 8, 9].map(Some));
    let equal = on_a(CmpOp::Eq, 5_000, RowLevel::Full);
    assert_eq!(kept(&table, equal).await, [Some(5_000)]);
}

#[tokio::test]
async fn a_selective_filter_reads_fewer_bytes() {
    let dir = tempfile::tempdir().unwrap();
    write_wide(dir.path()).await;
    let mut bytes_read = Vec::new();
    for (value, rows) in [(5_000, 1), (-1, 0)] {
        for (level, rows) in [(RowLevel::Full, rows), (RowLevel::Prefix(None), 10_000)] {
            let io = local();
            let table = plan_in(io.clone(), dir.path(), LanceRef::Latest, nowhere());
            let table = table.await.unwrap();
            let before = IoCounters::get(&io.counters().bytes_read);
            let filter = on_a(CmpOp::Eq, value, level);
            assert_eq!(kept(&table, filter).await.len(), rows);
            bytes_read.push(IoCounters::get(&io.counters().bytes_read) - before);
        }
    }
    let [one, all, none, _] = bytes_read[..] else {
        panic!("{bytes_read:?}");
    };
    assert!(none > 0 && none < one && one < all / 2, "{bytes_read:?}");
}

#[tokio::test]
async fn a_filter_picks_the_blobs_of_its_rows() {
    let dir = tempfile::tempdir().unwrap();
    let data = Field::new("data", DataType::LargeBinary, true)
        .with_metadata([("lance-encoding:blob".to_owned(), "true".to_owned())].into());
    let a = Field::new("a", DataType::Int64, true);
    let numbers: Int64Array = (0..10_000).map(Some).collect();
    let blobs: a59::LargeBinaryArray = (0..10_000)
        .map(|a| (a != 7).then(|| format!("blob {a}").into_bytes()))
        .collect();
    let rows = RecordBatch::try_new(
        Arc::new(Schema::new(vec![a, data])),
        vec![Arc::new(numbers), Arc::new(blobs)],
    );
    write_as(dir.path(), rows.unwrap(), LanceFileVersion::V2_1).await;

    let table = plan(dir.path(), LanceRef::Latest, nowhere()).await.unwrap();
    let pushdowns = ScanPushdowns {
        filters: vec![on_a(CmpOp::Lt, 9, RowLevel::Full)],
        ..ScanPushdowns::default()
    };
    let mut read = Vec::new();
    for batch in run_with(&table, pushdowns, &query()).await.unwrap() {
        let data = batch.data().column(1).as_binary_view();
        read.extend(data.iter().map(|v| v.map(<[u8]>::to_vec)));
    }
    let expected = |a| (a != 7).then(|| format!("blob {a}").into_bytes());
    assert_eq!(read, (0..9).map(expected).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_filter_keeps_the_split_numbers_of_the_scan() {
    let dir = tempfile::tempdir().unwrap();
    write_wide(dir.path()).await;
    write_wide(dir.path()).await;
    let table = plan(dir.path(), LanceRef::Latest, nowhere()).await.unwrap();
    let mut splits = Vec::new();
    for level in [RowLevel::Full, RowLevel::Prefix(None)] {
        let pushdowns = ScanPushdowns {
            filters: vec![on_a(CmpOp::Eq, 5_000, level)],
            ..ScanPushdowns::default()
        };
        let mut found = Vec::new();
        for batch in run_with(&table, pushdowns, &query()).await.unwrap() {
            let a = batch.data().column(0).as_primitive::<engine::Int64Type>();
            if a.iter().any(|a| a == Some(5_000)) {
                found.push(batch.split().unwrap());
            }
        }
        found.sort_unstable();
        splits.push(found);
    }
    assert_eq!(splits[0].len(), 2);
    assert_ne!(splits[0][0], splits[0][1]);
    assert_eq!(splits[0], splits[1]);
}
