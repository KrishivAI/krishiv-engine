// SPDX-License-Identifier: Apache-2.0
//! The engine writes tables, and reads back what it wrote.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{ArrayRef, Float32Array, Int32Array, ListArray};
use arrow_schema::{DataType as A, Field as F, Schema as S, SchemaRef};
use futures::future::BoxFuture;
use krishiv_exec::planner::{TableProvider, WriteMode, WriteRequest};
use krishiv_exec::{GlobalState, LocalState, Sink, TaskContext};
use krishiv_io::StoreRegistry;
use tokio::runtime::Handle;

use super::*;
use crate::{LanceLocation, LanceRef, LanceTable, NewLanceTable};

mod extensions;
mod maintenance;
mod row_level;

struct Nothing;

impl Source for Nothing {
    fn schema(&self) -> SchemaRef {
        Arc::new(S::empty())
    }
    fn global_state(&self, _ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        Ok(Arc::new(()))
    }
    fn max_parallelism(&self, _global: &GlobalState) -> usize {
        1
    }
    fn local_state(&self, _: &TaskContext, _: &GlobalState) -> krishiv_exec::Result<LocalState> {
        Ok(Box::new(()))
    }
    fn get_data<'a>(
        &'a self,
        _local: &'a mut LocalState,
        _global: &'a GlobalState,
    ) -> BoxFuture<'a, krishiv_exec::Result<Option<Batch>>> {
        Box::pin(std::future::ready(Ok(None)))
    }
}

/// How the rows end.
#[derive(Clone, Copy, PartialEq)]
enum End {
    Done,
    /// The source fails after its rows.
    Fails,
    /// The source gives nothing more and does not end.
    Stalls,
}

/// One batch per driver.
struct PerDriver {
    schema: SchemaRef,
    batches: Vec<arrow_array::RecordBatch>,
    end: End,
}

impl Source for PerDriver {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
    fn global_state(&self, _ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        Ok(Arc::new(AtomicUsize::new(0)))
    }
    fn max_parallelism(&self, _global: &GlobalState) -> usize {
        self.batches.len().max(1)
    }
    fn local_state(
        &self,
        _: &TaskContext,
        global: &GlobalState,
    ) -> krishiv_exec::Result<LocalState> {
        let next = global.downcast_ref::<AtomicUsize>().unwrap();
        Ok(Box::new(Some(next.fetch_add(1, Ordering::Relaxed))))
    }
    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        _global: &'a GlobalState,
    ) -> BoxFuture<'a, krishiv_exec::Result<Option<Batch>>> {
        let mine = local.downcast_mut::<Option<usize>>().unwrap().take();
        if let Some(batch) = mine.and_then(|i| self.batches.get(i)) {
            return Box::pin(std::future::ready(Ok(Some(Batch::new(batch.clone())))));
        }
        match self.end {
            End::Done => Box::pin(std::future::ready(Ok(None))),
            End::Fails => Box::pin(std::future::ready(Err(crate::error::internal(
                "the source failed",
            )))),
            End::Stalls => Box::pin(std::future::pending()),
        }
    }
}

struct Write {
    input: Arc<dyn ExecNode>,
    sink: Arc<dyn Sink>,
}

impl ExecNode for Write {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> krishiv_exec::Result<()> {
        let sink = b.child_pipeline(Arc::clone(&self.sink), Arc::clone(&self.input))?;
        b.set_breaker_source(Arc::new(Nothing), sink).map(drop)
    }
}

async fn write_as(
    sink: Arc<dyn Sink>,
    schema: SchemaRef,
    batches: Vec<arrow_array::RecordBatch>,
    end: End,
    query: Arc<QueryContext>,
) -> Result<(), KrishivError> {
    let source = PerDriver {
        schema,
        batches,
        end,
    };
    let node = Write {
        input: Arc::new(Leaf(Arc::new(source))),
        sink,
    };
    let runner = QueryRunner::new(TokioExecutor::deterministic(2).unwrap());
    let mut stream = runner.execute(Arc::new(node), Arc::clone(&query)).await?;
    let mut failed = None;
    while let Some(next) = futures::StreamExt::next(&mut stream).await {
        if let Err(error) = next {
            failed = failed.or(Some(error));
        }
    }
    query.finished().await;
    failed.map_or(Ok(()), Err)
}

/// Writes `batches` with `sink` to the end.
async fn store(
    provider: &dyn TableProvider,
    mode: WriteMode,
    schema: &SchemaRef,
    batches: Vec<arrow_array::RecordBatch>,
) -> Result<(), KrishivError> {
    let request = WriteRequest::new(mode, "t", Arc::clone(schema));
    let sink = provider.writer(&request)?;
    write_as(sink, Arc::clone(schema), batches, End::Done, query()).await
}

fn columns() -> SchemaRef {
    Arc::new(S::new(vec![F::new("a", A::Int64, true)]))
}

fn rows(values: std::ops::Range<i64>) -> arrow_array::RecordBatch {
    let a: ArrayRef = Arc::new(arrow_array::Int64Array::from_iter_values(values));
    arrow_array::RecordBatch::try_new(columns(), vec![a]).unwrap()
}

fn new_table(folder: &Path, schema: &SchemaRef) -> NewLanceTable {
    let location = LanceLocation::new(
        local(),
        Arc::new(StoreRegistry::new(Arc::new(Config::default()))),
        BTreeMap::new(),
        LanceCaches::with_capacity(1 << 20, 1 << 20),
        url(folder).parse().unwrap(),
        nowhere(),
    );
    NewLanceTable::new(location, Arc::clone(schema), Handle::current()).unwrap()
}

async fn latest(folder: &Path) -> LanceTable {
    plan(folder, LanceRef::Latest, nowhere()).await.unwrap()
}

/// The files under `folder/data`.
fn data_files(folder: &Path) -> BTreeSet<String> {
    let Ok(entries) = std::fs::read_dir(folder.join("data")) else {
        return BTreeSet::new();
    };
    entries
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect()
}

#[tokio::test]
async fn create_append_and_overwrite_each_make_one_version() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let schema = columns();
    let two = vec![rows(0..5), rows(5..9)];
    store(
        &new_table(&folder, &schema),
        WriteMode::Append,
        &schema,
        two,
    )
    .await
    .unwrap();
    let first = latest(&folder).await;
    assert_eq!(first.version(), 1);
    assert_eq!(numbers(&first).await.unwrap(), (0..9).collect::<Vec<_>>());

    let target = first.writable(Handle::current());
    store(&target, WriteMode::Append, &schema, vec![rows(9..12)])
        .await
        .unwrap();
    let second = latest(&folder).await;
    assert_eq!(second.version(), 2);
    assert_eq!(numbers(&second).await.unwrap(), (0..12).collect::<Vec<_>>());

    let target = second.writable(Handle::current());
    store(&target, WriteMode::Truncate, &schema, vec![rows(20..22)])
        .await
        .unwrap();
    let third = latest(&folder).await;
    assert_eq!(third.version(), 3);
    assert_eq!(numbers(&third).await.unwrap(), [20, 21]);
    let old = plan(&folder, LanceRef::Version(1), nowhere())
        .await
        .unwrap();
    assert_eq!(numbers(&old).await.unwrap(), (0..9).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_write_without_rows() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let schema = columns();
    store(
        &new_table(&folder, &schema),
        WriteMode::Append,
        &schema,
        vec![],
    )
    .await
    .unwrap();
    let table = latest(&folder).await;
    assert_eq!((table.version(), table.schema().fields().len()), (1, 1));
    assert_eq!(numbers(&table).await.unwrap(), [0_i64; 0]);

    let target = table.writable(Handle::current());
    store(&target, WriteMode::Append, &schema, vec![])
        .await
        .unwrap();
    assert_eq!(
        latest(&folder).await.version(),
        1,
        "an empty append adds no version"
    );
    store(&target, WriteMode::Truncate, &schema, vec![])
        .await
        .unwrap();
    assert_eq!(latest(&folder).await.version(), 2);
}

#[tokio::test]
async fn a_failed_or_cancelled_write_leaves_the_table_and_no_files() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let schema = columns();
    store(
        &new_table(&folder, &schema),
        WriteMode::Append,
        &schema,
        vec![rows(0..3)],
    )
    .await
    .unwrap();
    let table = latest(&folder).await;
    let before = data_files(&folder);
    assert_eq!(before.len(), 1);
    let target = table.writable(Handle::current());
    let request = WriteRequest::new(WriteMode::Append, "t", Arc::clone(&schema));

    let two = vec![rows(3..5), rows(5..7)];
    let sink = target.writer(&request).unwrap();
    let failed = write_as(sink, Arc::clone(&schema), two.clone(), End::Fails, query()).await;
    assert!(
        failed
            .unwrap_err()
            .to_string()
            .contains("the source failed")
    );

    let cancelled = query();
    let sink = target.writer(&request).unwrap();
    let write = write_as(
        sink,
        Arc::clone(&schema),
        two,
        End::Stalls,
        Arc::clone(&cancelled),
    );
    let cancel = async {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        cancelled.cancel();
    };
    let (written, ()) = tokio::join!(write, cancel);
    written.unwrap_err();

    // The tasks that own the files delete them after the query has ended.
    let clean = async {
        while data_files(&folder) != before {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(20), clean)
        .await
        .expect("files of the failed writes are left");
    assert_eq!(latest(&folder).await.version(), 1);
}

#[tokio::test]
async fn appends_planned_on_the_same_version_both_land() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let schema = columns();
    store(
        &new_table(&folder, &schema),
        WriteMode::Append,
        &schema,
        vec![rows(0..2)],
    )
    .await
    .unwrap();
    let target = latest(&folder).await.writable(Handle::current());
    let (left, right) = tokio::join!(
        store(&target, WriteMode::Append, &schema, vec![rows(2..4)]),
        store(&target, WriteMode::Append, &schema, vec![rows(4..6)]),
    );
    left.unwrap();
    right.unwrap();
    let table = latest(&folder).await;
    assert_eq!(table.version(), 3);
    assert_eq!(numbers(&table).await.unwrap(), (0..6).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_second_create_fails_and_keeps_the_first_table() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let schema = columns();
    let (first, second) = (new_table(&folder, &schema), new_table(&folder, &schema));
    store(&first, WriteMode::Append, &schema, vec![rows(0..2)])
        .await
        .unwrap();
    let error = store(&second, WriteMode::Append, &schema, vec![rows(5..6)])
        .await
        .unwrap_err();
    assert_eq!(error.error_class(), ErrorClass::KrishivConcurrentCommit);
    let table = latest(&folder).await;
    assert_eq!(table.version(), 1);
    assert_eq!(numbers(&table).await.unwrap(), [0, 1]);
}

#[tokio::test]
async fn only_the_newest_version_takes_writes() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let schema = columns();
    store(
        &new_table(&folder, &schema),
        WriteMode::Append,
        &schema,
        vec![rows(0..2)],
    )
    .await
    .unwrap();
    let pinned = plan(&folder, LanceRef::Version(1), nowhere())
        .await
        .unwrap();
    let request = |mode| WriteRequest::new(mode, "t", Arc::clone(&schema));
    let refused = |table: &LanceTable, mode| {
        let error = table
            .writable(Handle::current())
            .writer(&request(mode))
            .err()
            .unwrap();
        assert_eq!(
            error.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation
        );
    };
    refused(&pinned, WriteMode::Append);
    refused(&pinned, WriteMode::Truncate);
    refused(&latest(&folder).await, WriteMode::OverwriteDynamic);
}

#[tokio::test]
async fn vectors_and_not_null_survive_an_overwrite() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let item = Arc::new(F::new("element", A::Float32, true));
    let vector = F::new("v", A::FixedSizeList(Arc::clone(&item), 2), true);
    let declared = Arc::new(S::new(vec![F::new("id", A::Int32, false), vector]));
    store(
        &new_table(&folder, &declared),
        WriteMode::Append,
        &declared,
        vec![],
    )
    .await
    .unwrap();

    let list = |values: &[f32]| -> ArrayRef {
        let offsets = arrow_buffer::OffsetBuffer::from_lengths([values.len()]);
        Arc::new(ListArray::new(
            Arc::clone(&item),
            offsets,
            Arc::new(Float32Array::from(values.to_vec())),
            None,
        ))
    };
    let given = Arc::new(S::new(vec![
        F::new("id", A::Int32, true),
        F::new("v", A::List(Arc::clone(&item)), true),
    ]));
    let row = |id: Option<i32>, v: &[f32]| {
        let id: ArrayRef = Arc::new(Int32Array::from(vec![id]));
        arrow_array::RecordBatch::try_new(Arc::clone(&given), vec![id, list(v)]).unwrap()
    };
    let target = latest(&folder).await.writable(Handle::current());
    store(
        &target,
        WriteMode::Truncate,
        &given,
        vec![row(Some(1), &[1.0, 2.0])],
    )
    .await
    .unwrap();
    let table = latest(&folder).await;
    assert!(!table.schema().field(0).is_nullable());
    assert!(matches!(
        table.schema().field(1).data_type(),
        A::FixedSizeList(_, 2)
    ));

    for (bad, class) in [
        (row(None, &[1.0, 2.0]), ErrorClass::NotNullAssertViolation),
        (row(Some(2), &[1.0]), ErrorClass::KrishivInvalidArrowData),
    ] {
        let target = table.writable(Handle::current());
        let error = store(&target, WriteMode::Append, &given, vec![bad])
            .await
            .unwrap_err();
        assert_eq!(error.error_class(), class);
    }
    assert_eq!(latest(&folder).await.version(), 2);
}

#[tokio::test]
async fn an_overwrite_with_other_columns_replaces_them_and_keeps_the_history() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let schema = columns();
    store(
        &new_table(&folder, &schema),
        WriteMode::Append,
        &schema,
        vec![rows(0..2)],
    )
    .await
    .unwrap();
    let other = Arc::new(S::new(vec![F::new("b", A::Int32, true)]));
    let b: ArrayRef = Arc::new(Int32Array::from(vec![7]));
    let batch = arrow_array::RecordBatch::try_new(Arc::clone(&other), vec![b]).unwrap();
    let target = latest(&folder).await.writable(Handle::current());
    store(&target, WriteMode::Truncate, &other, vec![batch])
        .await
        .unwrap();
    let table = latest(&folder).await;
    assert_eq!(table.version(), 2);
    assert_eq!(table.schema().fields().len(), 1);
    assert_eq!(table.schema().field(0).name(), "b");
    let first = plan(&folder, LanceRef::Version(1), nowhere())
        .await
        .unwrap();
    assert_eq!(numbers(&first).await.unwrap(), [0, 1]);
}

#[tokio::test]
async fn a_repeated_append_with_the_same_key_lands_once() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let schema = columns();
    store(
        &new_table(&folder, &schema),
        WriteMode::Append,
        &schema,
        vec![rows(0..2)],
    )
    .await
    .unwrap();
    let target = latest(&folder).await.writable(Handle::current());
    let append = async |key: &str| {
        let mut request = WriteRequest::new(WriteMode::Append, "t", Arc::clone(&schema));
        request.options.insert(
            krishiv_exec::planner::IDEMPOTENCY_KEY_OPTION.to_owned(),
            key.to_owned(),
        );
        let sink = target.writer(&request).unwrap();
        write_as(
            sink,
            Arc::clone(&schema),
            vec![rows(2..3)],
            End::Done,
            query(),
        )
        .await
    };
    append("job-1").await.unwrap();
    let files = data_files(&folder);
    append("job-1").await.unwrap();
    assert_eq!(latest(&folder).await.version(), 2);
    // The second copy of the rows is gone as well.
    assert_eq!(data_files(&folder), files);
    append("job-2").await.unwrap();
    let table = latest(&folder).await;
    // Both keys are found from a later version too, which is how a repeated job sees them.
    for (key, found) in [("job-1", true), ("job-2", true), ("job-3", false)] {
        assert_eq!(
            table.has_idempotency_key(key).await.unwrap(),
            found,
            "{key}"
        );
    }
    assert_eq!(table.version(), 3);
    assert_eq!(numbers(&table).await.unwrap(), [0, 1, 2, 2]);
}

#[tokio::test]
async fn max_row_per_file_splits_the_files() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("t");
    let schema = columns();
    let mut request = WriteRequest::new(WriteMode::Append, "t", Arc::clone(&schema));
    request
        .options
        .insert("max_row_per_file".to_owned(), "2".to_owned());
    let sink = new_table(&folder, &schema).writer(&request).unwrap();
    write_as(sink, schema, vec![rows(0..5)], End::Done, query())
        .await
        .unwrap();
    assert_eq!(data_files(&folder).len(), 3);
    let table = latest(&folder).await;
    assert_eq!(numbers(&table).await.unwrap(), [0, 1, 2, 3, 4]);
}
