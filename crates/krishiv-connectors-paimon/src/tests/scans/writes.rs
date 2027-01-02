// SPDX-License-Identifier: Apache-2.0
//! The engine writes into copies of the tables Spark wrote, and reads back what it wrote.

use std::collections::BTreeSet;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{ArrayRef, Decimal128Array, Int32Array, StringArray, TimestampMicrosecondArray};
use arrow_schema::{Field, Schema, SchemaRef};
use futures::future::BoxFuture;
use krishiv_exec::planner::{IDEMPOTENCY_KEY_OPTION, WriteMode, WriteRequest};
use krishiv_exec::{GlobalState, LocalState, Sink, TaskContext};
use tokio::runtime::Handle;

use super::*;
use crate::zoned::{check_added, check_history};

struct Nothing;

impl Source for Nothing {
    fn schema(&self) -> SchemaRef {
        Arc::new(Schema::empty())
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
}

/// One batch per driver.
struct PerDriver {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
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
    batches: Vec<RecordBatch>,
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
    let runner = QueryRunner::new(TokioExecutor::new(&ExecutorConfig::default()).unwrap());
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

/// A copy of the fixture `name` that a test may write to.
fn copy(name: &str) -> (tempfile::TempDir, PathBuf) {
    fn tree(from: &Path, to: &Path) {
        std::fs::create_dir_all(to).unwrap();
        for entry in std::fs::read_dir(from).unwrap() {
            let entry = entry.unwrap();
            let target = to.join(entry.file_name());
            if entry.file_type().unwrap().is_dir() {
                tree(&entry.path(), &target);
            } else {
                std::fs::copy(entry.path(), target).unwrap();
            }
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join(name);
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/spark-4.1.db");
    tree(&fixtures.join(name), &folder);
    (dir, folder)
}

/// Every file below `folder`, by its path.
fn files(folder: &Path) -> BTreeSet<PathBuf> {
    let mut found = BTreeSet::new();
    let mut folders = vec![folder.to_path_buf()];
    while let Some(folder) = folders.pop() {
        for entry in std::fs::read_dir(folder).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                folders.push(path);
            } else {
                found.insert(path);
            }
        }
    }
    found
}

async fn latest(folder: &Path) -> PaimonTable {
    open_folder(folder, &[]).await.unwrap()
}

/// Writes `batches` into the table in `folder`, a driver for each.
async fn store_with(
    folder: &Path,
    mode: WriteMode,
    batches: Vec<RecordBatch>,
    end: End,
    key: Option<&str>,
) -> Result<(), KrishivError> {
    let schema = batches
        .first()
        .map_or_else(|| pk_rows(0..0, 0).schema(), RecordBatch::schema);
    let mut request = WriteRequest::new(mode, "t", Arc::clone(&schema));
    if let Some(key) = key {
        request
            .options
            .insert(IDEMPOTENCY_KEY_OPTION.to_owned(), key.to_owned());
    }
    let table = latest(folder).await.writable(Handle::current());
    let sink = table.writer(&request)?;
    write_as(sink, schema, batches, end, query()).await
}

async fn store(
    folder: &Path,
    mode: WriteMode,
    batches: Vec<RecordBatch>,
) -> Result<(), KrishivError> {
    store_with(folder, mode, batches, End::Done, None).await
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    let fields: Vec<_> = columns
        .iter()
        .map(|(name, column)| Field::new(*name, column.data_type().clone(), true))
        .collect();
    let columns = columns.into_iter().map(|(_, column)| column).collect();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

/// Rows of the table `app` with these ids, all in the partition `p`.
fn app_rows(ids: Range<i32>, p: i32) -> RecordBatch {
    let rows = ids.len();
    let amt = Decimal128Array::from(vec![100_i128; rows])
        .with_precision_and_scale(12, 2)
        .unwrap();
    let ts = TimestampMicrosecondArray::from(vec![1_000_000; rows]).with_timezone("UTC");
    batch(vec![
        ("id", Arc::new(Int32Array::from_iter_values(ids))),
        ("name", Arc::new(StringArray::from(vec![Some("new"); rows]))),
        ("amt", Arc::new(amt)),
        ("ts", Arc::new(ts)),
        ("p", Arc::new(Int32Array::from(vec![p; rows]))),
    ])
}

/// Rows of the table `pk` with these keys, all with the same `n`.
fn pk_rows(keys: Range<i32>, n: i64) -> RecordBatch {
    let rows = keys.len();
    batch(vec![
        ("k", Arc::new(Int32Array::from_iter_values(keys))),
        ("v", Arc::new(StringArray::from(vec![Some("new"); rows]))),
        ("n", Arc::new(arrow_array::Int64Array::from(vec![n; rows]))),
    ])
}

async fn pk_pairs(table: &PaimonTable) -> Vec<(i64, i64)> {
    pairs(&run(table, Some(&["k", "n"])).await.unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_append_adds_its_rows_in_one_snapshot() {
    let (_dir, folder) = copy("app");
    let before = latest(&folder).await.snapshot_id().unwrap();
    // The last batch makes a partition the table did not have.
    let batches = vec![
        app_rows(10_000..10_010, 0),
        app_rows(10_010..10_020, 1),
        app_rows(10_020..10_030, 77),
    ];
    store(&folder, WriteMode::Append, batches).await.unwrap();
    let after = latest(&folder).await;
    // The library compacts the small files in a snapshot of its own after the commit.
    assert_eq!(after.snapshot_id(), Some(before + 2));
    let kind = |id: i64| {
        let file = folder.join(format!("snapshot/snapshot-{id}"));
        let text = std::fs::read_to_string(file).unwrap();
        ["APPEND", "COMPACT"]
            .into_iter()
            .find(|kind| text.contains(&format!("\"{kind}\"")))
    };
    assert_eq!(
        (kind(before + 1), kind(before + 2)),
        (Some("APPEND"), Some("COMPACT"))
    );
    let added = f64::from((10_000..10_030).sum::<i32>());
    let appended = (before + 1).to_string();
    let appended = open_folder(&folder, &[("scan.snapshot-id", &appended)])
        .await
        .unwrap();
    assert_eq!(
        sums(&appended, &["id"]).await,
        (1530, vec![1_124_250.0 + added])
    );
    assert_eq!(
        sums(&after, &["id", "amt"]).await,
        (1530, vec![1_124_250.0 + added, 1_686_375.0 + 30.0])
    );
    let new = pairs(&run(&after, Some(&["id", "p"])).await.unwrap());
    assert_eq!(new.iter().filter(|(_, p)| *p == 77).count(), 10);
    // The snapshot before still reads as it did.
    let id = before.to_string();
    let old = open_folder(&folder, &[("scan.snapshot-id", &id)])
        .await
        .unwrap();
    assert_eq!(sums(&old, &["id"]).await, (1500, vec![1_124_250.0]));
}

#[tokio::test(flavor = "multi_thread")]
async fn an_append_that_would_compact_converted_files_is_refused() {
    let (_dir, folder) = copy("app");
    // `ts` was a TIMESTAMP_LTZ when the files were written.
    let first = std::fs::read_to_string(folder.join("schema/schema-0")).unwrap();
    let next = first
        .replace("\"id\" : 0,\n  \"fields\"", "\"id\" : 1,\n  \"fields\"")
        .replace(" WITH LOCAL TIME ZONE", "");
    std::fs::write(folder.join("schema/schema-1"), &next).unwrap();
    let rows = || {
        let rows = app_rows(0..10, 0);
        let ts: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![1_000_000; 10]));
        let mut columns = rows.columns().to_vec();
        columns[3] = ts;
        let names = ["id", "name", "amt", "ts", "p"];
        batch(names.into_iter().zip(columns).collect())
    };
    let before = files(&folder);
    let refused = store(&folder, WriteMode::Append, vec![rows()])
        .await
        .unwrap_err();
    assert_eq!(
        refused.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{refused}"
    );
    assert!(
        refused.to_string().contains("column `ts` changed"),
        "{refused}"
    );
    assert_eq!(files(&folder), before);
    // Without compaction nothing is converted.
    let write_only = next.replace("\"owner\" : \"spark\"", "\"write-only\" : \"true\"");
    std::fs::write(folder.join("schema/schema-1"), write_only).unwrap();
    let keyed = || {
        store_with(
            &folder,
            WriteMode::Append,
            vec![rows()],
            End::Done,
            Some("a"),
        )
    };
    keyed().await.unwrap();
    // A repeat of a finished append has nothing left to compact.
    std::fs::write(folder.join("schema/schema-1"), &next).unwrap();
    let stored = files(&folder);
    keyed().await.unwrap();
    assert_eq!(files(&folder), stored);
    // An overwrite leaves no older file.
    std::fs::write(folder.join("schema/schema-1"), &next).unwrap();
    store(&folder, WriteMode::Truncate, vec![rows()])
        .await
        .unwrap();
    assert_eq!(
        sums(&latest(&folder).await, &["id"]).await,
        (10, vec![45.0])
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_row_with_a_known_key_replaces_the_old_one() {
    let (_dir, folder) = copy("pk");
    let mut want = pk_pairs(&latest(&folder).await).await;
    for (k, n) in &mut want {
        if (100..150).contains(k) {
            *n = -7;
        }
    }
    want.extend((90_000..90_010).map(|k| (k, -7)));
    want.sort_unstable();
    let batches = vec![pk_rows(100..150, -7), pk_rows(90_000..90_010, -7)];
    store(&folder, WriteMode::Append, batches).await.unwrap();
    assert_eq!(pk_pairs(&latest(&folder).await).await, want);
    // A later write wins over the one before it.
    let again = vec![pk_rows(100..150, -8)];
    store(&folder, WriteMode::Append, again).await.unwrap();
    for (k, n) in &mut want {
        if (100..150).contains(k) {
            *n = -8;
        }
    }
    assert_eq!(pk_pairs(&latest(&folder).await).await, want);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_overwrite_replaces_the_table_or_the_partitions_it_writes() {
    let (_dir, folder) = copy("app");
    let old = pairs(
        &run(&latest(&folder).await, Some(&["id", "p"]))
            .await
            .unwrap(),
    );
    let one = vec![app_rows(10_000..10_005, 1)];
    store(&folder, WriteMode::OverwriteDynamic, one)
        .await
        .unwrap();
    let mut want: Vec<_> = old.into_iter().filter(|(_, p)| *p != 1).collect();
    want.extend((10_000..10_005).map(|id| (id, 1)));
    want.sort_unstable();
    let now = pairs(
        &run(&latest(&folder).await, Some(&["id", "p"]))
            .await
            .unwrap(),
    );
    assert_eq!(now, want);

    let all = vec![app_rows(1..4, 2)];
    store(&folder, WriteMode::Truncate, all).await.unwrap();
    let now = pairs(
        &run(&latest(&folder).await, Some(&["id", "p"]))
            .await
            .unwrap(),
    );
    assert_eq!(now, [(1, 2), (2, 2), (3, 2)]);

    let (_dir, folder) = copy("pk");
    let all = vec![pk_rows(5..7, 1)];
    store(&folder, WriteMode::Truncate, all).await.unwrap();
    assert_eq!(pk_pairs(&latest(&folder).await).await, [(5, 1), (6, 1)]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_write_without_rows() {
    let (_dir, folder) = copy("pk");
    let before = latest(&folder).await.snapshot_id();
    store(&folder, WriteMode::Append, vec![]).await.unwrap();
    assert_eq!(latest(&folder).await.snapshot_id(), before);
    store(&folder, WriteMode::Truncate, vec![]).await.unwrap();
    let emptied = latest(&folder).await;
    assert!(emptied.snapshot_id() > before);
    assert_eq!(pk_pairs(&emptied).await, []);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_idempotency_key_writes_nothing() {
    let (_dir, folder) = copy("app");
    let write = |key| {
        let rows = vec![app_rows(10_000..10_010, 0)];
        store_with(&folder, WriteMode::Append, rows, End::Done, Some(key))
    };
    write("job/1").await.unwrap();
    let (once, stored) = (latest(&folder).await.snapshot_id(), files(&folder));
    write("job/1").await.unwrap();
    assert_eq!(latest(&folder).await.snapshot_id(), once);
    assert_eq!(files(&folder), stored, "the repeat leaves no files");
    write("job/2").await.unwrap();
    assert_eq!(sums(&latest(&folder).await, &["id"]).await.0, 1520);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_write_leaves_the_table_and_no_files() {
    let app = vec![app_rows(10_000..10_010, 0), app_rows(10_010..10_020, 1)];
    let pk = vec![pk_rows(0..50, -7), pk_rows(50..90, -7)];
    for (name, batches) in [("app", app), ("pk", pk)] {
        let (_dir, folder) = copy(name);
        let (before, stored) = (latest(&folder).await.snapshot_id(), files(&folder));
        let failed = store_with(&folder, WriteMode::Append, batches, End::Fails, None).await;
        assert!(failed.is_err(), "{name}");
        assert_eq!(latest(&folder).await.snapshot_id(), before, "{name}");
        // The files go in the background.
        for _ in 0..200 {
            if files(&folder) == stored {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        assert_eq!(files(&folder), stored, "{name}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_null_key_is_refused() {
    let (_dir, folder) = copy("pk");
    let before = latest(&folder).await.snapshot_id();
    let rows = batch(vec![
        ("k", Arc::new(Int32Array::from(vec![Some(1), None]))),
        ("v", Arc::new(StringArray::from(vec!["a", "b"]))),
        ("n", Arc::new(arrow_array::Int64Array::from(vec![1, 2]))),
    ]);
    let error = store(&folder, WriteMode::Append, vec![rows])
        .await
        .unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::NotNullAssertViolation,
        "{error}"
    );
    assert_eq!(latest(&folder).await.snapshot_id(), before);
}

#[tokio::test(flavor = "multi_thread")]
async fn tables_that_take_no_writes() {
    let request = WriteRequest::new(WriteMode::Append, "t", pk_rows(0..1, 0).schema());
    let pinned = open("pk", &[("scan.snapshot-id", "1")]).await.unwrap();
    let pinned = pinned.writable(Handle::current());
    assert!(!pinned.capabilities().batch_write);
    assert!(pinned.writer(&request).is_err());
    // Readers would not see the rows, and nothing here compacts them.
    let (_dir, folder) = fresh(&[("deletion-vectors.enabled", "true"), ("write-only", "true")]);
    let error = store(&folder, WriteMode::Append, vec![kv(0..1, "x")])
        .await
        .unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{error}"
    );
}

/// Rows of the tables with the columns `k` and `v`.
fn kv(keys: Range<i32>, v: &str) -> RecordBatch {
    let rows = keys.len();
    batch(vec![
        ("k", Arc::new(Int32Array::from_iter_values(keys))),
        ("v", Arc::new(StringArray::from(vec![Some(v); rows]))),
    ])
}

/// An empty table with the schema of the fixture `dv` and these options.
fn fresh(options: &[(&str, &str)]) -> (tempfile::TempDir, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("fresh");
    std::fs::create_dir_all(folder.join("schema")).unwrap();
    set_options(&folder, options);
    (dir, folder)
}

/// Writes the schema file of a table made by [`fresh`], with these options.
fn set_options(folder: &Path, options: &[(&str, &str)]) {
    let options: String = options
        .iter()
        .map(|(key, value)| format!(r#", "{key}": "{value}""#))
        .collect();
    let schema = format!(
        r#"{{"version": 3, "id": 0, "fields": [{{"id": 0, "name": "k", "type": "INT NOT NULL"}},
        {{"id": 1, "name": "v", "type": "STRING"}}], "highestFieldId": 1, "partitionKeys": [],
        "primaryKeys": ["k"], "options": {{"bucket": "1"{options}}}, "timeMillis": 1797953539266}}"#
    );
    std::fs::write(folder.join("schema/schema-0"), schema).unwrap();
}

/// The number of rows whose `v` is `text`.
async fn with_text(table: &PaimonTable, text: &str) -> usize {
    let batches = run(table, Some(&["v"])).await.unwrap();
    let count = |batch: &Batch| {
        let column = arrow_cast::cast(batch.data().column(0), &DataType::Utf8).unwrap();
        let column = column.as_any().downcast_ref::<StringArray>().unwrap();
        column.iter().filter(|v| *v == Some(text)).count()
    };
    batches.iter().map(count).sum()
}

#[tokio::test(flavor = "multi_thread")]
async fn rows_of_a_table_with_deletion_vectors_are_seen_at_once() {
    // Spark wrote this one: 1200 rows, one per key.
    let (_dir, folder) = copy("dv");
    let old = latest(&folder).await;
    let (rows, sum) = sums(&old, &["k"]).await;
    assert_eq!((rows, sum.as_slice()), (1200, [719_400.0].as_slice()));
    let batches = vec![kv(0..50, "ours"), kv(90_000..90_010, "ours")];
    store(&folder, WriteMode::Append, batches).await.unwrap();
    let new = latest(&folder).await;
    // The rows, then the compaction.
    assert_eq!(new.snapshot_id(), old.snapshot_id().map(|id| id + 2));
    let added = f64::from((90_000..90_010).sum::<i32>());
    assert_eq!(sums(&new, &["k"]).await, (1210, vec![719_400.0 + added]));
    assert_eq!(with_text(&new, "ours").await, 60);
    store(&folder, WriteMode::Truncate, vec![kv(0..3, "last")])
        .await
        .unwrap();
    assert_eq!(sums(&latest(&folder).await, &["k"]).await, (3, vec![3.0]));
}

/// The first attempt committed its rows and stopped before the compaction that shows them.
#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_write_finishes_the_compaction() {
    for mode in [WriteMode::Append, WriteMode::Truncate] {
        // `write-only` leaves the compaction out, and without `first-row` it is no reason to refuse.
        let (_dir, folder) = fresh(&[("write-only", "true")]);
        let write = || {
            let rows = vec![kv(0..10, "a")];
            store_with(&folder, mode.clone(), rows, End::Done, Some("job/1"))
        };
        write().await.unwrap();
        assert_eq!(latest(&folder).await.snapshot_id(), Some(1));
        set_options(&folder, &[("merge-engine", "first-row")]);
        assert_eq!(with_text(&latest(&folder).await, "a").await, 0, "hidden");
        write().await.unwrap();
        let table = latest(&folder).await;
        assert_eq!(table.snapshot_id(), Some(2), "only the compaction");
        assert_eq!(with_text(&table, "a").await, 10);
        let stored = files(&folder);
        write().await.unwrap();
        assert_eq!(files(&folder), stored, "nothing is left to do");
    }
}

/// A repeat that has to finish the compaction converts files as a new write would.
#[tokio::test(flavor = "multi_thread")]
async fn a_repeat_that_would_compact_converted_files_is_refused() {
    for mode in [WriteMode::Append, WriteMode::Truncate] {
        let (_dir, folder) = fresh(&[("write-only", "true")]);
        let write = || {
            let rows = vec![kv(0..10, "a")];
            store_with(&folder, mode.clone(), rows, End::Done, Some("job/1"))
        };
        write().await.unwrap();
        set_options(&folder, &[("merge-engine", "first-row")]);
        let now = std::fs::read_to_string(folder.join("schema/schema-0")).unwrap();
        // `v` was a TIMESTAMP_LTZ in the schema before this one.
        let convert = || {
            let next = now.replace(r#""id": 0, "fields""#, r#""id": 1, "fields""#);
            let old = now.replace(r#""STRING""#, r#""TIMESTAMP(6) WITH LOCAL TIME ZONE""#);
            std::fs::write(folder.join("schema/schema-1"), next).unwrap();
            std::fs::write(folder.join("schema/schema-0"), old).unwrap();
        };
        convert();
        let stored = files(&folder);
        let refused = write().await.unwrap_err();
        assert!(
            refused.to_string().contains("column `v` changed"),
            "{refused}"
        );
        assert_eq!(files(&folder), stored);
        // The compaction done, the same repeat has nothing to convert.
        std::fs::remove_file(folder.join("schema/schema-1")).unwrap();
        std::fs::write(folder.join("schema/schema-0"), &now).unwrap();
        write().await.unwrap();
        assert_eq!(latest(&folder).await.snapshot_id(), Some(2));
        convert();
        let stored = files(&folder);
        write().await.unwrap();
        assert_eq!(files(&folder), stored);
    }
}

/// Makes `v` of a table made by [`fresh`] a TIMESTAMP_LTZ in the schema before the latest one,
/// which has the same columns as now.
fn change_history(folder: &Path) {
    let now = std::fs::read_to_string(folder.join("schema/schema-0")).unwrap();
    let next = now.replace(r#""id": 0, "fields""#, r#""id": 1, "fields""#);
    let old = now.replace(r#""STRING""#, r#""TIMESTAMP(6) WITH LOCAL TIME ZONE""#);
    std::fs::write(folder.join("schema/schema-1"), next).unwrap();
    std::fs::write(folder.join("schema/schema-0"), old).unwrap();
}

/// An overwrite's compaction reads only what it added, so the history before it does not matter.
#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_overwrite_after_the_change_finishes() {
    let (_dir, folder) = fresh(&[("write-only", "true")]);
    change_history(&folder);
    let write = |rows| {
        let rows = vec![kv(0..rows, "a")];
        store_with(&folder, WriteMode::Truncate, rows, End::Done, Some("job/1"))
    };
    write(10).await.unwrap();
    let latest_schema = folder.join("schema/schema-1");
    let schema = std::fs::read_to_string(&latest_schema).unwrap();
    let schema = schema.replace(r#""write-only": "true""#, r#""merge-engine": "first-row""#);
    std::fs::write(latest_schema, schema).unwrap();
    write(10).await.unwrap();
    let table = latest(&folder).await;
    assert_eq!(table.snapshot_id(), Some(2), "only the compaction");
    assert_eq!(with_text(&table, "a").await, 10);
}

/// An overwrite that added nothing has no compaction, done or not.
#[tokio::test(flavor = "multi_thread")]
async fn a_repeated_empty_overwrite_succeeds() {
    let (_dir, folder) = fresh(&[("merge-engine", "first-row")]);
    let write = || {
        let rows = vec![kv(0..0, "a")];
        store_with(&folder, WriteMode::Truncate, rows, End::Done, Some("job/1"))
    };
    write().await.unwrap();
    change_history(&folder);
    let stored = files(&folder);
    write().await.unwrap();
    assert_eq!(files(&folder), stored);
}

/// The library compacts with the latest schema, also for a write planned before it.
#[tokio::test(flavor = "multi_thread")]
async fn a_change_after_the_plan_is_seen() {
    let (_dir, folder) = fresh(&[]);
    store(&folder, WriteMode::Append, vec![kv(0..10, "a")])
        .await
        .unwrap();
    let planned = latest(&folder).await.inner.table.clone();
    let snapshots = planned.snapshot_manager();
    let snapshot = snapshots.get_snapshot(1).await.unwrap();
    let now = std::fs::read_to_string(folder.join("schema/schema-0")).unwrap();
    let next = now.replace(r#""id": 0, "fields""#, r#""id": 1, "fields""#);
    let next = next.replace(r#""STRING""#, r#""TIMESTAMP(6) WITH LOCAL TIME ZONE""#);
    std::fs::write(folder.join("schema/schema-1"), next).unwrap();
    let history = check_history(&planned, "t").await.unwrap_err();
    let added = check_added(&planned, &snapshot, "t").await.unwrap_err();
    for error in [history, added] {
        assert!(error.to_string().contains("column `v`"), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_row_of_a_key_stays() {
    let (_dir, folder) = fresh(&[("merge-engine", "first-row")]);
    for (keys, text) in [(0..10, "a"), (5..15, "b"), (0..20, "c")] {
        store(&folder, WriteMode::Append, vec![kv(keys, text)])
            .await
            .unwrap();
    }
    let table = latest(&folder).await;
    assert_eq!(sums(&table, &["k"]).await, (20, vec![190.0]));
    for (text, rows) in [("a", 10), ("b", 5), ("c", 5)] {
        assert_eq!(with_text(&table, text).await, rows, "{text}");
    }
}

/// A long decimal beside a BOOLEAN keeps all its digits in a table that stores JSON files.
#[tokio::test(flavor = "multi_thread")]
async fn a_long_decimal_in_a_json_file_keeps_its_digits() {
    let dir = tempfile::tempdir().unwrap();
    let folder = dir.path().join("json");
    std::fs::create_dir_all(folder.join("schema")).unwrap();
    std::fs::write(
        folder.join("schema/schema-0"),
        r#"{"version": 3, "id": 0, "fields": [{"id": 0, "name": "d", "type": "DECIMAL(38, 4)"},
        {"id": 1, "name": "b", "type": "BOOLEAN"}], "highestFieldId": 1, "partitionKeys": [],
        "primaryKeys": [], "options": {"bucket": "-1", "file.format": "json", "file.compression": "none"},
        "timeMillis": 1797953539266}"#,
    )
    .unwrap();
    let unscaled = 12_345_678_901_234_567_890_123_456_789_012_345_678_i128;
    let d = Decimal128Array::from(vec![unscaled])
        .with_precision_and_scale(38, 4)
        .unwrap();
    let rows = batch(vec![
        ("d", Arc::new(d)),
        ("b", Arc::new(arrow_array::BooleanArray::from(vec![true]))),
    ]);
    store(&folder, WriteMode::Append, vec![rows]).await.unwrap();
    let read = run(&latest(&folder).await, Some(&["d"])).await.unwrap();
    let column = read[0].data().column(0);
    let d = column.as_any().downcast_ref::<Decimal128Array>().unwrap();
    assert_eq!(d.value(0), unscaled);
}
