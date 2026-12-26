// SPDX-License-Identifier: Apache-2.0
//! What a `vector_search` through an AI index asks the store for: parts of the list files, never
//! all of them, and nothing of them when the time limit ends the exact step before.

#![expect(clippy::unwrap_used, clippy::panic, reason = "test helpers")]

use std::fmt;
use std::ops::Range;
use std::path::{Path as FilePath, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::types::Float32Type;
use arrow_array::{Int32Array, ListArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use futures::executor::block_on;
use futures::stream::BoxStream;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_io::io::{FaultStore, GetRecord};
use krishiv_io::{SettledLocalFileSystem, StoreId};
use object_store::path::Path;
use object_store::{
    CopyOptions, GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as StoreResult,
};
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde_json::Value;

use super::{LOCAL_STORE, Session};

const DIM: usize = 64;
const CLUSTERS: usize = 40;
const ROWS: usize = 2_000;

fn run(s: &Session, sql: &str) -> Result<Vec<RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

#[track_caller]
fn ok(s: &Session, sql: &str) {
    run(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// All reads of the session go through `inner` and are logged from here on.
fn counted(s: &Session, inner: Arc<dyn ObjectStore>) -> Arc<FaultStore> {
    let store = FaultStore::new(inner);
    s.state.runtime.io.register_whole_listing_store(
        StoreId::new(LOCAL_STORE),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
    );
    store
}

/// A number from 0 to 1 that depends on `seed` only (splitmix64).
fn unit(seed: usize) -> f32 {
    let mut z = (seed as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    f32::from(u16::try_from((z ^ (z >> 31)) >> 48).unwrap()) / f32::from(u16::MAX)
}

/// Row `i`: near the center of its cluster, the centers far from each other.
fn vector(i: usize) -> Vec<f32> {
    (0..DIM)
        .map(|d| 100.0 * unit((i % CLUSTERS) * DIM + d) + unit(1_000_000 + i * DIM + d))
        .collect()
}

/// A Delta table `t` in `dir` with an index over [`ROWS`] rows. Small reads are not merged, so
/// that the log shows what the search needs.
fn indexed(dir: &FilePath) -> Session {
    let s = Session::builder()
        .config(
            "spark.sql.warehouse.dir",
            dir.join("wh").display().to_string(),
        )
        .config("krishiv.io.footerReadBytes", "64")
        .config("krishiv.io.coalesceBytes", "1")
        .config("krishiv.io.coalesceWasteBytes", "1")
        .build()
        .unwrap();
    let item = Arc::new(Field::new("item", DataType::Float32, true));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("v", DataType::List(item), true),
    ]));
    let ids = Int32Array::from_iter_values(0..i32::try_from(ROWS).unwrap());
    let vectors = ListArray::from_iter_primitive::<Float32Type, _, _>(
        (0..ROWS).map(|i| Some(vector(i).into_iter().map(Some))),
    );
    let batch =
        RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids), Arc::new(vectors)]).unwrap();
    s.register_batches("made", schema, vec![batch]).unwrap();
    ok(
        &s,
        &format!(
            "CREATE TABLE t (id INT, v ARRAY<FLOAT>) USING delta LOCATION '{}'",
            dir.join("t").display()
        ),
    );
    ok(&s, "INSERT INTO t SELECT * FROM made");
    ok(
        &s,
        "CREATE AI INDEX i ON t (v) OPTIONS (index_type 'ivf_flat', metric 'l2')",
    );
    s
}

/// The five nearest rows to row 7.
fn search() -> String {
    let q: Vec<String> = vector(7).iter().map(|x| format!("{x}f")).collect();
    format!(
        "SELECT id FROM vector_search(TABLE(t), 'v', array({}), top_k => 5)",
        q.join(", ")
    )
}

fn is_list(path: &Path) -> bool {
    path.filename().is_some_and(|n| n.starts_with("lists-"))
}

/// The bytes of a file of `len` bytes that `get` asked for.
fn asked(get: &GetRecord, len: u64) -> Range<u64> {
    match &get.range {
        None => 0..len,
        Some(GetRange::Bounded(r)) => r.start..r.end.min(len),
        Some(GetRange::Offset(from)) => *from..len,
        Some(GetRange::Suffix(n)) => len.saturating_sub(*n)..len,
    }
}

/// The column chunks of a list file, one entry per row group.
fn row_groups(path: &FilePath) -> Vec<Vec<Range<u64>>> {
    let reader = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
    reader
        .metadata()
        .row_groups()
        .iter()
        .map(|g| {
            g.columns()
                .iter()
                .map(|c| {
                    let (start, len) = c.byte_range();
                    start..start + len
                })
                .collect()
        })
        .collect()
}

/// Every file below `dir` whose name `keep` accepts.
fn files(dir: &FilePath, keep: fn(&str) -> bool) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(dir) = todo.pop() {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                todo.push(path);
            } else if keep(&path.file_name().unwrap().to_string_lossy()) {
                found.push(path);
            }
        }
    }
    found.sort();
    found
}

#[test]
fn a_search_reads_only_the_lists_it_probes() {
    let dir = tempfile::tempdir().unwrap();
    let s = indexed(dir.path());
    ok(&s, "SET krishiv.aiIndex.nprobe = 4");
    let store = counted(&s, Arc::new(SettledLocalFileSystem::new()));
    let (batches, profile) = block_on(async {
        let df = s.sql(&search()).await?;
        df.collect_with_profile().await
    })
    .unwrap();
    let log = store.take_get_log();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 5);

    let json: Value = serde_json::from_str(&profile.to_json()).unwrap();
    let counter = |name: &str| {
        json["operators"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|o| o["extra"].as_array().unwrap())
            .find(|x| x["name"] == name)
            .and_then(|x| x["value"].as_u64())
            .unwrap()
    };
    assert_eq!(counter("exact_fallback"), 0);
    let lists = counter("lists_probed");

    let (mut stored, mut largest) = (0, 0);
    for path in files(dir.path(), |n| n.starts_with("lists-")) {
        for group in row_groups(&path) {
            let bytes: u64 = group.iter().map(|c| c.end - c.start).sum();
            stored += bytes;
            largest = largest.max(bytes);
        }
    }
    let (mut reads, mut bytes) = (0, 0);
    for get in log.iter().filter(|g| !g.head && is_list(&g.path)) {
        let path = PathBuf::from(format!("/{}", get.path));
        let range = asked(get, std::fs::metadata(&path).unwrap().len());
        // The footer is not a list.
        if row_groups(&path)
            .iter()
            .flatten()
            .any(|c| c.start < range.end && range.start < c.end)
        {
            reads += 1;
            bytes += range.end - range.start;
        }
    }
    // A list is one row group of three columns.
    assert!(
        (1..=3 * lists).contains(&reads),
        "{reads} reads, {lists} lists"
    );
    assert!(
        bytes <= lists * largest,
        "{bytes} bytes, {lists} lists of at most {largest}"
    );
    assert!(bytes * 2 < stored, "{bytes} of {stored} bytes");
}

/// The local file system, where a read of one file does not answer for a minute.
#[derive(Debug)]
struct Stalled {
    inner: SettledLocalFileSystem,
    file: Path,
}

impl fmt::Display for Stalled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Stalled({})", self.file)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Stalled {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> StoreResult<PutResult> {
        self.inner.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> StoreResult<GetResult> {
        if *path == self.file && !options.head {
            tokio::time::sleep(Duration::from_secs(60)).await;
        }
        self.inner.get_opts(path, options).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, StoreResult<Path>>,
    ) -> BoxStream<'static, StoreResult<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> StoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> StoreResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[test]
fn the_time_limit_ends_a_search_in_its_exact_step() {
    let dir = tempfile::tempdir().unwrap();
    let s = indexed(dir.path());
    let data = |n: &str| n.starts_with("part-");
    let before = files(&dir.path().join("t"), data);
    // The index does not cover this file: the search reads it before any list.
    ok(
        &s,
        "INSERT INTO t SELECT id + 10000, v FROM made WHERE id < 10",
    );
    let mut later = files(&dir.path().join("t"), data);
    later.retain(|p| !before.contains(p));
    assert_eq!(later.len(), 1, "{later:?}");
    let file = Path::from_absolute_path(&later[0]).unwrap();

    let store = counted(
        &s,
        Arc::new(Stalled {
            inner: SettledLocalFileSystem::new(),
            file: file.clone(),
        }),
    );
    s.conf()
        .set("krishiv.query.maxExecutionTime", "5s")
        .unwrap();
    // Planning does not read the file, so the limit below ends the run.
    ok(&s, &format!("EXPLAIN {}", search()));
    assert!(
        store
            .take_get_log()
            .iter()
            .all(|g| g.head || g.path != file)
    );

    let e = run(&s, &search()).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivQueryTimeout, "{e}");
    let log = store.take_get_log();
    assert!(log.iter().any(|g| !g.head && g.path == file), "{log:?}");
    assert!(!log.iter().any(|g| is_list(&g.path)), "{log:?}");
}
