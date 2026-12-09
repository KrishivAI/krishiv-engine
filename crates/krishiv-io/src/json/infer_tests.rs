// SPDX-License-Identifier: Apache-2.0
//! FAILFAST inference over records that are not objects: the type it names
//! is the one Spark 4.2.0 names (each partition's records reduced without a
//! seed, then folded into an empty struct). Expected texts are from a
//! Spark 4.2.0 `spark-shell` run (`local[1]`; `local[*]` gives the same for
//! one file). And the memory inference reserves for what its readers hold.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use krishiv_common::error::{ErrorClass, KrishivError};

use super::JsonFormat;
use super::tests::{classes_of, infer, options};
use crate::error::FormatResult;
use crate::format::FileFormat;
use crate::io::{FileRef, IoConfig, IoScheduler, StoreId};
use crate::text::drive::{InferPartition, Run, infer_partition};

fn failfast(multi_line: bool) -> crate::options::FormatOptions {
    options(&serde_json::json!({
        "mode": "FAILFAST",
        "multiLine": if multi_line { "true" } else { "false" },
    }))
}

/// The type a FAILFAST inference error names, `"STRING"` for
/// `... but found "STRING". ...`.
fn named(e: &KrishivError) -> String {
    assert!(
        classes_of(e).contains(&ErrorClass::InvalidJsonRecordType),
        "{e}"
    );
    let text = e.to_string();
    let found = text.split("but found ").nth(1).unwrap_or_default();
    found.split('"').nth(1).unwrap_or_default().to_owned()
}

/// Several in-memory files, listed in the given order.
fn stage(files: &[(&str, &[u8])]) -> (tokio::runtime::Runtime, Arc<IoScheduler>, Vec<FileRef>) {
    let sched = IoScheduler::new(IoConfig::default());
    let store = Arc::new(object_store::memory::InMemory::new());
    let id = StoreId::new("memory://json");
    sched.register_store(
        id.clone(),
        Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    let refs: Vec<FileRef> = rt.block_on(async {
        let mut refs = Vec::new();
        for (name, bytes) in files {
            let path = object_store::path::Path::from(*name);
            object_store::ObjectStoreExt::put(store.as_ref(), &path, bytes.to_vec().into())
                .await
                .expect("put");
            let meta = object_store::ObjectStoreExt::head(store.as_ref(), &path)
                .await
                .expect("head");
            refs.push(FileRef::from_meta(id.clone(), &meta));
        }
        refs
    });
    (rt, sched, refs)
}

/// Inference over several in-memory files, listed in the given order.
fn infer_files(files: &[(&str, &[u8])], multi_line: bool) -> Result<(), KrishivError> {
    let (rt, sched, refs) = stage(files);
    let io = sched.context();
    rt.block_on(JsonFormat.infer_schema(&io, &refs, &failfast(multi_line)))
        .map(|_| ())
        .map_err(|e| e.into_error("f.json"))
}

#[test]
fn failfast_names_the_scalars_merged_before_the_first_object() {
    // (file, the type Spark 4.2.0 names). The seeded fold this replaced
    // failed the scalar-merge cases (the first, fourth, fifth and sixth);
    // the others pin shapes it already named right.
    let cases: [(&[u8], &str); 9] = [
        // Merged first: BIGINT and STRING are STRING (qa-1's T32-1).
        (b"5\n\"str\"\n{\"a\":1}\n", "STRING"),
        // The object comes second: the scalar before it alone.
        (b"5\n{\"a\":1}\n\"str\"\n", "BIGINT"),
        // The object first: the first scalar after it.
        (b"{\"a\":1}\n5\n\"str\"\n", "BIGINT"),
        // Only scalars: their merged type against the empty root.
        (b"5\ntrue\n", "STRING"),
        (b"5\n\"str\"\n", "STRING"),
        (b"5\n1.5\n{\"a\":1}\n", "DOUBLE"),
        // A top-level array is its element type.
        (b"[1,\"x\"]\n{\"a\":1}\n", "STRING"),
        (b"5\n[{\"b\":2}]\n", "BIGINT"),
        // A null record merges as nothing.
        (b"null\n5\n{\"a\":1}\n", "BIGINT"),
    ];
    for (text, want) in cases {
        let e = infer(text, &failfast(false)).expect_err("FAILFAST refuses");
        assert_eq!(named(&e), want, "{}", String::from_utf8_lossy(text));
    }
}

#[test]
fn failfast_multi_line_reads_the_first_value_of_the_file() {
    // Spark 4.2.0: the record is `5` alone.
    let e = infer(b"5\n\"str\"\n{\"a\":1}\n", &failfast(true)).expect_err("refused");
    assert_eq!(named(&e), "BIGINT");
}

#[test]
fn failfast_reads_one_partition_of_small_files_largest_first() {
    // Pins the split order the reduce sees, not the reduce itself: one
    // partition (small files pack into one), read largest first: the
    // object, then `"str"`, so Spark 4.2.0 (`local[1]`) names STRING where
    // listing order (the object, then `5`) would name BIGINT.
    let files: [(&str, &[u8]); 3] = [
        ("a.json", b"{\"a\":1}\n"),
        ("b.json", b"5\n"),
        ("c.json", b"\"str\"\n"),
    ];
    let e = infer_files(&files, false).expect_err("refused");
    assert_eq!(named(&e), "STRING");
}

#[test]
fn failfast_multi_line_merges_the_files_scalars_first() {
    // Files `5`, `"str"`, `{"a":1}`: Spark 4.2.0 names STRING.
    let files: [(&str, &[u8]); 3] = [
        ("m1.json", b"5"),
        ("m2.json", b"\"str\""),
        ("m3.json", b"{\"a\":1}"),
    ];
    let e = infer_files(&files, true).expect_err("refused");
    assert_eq!(named(&e), "STRING");
    // Listing order: Spark 4.2.0 names these the same in `local[1]` and
    // `local[*]`. Its order within a combined split is Hadoop's, not a
    // contract: files `{"a":1}`, `5`, `"str"` named STRING in one run and
    // BIGINT in the next, so that shape is not pinned here.
    let ml3: [(&str, &[u8]); 3] = [
        ("a.json", b"\"str\""),
        ("b.json", b"{\"a\":1}"),
        ("c.json", b"5"),
    ];
    assert_eq!(
        named(&infer_files(&ml3, true).expect_err("refused")),
        "STRING"
    );
    let ml4: [(&str, &[u8]); 3] = [
        ("a.json", b"5"),
        ("b.json", b"{\"a\":1}"),
        ("c.json", b"\"strstrstr\""),
    ];
    assert_eq!(
        named(&infer_files(&ml4, true).expect_err("refused")),
        "BIGINT"
    );
}

#[test]
fn permissive_and_dropmalformed_schemas_follow_the_reduce() {
    let text = b"5\n\"str\"\n{\"a\":1}\n";
    let permissive = infer(text, &options(&serde_json::json!({}))).expect("schema");
    let names: Vec<&str> = permissive
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    assert_eq!(names, ["_corrupt_record", "a"]);
    let drop = infer(
        text,
        &options(&serde_json::json!({ "mode": "DROPMALFORMED" })),
    )
    .expect("schema");
    let names: Vec<&str> = drop.fields().iter().map(|f| f.name().as_str()).collect();
    assert_eq!(names, ["a"]);
    // Scalars only: PERMISSIVE is the corrupt column alone.
    let only = infer(b"5\n\"str\"\n", &options(&serde_json::json!({}))).expect("schema");
    assert_eq!(only.fields().len(), 1);
    assert_eq!(only.field(0).name(), "_corrupt_record");
    // A scalar before an object that has a field named like the corrupt
    // column: the scalar meets that object, not an empty root, so the field
    // keeps its own type (Spark 4.2.0: `struct<_corrupt_record:bigint>`;
    // the seeded fold added the column as a string first).
    let named_like = infer(
        b"5\n{\"_corrupt_record\":1}\n",
        &options(&serde_json::json!({})),
    )
    .expect("schema");
    assert_eq!(named_like.fields().len(), 1);
    assert_eq!(
        named_like.field(0).data_type(),
        &arrow_schema::DataType::Int64
    );
}

#[test]
fn each_partition_meets_an_empty_root_before_the_others() {
    // Partition 0 holds `5` then `{"_corrupt_record":1}` (a BIGINT field
    // the scalar keeps), partition 1 only `5`. Spark 4.2.0 folds each
    // partition into `StructType(Nil)` first, so partition 1 adds the
    // corrupt column as a STRING and the merge widens to STRING:
    // `struct<_corrupt_record:string>` (one partition gives BIGINT).
    let (rt, sched, refs) = stage(&[
        ("a.json", b"5\n{\"_corrupt_record\":1}\n"),
        ("b.json", b"5\n"),
    ]);
    let io = sched.context();
    let o = options(&serde_json::json!({
        "inferenceMaxPartitionBytes": "8",
        "inferenceOpenCostInBytes": "8",
    }));
    let schema = rt
        .block_on(JsonFormat.infer_schema(&io, &refs, &o))
        .map_err(|e| e.into_error("f.json"))
        .expect("schema");
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(schema.field(0).name(), "_corrupt_record");
    assert_eq!(
        schema.field(0).data_type(),
        &arrow_schema::DataType::Utf8View
    );
}

#[test]
fn failfast_names_a_top_level_timestamp_ntz() {
    // Under `spark.sql.timestampType=TIMESTAMP_NTZ` a top-level zone-less
    // timestamp text infers `TIMESTAMP_NTZ`, which FAILFAST names (Spark
    // 4.2.1 and 4.3.0 runs: `... but found "TIMESTAMP_NTZ".`).
    let o = options(&serde_json::json!({
        "mode": "FAILFAST",
        "inferTimestamp": "true",
        "spark.sql.timestampType": "TIMESTAMP_NTZ",
    }));
    let e = infer(b"\"2024-01-02T03:04:05\"\n", &o).expect_err("FAILFAST");
    assert_eq!(named(&e), "TIMESTAMP_NTZ");
}

/// A runtime of four threads, as the compute runtime is for a statement.
fn four_threads() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("runtime")
}

/// Inference over `refs` on a runtime of four threads (as the compute
/// runtime is for a statement), so partitions infer on its blocking threads
/// side by side.
fn infer_threaded(
    io: &crate::io::IoContext,
    refs: &[FileRef],
    o: &crate::options::FormatOptions,
) -> Result<arrow_schema::SchemaRef, KrishivError> {
    four_threads()
        .block_on(JsonFormat.infer_schema(io, refs, o))
        .map_err(|e| e.into_error("f.json"))
}

#[test]
fn partitions_inferred_together_widen_as_one_pass_does() {
    // 16 files: `a` turns into a double and `b` into a string only in late
    // files, and each file has a field of its own, so a lost partition would
    // change the schema. (Merging is order-independent; the order shows in
    // errors, below.)
    let files: Vec<(String, String)> = (0..16)
        .map(|f| {
            let mut text = String::new();
            for r in 0..200 {
                let a = if f == 11 && r == 7 { "1.5" } else { "1" };
                let b = if f == 15 && r == 199 { "\"x\"" } else { "2" };
                text.push_str(&format!("{{\"a\":{a},\"b\":{b},\"f{f}\":true}}\n"));
            }
            (format!("{f:02}.json"), text)
        })
        .collect();
    let staged: Vec<(&str, &[u8])> = files
        .iter()
        .map(|(n, t)| (n.as_str(), t.as_bytes()))
        .collect();
    let (_rt, sched, refs) = stage(&staged);
    let io = sched.context();
    let one = options(&serde_json::json!({
        "inferenceMaxPartitionBytes": "1000000000",
        "inferenceMinPartitionNum": "1",
    }));
    let many = options(&serde_json::json!({
        "inferenceMaxPartitionBytes": "512",
        "inferenceOpenCostInBytes": "1",
    }));
    let one = infer_threaded(&io, &refs, &one).expect("one partition");
    let many = infer_threaded(&io, &refs, &many).expect("many partitions");
    assert_eq!(one, many);
    let ty = |n: &str| many.field_with_name(n).expect("field").data_type().clone();
    assert_eq!(ty("a"), arrow_schema::DataType::Float64);
    assert_eq!(ty("b"), arrow_schema::DataType::Utf8View);
    assert_eq!(many.fields().len(), 18);
}

#[test]
fn the_error_is_that_of_the_first_failing_partition() {
    // Both bad files fail FAILFAST, naming different types; the one earlier
    // in partition order is reported however the partitions finish.
    let mut good = String::new();
    for _ in 0..5_000 {
        good.push_str("{\"a\":1}\n");
    }
    let mut slow = good.clone();
    slow.push_str("5\n");
    let (_rt, sched, refs) = stage(&[
        ("a.json", good.as_bytes()),
        ("b.json", slow.as_bytes()),
        ("c.json", b"\"s\"\n{\"a\":1}\n"),
    ]);
    let io = sched.context();
    let o = options(&serde_json::json!({
        "mode": "FAILFAST",
        "inferenceMaxPartitionBytes": "100000000",
        "inferenceOpenCostInBytes": "100000000",
    }));
    let e = infer_threaded(&io, &refs, &o).expect_err("FAILFAST");
    assert_eq!(named(&e), "BIGINT");
}

#[test]
fn inference_reserves_what_its_readers_hold() {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    let mut text = String::new();
    for r in 0..100_000 {
        text.push_str(&format!("{{\"a\":{r}}}\n"));
    }
    let (_rt, sched, refs) = stage(&[("a.json", text.as_bytes()), ("b.json", b"{\"a\":1}\n")]);
    let o = options(&serde_json::json!({}));
    let root = TreePool::new(&MemoryConfig::default());
    let query = root.child("q", None);
    let io = sched.context().with_memory(Arc::clone(&query));
    infer_threaded(&io, &refs, &o).expect("infer");
    assert_eq!(query.reserved(), 0, "everything is released");
    let tiny = TreePool::new(&MemoryConfig {
        limit: Some(1 << 10),
        ..MemoryConfig::default()
    });
    let io = sched.context().with_memory(tiny.child("q", None));
    let e = infer_threaded(&io, &refs, &o).expect_err("a 1 KiB pool cannot hold a chunk");
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory);
}

#[test]
fn several_partitions_infer_on_a_current_thread_runtime() {
    // The caller's only thread drives the reads while the blocking pool
    // infers: nothing may block that thread on a partition.
    let files: Vec<(String, String)> = (0..8)
        .map(|f| (format!("{f}.json"), format!("{{\"f{f}\":{f}}}\n")))
        .collect();
    let staged: Vec<(&str, &[u8])> = files
        .iter()
        .map(|(n, t)| (n.as_str(), t.as_bytes()))
        .collect();
    let (rt, sched, refs) = stage(&staged);
    let io = sched.context();
    let o = options(&serde_json::json!({
        "inferenceMaxPartitionBytes": "1",
        "inferenceOpenCostInBytes": "1",
    }));
    let schema = rt
        .block_on(JsonFormat.infer_schema(&io, &refs, &o))
        .expect("infer");
    assert_eq!(schema.fields().len(), 8);
}

/// A partition that asks for its file once, noting the thread that pushes it,
/// or panics.
struct Probe {
    ask: Option<FileRef>,
    pushed_on: Option<std::thread::ThreadId>,
    panics: bool,
}

impl InferPartition for Probe {
    type Shared = ();

    fn run(&mut self, (): &()) -> FormatResult<Run> {
        assert!(!self.panics, "probe panic");
        Ok(self.ask.take().map_or(Run::Done, |f| {
            let all = 0..f.size;
            Run::Read(f, all)
        }))
    }

    fn push(&mut self, _: &Range<u64>, _: &Bytes) -> FormatResult<()> {
        self.pushed_on = Some(std::thread::current().id());
        Ok(())
    }

    fn buffered_bytes(&self) -> usize {
        0
    }
}

#[test]
fn a_chunk_is_pushed_on_the_blocking_pool() {
    // A compressed chunk is inflated as it is pushed, so the push must not
    // run on the caller's task, which every partition shares.
    let (rt, sched, refs) = stage(&[("a", b"x")]);
    let probe = Probe {
        ask: refs.first().cloned(),
        pushed_on: None,
        panics: false,
    };
    let io = sched.context();
    let done = rt
        .block_on(infer_partition(&io, &Arc::new(()), probe))
        .expect("probe");
    let on = done.pushed_on.expect("pushed");
    assert_ne!(on, std::thread::current().id());
}

#[test]
fn a_panic_in_a_partition_is_an_error() {
    let (rt, sched, _) = stage(&[]);
    let probe = Probe {
        ask: None,
        pushed_on: None,
        panics: true,
    };
    let io = sched.context();
    let Err(e) = rt.block_on(infer_partition(&io, &Arc::new(()), probe)) else {
        panic!("the panic is lost");
    };
    let e = e.into_error("f.json").to_string();
    assert!(e.contains("schema inference failed"), "{e}");
}

#[test]
fn without_a_runtime_a_partition_runs_on_the_callers_thread() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};
    let sched = IoScheduler::new(IoConfig::default());
    let io = sched.context();
    let shared = Arc::new(());
    let probe = Probe {
        ask: None,
        pushed_on: None,
        panics: false,
    };
    let mut done = std::pin::pin!(infer_partition(&io, &shared, probe));
    let polled = done.as_mut().poll(&mut Context::from_waker(Waker::noop()));
    assert!(matches!(polled, Poll::Ready(Ok(_))));
}

/// Inference reserves what its readers hold, at the decompressed size, for
/// files read by lines and whole (`multiLine`): a few compressed bytes cannot
/// be held past the query's limit.
#[test]
fn inference_reserves_the_decompressed_bytes() {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    // One record of 4 MiB, so that either reader holds all of it.
    let file = format!("{{\"a\":\"{}\"}}\n", "x".repeat(4 << 20));
    let packed = zstd::bulk::compress(file.as_bytes(), 3).expect("compress");
    assert!(packed.len() < 64 << 10, "{}", packed.len());
    let (rt, sched, files) = stage(&[("f.json.zst", &packed)]);
    for multi_line in ["false", "true"] {
        let o = options(&serde_json::json!({"multiLine": multi_line}));
        let root = TreePool::new(&MemoryConfig::default());
        let query = root.child("q", None);
        let io = sched.context().with_memory(Arc::clone(&query));
        rt.block_on(JsonFormat.infer_schema(&io, &files, &o))
            .map_err(|e| e.into_error("f.json.zst"))
            .expect("infer");
        assert!(
            query.peak_reserved() >= file.len(),
            "multiLine {multi_line}: {}",
            query.peak_reserved()
        );
        assert_eq!(query.reserved(), 0, "everything is released");
        let tiny = TreePool::new(&MemoryConfig {
            limit: Some(1 << 20),
            ..MemoryConfig::default()
        });
        let io = sched.context().with_memory(tiny.child("q", None));
        let e = rt
            .block_on(JsonFormat.infer_schema(&io, &files, &o))
            .expect_err("a 1 MiB pool cannot hold the record")
            .into_error("f.json.zst");
        assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory);
    }
}

/// While a file read whole is decoded, its bytes and the text made of them are
/// both held, and both are reserved.
#[test]
fn multi_line_inference_reserves_the_bytes_and_the_text_together() {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    // Under one read, so the reader holds exactly the file.
    let file = format!("{{\"a\":\"{}\"}}\n", "x".repeat(512 << 10));
    let (rt, sched, files) = stage(&[("f.json", file.as_bytes())]);
    let o = options(&serde_json::json!({"multiLine": "true"}));
    let root = TreePool::new(&MemoryConfig::default());
    let query = root.child("q", None);
    let io = sched.context().with_memory(Arc::clone(&query));
    rt.block_on(JsonFormat.infer_schema(&io, &files, &o))
        .map_err(|e| e.into_error("f.json"))
        .expect("infer");
    assert!(
        query.peak_reserved() >= 2 * file.len(),
        "{}",
        query.peak_reserved()
    );
    assert_eq!(query.reserved(), 0, "everything is released");
}

/// A line's bytes, text and the raw text beside a marked text are reserved
/// before inference builds them (follow-up of #1140: a line reserved
/// nothing); a pool that holds the read bytes but not the line's text
/// refuses the inference.
#[test]
fn line_inference_reserves_a_line_before_it_is_built() {
    use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
    // Malformed UTF-8 without an `encoding`, past one read: the text with
    // its marks and the raw text are both built.
    let mut line = format!("{{\"a\":\"{}", "x".repeat(4 << 20)).into_bytes();
    line.extend_from_slice(b"\xFF\"}\n");
    let (rt, sched, files) = stage(&[("f.json", &line)]);
    let o = options(&serde_json::json!({}));
    let root = TreePool::new(&MemoryConfig::default());
    let query = root.child("q", None);
    let io = sched.context().with_memory(Arc::clone(&query));
    rt.block_on(JsonFormat.infer_schema(&io, &files, &o))
        .map_err(|e| e.into_error("f.json"))
        .expect("infer");
    // The reader's bytes, and the line with its text and raw text.
    assert!(
        query.peak_reserved() >= 4 * line.len(),
        "{}",
        query.peak_reserved()
    );
    assert_eq!(query.reserved(), 0, "everything is released");
    let tiny = TreePool::new(&MemoryConfig {
        limit: Some(3 * line.len()),
        ..MemoryConfig::default()
    });
    let io = sched.context().with_memory(tiny.child("q", None));
    let e = rt
        .block_on(JsonFormat.infer_schema(&io, &files, &o))
        .expect_err("the pool cannot hold the line's text")
        .into_error("f.json");
    assert_eq!(e.error_class(), ErrorClass::UnableToAcquireMemory);
}
