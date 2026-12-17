// SPDX-License-Identifier: Apache-2.0
//! Object-store requests per statement: how many HEADs a read of a file costs, cold and hot.

use std::sync::Arc;

use futures::FutureExt;
use futures::executor::block_on;
use krishiv_io::io::{FaultStore, GetRecord};
use krishiv_io::{SettledLocalFileSystem, StoreId};
use object_store::ObjectStore;

use super::{LOCAL_STORE, Session};

fn counted(s: &Session) -> Arc<FaultStore> {
    let store = FaultStore::new(Arc::new(SettledLocalFileSystem::new()) as Arc<dyn ObjectStore>);
    s.state.runtime.io.register_whole_listing_store(
        StoreId::new(LOCAL_STORE),
        Arc::clone(&store) as Arc<dyn ObjectStore>,
    );
    store
}

fn run(s: &Session, sql: &str) {
    block_on(async { s.sql(sql).await?.collect().await }).unwrap();
}

fn heads(log: &[GetRecord]) -> Vec<String> {
    log.iter()
        .filter(|r| r.head)
        .map(|r| r.path.to_string())
        .collect()
}

fn part_file(dir: &std::path::Path) -> String {
    let file = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .find(|p| p.extension().is_some_and(|x| x == "parquet"))
        .unwrap();
    file.to_str().unwrap().to_owned()
}

#[test]
fn a_named_file_is_asked_for_its_metadata_once_per_statement() {
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("t");
    run(
        &s,
        &format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING parquet \
             SELECT CAST(id % 5 AS STRING) AS k, id AS v FROM range(1000)",
            out.display()
        ),
    );
    let file = part_file(&out);
    let store = counted(&s);
    for round in ["cold", "hot"] {
        run(
            &s,
            &format!("SELECT k, sum(v) FROM parquet.`{file}` WHERE k = '3' GROUP BY k"),
        );
        let log = store.take_get_log();
        let heads = heads(&log);
        assert!(heads.len() <= 1, "{round}: {heads:?}");
    }
}

/// A frame's first run takes the listing its analysis made; every later run (the third as well as the
/// second) lists the files again, so it sees files written since.
#[test]
fn only_a_frames_later_runs_list_its_files_again() {
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("t");
    let write = |n: i64| {
        let staged = dir.path().join(format!("s{n}"));
        run(
            &s,
            &format!(
                "INSERT OVERWRITE DIRECTORY '{}' USING parquet SELECT id AS v FROM range(0, {n}, 1, 1)",
                staged.display()
            ),
        );
        let file = part_file(&staged);
        std::fs::create_dir_all(&out).unwrap();
        std::fs::rename(&file, out.join(format!("part-{n}.parquet"))).unwrap();
    };
    write(10);
    let store = counted(&s);
    let df = block_on(s.sql(&format!("SELECT count(*) FROM parquet.`{}`", out.display()))).unwrap();
    // Listings and metadata asks so far: what a listing of the directory costs. Both counts are
    // totals since the store was counted (the get log is drained, so its HEADs are summed here):
    // the analysis's own HEADs (a `count(*)` answered from the footers reads them when planned)
    // never make a later run look like a listing.
    let heads = std::cell::Cell::new(0_u64);
    let lists = |store: &FaultStore| {
        heads.set(heads.get() + store.take_get_log().iter().filter(|r| r.head).count() as u64);
        store.stats().lists + heads.get()
    };
    let after_sql = lists(&store);
    let count = |df: &crate::DataFrame| {
        let b = block_on(df.collect()).unwrap();
        arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(b[0].column(0))
            .value(0)
    };
    assert_eq!(count(&df), 10);
    assert_eq!(lists(&store), after_sql, "the first run listed again");
    write(5);
    let before = lists(&store);
    assert_eq!(count(&df), 15);
    assert!(lists(&store) > before, "a later run did not list again");
    // The second run's own analysis is spent too: the third lists again and sees a file added
    // since.
    write(3);
    let before = lists(&store);
    assert_eq!(count(&df), 18);
    assert!(lists(&store) > before, "the third run did not list again");
}

/// `system.queries.bytes_read` holds every byte the statement read from the store, its analysis'
/// and planning's reads (the footer, schema inference) included.
#[test]
fn bytes_read_counts_the_reads_before_the_run() {
    let s = Session::new().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("t");
    run(
        &s,
        &format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING parquet \
             SELECT CAST(id % 5 AS STRING) AS k, id AS v FROM range(0, 1000, 1, 1)",
            out.display()
        ),
    );
    let file = part_file(&out);
    let store = counted(&s);
    run(
        &s,
        &format!("SELECT /* bytes-marker */ k, sum(v) FROM parquet.`{file}` GROUP BY k"),
    );
    // The bytes of the ranges read (the stats' byte count also counts a HEAD as the object's size).
    let served: u64 = store
        .take_get_log()
        .iter()
        .filter_map(|r| match &r.range {
            Some(object_store::GetRange::Bounded(b)) if !r.head => Some(b.end - b.start),
            _ => None,
        })
        .sum();
    assert!(served > 0);
    let batches = block_on(async {
        s.sql(
            "SELECT bytes_read FROM system.queries \
             WHERE query_text LIKE '%bytes-marker%' AND query_text NOT LIKE '%system.queries%'",
        )
        .await?
        .collect()
        .await
    })
    .unwrap();
    let read = arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(
        batches[0].column(0),
    )
    .value(0);
    assert_eq!(u64::try_from(read).unwrap(), served);
}

/// The bounded ranges of the GETs in `log`, in order.
fn ranges(log: &[GetRecord]) -> Vec<std::ops::Range<u64>> {
    log.iter()
        .filter(|r| !r.head)
        .map(|r| match &r.range {
            Some(object_store::GetRange::Bounded(b)) => b.clone(),
            other => panic!("a GET without a bounded range: {other:?}: {log:?}"),
        })
        .collect()
}

/// The distinct-value sample of a compared column reads its column chunk while the statement is planned;
/// the scan takes those bytes instead of reading the chunk again.
#[test]
fn a_sampled_column_chunk_is_read_once_per_statement() {
    // A footer read smaller than the file, so the column chunks are not inside the tail read.
    let s = Session::builder()
        .config("krishiv.io.footerReadBytes", "64")
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("t");
    run(
        &s,
        &format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING parquet \
             SELECT CAST(id % 5 AS STRING) AS k, id AS v FROM range(0, 1000, 1, 1)",
            out.display()
        ),
    );
    let file = part_file(&out);
    let store = counted(&s);
    let sql = format!("SELECT k, sum(v) FROM parquet.`{file}` WHERE k = '3' GROUP BY k");
    let rows = block_on(async { s.sql(&sql).await?.collect().await }).unwrap();
    // `k = '3'` holds for v = 3, 8, .., 998: 200 values of mean 500.5.
    let got: Vec<(String, i64)> = rows
        .iter()
        .flat_map(|b| {
            let k = arrow_cast::cast(b.column(0), &arrow_schema::DataType::Utf8).unwrap();
            let k = arrow_array::cast::AsArray::as_string::<i32>(&k).clone();
            let sum = arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(
                b.column(1),
            )
            .clone();
            (0..b.num_rows()).map(move |i| (k.value(i).to_owned(), sum.value(i)))
        })
        .collect();
    assert_eq!(got, [("3".to_owned(), 100_100)]);
    let read = ranges(&store.take_get_log());
    for (i, a) in read.iter().enumerate() {
        for b in &read[i + 1..] {
            assert!(
                a.end <= b.start || b.end <= a.start,
                "{a:?} and {b:?} overlap: {read:?}"
            );
        }
    }
    // The sample was taken (else the test proves nothing): EXPLAIN COST names it.
    let notes =
        block_on(async { s.sql(&format!("EXPLAIN COST {sql}")).await?.collect().await }).unwrap();
    let text = format!("{:?}", notes[0].column(0));
    assert!(text.contains("Distinct-Value Samples"), "{text}");
}

/// A session over a Parquet file whose compared column `k` is sampled when a plan is made
/// (column chunks outside the footer's tail read), and the file's path.
fn sampled_table() -> (Session, tempfile::TempDir, String) {
    sampled_table_in(Session::builder())
}

/// As [`sampled_table`], in the session `builder` builds.
fn sampled_table_in(builder: crate::SessionBuilder) -> (Session, tempfile::TempDir, String) {
    let s = builder
        .config("krishiv.io.footerReadBytes", "64")
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("t");
    run(
        &s,
        &format!(
            "INSERT OVERWRITE DIRECTORY '{}' USING parquet \
             SELECT CAST(id % 5 AS STRING) AS k, id AS v FROM range(0, 1000, 1, 1)",
            out.display()
        ),
    );
    let file = part_file(&out);
    (s, dir, file)
}

/// The bytes the session's pool holds for samples' reads kept for a scan.
fn held(s: &Session) -> usize {
    s.state
        .memory
        .snapshot()
        .entries
        .iter()
        .filter(|e| e.is_consumer && e.path.ends_with("ndv sample held"))
        .map(|e| e.reserved)
        .sum()
}

fn rows(batches: &[arrow_array::RecordBatch]) -> usize {
    batches.iter().map(arrow_array::RecordBatch::num_rows).sum()
}

/// A plan only shown keeps none of its sample's reads: the frame that keeps its analysis holds no
/// memory, and a later run of the frame still reads its rows.
#[test]
fn an_explained_frame_holds_no_sample_reads() {
    let (s, _dir, file) = sampled_table();
    let df = block_on(s.sql(&format!(
        "SELECT k, sum(v) FROM parquet.`{file}` WHERE k = '3' GROUP BY k"
    )))
    .unwrap();
    let text = block_on(df.explain(crate::ExplainMode::Cost)).unwrap();
    assert!(text.contains("Distinct-Value Samples"), "{text}");
    assert_eq!(held(&s), 0, "the shown plan held its sample's reads");
    assert_eq!(rows(&block_on(df.collect()).unwrap()), 1);
    assert_eq!(held(&s), 0);
}

/// A frame that ran keeps its analysis but none of its sample's reads: its query took them or
/// cleared them when it ended. (A scan optimized away after the sample, which no source takes,
/// is `krishiv-exec`'s `sample_reads::the_query_end_clears_what_no_source_took`.)
#[test]
fn a_frame_that_ran_holds_no_sample_reads() {
    let (s, _dir, file) = sampled_table();
    let df = block_on(s.sql(&format!(
        "SELECT k, sum(v) FROM parquet.`{file}` WHERE k = '3' GROUP BY k"
    )))
    .unwrap();
    assert_eq!(rows(&block_on(df.collect()).unwrap()), 1);
    assert_eq!(held(&s), 0, "held reads outlived the statement");
    assert_eq!(rows(&block_on(df.collect()).unwrap()), 1);
    assert_eq!(held(&s), 0);
}

/// Refuses every query while `refuse` is set, and never answers while `wait` is.
#[derive(Debug, Default)]
struct Gate {
    refuse: std::sync::atomic::AtomicBool,
    wait: std::sync::atomic::AtomicBool,
}

impl crate::AdmissionController for Gate {
    fn admit<'a>(
        &'a self,
        _: &'a crate::QueryRequest,
    ) -> futures::future::BoxFuture<'a, Result<crate::Permit, krishiv_common::error::KrishivError>>
    {
        Box::pin(async move {
            if self.wait.load(std::sync::atomic::Ordering::SeqCst) {
                futures::future::pending::<()>().await;
            }
            if self.refuse.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(krishiv_common::error::InternalError {
                    message: "refused".to_owned(),
                }
                .into());
            }
            Ok(crate::Permit::unlimited())
        })
    }
}

/// Waits until `done`, at most ten seconds.
fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let end = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !done() {
        assert!(std::time::Instant::now() < end, "never: {what}");
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

/// A run whose admission is refused, or cancelled while it waits, leaves none of its planning's
/// sample reads held, though its frame is kept.
#[test]
fn a_run_that_is_not_admitted_holds_no_sample_reads() {
    use std::sync::atomic::Ordering::SeqCst;
    let gate = Arc::new(Gate::default());
    let (s, dir, file) = sampled_table_in(
        Session::builder()
            .admission_controller(Arc::clone(&gate) as Arc<dyn crate::AdmissionController>),
    );
    let df = block_on(s.sql(&format!(
        "SELECT k, sum(v) FROM parquet.`{file}` WHERE k = '3' GROUP BY k"
    )))
    .unwrap();
    gate.refuse.store(true, SeqCst);
    block_on(df.collect()).unwrap_err();
    assert_eq!(held(&s), 0, "a refused run held its sample's reads");
    gate.refuse.store(false, SeqCst);

    // Another file: the first's sample is cached, so it reads nothing again.
    let other = dir.path().join("other.parquet");
    std::fs::copy(&file, &other).unwrap();
    gate.wait.store(true, SeqCst);
    let df = block_on(s.sql(&format!(
        "SELECT k, sum(v) FROM parquet.`{}` WHERE k = '3' GROUP BY k",
        other.display()
    )))
    .unwrap();
    let mut run = Box::pin(df.collect());
    wait_until("the planning holds its sample's reads", || {
        assert!((&mut run).now_or_never().is_none(), "the run waits");
        held(&s) > 0
    });
    drop(run);
    wait_until("the cancelled run lets them go", || held(&s) == 0);
    gate.wait.store(false, SeqCst);
    assert_eq!(rows(&block_on(df.collect()).unwrap()), 1);
    assert_eq!(held(&s), 0);
}

/// A planning cancelled while it samples its second table holds nothing of the first's.
#[test]
fn a_cancelled_planning_holds_no_sample_reads() {
    let (s, dir, file) = sampled_table();
    let other = dir.path().join("other.parquet");
    std::fs::copy(&file, &other).unwrap();
    let store = counted(&s);
    let df = block_on(s.sql(&format!(
        "SELECT count(*) FROM parquet.`{file}` a JOIN parquet.`{}` b ON a.v = b.v \
         WHERE a.k = '3' AND b.k = '3'",
        other.display()
    )))
    .unwrap();
    // Long enough for the first table's hold to be seen before the second's sample ends.
    store.set_latency(std::time::Duration::from_millis(200));
    let mut run = Box::pin(df.collect());
    wait_until("the first table's reads are held", || {
        assert!((&mut run).now_or_never().is_none(), "the run goes on");
        held(&s) > 0
    });
    drop(run);
    wait_until("the cancelled planning lets them go", || held(&s) == 0);
    store.set_latency(std::time::Duration::ZERO);
    assert_eq!(rows(&block_on(df.collect()).unwrap()), 1);
    assert_eq!(held(&s), 0);
}
