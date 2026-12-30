// SPDX-License-Identifier: Apache-2.0
//! Spill writers: a run's partition files written by several threads (X2b,
//! `sink/parts.rs`), the final phase's task runs written at once (X2b',
//! `sink/parallel.rs`), and the timing of run writes.

use super::*;

/// `spill_global` during `finalize` (an arbitration request after the last
/// driver combined) moves the merge to disk; the result is unchanged.
#[tokio::test]
async fn spill_global_during_finalize() {
    let (s, b) = grouped_input(30_000, 20_000);
    let expected = run_rows(single(&s, &b)).await;
    for rows_layout in [false, true] {
        let (_m, scope) = spill_dir();
        let mut sp = spec(&s, vec![0], grouped_aggs(&s));
        sp.spill = Some(scope);
        let agg = HashAggregate::new(sp).unwrap();
        let root = pool(1 << 30);
        let config = ExecConfig {
            agg_row_layout: rows_layout,
            ..ExecConfig::default()
        };
        let q = QueryContext::new(
            QueryId(9),
            WorkloadClass::Batch,
            config,
            root.child("q", None),
        );
        let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
        let ctx = |id, name| {
            let e = Arc::clone(&executor);
            TaskContext::new(Arc::clone(&q), e, SpillOwner::new(), OperatorId(id), name)
        };
        let sink_ctx = ctx(0, "agg");
        let g = Sink::global_state(&*agg, &sink_ctx).unwrap();
        for part in b.chunks(10) {
            let mut l = Sink::local_state(&*agg, &sink_ctx, &g).unwrap();
            for cols in part {
                let batch = Batch::new(RecordBatch::try_new(Arc::clone(&s), cols.clone()).unwrap());
                agg.sink(batch, &mut l, &g).unwrap();
            }
            agg.combine(l, &g).unwrap();
        }
        assert!(agg.spill_global(&g, 1, &sink_ctx).await.unwrap() > 0);
        assert_eq!(agg.spill_global(&g, 1, &sink_ctx).await.unwrap(), 0);
        // A run's write is timed (X2b' step 0).
        let m = Sink::extra_metrics(&*agg);
        let get = |name: &str| m.iter().find_map(|(k, v)| (k == name).then_some(v.clone()));
        assert!(
            matches!(get("spill_write_ns"), Some(crate::metrics::Metric::Count(n)) if n > 0),
            "{m:?}"
        );
        assert!(
            matches!(get("spill_write_max_ns"), Some(crate::metrics::Metric::Max(n)) if n > 0),
            "{m:?}"
        );
        // With room in the pool, the run's partition files were written by
        // several threads (`sink/parts.rs`); the result below is unchanged.
        if std::thread::available_parallelism().map_or(1, std::num::NonZero::get) > 1 {
            let writers = Sink::extra_metrics(&*agg)
                .into_iter()
                .find_map(|(k, v)| (k == "spill_writers").then_some(v));
            assert!(
                matches!(writers, Some(crate::metrics::Metric::Max(n)) if n > 1),
                "{writers:?}"
            );
        }
        agg.finalize(&g, &sink_ctx).await.unwrap();
        assert_eq!(agg.spill_global(&g, 1, &sink_ctx).await.unwrap(), 0);
        let src = ctx(1, "src").with_dependency(Arc::clone(&g));
        let sg = Source::global_state(&*agg, &src).unwrap();
        assert!(agg.max_parallelism(&sg) > 1, "a file per disk task");
        let mut sl = Source::local_state(&*agg, &src, &sg).unwrap();
        let mut out = Vec::new();
        while let Some(b) = agg.get_data(&mut sl, &sg).await.unwrap() {
            out.push(b);
        }
        assert_eq!(rows(&out), expected);
        assert!(agg.metrics().spill_runs >= 2);
        drop((sl, sg, src, g, sink_ctx));
        assert_eq!(root.reserved(), 0);
    }
}

/// Under a core limit (`krishiv.query.maxCores`) a run's extra writers start
/// only on cores the query has free beside the calling thread's: none at one
/// core, one at two. The result is unchanged.
#[tokio::test]
async fn extra_writers_stay_within_the_core_limit() {
    if std::thread::available_parallelism().map_or(1, std::num::NonZero::get) < 3 {
        return;
    }
    let (s, b) = grouped_input(30_000, 20_000);
    let expected = run_rows(single(&s, &b)).await;
    // `spill_writers` is reported only above one.
    for (cores, writers) in [(1, 0), (2, 2)] {
        let (_m, scope) = spill_dir();
        let mut sp = spec(&s, vec![0], grouped_aggs(&s));
        sp.spill = Some(scope);
        let agg = HashAggregate::new(sp).unwrap();
        let root = pool(1 << 30);
        let config = ExecConfig {
            max_cores: Some(cores),
            ..ExecConfig::default()
        };
        let q = QueryContext::new(
            QueryId(4_400),
            WorkloadClass::Batch,
            config,
            root.child("q", None),
        );
        let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
        // The closure that spills holds a core, as on every executor a query runs on.
        let executor = crate::cores::for_query(&executor, &q);
        let ctx = |id, name| {
            let e = Arc::clone(&executor);
            TaskContext::new(Arc::clone(&q), e, SpillOwner::new(), OperatorId(id), name)
        };
        let sink_ctx = ctx(0, "agg");
        let g = Sink::global_state(&*agg, &sink_ctx).unwrap();
        for part in b.chunks(10) {
            let mut l = Sink::local_state(&*agg, &sink_ctx, &g).unwrap();
            for cols in part {
                let batch = Batch::new(RecordBatch::try_new(Arc::clone(&s), cols.clone()).unwrap());
                agg.sink(batch, &mut l, &g).unwrap();
            }
            agg.combine(l, &g).unwrap();
        }
        assert!(agg.spill_global(&g, 1, &sink_ctx).await.unwrap() > 0);
        assert_eq!(sink_metric(&agg, "spill_writers"), writers, "{cores} cores");
        agg.finalize(&g, &sink_ctx).await.unwrap();
        let src = ctx(1, "src").with_dependency(Arc::clone(&g));
        let sg = Source::global_state(&*agg, &src).unwrap();
        let mut sl = Source::local_state(&*agg, &src, &sg).unwrap();
        let mut out = Vec::new();
        while let Some(b) = agg.get_data(&mut sl, &sg).await.unwrap() {
            out.push(b);
        }
        assert_eq!(rows(&out), expected, "{cores} cores");
        drop((sl, sg, src, g, sink_ctx));
        assert_eq!(root.reserved(), 0);
    }
}

/// Spill files under `dir`, at any depth (not the manager's lock file).
fn files_under(dir: &std::path::Path) -> usize {
    std::fs::read_dir(dir).map_or(0, |entries| {
        entries
            .filter_map(std::result::Result::ok)
            .map(|e| {
                let path = e.path();
                if path.is_dir() {
                    files_under(&path)
                } else {
                    usize::from(path.extension().is_some_and(|x| x == "spill"))
                }
            })
            .sum()
    })
}

/// A run's extra writers that hand back their partition (review M3 of
/// X2b: the pool refused their scratch) leave it to the calling thread,
/// which writes it after the others: one file per non-empty partition (no
/// partition written twice, no file left behind), the same result, and
/// nothing reserved after the query. Every extra writer hands back its
/// first partition, or only two of them do and the others write theirs.
#[tokio::test]
async fn handed_back_partitions_are_written_by_the_calling_thread() {
    if std::thread::available_parallelism().map_or(1, std::num::NonZero::get) < 2 {
        return;
    }
    let (s, b) = grouped_input(30_000, 20_000);
    let expected = run_rows(single(&s, &b)).await;
    let mut id = 4_200;
    for handbacks_asked in [usize::MAX, 2] {
        for rows_layout in [false, true] {
            id += 1;
            let query = QueryId(id);
            super::super::sink::HANDBACKS
                .lock()
                .unwrap()
                .push((query, handbacks_asked));
            let (m, scope) = spill_dir();
            let mut sp = spec(&s, vec![0], grouped_aggs(&s));
            sp.spill = Some(scope);
            let agg = HashAggregate::new(sp).unwrap();
            let root = pool(1 << 30);
            let config = ExecConfig {
                agg_row_layout: rows_layout,
                ..ExecConfig::default()
            };
            let q = QueryContext::new(query, WorkloadClass::Batch, config, root.child("q", None));
            let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
            let ctx = |id, name| {
                let e = Arc::clone(&executor);
                TaskContext::new(Arc::clone(&q), e, SpillOwner::new(), OperatorId(id), name)
            };
            let sink_ctx = ctx(0, "agg");
            let g = Sink::global_state(&*agg, &sink_ctx).unwrap();
            for part in b.chunks(10) {
                let mut l = Sink::local_state(&*agg, &sink_ctx, &g).unwrap();
                for cols in part {
                    let batch =
                        Batch::new(RecordBatch::try_new(Arc::clone(&s), cols.clone()).unwrap());
                    agg.sink(batch, &mut l, &g).unwrap();
                }
                agg.combine(l, &g).unwrap();
            }
            assert!(agg.spill_global(&g, 1, &sink_ctx).await.unwrap() > 0);
            let metric = |name: &str| {
                Sink::extra_metrics(&*agg)
                    .into_iter()
                    .find_map(|(k, v)| (k == name).then_some(v))
            };
            let crate::metrics::Metric::Max(writers) = metric("spill_writers").unwrap() else {
                panic!("spill_writers is a maximum");
            };
            assert!(writers > 1, "extra writers started: {writers}");
            // On Windows threads start slowly enough that no extra writer may ever get a partition:
            // the metric is then absent (zero handbacks), and the checks below still hold.
            let handbacks = match metric("spill_handbacks") {
                Some(crate::metrics::Metric::Count(n)) => n,
                None if cfg!(windows) => 0,
                other => panic!(
                    "asked {handbacks_asked}, rows {rows_layout}: spill_handbacks {other:?}, {writers} writers, {:?}",
                    agg.metrics()
                ),
            };
            // A started extra writer hands back one partition only when it got one
            // to write: with fewer runs than writers (slow thread start, as on
            // Windows) some start after the queue is empty. So at least one hands
            // back, and no more than the ask or one per extra writer of each run.
            let runs = agg.metrics().spill_runs;
            let most = if handbacks_asked == 2 {
                2
            } else {
                runs * (writers - 1)
            };
            let fewest = u64::from(!cfg!(windows));
            assert!(
                (fewest..=most).contains(&handbacks),
                "{handbacks} handbacks, {writers} writers, {runs} runs"
            );
            let written = agg.metrics().spill_files;
            assert_eq!(
                files_under(m._dir.path()),
                usize::try_from(written).unwrap(),
                "one file per partition written, none left over"
            );
            agg.finalize(&g, &sink_ctx).await.unwrap();
            let src = ctx(1, "src").with_dependency(Arc::clone(&g));
            let sg = Source::global_state(&*agg, &src).unwrap();
            let mut sl = Source::local_state(&*agg, &src, &sg).unwrap();
            let mut out = Vec::new();
            while let Some(b) = agg.get_data(&mut sl, &sg).await.unwrap() {
                out.push(b);
            }
            assert_eq!(
                rows(&out),
                expected,
                "asked {handbacks_asked}, rows {rows_layout}"
            );
            drop((sl, sg, src, g, sink_ctx));
            assert_eq!(root.reserved(), 0);
        }
    }
}

/// X2b' (design P2-X2 §11.3): when the final phase spills with tasks left,
/// their runs are written by several threads, in the tasks' order; a
/// writer the pool refuses scratch part-way through a run (here: its
/// second file) puts its task back with the files it finished, and the
/// next writer resumes it. The result, `collect_list`'s order included, is
/// the in-memory final phase's, with or without hand-backs; resumed runs
/// write no file twice and lose none (as many files as without); nothing
/// stays reserved.
#[tokio::test]
async fn final_phase_runs_are_written_at_once() {
    // Extra writers take places among the process's (`LIVE_HELPERS`): the
    // test assumes nextest's process per test, where no other spill holds them.
    if std::thread::available_parallelism().map_or(1, std::num::NonZero::get) < 2 {
        return;
    }
    let (s, b) = grouped_input(200_000, 90_000);
    let mode = rowtable::Mode::Fixed { limit: 5_000 };
    let mut aggs = grouped_aggs(&s);
    aggs.push(agg(&AggregateFunction::CollectList, 1, &s));
    let in_memory = HashAggregate::with_row_mode(spec(&s, vec![0], aggs.clone()), mode).unwrap();
    let expected = by_hand(&in_memory, &s, &b, 3).await.rows;
    assert_eq!(sink_metric(&in_memory, "row_final_spills"), 0);
    // Level 0 at main's width and 64 wide (design 0.4-agg-disk-overpartition
    // §3: the final phase's runs and the spill-everything path follow it).
    let mut by_bits = Vec::new();
    for bits in [3, 6] {
        let mut files = None;
        for handbacks in [0, 1, usize::MAX] {
            // `by_hand` runs query 6.
            {
                let mut asked = super::super::sink::HANDBACKS.lock().unwrap();
                asked.retain(|(q, _)| *q != QueryId(6));
                if handbacks > 0 {
                    asked.push((QueryId(6), handbacks));
                }
            }
            let (_m, scope) = spill_dir();
            let mut sp = spec(&s, vec![0], aggs.clone());
            sp.spill = Some(scope);
            // No task gets memory: everything spills at once.
            let agg = HashAggregate::with_final_stall(sp, mode, 0)
                .unwrap()
                .with_spill_bits(bits);
            let got = by_hand(&agg, &s, &b, 3).await;
            assert_eq!(got.rows, expected, "{bits} bits, handbacks {handbacks}");
            assert_eq!(sink_metric(&agg, "row_final_spills"), 1);
            let tasks = sink_metric(&agg, "row_final_tasks");
            assert!(tasks > 2, "{tasks} tasks");
            assert!(
                sink_metric(&agg, "spill_writers") > 1,
                "{bits} bits, handbacks {handbacks}"
            );
            let helper_runs = sink_metric(&agg, "spill_helper_runs");
            let back = sink_metric(&agg, "spill_handbacks");
            // The hand-back cases assume an extra writer takes a task before the
            // calling thread has taken them all: helpers start after the first
            // run with `tasks > 2` runs left, and each run takes far longer than
            // a thread start.
            match handbacks {
                0 => assert_eq!(back, 0),
                // One extra writer is refused its second file: its task goes
                // back with the first and another writer resumes it.
                1 => assert_eq!(back, 1),
                // Every extra writer is refused its second file: only a task of
                // one partition file can be finished by one; the calling thread
                // resumes the others.
                _ => {
                    assert!(back >= 1, "{back}");
                    assert!(helper_runs < tasks, "{helper_runs} of {tasks}");
                }
            }
            // Files: hand-backs neither drop nor repeat any. (Not bytes: the
            // disk phase's output files batch differently with the memory
            // left, which depends on how many writers ran.)
            let written = agg.metrics().spill_files;
            assert_eq!(
                *files.get_or_insert(written),
                written,
                "{bits} bits, handbacks {handbacks}"
            );
        }
        by_bits.extend(files);
    }
    // 64-wide runs write more files than 8-wide ones.
    assert!(by_bits[1] > by_bits[0], "files by width {by_bits:?}");
    super::super::sink::HANDBACKS
        .lock()
        .unwrap()
        .retain(|(q, _)| *q != QueryId(6));
}

/// Sinks `b` with `drivers` drivers of query `query` into `agg` (row tables),
/// then runs the final phase (`finalize`) or one `spill_global`, which must
/// fail; returns its error and what the pool still holds once the query's
/// states are dropped.
async fn failing_step(
    agg: &Arc<HashAggregate>,
    s: &SchemaRef,
    b: &[Vec<ArrayRef>],
    drivers: usize,
    query: u64,
    finalize: bool,
) -> (krishiv_common::error::KrishivError, usize) {
    let root = pool(1 << 30);
    let config = ExecConfig {
        agg_row_layout: true,
        ..ExecConfig::default()
    };
    let q = QueryContext::new(
        QueryId(query),
        WorkloadClass::Batch,
        config,
        root.child("q", None),
    );
    let executor: Arc<dyn Executor> = TokioExecutor::deterministic(1).unwrap();
    let ctx = |id, name| {
        let e = Arc::clone(&executor);
        TaskContext::new(Arc::clone(&q), e, SpillOwner::new(), OperatorId(id), name)
    };
    let sink_ctx = ctx(0, "agg");
    let g = Sink::global_state(&**agg, &sink_ctx).unwrap();
    for part in b.chunks(b.len().div_ceil(drivers)) {
        let mut l = Sink::local_state(&**agg, &sink_ctx, &g).unwrap();
        for cols in part {
            let batch = Batch::new(RecordBatch::try_new(Arc::clone(s), cols.clone()).unwrap());
            agg.sink(batch, &mut l, &g).unwrap();
        }
        agg.combine(l, &g).unwrap();
    }
    let e = if finalize {
        let final_ctx = ctx(0, "agg");
        let e = agg.finalize(&g, &final_ctx).await.unwrap_err();
        drop(final_ctx);
        e
    } else {
        agg.spill_global(&g, 1, &sink_ctx).await.unwrap_err()
    };
    drop((g, sink_ctx, q));
    (e, root.reserved())
}

/// A spill directory over its cap fails the final phase's parallel writes
/// (the calling thread's and the extra writers'): the query fails with the
/// cap's error, the other writers stop, and no memory or spill file stays.
#[tokio::test]
async fn a_failed_final_phase_run_fails_the_query() {
    let (s, b) = grouped_input(200_000, 90_000);
    let (spill, scope) = spill_dir_capped(256 << 10);
    let mut sp = spec(&s, vec![0], grouped_aggs(&s));
    sp.spill = Some(scope);
    let mode = rowtable::Mode::Fixed { limit: 5_000 };
    let agg = HashAggregate::with_final_stall(sp, mode, 0).unwrap();
    let (e, reserved) = failing_step(&agg, &s, &b, 3, 4_301, true).await;
    assert_eq!(e.error_class(), ErrorClass::KrishivSpillCapExceeded, "{e}");
    assert_eq!(reserved, 0);
    drop(agg);
    assert_eq!(spill.manager.used_bytes(), 0, "spill files left");
}

/// The same for one run's partition files written by several threads
/// (`write_parts`, X2b): a spill request with room in the pool starts
/// extra writers, the cap fails one of them, and the spill fails whole.
#[tokio::test]
async fn a_failed_partition_write_fails_the_spill() {
    if std::thread::available_parallelism().map_or(1, std::num::NonZero::get) < 2 {
        return;
    }
    let (s, b) = grouped_input(30_000, 20_000);
    let (spill, scope) = spill_dir_capped(64 << 10);
    let mut sp = spec(&s, vec![0], grouped_aggs(&s));
    sp.spill = Some(scope);
    let agg = HashAggregate::new(sp).unwrap();
    let (e, reserved) = failing_step(&agg, &s, &b, 3_000, 4_302, false).await;
    assert_eq!(e.error_class(), ErrorClass::KrishivSpillCapExceeded, "{e}");
    // Extra writers started, so the failure ran through their path.
    assert!(
        sink_metric(&agg, "spill_writers") > 1,
        "no extra writer started"
    );
    assert_eq!(reserved, 0);
    drop(agg);
    assert_eq!(spill.manager.used_bytes(), 0, "spill files left");
}

/// An extra writer whose thread panics fails the query with the panic's
/// message (not another writer's "stopped"), and leaves nothing reserved.
#[tokio::test]
async fn a_panicking_extra_writer_fails_the_query_with_its_message() {
    if std::thread::available_parallelism().map_or(1, std::num::NonZero::get) < 2 {
        return;
    }
    let (s, b) = grouped_input(200_000, 90_000);
    let query = QueryId(4_303);
    super::super::sink::PANICS.lock().unwrap().push(query);
    let (_m, scope) = spill_dir();
    let mut sp = spec(&s, vec![0], grouped_aggs(&s));
    sp.spill = Some(scope);
    let mode = rowtable::Mode::Fixed { limit: 5_000 };
    let agg = HashAggregate::with_final_stall(sp, mode, 0).unwrap();
    let (e, reserved) = failing_step(&agg, &s, &b, 3, query.0, true).await;
    super::super::sink::PANICS
        .lock()
        .unwrap()
        .retain(|q| *q != query);
    let text = e.to_string();
    assert!(
        text.contains("a spill writer thread panicked: a test panic in a spill writer"),
        "{text}"
    );
    assert_eq!(reserved, 0);
}

#[test]
fn a_writer_panic_names_its_payload() {
    let text = |p: Box<dyn std::any::Any + Send>| {
        super::super::sink::writer_panicked(p.as_ref()).to_string()
    };
    assert!(text(Box::new("a str")).contains("panicked: a str"));
    assert!(text(Box::new(String::from("a string"))).contains("panicked: a string"));
    assert!(text(Box::new(7_u8)).contains("panicked: "));
}
