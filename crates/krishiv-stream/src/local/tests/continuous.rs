// SPDX-License-Identifier: Apache-2.0
//! Tests of a continuous run in one process: the tasks start with the units the continuous loop
//! planned over the same [`LocalIo`], and read until each epoch's barrier.

use super::*;
use crate::coordinator::cadence::{self, Cadence};
use crate::coordinator::continuous::ContinuousLoop;
use crate::record::{EpochCut, cut_path, decode_record, record_path};

/// Every epoch is a checkpoint, as in a run of a real-time trigger.
fn cadence() -> Cadence {
    let every = Duration::from_millis(20);
    let conf = BTreeMap::new();
    Cadence {
        epoch_interval: every,
        epoch_ceiling: every,
        checkpoint_interval: Duration::ZERO,
        commit_every: 1,
        ..Cadence::from_conf(&conf, cadence::Profile::Continuous).unwrap()
    }
}

pub(super) fn loop_of(io: &LocalIo, config: LoopConfig) -> ContinuousLoop<'_> {
    let watermarks = WatermarkTracker::continuous([]);
    ContinuousLoop::new(io, io, config, &cadence(), watermarks, EpochId::FIRST)
}

fn continuous_loop(io: &LocalIo) -> ContinuousLoop<'_> {
    let tasks = vec![task_id(0), task_id(1)];
    loop_of(
        io,
        loop_config(&[SourceId(0)], tasks, Vec::new(), BTreeMap::new()),
    )
}

fn memory_sink(tables: &MemoryTables) -> Arc<dyn StreamSink> {
    Arc::new(MemorySink::open(tables, "t", sink_id(), OutputMode::Append, None).unwrap())
}

#[tokio::test]
async fn rows_reach_the_sink_while_the_tasks_keep_reading() {
    let setup = Setup::new();
    let tables = MemoryTables::new();
    let io = setup
        .query(memory_sink(&tables))
        .prepare_continuous()
        .unwrap();
    let mut run = continuous_loop(&io);
    let start = run.start(&Offsets::new(), 1_000).await.unwrap().unwrap();
    assert_eq!(start.units.len(), 2, "each task has an entry");
    io.launch(start).unwrap();

    let (outcome, ()) = tokio::join!(run.run(), async {
        setup.source.add(rows(&[1, 2, 3])).unwrap();
        until("the first rows", || values(&tables.rows("t")).len() == 3).await;
        assert_eq!(values(&tables.rows("t")), [1, 2, 3]);
        setup.source.add(rows(&[4])).unwrap();
        until("the later row", || values(&tables.rows("t")).len() == 4).await;
        io.canceller().stop();
    });
    assert_eq!(outcome.unwrap(), EpochOutcome::Stopped);
    assert_eq!(values(&tables.rows("t")), [1, 2, 3, 4]);

    io.end_tasks();
    assert!(run.wait_for_close().await);

    // Every epoch is a checkpoint, and its manifest holds the positions of its cut.
    let mut epochs = 0;
    while setup.store.get(&manifest_path(epochs)).is_some() {
        let epoch = EpochId(epochs);
        let cut = setup.store.get(&cut_path(epoch)).unwrap();
        let cut = EpochCut::decode(epoch, &cut).unwrap().body;
        let manifest = manifest(&setup, epochs);
        assert_eq!(manifest.epoch, epoch);
        assert_eq!(manifest.source_offsets, cut.positions);
        let record = setup.store.get(&record_path(epoch)).unwrap();
        let record = decode_record(epoch, &record).unwrap().body;
        assert_eq!(record.profile, ProfileKind::Continuous);
        assert_eq!(record.end_offsets, None);
        epochs += 1;
    }
    assert!(epochs >= 2, "only {epochs} epochs ran");
}

/// The second task has no split: its `foreach` writer is never opened, in any epoch.
#[tokio::test]
async fn a_task_without_a_split_opens_no_foreach_writer() {
    let setup = Setup::new();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&calls);
    let sink = ForeachSink::new(
        sink_id(),
        Arc::new(move || Box::new(Calls(Arc::clone(&seen)))),
    );
    let io = setup.query(Arc::new(sink)).prepare_continuous().unwrap();
    let mut run = continuous_loop(&io);
    let start = run.start(&Offsets::new(), 1_000).await.unwrap().unwrap();
    io.launch(start).unwrap();

    let called = |call: &str| lock(&calls).iter().any(|c| c == call);
    let (outcome, ()) = tokio::join!(run.run(), async {
        setup.source.add(rows(&[1])).unwrap();
        until("the first row", || called("process [1]")).await;
        setup.source.add(rows(&[2])).unwrap();
        until("the second row", || called("process [2]")).await;
        io.canceller().stop();
    });
    assert_eq!(outcome.unwrap(), EpochOutcome::Stopped);
    io.end_tasks();
    assert!(run.wait_for_close().await);

    let opened: Vec<String> = (lock(&calls).iter())
        .filter(|call| call.starts_with("open"))
        .cloned()
        .collect();
    let distinct: BTreeSet<&String> = opened.iter().collect();
    assert!(!opened.is_empty());
    assert_eq!(
        opened.len(),
        distinct.len(),
        "one open per epoch: {opened:?}"
    );
}

/// A `foreach` sink gets each row as it comes, so a row read after the last barrier would be an
/// effect of no epoch.
#[tokio::test]
async fn a_halted_run_hands_no_later_row_to_a_foreach_writer() {
    let setup = Setup::new();
    let calls = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&calls);
    let sink = ForeachSink::new(
        sink_id(),
        Arc::new(move || Box::new(Calls(Arc::clone(&seen)))),
    );
    let io = setup.query(Arc::new(sink)).prepare_continuous().unwrap();
    let mut run = continuous_loop(&io);
    let start = run.start(&Offsets::new(), 1_000).await.unwrap().unwrap();
    io.launch(start).unwrap();
    for task in [task_id(0), task_id(1)] {
        io.send(task, SourceControl::Halt).await.unwrap();
    }
    setup.source.add(rows(&[1])).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    io.end_tasks();
    assert!(run.wait_for_close().await);
    let calls = lock(&calls);
    assert!(!calls.iter().any(|c| c.starts_with("process")), "{calls:?}");
}

/// Panics on a row, and again when it is closed for it.
struct Breaks;

impl ForeachWriter for Breaks {
    fn open(&mut self, _partition: u32, _epoch: u64) -> Result<bool, String> {
        Ok(true)
    }
    fn process(&mut self, _batch: &RecordBatch, _row: usize) -> Result<(), String> {
        panic!("the row broke")
    }
    fn close(&mut self, _error: Option<&str>) -> Result<(), String> {
        panic!("the close broke")
    }
}

/// The writer left open is closed as the task is dropped; a panic there hides neither the first
/// error nor the task's end.
#[tokio::test]
async fn a_writer_that_panics_as_it_is_dropped_still_ends_its_task() {
    let setup = Setup::new();
    let sink = ForeachSink::new(sink_id(), Arc::new(|| Box::new(Breaks)));
    let io = setup.query(Arc::new(sink)).prepare_continuous().unwrap();
    let mut run = continuous_loop(&io);
    let start = run.start(&Offsets::new(), 1_000).await.unwrap().unwrap();
    io.launch(start).unwrap();
    setup.source.add(rows(&[1])).unwrap();
    let error = run.run().await.unwrap_err().to_string();
    assert!(error.contains("the row broke"), "{error}");
    io.end_tasks();
    assert!(run.wait_for_close().await);
}

#[tokio::test]
async fn a_cancel_ends_the_run_and_its_tasks() {
    let setup = Setup::new();
    let tables = MemoryTables::new();
    let mut io = setup
        .query(memory_sink(&tables))
        .prepare_continuous()
        .unwrap();
    {
        let mut run = continuous_loop(&io);
        let start = run.start(&Offsets::new(), 1_000).await.unwrap().unwrap();
        io.launch(start).unwrap();
        io.canceller().cancel();
        assert_eq!(run.run().await.unwrap(), EpochOutcome::Cancelled);
    }
    let all = io.stop_tasks();
    tokio::time::timeout(Duration::from_secs(60), all)
        .await
        .expect("a task that waits for rows stops at once");
}

#[tokio::test]
async fn tasks_start_once_and_only_in_their_profile() {
    let setup = Setup::new();
    let tables = MemoryTables::new();
    let io = setup
        .query(memory_sink(&tables))
        .prepare_continuous()
        .unwrap();
    let mut run = continuous_loop(&io);
    let start = run.start(&Offsets::new(), 1_000).await.unwrap().unwrap();
    io.launch(start.clone()).unwrap();
    let again = io.launch(start.clone()).unwrap_err().to_string();
    assert!(again.contains("started twice"), "{again}");

    let batched = Setup::new();
    let io = batched.start(memory_sink(&tables)).unwrap();
    let other = io.launch(start).unwrap_err().to_string();
    assert!(other.contains("another profile"), "{other}");
}

#[tokio::test]
async fn a_start_that_does_not_fit_the_tasks_starts_none() {
    type Change = fn(&mut ContinuousStart);
    let cases: [(Change, &str); 3] = [
        (
            |start| drop(start.units.remove(&task_id(1))),
            "leaves out streaming task",
        ),
        (
            |start| drop(start.units.insert(task_id(9), Vec::new())),
            "has no streaming task",
        ),
        (
            |start| {
                for (split, _) in start.units.values_mut().flatten() {
                    split.source = SourceId(4);
                }
            },
            "was given a split of source 4",
        ),
    ];
    for (change, expected) in cases {
        let setup = Setup::new();
        let tables = MemoryTables::new();
        let io = setup
            .query(memory_sink(&tables))
            .prepare_continuous()
            .unwrap();
        let mut run = continuous_loop(&io);
        let mut start = run.start(&Offsets::new(), 1_000).await.unwrap().unwrap();
        change(&mut start);
        let error = io.launch(start).unwrap_err().to_string();
        assert!(error.contains(expected), "{error}");
        assert!(lock(&io.handles).is_empty(), "{expected}");
    }
}
