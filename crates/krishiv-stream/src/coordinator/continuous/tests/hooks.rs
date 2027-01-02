// SPDX-License-Identifier: Apache-2.0
//! The driver's hooks around each epoch, and the commit of a restored open group.

use super::*;
use crate::coordinator::continuous::EpochHooks;
use crate::coordinator::run::EpochRows;
use crate::data_loss::SourceGap;
use std::sync::atomic::AtomicU64;

/// Logs each call. `before_epoch` allows this many epochs, then refuses or never answers.
pub(super) struct Told {
    log: Log,
    allow: AtomicUsize,
    hangs: bool,
    /// The newest call that waits for all available data.
    pub(super) wanted: AtomicU64,
}

impl Told {
    pub(super) fn new(log: &Log, allow: usize) -> Self {
        Self {
            log: Arc::clone(log),
            allow: AtomicUsize::new(allow),
            hangs: false,
            wanted: AtomicU64::new(0),
        }
    }
}

impl EpochHooks for Told {
    fn before_epoch(&self) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async move {
            let left = self.allow.load(Ordering::SeqCst);
            if left > 0 {
                self.allow.store(left - 1, Ordering::SeqCst);
                return Ok(());
            }
            note(&self.log, "refused".to_owned());
            if self.hangs {
                std::future::pending::<()>().await;
            }
            Err(InternalError {
                message: "no more epochs".to_owned(),
            }
            .into())
        })
    }

    fn begun(&self, epoch: EpochId) {
        note(&self.log, format!("begun {}", epoch.0));
    }

    fn ended(&self, epoch: EpochId, rows: EpochRows, checkpoint: bool) {
        let EpochRows { rows_in, rows_out } = rows;
        let kind = if checkpoint {
            ""
        } else {
            " without a checkpoint"
        };
        note(
            &self.log,
            format!("ended {} in {rows_in} out {rows_out}{kind}", epoch.0),
        );
    }

    fn wanted(&self) -> u64 {
        self.wanted.load(Ordering::SeqCst)
    }

    fn processed(&self, call: u64) {
        note(&self.log, format!("processed {call}"));
    }

    fn unfinished(&self, failure: &KrishivError) {
        note(&self.log, format!("unfinished: {failure}"));
    }
}

fn starting(log: &[String], what: &str) -> Vec<String> {
    log.iter()
        .filter(|l| l.starts_with(what))
        .cloned()
        .collect()
}

#[tokio::test(start_paused = true)]
async fn each_epoch_is_told_once_and_ends_at_its_marker() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    let hooks = Told::new(&log, usize::MAX);
    let cadence = cadence(Duration::ZERO, 1, 1);
    let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(3_500)).await;
    let log = lines(&log);
    assert_eq!(
        starting(&log, "begun"),
        ["begun 0", "begun 1", "begun 2", "begun 3"]
    );
    let ended: Vec<String> = (0..3).map(|e| format!("ended {e} in 0 out 0")).collect();
    assert_eq!(starting(&log, "ended"), ended);
    for (e, ended) in (0..3_u64).zip(&ended) {
        let marker = index_of(&log, &format!("put {}", marker_path(EpochId(e))));
        assert!(marker < index_of(&log, ended), "{log:?}");
        let request = index_of(&log, &format!("request {e} Checkpoint next {} to 1", e + 1));
        assert!(request < index_of(&log, &format!("begun {}", e + 1)));
    }
}

/// An epoch inside an open group ends when its manifest lands, before the group commits.
#[tokio::test(start_paused = true)]
async fn an_epoch_of_an_open_group_ends_before_the_commit() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    let hooks = Told::new(&log, usize::MAX);
    let cadence = cadence(Duration::ZERO, 1, 3);
    let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(3_500)).await;
    let log = lines(&log);
    let ended: Vec<String> = (0..3).map(|e| format!("ended {e} in 0 out 0")).collect();
    assert_eq!(starting(&log, "ended"), ended);
    let commit = index_of(&log, "commit start 2");
    assert!(index_of(&log, &ended[1]) < commit);
    assert!(index_of(&log, &ended[2]) > commit);
}

/// The rows are those of every task's ack; an epoch without a checkpoint ends as it aligns.
#[tokio::test(start_paused = true)]
async fn the_rows_of_an_epoch_are_summed_over_its_tasks() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    io.auto_ack.store(false, Ordering::SeqCst);
    let hooks = Told::new(&log, usize::MAX);
    let cadence = cadence(Duration::from_secs(60), 1, 1);
    let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
    let start = started(&mut lp, &io).await;
    for (task, units) in &start.units {
        let positions = units
            .iter()
            .map(|(split, unit)| (split.clone(), unit.clone(), off(1)))
            .collect();
        let acked = BarrierAck {
            rows_in: 2 + u64::from(task.partition),
            rows_out: 1,
            ..ack(EpochId::FIRST, *task, positions)
        };
        send_after(
            &io,
            Duration::from_millis(1_500),
            CoordinatorEvent::Ack(acked),
        );
    }
    run_for(&mut lp, Duration::from_millis(1_800)).await;
    assert_eq!(
        starting(&lines(&log), "ended"),
        ["ended 0 in 5 out 2 without a checkpoint"]
    );
}

/// Acks epoch `n` of `epochs` (rows per task, position of both splits) at `n` + 1.5 s.
fn acked_later(io: &FakeIo, start: &ContinuousStart, epochs: &[(u64, u8)]) {
    for (epoch, (rows_in, at)) in (0..).zip(epochs) {
        for (task, units) in &start.units {
            let positions = (units.iter())
                .map(|(split, unit)| (split.clone(), unit.clone(), off(*at)))
                .collect();
            let acked = BarrierAck {
                rows_in: *rows_in,
                ..ack(EpochId(epoch), *task, positions)
            };
            let after = Duration::from_millis(1_500 + 1_000 * epoch);
            send_after(io, after, CoordinatorEvent::Ack(acked));
        }
    }
}

/// A waiting call is answered when what the sources held is committed, not when it is read, and
/// without an epoch that read nothing.
#[tokio::test(start_paused = true)]
async fn a_waiting_call_is_answered_when_the_rows_before_it_are_committed() {
    let log = Log::default();
    let mut io = FakeIo::new(&log);
    io.auto_ack.store(false, Ordering::SeqCst);
    io.writer.commit_takes = Duration::from_secs(5);
    *io.latest.lock().unwrap() = [(split(0), off(1)), (split(1), off(1))].into();
    let store = LogStore::new(Arc::clone(&log));
    let hooks = Told::new(&log, usize::MAX);
    hooks.wanted.store(1, Ordering::SeqCst);
    let cadence = cadence(Duration::ZERO, 8, 1);
    let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
    let start = started(&mut lp, &io).await;
    acked_later(&io, &start, &[(2, 1), (1, 2), (0, 2)]);
    run_for(&mut lp, Duration::from_secs(13)).await;
    let log = lines(&log);
    assert_eq!(starting(&log, "processed"), ["processed 1"], "{log:?}");
    assert!(index_of(&log, "commit end 0") < index_of(&log, "processed 1"));
    assert!(index_of(&log, "processed 1") < index_of(&log, "commit end 1"));
}

/// Epochs that end before a slow fetch brought the rows do not answer the call.
#[tokio::test(start_paused = true)]
async fn epochs_without_rows_do_not_answer_a_call_while_the_source_holds_more() {
    let log = Log::default();
    let io = FakeIo::new(&log);
    io.auto_ack.store(false, Ordering::SeqCst);
    *io.latest.lock().unwrap() = [(split(0), off(1)), (split(1), off(1))].into();
    let store = LogStore::new(Arc::clone(&log));
    let hooks = Told::new(&log, usize::MAX);
    hooks.wanted.store(1, Ordering::SeqCst);
    let cadence = cadence(Duration::ZERO, 8, 1);
    let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
    let start = started(&mut lp, &io).await;
    acked_later(&io, &start, &[(0, 0), (0, 0), (2, 1)]);
    run_for(&mut lp, Duration::from_secs(6)).await;
    let log = lines(&log);
    assert_eq!(starting(&log, "processed"), ["processed 1"], "{log:?}");
    assert!(index_of(&log, "commit end 2") < index_of(&log, "processed 1"));
    assert!(io.latest_asked.load(Ordering::SeqCst) > 1, "asked again");
}

/// A split added while the query runs, with rows in it before the call: the call waits for them,
/// though no record starts the split yet when the sources are asked.
#[tokio::test(start_paused = true)]
async fn a_waiting_call_waits_for_the_rows_of_a_split_not_opened_yet() {
    let log = Log::default();
    let io = FakeIo::new(&log);
    io.auto_ack.store(false, Ordering::SeqCst);
    let new = split(7);
    *io.latest.lock().unwrap() = [
        (split(0), off(0)),
        (split(1), off(0)),
        (new.clone(), off(1)),
    ]
    .into();
    let store = LogStore::new(Arc::clone(&log));
    let hooks = Told::new(&log, usize::MAX);
    let cadence = cadence(Duration::ZERO, 8, 1);
    let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
    let start = started(&mut lp, &io).await;
    acked_later(&io, &start, &[(0, 0), (0, 0), (0, 0)]);
    let call = async {
        // After the record of e1 was opened, which is the last one before the split is listed.
        tokio::time::sleep(Duration::from_millis(1_200)).await;
        io.added.lock().unwrap().push((0, new.clone()));
        hooks.wanted.store(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(3_200)).await;
        assert!(io.latest_asked.load(Ordering::SeqCst) > 0);
        let assigned = io.assigned.lock().unwrap().clone();
        assert_eq!(assigned.len(), 1, "{assigned:?}");
        let (opened_by, owner, _) = assigned[0].clone();
        assert!(opened_by < 3, "{assigned:?}");
        assert!(starting(&lines(&log), "processed").is_empty());

        // Its rows are in e3, the next epoch to be acked.
        for (task, units) in &start.units {
            let mut positions: Vec<_> = (units.iter())
                .map(|(split, unit)| (split.clone(), unit.clone(), off(0)))
                .collect();
            if task.partition == owner {
                positions.push((new.clone(), unit(&new, 0), off(1)));
            }
            let acked = BarrierAck {
                rows_in: 1,
                ..ack(EpochId(3), *task, positions)
            };
            io.tx.send(CoordinatorEvent::Ack(acked)).unwrap();
        }
    };
    let ((), ()) = tokio::join!(run_for(&mut lp, Duration::from_millis(5_300)), call);
    let log = lines(&log);
    assert_eq!(starting(&log, "processed"), ["processed 1"], "{log:?}");
    assert!(index_of(&log, "commit end 3") < index_of(&log, "processed 1"));
}

/// A log cut below the position (a topic created again with fewer records): the old position is
/// past the new end, and that answers nothing. The call waits until the reader went back and read.
#[tokio::test(start_paused = true)]
async fn a_position_past_a_cut_log_does_not_answer_a_call() {
    let log = Log::default();
    let io = FakeIo::new(&log);
    io.auto_ack.store(false, Ordering::SeqCst);
    io.ordered.store(true, Ordering::SeqCst);
    *io.latest.lock().unwrap() = [(split(0), off(5)), (split(1), off(5))].into();
    let store = LogStore::new(Arc::clone(&log));
    let hooks = Told::new(&log, usize::MAX);
    let cadence = cadence(Duration::ZERO, 8, 1);
    let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
    let start = started(&mut lp, &io).await;
    // At 100 in the old log, then once more with rows; back at 3, then at the new end.
    acked_later(&io, &start, &[(1, 100), (0, 100), (1, 100), (1, 3), (1, 5)]);
    let call = async {
        tokio::time::sleep(Duration::from_millis(1_700)).await;
        hooks.wanted.store(1, Ordering::SeqCst);
    };
    let ((), ()) = tokio::join!(run_for(&mut lp, Duration::from_secs(8)), call);
    let log = lines(&log);
    assert_eq!(starting(&log, "processed"), ["processed 1"], "{log:?}");
    assert!(index_of(&log, "commit end 4") < index_of(&log, "processed 1"));
}

/// The cut log grows to the old position before its reader notices: that number is still a place in
/// the old log, and the new rows below it are not read yet.
#[tokio::test(start_paused = true)]
async fn a_cut_log_refilled_to_the_position_does_not_answer_a_call() {
    let log = Log::default();
    let io = FakeIo::new(&log);
    io.auto_ack.store(false, Ordering::SeqCst);
    io.ordered.store(true, Ordering::SeqCst);
    *io.latest.lock().unwrap() = [(split(0), off(5)), (split(1), off(5))].into();
    let store = LogStore::new(Arc::clone(&log));
    let hooks = Told::new(&log, usize::MAX);
    let cadence = cadence(Duration::ZERO, 8, 1);
    let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
    let start = started(&mut lp, &io).await;
    // Epochs without rows ask for the offsets again. e3 went back, e4 is at the new end.
    acked_later(
        &io,
        &start,
        &[(1, 100), (0, 100), (0, 100), (1, 3), (1, 100)],
    );
    let call = async {
        tokio::time::sleep(Duration::from_millis(1_700)).await;
        hooks.wanted.store(1, Ordering::SeqCst);
        // After e1, whose tick asked for the first time.
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        assert!(io.latest_asked.load(Ordering::SeqCst) > 0);
        *io.latest.lock().unwrap() = [(split(0), off(100)), (split(1), off(100))].into();
    };
    let ((), ()) = tokio::join!(run_for(&mut lp, Duration::from_secs(8)), call);
    let log = lines(&log);
    assert!(io.latest_asked.load(Ordering::SeqCst) > 1, "asked again");
    assert_eq!(starting(&log, "processed"), ["processed 1"], "{log:?}");
    assert!(index_of(&log, "commit end 4") < index_of(&log, "processed 1"));
}

/// A reader that went back and read up to the same number within one epoch says so with its gap:
/// the call does not wait for a position that will not move.
#[tokio::test(start_paused = true)]
async fn a_reported_gap_ends_the_wait_at_the_same_position() {
    let log = Log::default();
    let io = FakeIo::new(&log);
    io.auto_ack.store(false, Ordering::SeqCst);
    io.ordered.store(true, Ordering::SeqCst);
    *io.latest.lock().unwrap() = [(split(0), off(5)), (split(1), off(5))].into();
    let store = LogStore::new(Arc::clone(&log));
    let hooks = Told::new(&log, usize::MAX);
    let cadence = cadence(Duration::ZERO, 8, 1);
    let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
    let start = started(&mut lp, &io).await;
    acked_later(&io, &start, &[(1, 100), (0, 100)]);
    for (task, units) in &start.units {
        let positions = (units.iter())
            .map(|(split, unit)| (split.clone(), unit.clone(), off(100)))
            .collect();
        let source_gaps = (units.iter())
            .map(|(split, _)| SourceGap {
                split: split.clone(),
                from: off(100),
                missing: None,
            })
            .collect();
        let acked = BarrierAck {
            rows_in: 100,
            source_gaps,
            ..ack(EpochId(2), *task, positions)
        };
        let after = Duration::from_millis(3_500);
        send_after(&io, after, CoordinatorEvent::Ack(acked));
    }
    let call = async {
        tokio::time::sleep(Duration::from_millis(1_700)).await;
        hooks.wanted.store(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        assert!(io.latest_asked.load(Ordering::SeqCst) > 0);
        *io.latest.lock().unwrap() = [(split(0), off(100)), (split(1), off(100))].into();
    };
    let ((), ()) = tokio::join!(run_for(&mut lp, Duration::from_secs(6)), call);
    let log = lines(&log);
    assert_eq!(starting(&log, "processed"), ["processed 1"], "{log:?}");
    assert!(index_of(&log, "commit end 2") < index_of(&log, "processed 1"));
}

/// Acks from the source tasks, one epoch a second: the position, the requests sent, and the rows.
fn counted_later(io: &FakeIo, start: &ContinuousStart, epochs: &[(u64, u8, u64)]) {
    for (epoch, (rows_in, at, sent)) in (0..).zip(epochs) {
        for (task, units) in &start.units {
            let positions = (units.iter())
                .map(|(split, unit)| (split.clone(), unit.clone(), off(*at)))
                .collect();
            let acked = BarrierAck {
                rows_in: *rows_in,
                source_requests: (units.iter())
                    .map(|(split, _)| (split.clone(), *sent))
                    .collect(),
                ..ack(EpochId(epoch), *task, positions)
            };
            let after = Duration::from_millis(1_500 + 1_000 * epoch);
            send_after(io, after, CoordinatorEvent::Ack(acked));
        }
    }
}

/// Runs a call made at 1.7 s against a log cut to `cut` that holds `refilled` from 2.7 s on, and
/// returns the log of the run.
async fn run_cut_log(epochs: &[(u64, u8, u64)], cut: u8, refilled: u8) -> Vec<String> {
    let log = Log::default();
    let io = FakeIo::new(&log);
    io.auto_ack.store(false, Ordering::SeqCst);
    io.ordered.store(true, Ordering::SeqCst);
    *io.latest.lock().unwrap() = [(split(0), off(cut)), (split(1), off(cut))].into();
    let store = LogStore::new(Arc::clone(&log));
    let hooks = Told::new(&log, usize::MAX);
    let cadence = cadence(Duration::ZERO, 8, 1);
    let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
    let start = started(&mut lp, &io).await;
    counted_later(&io, &start, epochs);
    let call = async {
        tokio::time::sleep(Duration::from_millis(1_700)).await;
        hooks.wanted.store(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        assert!(io.latest_asked.load(Ordering::SeqCst) > 0);
        *io.latest.lock().unwrap() = [(split(0), off(refilled)), (split(1), off(refilled))].into();
    };
    let ((), ()) = tokio::join!(run_for(&mut lp, Duration::from_secs(12)), call);
    lines(&log)
}

/// A barrier still under way when the log was cut brings a higher position of the old log: the
/// call goes on waiting, until the reader went back and read the new log.
#[tokio::test(start_paused = true)]
async fn an_old_barrier_past_a_cut_log_does_not_answer_a_call() {
    let old = [(1, 100, 1), (1, 110, 2), (1, 110, 3)];
    let log = run_cut_log(&old, 5, 5).await;
    assert!(index_of(&log, "commit end 2") > 0);
    assert!(starting(&log, "processed").is_empty(), "{log:?}");
    let back = [(1, 100, 1), (1, 110, 2), (1, 110, 3), (1, 3, 5), (1, 5, 6)];
    let log = run_cut_log(&back, 5, 5).await;
    assert_eq!(starting(&log, "processed"), ["processed 1"], "{log:?}");
    assert!(index_of(&log, "commit end 4") < index_of(&log, "processed 1"));
}

/// The new log ends exactly at the old position and the reader never notices the cut. The call
/// ends once the reader has an answer it asked for after that, and not before: a fetch may be
/// slow.
#[tokio::test(start_paused = true)]
async fn a_refilled_log_answers_a_call_once_its_reader_asked_again() {
    // One request is under way for epochs. The fifth may have been sent when it was answered, and
    // says nothing of its own answer.
    let slow = [
        (1, 100, 4),
        (0, 100, 4),
        (0, 100, 4),
        (0, 100, 4),
        (0, 100, 4),
        (0, 100, 5),
        (0, 100, 5),
    ];
    let log = run_cut_log(&slow, 5, 100).await;
    assert!(index_of(&log, "commit end 6") > 0);
    assert!(starting(&log, "processed").is_empty(), "{log:?}");
    let mut asked = slow.to_vec();
    asked.push((0, 100, 6));
    let log = run_cut_log(&asked, 5, 100).await;
    assert_eq!(starting(&log, "processed"), ["processed 1"], "{log:?}");
    assert!(index_of(&log, "commit end 6") < index_of(&log, "processed 1"));
}

/// The same with a log that grew past the old position: the reader reads on from there.
#[tokio::test(start_paused = true)]
async fn a_log_refilled_past_the_position_answers_a_call() {
    let epochs = [
        (1, 100, 4),
        (0, 100, 4),
        (0, 100, 4),
        (1, 120, 6),
        (1, 120, 8),
        (0, 120, 10),
    ];
    let log = run_cut_log(&epochs, 5, 120).await;
    assert_eq!(starting(&log, "processed"), ["processed 1"], "{log:?}");
}

/// A reader opened again counts from the start: its count is taken anew.
#[tokio::test(start_paused = true)]
async fn a_new_reader_of_a_refilled_log_is_counted_anew() {
    let mut epochs = vec![
        (1, 100, 40),
        (0, 100, 40),
        (0, 100, 40),
        (0, 100, 40),
        (0, 100, 40),
        (0, 100, 1),
        (0, 100, 2),
    ];
    let log = run_cut_log(&epochs, 5, 100).await;
    assert!(starting(&log, "processed").is_empty(), "{log:?}");
    epochs.push((0, 100, 3));
    let log = run_cut_log(&epochs, 5, 100).await;
    assert_eq!(starting(&log, "processed"), ["processed 1"], "{log:?}");
}

/// The source's own listing is cached (Kafka's `partition.metadata.cache.ttl.ms`) and leaves out a
/// new split with rows: the call asks past the cache, and waits for them.
#[tokio::test(start_paused = true)]
async fn a_waiting_call_sees_a_split_the_cached_listing_leaves_out() {
    let log = Log::default();
    let io = FakeIo::new(&log);
    io.auto_ack.store(false, Ordering::SeqCst);
    *io.latest.lock().unwrap() =
        [(split(0), off(0)), (split(1), off(0)), (split(7), off(1))].into();
    io.uncached.lock().unwrap().push(split(7));
    let store = LogStore::new(Arc::clone(&log));
    let hooks = Told::new(&log, usize::MAX);
    hooks.wanted.store(1, Ordering::SeqCst);
    let cadence = cadence(Duration::ZERO, 8, 1);
    let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
    let start = started(&mut lp, &io).await;
    acked_later(&io, &start, &[(0, 0), (0, 0), (0, 0)]);
    run_for(&mut lp, Duration::from_secs(5)).await;
    let log = lines(&log);
    assert!(io.latest_asked.load(Ordering::SeqCst) > 0);
    assert!(index_of(&log, "commit end 2") > 0);
    assert!(starting(&log, "processed").is_empty(), "{log:?}");
}

/// Nobody waits: the sources are not asked.
#[tokio::test(start_paused = true)]
async fn the_latest_offsets_are_asked_for_a_waiting_call_only() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    let hooks = Told::new(&log, usize::MAX);
    let cadence = cadence(Duration::ZERO, 1, 1);
    let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(3_500)).await;
    assert_eq!(io.latest_asked.load(Ordering::SeqCst), 0);
    assert!(starting(&lines(&log), "processed").is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_refusal_before_the_first_epoch_refuses_the_start() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    let hooks = Told::new(&log, 0);
    let cadence = cadence(Duration::ZERO, 1, 1);
    let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
    let error = lp.start(&Offsets::new(), 1_000).await.unwrap_err();
    assert!(error.to_string().contains("no more epochs"), "{error}");
    assert_eq!(lines(&log), ["refused"], "no epoch began, no record");
}

/// The epochs whose barrier was sent are committed, then the run ends with the refusal.
#[tokio::test(start_paused = true)]
async fn a_later_refusal_commits_the_epochs_before_it() {
    let log = Log::default();
    let mut io = FakeIo::new(&log);
    io.writer.commit_takes = Duration::from_secs(3);
    let store = LogStore::new(Arc::clone(&log));
    // The start and the barriers of e0 and e1.
    let hooks = Told::new(&log, 3);
    let cadence = cadence(Duration::ZERO, 4, 1);
    let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
    let _start = started(&mut lp, &io).await;
    let error = lp.run().await.unwrap_err();
    assert!(error.to_string().contains("no more epochs"), "{error}");
    let log = lines(&log);
    assert_eq!(starting(&log, "refused").len(), 1, "asked once: {log:?}");
    assert_eq!(
        starting(&log, "commit end"),
        ["commit end 0", "commit end 1"]
    );
    let marker = index_of(&log, &format!("put {}", marker_path(EpochId(1))));
    assert!(index_of(&log, "refused") < marker);
    assert!(starting(&log, "request 2").is_empty(), "{log:?}");
    // No barrier follows, so the tasks are told to read no more.
    assert_eq!(
        starting(&log[index_of(&log, "refused")..], "halt to").len(),
        2
    );
    assert_eq!(starting(&log, "halt to").len(), 2, "{log:?}");
    // The next epoch is not planned either: no listing and no record.
    let refused = index_of(&log, "refused");
    assert!(starting(&log[refused..], "splits").is_empty(), "{log:?}");
    assert!(store.inner.get(&record_path(EpochId(3))).is_none());
    assert!(starting(&log, "unfinished").is_empty(), "{log:?}");
    assert_eq!(starting(&log, "ended").len(), 2);
}

/// The refusal is the run's error; the commit that failed behind it is told apart.
#[tokio::test(start_paused = true)]
async fn a_refusal_wins_over_a_commit_that_fails_behind_it() {
    let log = Log::default();
    let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
    if let Ok(mut failures) = io.writer.failures.lock() {
        *failures = (0..100)
            .map(|_| {
                InternalError {
                    message: "away".to_owned(),
                }
                .into()
            })
            .collect();
    }
    let hooks = Told::new(&log, 2);
    let cadence = cadence(Duration::ZERO, 4, 1);
    let config = LoopConfig {
        // Past the refusal at the second tick.
        commit_retry: Duration::from_secs(5),
        ..config()
    };
    let mut lp = ContinuousLoop::new(
        &io,
        &store,
        config,
        &cadence,
        WatermarkTracker::continuous([]),
        EpochId::FIRST,
    )
    .with_hooks(&hooks);
    let _start = started(&mut lp, &io).await;
    let error = lp.run().await.unwrap_err();
    assert!(error.to_string().contains("no more epochs"), "{error}");
    let log = lines(&log);
    let unfinished = starting(&log, "unfinished");
    assert!(
        matches!(unfinished.as_slice(), [one] if one.contains("away")),
        "{log:?}"
    );
    assert!(starting(&log, "put commits/").is_empty(), "{log:?}");
}

#[tokio::test(start_paused = true)]
async fn a_cancel_does_not_wait_for_the_answer() {
    for allow in [0, 2] {
        let log = Log::default();
        let (io, store) = (FakeIo::new(&log), LogStore::new(Arc::clone(&log)));
        let hooks = Told {
            hangs: true,
            ..Told::new(&log, allow)
        };
        let cadence = cadence(Duration::ZERO, 1, 1);
        let mut lp = new_loop(&io, &store, &cadence).with_hooks(&hooks);
        send_after(&io, Duration::from_secs(10), CoordinatorEvent::Cancel);
        if allow == 0 {
            let start = lp.start(&Offsets::new(), 1_000).await;
            assert!(matches!(start, Ok(None)));
        } else {
            let _start = started(&mut lp, &io).await;
            let outcome = lp.run().await.map_err(|e| e.to_string());
            assert_eq!(outcome, Ok(EpochOutcome::Cancelled));
        }
        assert_eq!(starting(&lines(&log), "refused").len(), 1);
    }
}

/// A run of 3.5 s whose group of 100 epochs stays open.
async fn open_group(log: &Log, store: &LogStore) -> (Resume, Offsets, EpochId) {
    let io = FakeIo::new(log);
    let cadence = cadence(Duration::ZERO, 1, 100);
    let mut lp = new_loop(&io, store, &cadence);
    let _start = started(&mut lp, &io).await;
    run_for(&mut lp, Duration::from_millis(3_500)).await;
    let (resume, restored) = read_back(store).await;
    let durable = resume.durable.unwrap_or_else(|| panic!("no checkpoint"));
    (resume, restored, durable)
}

/// The group that the last run left open is committed, with its marker, before an epoch starts.
#[tokio::test(start_paused = true)]
async fn a_restored_open_group_commits_before_the_start() {
    let log = Log::default();
    let store = LogStore::new(Arc::clone(&log));
    let (resume, restored, durable) = open_group(&log, &store).await;
    assert!(starting(&lines(&log), "commit start").is_empty());
    let before = lines(&log).len();
    let io = FakeIo::new(&log);
    let cadence = cadence(Duration::ZERO, 1, 1);
    let mut lp = new_loop(&io, &store, &cadence)
        .resume(resume)
        .unwrap_or_else(|e| panic!("{e}"));
    lp.core.log_end.0 = log_end(&store);
    assert!(matches!(lp.commit_restored().await, Ok(Some(()))));
    let marker = format!("put {}", marker_path(durable));
    let expected = [
        format!("commit start {}", durable.0),
        format!("commit end {}", durable.0),
        marker.clone(),
    ];
    assert_eq!(lines(&log).split_off(before), expected);
    // Once: the next call finds no open group.
    assert!(matches!(lp.commit_restored().await, Ok(Some(()))));
    let start = lp.start(&restored, 9_000).await.ok().flatten();
    let start = start.unwrap_or_else(|| panic!("the resumed start failed"));
    assert_eq!(Some(start.context.epoch), durable.next());
    io.owns(&start);
    let late = lp.commit_restored().await.unwrap_err().to_string();
    assert!(late.contains("after the start"), "{late}");
    run_for(&mut lp, Duration::from_millis(1_500)).await;
    let log = lines(&log).split_off(before);
    assert_eq!(starting(&log, &marker).len(), 1, "{log:?}");
    assert!(starting(&log, "put commits/").len() > 1, "{log:?}");
}

#[tokio::test(start_paused = true)]
async fn a_restored_closed_group_commits_nothing() {
    let log = Log::default();
    let store = LogStore::new(Arc::clone(&log));
    let (mut resume, _, durable) = open_group(&log, &store).await;
    resume.committed = Some(durable);
    let before = lines(&log).len();
    let io = FakeIo::new(&log);
    let cadence = cadence(Duration::ZERO, 1, 1);
    let mut lp = new_loop(&io, &store, &cadence)
        .resume(resume)
        .unwrap_or_else(|e| panic!("{e}"));
    assert!(matches!(lp.commit_restored().await, Ok(Some(()))));
    assert!(lines(&log).split_off(before).is_empty());
}
