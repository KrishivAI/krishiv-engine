// SPDX-License-Identifier: Apache-2.0
//! Slow workers, without processes: times and reports go in, orders come out.

use super::super::{Event, Failure, StageSpec};
use super::*;

const SLOT: u32 = 2;

fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// Workers 1 to `workers` and query 1, whose stage n reads stage n - 1.
struct Run {
    s: Sched,
    /// Attempts that were ordered and neither ended nor stopped.
    open: Vec<(u64, TaskKey)>,
    log: Vec<Action>,
    /// The last tick.
    ticked: u64,
}

impl Run {
    fn new(answers: &str, workers: u64, stages: &[u32]) -> Self {
        let mut policy = SlowPolicy::default();
        policy.switch_on(answers).unwrap();
        let mut run = Self {
            s: Sched::default().with_slow(policy),
            open: Vec::new(),
            log: Vec::new(),
            ticked: 0,
        };
        for worker in 1..=workers {
            run.at(
                0,
                Event::WorkerUp {
                    worker,
                    slots: SLOT,
                },
            );
        }
        let stages: Vec<_> = (0u32..)
            .zip(stages)
            .map(|(i, &tasks)| StageSpec {
                tasks,
                inputs: i.checked_sub(1).into_iter().collect(),
                ..StageSpec::default()
            })
            .collect();
        let root_inputs = vec![u32::try_from(stages.len()).unwrap() - 1];
        run.at(
            0,
            Event::Submit {
                query: 1,
                stages,
                root_inputs,
            },
        );
        run
    }

    fn at(&mut self, now: u64, event: Event) {
        let out = self.s.handle(ms(now), event);
        for action in &out {
            match action {
                Action::RunTasks { worker, tasks } => {
                    self.open.extend(tasks.iter().map(|&k| (*worker, k)));
                }
                Action::CancelTask { worker, key } => {
                    self.open.retain(|o| o != &(*worker, *key));
                }
                _ => {}
            }
        }
        self.log.extend(out);
    }

    /// The workers say every second that they live, also on the way to `now`.
    fn tick(&mut self, now: u64) {
        let on_the_way = (self.ticked..now).step_by(1000).skip(1);
        for at in on_the_way.chain([now]).collect::<Vec<_>>() {
            for worker in self.s.workers.keys().copied().collect::<Vec<_>>() {
                self.at(at, Event::Heartbeat { worker });
            }
        }
        self.ticked = now;
        self.at(now, Event::Tick);
    }

    /// Ends every open attempt that `which` picks.
    fn end(&mut self, now: u64, which: impl Fn(u64, TaskKey) -> bool) {
        let (ended, open) = self.open.iter().partition(|(w, k)| which(*w, *k));
        self.open = open;
        let ended: Vec<(u64, TaskKey)> = ended;
        for (worker, key) in ended {
            let reports = vec![(key, Ok(key.attempt))];
            self.at(now, Event::Reports { worker, reports });
        }
    }

    fn records(&self) -> Vec<&Record> {
        let records = self.log.iter().filter_map(|a| match a {
            Action::Record(r) => Some(r),
            _ => None,
        });
        records.collect()
    }

    fn slow(&self) -> Vec<u64> {
        let slow = self.records().into_iter().filter_map(|r| match r {
            Record::WorkerSlow { worker, .. } => Some(*worker),
            _ => None,
        });
        slow.collect()
    }

    fn duplicates(&self) -> Vec<(u32, u64, u64, &'static str)> {
        let all = self.records().into_iter().filter_map(|r| match r {
            Record::Duplicate {
                key,
                worker,
                from,
                reason,
            } => Some((key.partition, *from, *worker, *reason)),
            _ => None,
        });
        all.collect()
    }

    fn cancelled(&self) -> Vec<(u64, TaskKey)> {
        let all = self.log.iter().filter_map(|a| match a {
            Action::CancelTask { worker, key } => Some((*worker, *key)),
            _ => None,
        });
        all.collect()
    }

    fn root_ready(&self) -> usize {
        let ready = |a: &&Action| matches!(a, Action::RootReady { .. });
        self.log.iter().filter(ready).count()
    }
}

/// Reader 2 says that worker 1 serves ten times slower than 3 and 4.
fn slow_reads(run: &mut Run, now: u64) {
    let read = |from, time| Read {
        from,
        bytes: 1 << 20,
        time: ms(time),
    };
    for worker in [2, 3] {
        let others = [2, 3, 4].into_iter().filter(|&w| w != worker);
        let mut reads: Vec<_> = others.map(|w| read(w, 20)).collect();
        reads.push(read(1, 200));
        run.at(now, Event::Reads { worker, reads });
    }
}

#[test]
fn nothing_happens_while_all_is_off() {
    let mut run = Run::new("", 4, &[8, 8]);
    run.end(100, |w, _| w != 1);
    slow_reads(&mut run, 200);
    run.tick(4000);
    assert_eq!((run.slow(), run.duplicates()), (vec![], vec![]));
    run.end(4100, |_, _| true);
    run.end(4200, |_, _| true);
    assert_eq!(run.root_ready(), 1);
}

#[test]
fn a_slow_worker_gets_no_tasks_until_its_time_is_over() {
    let mut run = Run::new("exclude", 4, &[8, 8]);
    run.end(100, |w, _| w != 1);
    run.tick(299);
    assert!(run.slow().is_empty());
    run.tick(300);
    assert_eq!(run.slow(), vec![1]);
    // Without second attempts the stage waits for its tasks.
    assert_eq!(run.open.len(), 2);
    run.end(1000, |_, _| true);
    assert_eq!(run.open.len(), 6);
    assert!(run.open.iter().all(|o| o.0 != 1));
    run.tick(30_299);
    assert!(run.open.iter().all(|o| o.0 != 1));
    run.tick(30_300);
    let back = Record::WorkerBack { worker: 1 };
    assert!(run.records().contains(&&back));
    assert_eq!(run.open.iter().filter(|o| o.0 == 1).count(), 2);
}

#[test]
fn if_most_workers_look_slow_none_is_excluded() {
    let mut run = Run::new("exclude", 3, &[6]);
    run.end(100, |w, _| w == 3);
    run.tick(2000);
    assert!(run.slow().is_empty());
}

#[test]
fn one_long_task_makes_no_slow_worker() {
    let mut run = Run::new("exclude", 4, &[8]);
    run.end(100, |_, k| k.partition != 0);
    run.tick(3000);
    assert!(run.slow().is_empty());
}

#[test]
fn the_only_worker_left_is_never_excluded() {
    let mut run = Run::new("exclude", 4, &[8, 8]);
    run.end(100, |w, _| w != 1);
    run.tick(300);
    assert_eq!(run.slow(), vec![1]);
    for worker in 2..=4 {
        run.at(400, Event::WorkerLost { worker });
    }
    run.open.retain(|o| o.0 == 1);
    run.end(500, |_, _| true);
    run.tick(600);
    assert_eq!(run.open.iter().filter(|o| o.0 == 1).count(), 2);
}

#[test]
fn the_first_attempt_to_commit_wins_and_the_other_stops() {
    let mut run = Run::new("exclude,duplicate", 4, &[8, 4]);
    let first: Vec<_> = run.open.iter().copied().filter(|o| o.0 == 1).collect();
    run.end(100, |w, _| w != 1);
    // Without heartbeats before it: at any other event the tasks would be late, and their worker not yet excluded.
    run.at(300, Event::Tick);
    let late = run.duplicates();
    assert_eq!(late.len(), 2);
    assert!(
        late.iter()
            .all(|d| d.1 == 1 && d.2 != 1 && d.3 == "excluded")
    );
    // One twin wins, and one first attempt.
    let (_, lucky) = first[0];
    run.end(350, |w, k| w != 1 && k.partition != lucky.partition);
    run.end(360, |w, _| w == 1);
    let cancelled = run.cancelled();
    assert_eq!(cancelled.len(), 2);
    assert_eq!(cancelled[0], first[1]);
    assert_eq!(cancelled[1].1.partition, lucky.partition);
    assert_ne!(cancelled[1].0, 1);
    // What the losers still say changes nothing.
    let before = run.records().len();
    for (worker, key) in cancelled {
        let reports = vec![(key, Ok(key.attempt))];
        run.at(370, Event::Reports { worker, reports });
    }
    assert_eq!(run.records().len(), before);
    run.end(400, |_, _| true);
    assert_eq!(run.root_ready(), 1);
}

#[test]
fn a_worker_whose_attempts_always_lose_is_found() {
    let mut run = Run::new("exclude,duplicate", 4, &[4, 4, 4]);
    for stage in 0..2u64 {
        let start = 270 * stage;
        assert!(run.slow().is_empty(), "one lost attempt is not enough");
        run.end(start + 20, |w, _| w != 1);
        run.tick(start + 250);
        // The second attempt ends first, so the worker never ends a task.
        run.end(start + 270, |w, _| w != 1);
        assert_eq!(run.cancelled().len() as u64, stage + 1);
    }
    run.tick(541);
    assert_eq!(run.slow(), vec![1]);
}

#[test]
fn a_task_with_a_second_attempt_never_gets_a_third() {
    let mut run = Run::new("duplicate", 4, &[8]);
    run.end(100, |w, _| w != 1);
    run.tick(300);
    assert_eq!(run.duplicates().len(), 2);
    let twin = *run.open.iter().find(|o| o.0 != 1).unwrap();
    let reports = vec![(twin.1, Err(Failure::Task("broken".to_owned())))];
    run.open.retain(|o| *o != twin);
    let (worker, open) = (twin.0, run.open.len());
    run.at(310, Event::Reports { worker, reports });
    run.at(311, Event::Tick);
    // A new second attempt may come, but no attempt from the waiting list.
    let of = |run: &Run| {
        let same = |o: &&(u64, TaskKey)| o.1.partition == twin.1.partition;
        run.open.iter().filter(same).count()
    };
    assert!(run.open.len() <= open + 1 && of(&run) <= 2);
    // The worker of the first attempt goes: its twin carries on alone.
    let alone: Vec<_> = run.open.iter().filter(|o| o.0 != 1).copied().collect();
    run.open.retain(|o| o.0 != 1);
    run.at(320, Event::WorkerLost { worker: 1 });
    for (_, key) in alone {
        let same = |o: &&(u64, TaskKey)| o.1.partition == key.partition;
        assert_eq!(run.open.iter().filter(same).count(), 1);
    }
    run.end(400, |_, _| true);
    run.end(500, |_, _| true);
    assert_eq!(run.root_ready(), 1);
}

#[test]
fn second_attempts_stop_at_their_share_of_the_time() {
    let mut run = Run::new("duplicate", 4, &[8]);
    run.end(1000, |w, _| w != 1);
    // Free are 1 s and 0.3 of about 6 s: two attempts of 1 s each fit.
    run.tick(3000);
    assert_eq!(run.duplicates().len(), 2);
    let mut run = Run::new("duplicate", 4, &[8]);
    run.s.slow.policy.share = 0.0;
    run.end(1000, |w, _| w != 1);
    run.tick(3000);
    assert_eq!(run.duplicates().len(), 1);
}

#[test]
fn outputs_that_are_slow_to_read_are_made_elsewhere() {
    let mut run = Run::new("exclude,duplicate,rerun", 4, &[8, 8]);
    run.end(100, |_, _| true);
    assert_eq!(run.open.len(), 8);
    slow_reads(&mut run, 200);
    run.tick(210);
    assert_eq!(run.slow(), vec![1]);
    let moved = Record::OutputsMoved {
        query: 1,
        worker: 1,
        stages: vec![0],
    };
    assert!(run.records().contains(&&moved));
    // Slots are full: the readers go on with the old files, and the lost
    // maps wait. Two readers end, and the maps run on other workers.
    run.end(300, |w, _| w == 2);
    let maps: Vec<_> = run.open.iter().filter(|o| o.1.stage == 0).collect();
    assert_eq!(maps.len(), 2);
    assert!(maps.iter().all(|o| o.0 != 1));
    // The maps are back: readers that began before get second attempts.
    run.end(320, |_, k| k.stage == 0);
    run.tick(330);
    let late = run.duplicates();
    assert!(!late.is_empty());
    assert!(late.iter().all(|d| d.3 == "moved" && d.2 != 1), "{late:?}");
    // The outputs move once, however long the reads stay slow.
    slow_reads(&mut run, 340);
    run.tick(350);
    let moves = run.records().into_iter().filter(|&r| *r == moved);
    assert_eq!(moves.count(), 1);
    run.end(400, |_, _| true);
    run.end(500, |_, _| true);
    assert_eq!(run.root_ready(), 1);
}

#[test]
fn a_slow_reader_blames_nobody() {
    let mut run = Run::new("exclude", 4, &[8, 8]);
    let reads = |time| {
        let read = |from| Read {
            from,
            bytes: 1 << 20,
            time: ms(time),
        };
        vec![read(2), read(3), read(4)]
    };
    for now in 1..10 {
        let reads = reads(900);
        run.at(now, Event::Reads { worker: 1, reads });
    }
    run.tick(20);
    assert!(run.slow().is_empty());
}

#[test]
fn the_answers_are_named_one_by_one() {
    let mut policy = SlowPolicy::default();
    assert!(!policy.on());
    assert!(policy.switch_on("rerun").is_err());
    assert!(SlowPolicy::default().switch_on("slower").is_err());
    let mut policy = SlowPolicy::default();
    policy.switch_on("duplicate").unwrap();
    assert!(policy.on() && !policy.exclude && !policy.rerun);
}
