// SPDX-License-Identifier: Apache-2.0
//! The task scheduler, as a state machine without I/O, clock or network:
//! events and the time go in, orders and records come out. The leader's actor
//! drives it; a test drives it the same way.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// A worker is lost when nothing was heard from it for this long.
pub const WORKER_TIMEOUT: Duration = Duration::from_secs(5);
/// A query fails when no worker could take its tasks for this long.
pub const NO_WORKER_TIMEOUT: Duration = Duration::from_secs(30);
/// Attempts of a task before its query fails.
pub const MAX_ATTEMPTS: u32 = 4;
/// Tasks in one order.
pub const MAX_BATCH: usize = 64;

/// One attempt of one task.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TaskKey {
    /// The query.
    pub query: u64,
    /// The stage.
    pub stage: u32,
    /// The attempt of the stage.
    pub stage_attempt: u32,
    /// The partition.
    pub partition: u32,
    /// The attempt of the task.
    pub attempt: u32,
}

/// What happened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// A query to run: the task count of each map stage, in order. The root
    /// stage runs on the leader and is not counted.
    Submit {
        /// Its id; ids grow.
        query: u64,
        /// Tasks per map stage.
        stages: Vec<u32>,
    },
    /// A worker registered.
    WorkerUp {
        /// Its id, never used before.
        worker: u64,
        /// How many tasks it runs at once.
        slots: u32,
    },
    /// A worker is known to be gone (an order to it failed).
    WorkerLost {
        /// Its id.
        worker: u64,
    },
    /// A worker was heard from.
    Heartbeat {
        /// Its id.
        worker: u64,
    },
    /// A task attempt ended.
    Report {
        /// The worker that ran it.
        worker: u64,
        /// The attempt.
        key: TaskKey,
        /// The committed attempt, or why it failed.
        outcome: Result<u32, String>,
    },
    /// A query's root stage ended, or its client left.
    Finished {
        /// The query.
        query: u64,
    },
    /// Time passed.
    Tick,
}

/// What the leader has to do, in this order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    /// Tell a worker about a stage; its tasks follow.
    RunStage {
        /// The worker.
        worker: u64,
        /// The query.
        query: u64,
        /// The stage.
        stage: u32,
        /// The attempt of the stage.
        stage_attempt: u32,
    },
    /// Send tasks to a worker.
    RunTasks {
        /// The worker.
        worker: u64,
        /// The attempts, all of one stage attempt.
        tasks: Vec<TaskKey>,
    },
    /// Every task of a stage is committed.
    StageDone {
        /// The query.
        query: u64,
        /// The stage.
        stage: u32,
    },
    /// Every map stage is done: run the root stage.
    RootReady {
        /// The query.
        query: u64,
    },
    /// A query failed.
    Failed {
        /// The query.
        query: u64,
        /// Why.
        error: String,
    },
    /// Stop a query's tasks on a worker.
    Cancel {
        /// The worker.
        worker: u64,
        /// The query.
        query: u64,
    },
    /// Drop a query's map outputs on a worker.
    Release {
        /// The worker.
        worker: u64,
        /// The query.
        query: u64,
    },
    /// Something worth keeping: the log a standby leader would resume from.
    Record(Record),
}

/// One entry of the scheduler's log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Record {
    /// A query was accepted.
    Submitted {
        /// The query.
        query: u64,
        /// Tasks per map stage.
        stages: Vec<u32>,
    },
    /// A worker joined.
    WorkerUp {
        /// The worker.
        worker: u64,
    },
    /// A worker was lost.
    WorkerLost {
        /// The worker.
        worker: u64,
    },
    /// A stage attempt began.
    StageStarted {
        /// The query.
        query: u64,
        /// The stage.
        stage: u32,
        /// The attempt of the stage.
        stage_attempt: u32,
    },
    /// A task's output is committed: `key.attempt` is the committed attempt.
    TaskDone {
        /// The committed attempt.
        key: TaskKey,
        /// Where it is.
        worker: u64,
    },
    /// A query is over.
    QueryDone {
        /// The query.
        query: u64,
    },
}

#[derive(Debug)]
struct Worker {
    slots: usize,
    seen: Duration,
    running: BTreeSet<TaskKey>,
}

#[derive(Debug, Default)]
struct Task {
    /// Attempts started so far.
    started: u32,
    done: bool,
}

#[derive(Debug)]
struct Query {
    stages: Vec<u32>,
    /// The running map stage; `stages.len()` once the root may run.
    stage: usize,
    tasks: Vec<Task>,
    waiting: BTreeSet<u32>,
    /// The workers told about the running stage.
    told: BTreeSet<u64>,
    /// The workers that ran a task of the query: they hold its outputs.
    used: BTreeSet<u64>,
    /// Since when tasks wait with no worker at all.
    starved: Option<Duration>,
}

/// The scheduler's state.
#[derive(Debug, Default)]
pub struct Sched {
    workers: BTreeMap<u64, Worker>,
    queries: BTreeMap<u64, Query>,
}

impl Sched {
    /// Takes `event` at time `now` (which never goes back) and returns what
    /// to do.
    pub fn handle(&mut self, now: Duration, event: Event) -> Vec<Action> {
        let mut out = Vec::new();
        match event {
            Event::Submit { query, stages } => {
                out.push(Action::Record(Record::Submitted {
                    query,
                    stages: stages.clone(),
                }));
                self.queries.insert(
                    query,
                    Query {
                        stages,
                        stage: 0,
                        tasks: Vec::new(),
                        waiting: BTreeSet::new(),
                        told: BTreeSet::new(),
                        used: BTreeSet::new(),
                        starved: None,
                    },
                );
                self.start_stage(query, &mut out);
            }
            Event::WorkerUp { worker, slots } => {
                self.workers.insert(
                    worker,
                    Worker {
                        slots: usize::try_from(slots).unwrap_or(usize::MAX).max(1),
                        seen: now,
                        running: BTreeSet::new(),
                    },
                );
                out.push(Action::Record(Record::WorkerUp { worker }));
            }
            Event::WorkerLost { worker } => self.lose(worker, &mut out),
            Event::Heartbeat { worker } => {
                if let Some(w) = self.workers.get_mut(&worker) {
                    w.seen = now;
                }
            }
            Event::Report {
                worker,
                key,
                outcome,
            } => {
                if let Some(w) = self.workers.get_mut(&worker) {
                    w.seen = now;
                }
                self.report(worker, key, outcome, &mut out);
            }
            Event::Finished { query } => self.end(query, &mut out),
            Event::Tick => {}
        }
        self.expire(now, &mut out);
        self.assign(&mut out);
        out
    }

    /// Whether `worker` is registered and not lost.
    #[must_use]
    pub fn knows(&self, worker: u64) -> bool {
        self.workers.contains_key(&worker)
    }

    /// Whether `worker` may get new tasks. X4 makes this a policy.
    #[expect(clippy::unused_self, reason = "the hook a bad-node policy needs")]
    fn eligible(&self, _worker: u64) -> bool {
        true
    }

    /// Begins the current stage of `query`, passing over stages without
    /// tasks.
    fn start_stage(&mut self, query: u64, out: &mut Vec<Action>) {
        let Some(q) = self.queries.get_mut(&query) else {
            return;
        };
        loop {
            q.told.clear();
            q.waiting.clear();
            q.tasks.clear();
            let Some(&tasks) = q.stages.get(q.stage) else {
                out.push(Action::RootReady { query });
                return;
            };
            let stage = u32::try_from(q.stage).unwrap_or(u32::MAX);
            out.push(Action::Record(Record::StageStarted {
                query,
                stage,
                stage_attempt: 0,
            }));
            if tasks > 0 {
                q.waiting.extend(0..tasks);
                q.tasks.extend((0..tasks).map(|_| Task::default()));
                return;
            }
            out.push(Action::StageDone { query, stage });
            q.stage += 1;
        }
    }

    fn report(
        &mut self,
        worker: u64,
        key: TaskKey,
        outcome: Result<u32, String>,
        out: &mut Vec<Action>,
    ) {
        // Only the attempt that runs there counts: a repeated report, or one
        // of a lost worker or an ended query, changes nothing.
        let known = self.workers.get_mut(&worker);
        if !known.is_some_and(|w| w.running.remove(&key)) {
            return;
        }
        let Some(q) = self.queries.get_mut(&key.query) else {
            return;
        };
        let Some(task) = usize::try_from(key.partition)
            .ok()
            .and_then(|p| q.tasks.get_mut(p))
        else {
            return;
        };
        match outcome {
            Ok(committed) => {
                task.done = true;
                out.push(Action::Record(Record::TaskDone {
                    key: TaskKey {
                        attempt: committed,
                        ..key
                    },
                    worker,
                }));
                if q.tasks.iter().all(|t| t.done) {
                    out.push(Action::StageDone {
                        query: key.query,
                        stage: key.stage,
                    });
                    q.stage += 1;
                    self.start_stage(key.query, out);
                }
            }
            Err(error) if task.started >= MAX_ATTEMPTS => {
                let error = format!(
                    "task {} of stage {} failed {MAX_ATTEMPTS} times, the last time with: {error}",
                    key.partition, key.stage
                );
                self.fail(key.query, error, out);
            }
            Err(_) => {
                q.waiting.insert(key.partition);
            }
        }
    }

    /// Drops `worker`. Step 1 cannot recompute the outputs it held, so every
    /// query that used it fails.
    fn lose(&mut self, worker: u64, out: &mut Vec<Action>) {
        if self.workers.remove(&worker).is_none() {
            return;
        }
        out.push(Action::Record(Record::WorkerLost { worker }));
        let hit: Vec<u64> = self
            .queries
            .iter()
            .filter(|(_, q)| q.used.contains(&worker))
            .map(|(&id, _)| id)
            .collect();
        for query in hit {
            self.fail(query, format!("worker {worker} was lost"), out);
        }
    }

    fn fail(&mut self, query: u64, error: String, out: &mut Vec<Action>) {
        out.push(Action::Failed { query, error });
        self.end(query, out);
    }

    /// Forgets `query` and frees what the workers still hold of it.
    fn end(&mut self, query: u64, out: &mut Vec<Action>) {
        let Some(q) = self.queries.remove(&query) else {
            return;
        };
        for worker in q.used {
            let Some(w) = self.workers.get_mut(&worker) else {
                continue;
            };
            let before = w.running.len();
            w.running.retain(|k| k.query != query);
            if w.running.len() != before {
                out.push(Action::Cancel { worker, query });
            }
            out.push(Action::Release { worker, query });
        }
        out.push(Action::Record(Record::QueryDone { query }));
    }

    fn expire(&mut self, now: Duration, out: &mut Vec<Action>) {
        let silent: Vec<u64> = self
            .workers
            .iter()
            .filter(|(_, w)| now.saturating_sub(w.seen) >= WORKER_TIMEOUT)
            .map(|(&id, _)| id)
            .collect();
        for worker in silent {
            self.lose(worker, out);
        }
        let none = !self.workers.keys().any(|&w| self.eligible(w));
        let mut starved = Vec::new();
        for (&id, q) in &mut self.queries {
            if none && !q.waiting.is_empty() {
                let since = *q.starved.get_or_insert(now);
                if now.saturating_sub(since) >= NO_WORKER_TIMEOUT {
                    starved.push(id);
                }
            } else {
                q.starved = None;
            }
        }
        for query in starved {
            let error = format!("no worker for {} s", NO_WORKER_TIMEOUT.as_secs());
            self.fail(query, error, out);
        }
    }

    /// Hands waiting tasks to free slots: queries by age, tasks by
    /// partition, each to the worker with the fewest running tasks.
    fn assign(&mut self, out: &mut Vec<Action>) {
        let ids: Vec<u64> = self.queries.keys().copied().collect();
        for query in ids {
            let mut given: BTreeMap<u64, Vec<TaskKey>> = BTreeMap::new();
            loop {
                let free = self
                    .workers
                    .iter()
                    .filter(|&(&id, w)| w.running.len() < w.slots && self.eligible(id))
                    .min_by_key(|(id, w)| (w.running.len(), **id))
                    .map(|(&id, _)| id);
                let Some(worker) = free else { break };
                let Some(q) = self.queries.get_mut(&query) else {
                    break;
                };
                let Some(partition) = q.waiting.pop_first() else {
                    break;
                };
                let Some(task) = usize::try_from(partition)
                    .ok()
                    .and_then(|p| q.tasks.get_mut(p))
                else {
                    continue;
                };
                let key = TaskKey {
                    query,
                    stage: u32::try_from(q.stage).unwrap_or(u32::MAX),
                    stage_attempt: 0,
                    partition,
                    attempt: task.started,
                };
                task.started += 1;
                q.used.insert(worker);
                if let Some(w) = self.workers.get_mut(&worker) {
                    w.running.insert(key);
                }
                given.entry(worker).or_default().push(key);
            }
            let Some(q) = self.queries.get_mut(&query) else {
                continue;
            };
            for (worker, tasks) in given {
                if q.told.insert(worker) {
                    out.push(Action::RunStage {
                        worker,
                        query,
                        stage: u32::try_from(q.stage).unwrap_or(u32::MAX),
                        stage_attempt: 0,
                    });
                }
                out.extend(tasks.chunks(MAX_BATCH).map(|c| Action::RunTasks {
                    worker,
                    tasks: c.to_vec(),
                }));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const T0: Duration = Duration::ZERO;

    fn sched(workers: u64, slots: u32) -> Sched {
        let mut s = Sched::default();
        for worker in 1..=workers {
            s.handle(T0, Event::WorkerUp { worker, slots });
        }
        s
    }

    fn submit(s: &mut Sched, stages: &[u32]) -> Vec<Action> {
        s.handle(
            T0,
            Event::Submit {
                query: 1,
                stages: stages.to_vec(),
            },
        )
    }

    /// The task orders among `actions`.
    fn orders(actions: &[Action]) -> Vec<(u64, TaskKey)> {
        let mut out = Vec::new();
        for a in actions {
            if let Action::RunTasks { worker, tasks } = a {
                assert!(!tasks.is_empty() && tasks.len() <= MAX_BATCH);
                out.extend(tasks.iter().map(|&t| (*worker, t)));
            }
        }
        out
    }

    fn report(s: &mut Sched, (worker, key): (u64, TaskKey), ok: bool) -> Vec<Action> {
        let outcome = if ok {
            Ok(key.attempt)
        } else {
            Err("boom".into())
        };
        s.handle(
            T0,
            Event::Report {
                worker,
                key,
                outcome,
            },
        )
    }

    #[test]
    fn stages_run_one_after_another_and_the_root_last() {
        let mut s = sched(2, 2);
        let first = submit(&mut s, &[3, 0, 1]);
        let mut run = orders(&first);
        assert_eq!(
            run.iter()
                .map(|(w, k)| (*w, k.partition))
                .collect::<Vec<_>>(),
            [(1, 0), (1, 2), (2, 1)]
        );
        let told = |a: &[Action]| {
            a.iter()
                .filter(|a| matches!(a, Action::RunStage { .. }))
                .count()
        };
        assert_eq!(told(&first), 2);
        let last = run.pop().unwrap();
        for t in run {
            assert_eq!(orders(&report(&mut s, t, true)), []);
        }
        let next = report(&mut s, last, true);
        let done: Vec<u32> = next
            .iter()
            .filter_map(|a| match a {
                Action::StageDone { stage, .. } => Some(*stage),
                _ => None,
            })
            .collect();
        assert_eq!(done, [0, 1], "the empty stage ends at once");
        // The leader merges a stage's filters on `StageDone`, so it must
        // come before the next stage is sent out.
        let at = |want: fn(&Action) -> bool| next.iter().position(want).unwrap();
        assert!(
            at(|a| matches!(a, Action::StageDone { stage: 1, .. }))
                < at(|a| matches!(a, Action::RunStage { stage: 2, .. }))
        );
        let root = report(&mut s, orders(&next)[0], true);
        assert_eq!(root.last(), Some(&Action::RootReady { query: 1 }));
        let end = s.handle(T0, Event::Finished { query: 1 });
        assert!(end.contains(&Action::Release {
            worker: 1,
            query: 1
        }));
        assert!(end.contains(&Action::Release {
            worker: 2,
            query: 1
        }));
        assert!(!end.iter().any(|a| matches!(a, Action::Cancel { .. })));
    }

    #[test]
    fn a_failed_task_reruns_as_its_next_attempt_until_the_limit() {
        let mut s = sched(1, 1);
        let mut run = orders(&submit(&mut s, &[1]));
        for attempt in 0..MAX_ATTEMPTS {
            assert_eq!(run.len(), 1);
            assert_eq!(run[0].1.attempt, attempt);
            let next = report(&mut s, run[0], false);
            run = orders(&next);
            if attempt + 1 == MAX_ATTEMPTS {
                assert!(matches!(&next[0], Action::Failed { error, .. } if error.contains("boom")));
            }
        }
        assert_eq!(run, []);
    }

    #[test]
    fn repeated_and_stale_reports_change_nothing() {
        let mut s = sched(1, 2);
        let run = orders(&submit(&mut s, &[2]));
        let mut again = report(&mut s, run[0], false);
        let retry = orders(&again);
        again = report(&mut s, run[0], true);
        assert_eq!(again, [], "attempt 0 is over");
        assert_eq!(report(&mut s, (9, retry[0].1), true), [], "not its worker");
        assert_eq!(report(&mut s, retry[0], true).len(), 1);
        assert_eq!(report(&mut s, retry[0], true), []);
        let end = report(&mut s, run[1], true);
        assert_eq!(end.last(), Some(&Action::RootReady { query: 1 }));
    }

    #[test]
    fn a_silent_worker_is_lost_and_fails_the_queries_that_used_it() {
        let mut s = sched(2, 1);
        submit(&mut s, &[2]);
        let soon = WORKER_TIMEOUT / 2;
        s.handle(soon, Event::Heartbeat { worker: 2 });
        let out = s.handle(WORKER_TIMEOUT, Event::Tick);
        assert_eq!(
            out,
            [
                Action::Record(Record::WorkerLost { worker: 1 }),
                Action::Failed {
                    query: 1,
                    error: "worker 1 was lost".into()
                },
                Action::Cancel {
                    worker: 2,
                    query: 1
                },
                Action::Release {
                    worker: 2,
                    query: 1
                },
                Action::Record(Record::QueryDone { query: 1 }),
            ]
        );
        assert!(!s.knows(1) && s.knows(2));
    }

    #[test]
    fn a_query_waits_for_a_worker_but_not_for_ever() {
        let mut s = Sched::default();
        assert_eq!(orders(&submit(&mut s, &[1])), []);
        assert_eq!(s.handle(NO_WORKER_TIMEOUT / 2, Event::Tick), []);
        let out = s.handle(NO_WORKER_TIMEOUT, Event::Tick);
        assert!(matches!(&out[0], Action::Failed { error, .. } if error.contains("no worker")));

        let mut s = Sched::default();
        submit(&mut s, &[1]);
        let up = Event::WorkerUp {
            worker: 1,
            slots: 1,
        };
        assert_eq!(orders(&s.handle(NO_WORKER_TIMEOUT / 2, up)).len(), 1);
    }

    #[test]
    fn a_large_stage_goes_out_in_batches() {
        let mut s = sched(1, 200);
        let out = submit(&mut s, &[150]);
        let sizes: Vec<usize> = out
            .iter()
            .filter_map(|a| match a {
                Action::RunTasks { tasks, .. } => Some(tasks.len()),
                _ => None,
            })
            .collect();
        assert_eq!(sizes, [64, 64, 22]);
    }
}
