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
/// Failures of a task before its query fails.
pub const MAX_ATTEMPTS: u32 = 4;
/// Workers lost under a task before its query fails.
pub const MAX_WORKER_LOSSES: u32 = 8;
/// New attempts of a stage since it was last complete.
pub const MAX_STAGE_ATTEMPTS: u32 = 4;
/// Reruns of a stage in one query, complete in between or not.
pub const MAX_RERUNS: u32 = 16;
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

/// A map stage, as the scheduler sees it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StageSpec {
    /// Its task count.
    pub tasks: u32,
    /// The stages whose outputs it reads, all of them earlier ones.
    pub inputs: Vec<u32>,
}

/// Map outputs that a reader could not get.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Lost {
    /// The stage that made them.
    pub stage: u32,
    /// The worker that should hold them.
    pub worker: u64,
    /// The newest attempt of the stage that the reader knew of: an output
    /// made by a later one is not meant.
    pub stage_attempt: u32,
    /// One map partition, or everything the worker holds of the stage.
    pub partition: Option<u32>,
}

/// Why a task attempt failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failure {
    /// Its own error; it counts towards [`MAX_ATTEMPTS`].
    Task(String),
    /// An input is gone; the stage that made it answers for that.
    Lost(Lost),
}

/// What happened.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Event {
    /// A query to run: its map stages, in order. The root stage runs on the
    /// leader and is not counted.
    Submit {
        /// Its id; ids grow.
        query: u64,
        /// The map stages.
        stages: Vec<StageSpec>,
        /// The stages the root reads.
        root_inputs: Vec<u32>,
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
        outcome: Result<u32, Failure>,
    },
    /// A query's root stage stopped because an input is gone. It gets a new
    /// [`Action::RootReady`] once the input is there again.
    RootLost {
        /// The query.
        query: u64,
        /// What it could not read.
        lost: Lost,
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
    /// Every task of a stage is committed, for the first time: a rerun does
    /// not repeat this.
    StageDone {
        /// The query.
        query: u64,
        /// The stage.
        stage: u32,
    },
    /// Every map output the root reads is there: run the root stage.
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
        /// The map stages.
        stages: Vec<StageSpec>,
        /// The stages the root reads.
        root_inputs: Vec<u32>,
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
    /// A stage began, as its attempt 0.
    StageStarted {
        /// The query.
        query: u64,
        /// The stage.
        stage: u32,
    },
    /// Outputs of a stage are lost and are made again.
    Rerun {
        /// The query.
        query: u64,
        /// The stage.
        stage: u32,
        /// The attempt that makes them.
        stage_attempt: u32,
        /// The lost map partitions.
        maps: Vec<u32>,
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

#[derive(Clone, Debug, Default)]
struct Task {
    /// Attempts started so far, over all stage attempts: the next number.
    started: u32,
    failures: u32,
    /// Workers lost while they ran it.
    losses: u32,
    /// Where its output is.
    done: Option<Place>,
}

#[derive(Clone, Copy, Debug)]
struct Place {
    stage_attempt: u32,
    worker: u64,
}

#[derive(Debug, Default)]
struct Stage {
    inputs: Vec<u32>,
    tasks: Vec<Task>,
    waiting: BTreeSet<u32>,
    started: bool,
    /// Was complete at least once.
    completed: bool,
    attempt: u32,
    /// Attempts begun since it was last complete.
    since: u32,
    reruns: u32,
    /// Lost partitions that no record names yet.
    lost: BTreeSet<u32>,
    /// One of them was made by the running attempt, which commits an output
    /// only once: a new attempt has to make it.
    stale: bool,
    /// The workers told about this attempt and the places of its inputs.
    told: BTreeSet<u64>,
}

impl Stage {
    fn new(spec: &StageSpec) -> Self {
        Self {
            inputs: spec.inputs.clone(),
            tasks: (0..spec.tasks).map(|_| Task::default()).collect(),
            waiting: (0..spec.tasks).collect(),
            ..Self::default()
        }
    }

    fn task(&mut self, partition: u32) -> Option<&mut Task> {
        self.tasks.get_mut(usize::try_from(partition).ok()?)
    }

    fn whole(&self) -> bool {
        self.tasks.iter().all(|t| t.done.is_some())
    }

    /// Gives up the outputs that `gone` picks.
    fn give_up(&mut self, gone: impl Fn(u32, Place) -> bool) {
        for (partition, task) in (0u32..).zip(&mut self.tasks) {
            let Some(place) = task.done.filter(|&p| gone(partition, p)) else {
                continue;
            };
            task.done = None;
            self.waiting.insert(partition);
            self.lost.insert(partition);
            self.stale |= place.stage_attempt == self.attempt;
        }
    }
}

#[derive(Debug)]
struct Query {
    stages: Vec<Stage>,
    root_inputs: Vec<u32>,
    /// The stage that gets tasks now; `None` while the root runs.
    current: Option<usize>,
    root_runs: bool,
    /// The workers that ran a task of the query: they hold its outputs.
    used: BTreeSet<u64>,
    /// Since when tasks wait with no worker at all.
    starved: Option<Duration>,
}

impl Query {
    fn stage(&mut self, stage: u32) -> Option<&mut Stage> {
        self.stages.get_mut(usize::try_from(stage).ok()?)
    }

    /// The first stage that has to run: one that never was complete, or one
    /// that lost outputs which the root or a stage that has to run reads.
    /// Everything it reads itself is there, as inputs are earlier stages.
    fn next_stage(&self) -> Option<usize> {
        let mut read: BTreeSet<u32> = self.root_inputs.iter().copied().collect();
        let mut first = None;
        for (i, stage) in self.stages.iter().enumerate().rev() {
            let is_read = u32::try_from(i).is_ok_and(|i| read.contains(&i));
            if !stage.completed || (is_read && !stage.whole()) {
                read.extend(&stage.inputs);
                first = Some(i);
            }
        }
        first
    }

    /// Gives up what a reader could not get.
    fn give_up(&mut self, lost: Lost) {
        if let Some(stage) = self.stage(lost.stage) {
            stage.give_up(|partition, place| {
                place.worker == lost.worker
                    && place.stage_attempt <= lost.stage_attempt
                    && lost.partition.is_none_or(|p| p == partition)
            });
        }
    }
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
            Event::Submit {
                query,
                stages,
                root_inputs,
            } => {
                self.queries.insert(
                    query,
                    Query {
                        stages: stages.iter().map(Stage::new).collect(),
                        root_inputs: root_inputs.clone(),
                        current: None,
                        root_runs: false,
                        used: BTreeSet::new(),
                        starved: None,
                    },
                );
                out.push(Action::Record(Record::Submitted {
                    query,
                    stages,
                    root_inputs,
                }));
                self.advance(query, &mut out);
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
            Event::RootLost { query, lost } => {
                if let Some(q) = self.queries.get_mut(&query) {
                    q.root_runs = false;
                    q.give_up(lost);
                    self.advance(query, &mut out);
                }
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

    /// Picks what `query` runs next: a stage, or the root once all it reads
    /// is there. Called whenever a stage got complete or lost an output.
    fn advance(&mut self, query: u64, out: &mut Vec<Action>) {
        let Some(q) = self.queries.get_mut(&query) else {
            return;
        };
        loop {
            q.current = q.next_stage();
            let Some((i, s)) = q.current.and_then(|i| Some((i, q.stages.get_mut(i)?))) else {
                if !q.root_runs {
                    q.root_runs = true;
                    out.push(Action::RootReady { query });
                }
                return;
            };
            let stage = u32::try_from(i).unwrap_or(u32::MAX);
            if !s.started {
                s.started = true;
                out.push(Action::Record(Record::StageStarted { query, stage }));
                if s.tasks.is_empty() {
                    s.completed = true;
                    out.push(Action::StageDone { query, stage });
                    continue;
                }
            }
            if s.lost.is_empty() {
                return;
            }
            s.reruns += 1;
            if std::mem::take(&mut s.stale) {
                s.attempt += 1;
                s.since += 1;
                s.told.clear();
            }
            if s.since > MAX_STAGE_ATTEMPTS || s.reruns > MAX_RERUNS {
                let error = format!(
                    "stage {stage} lost outputs too often: {} attempts since it was last \
                     complete, {} reruns",
                    s.since, s.reruns
                );
                self.fail(query, error, out);
                return;
            }
            out.push(Action::Record(Record::Rerun {
                query,
                stage,
                stage_attempt: s.attempt,
                maps: std::mem::take(&mut s.lost).into_iter().collect(),
            }));
            return;
        }
    }

    fn report(
        &mut self,
        worker: u64,
        key: TaskKey,
        outcome: Result<u32, Failure>,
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
        let Some(stage) = q.stage(key.stage) else {
            return;
        };
        let reads = match &outcome {
            Err(Failure::Lost(lost)) => stage.inputs.contains(&lost.stage),
            _ => false,
        };
        let Some(task) = stage.task(key.partition) else {
            return;
        };
        let error = match outcome {
            Ok(committed) => {
                task.done = Some(Place {
                    stage_attempt: key.stage_attempt,
                    worker,
                });
                out.push(Action::Record(Record::TaskDone {
                    key: TaskKey {
                        attempt: committed,
                        ..key
                    },
                    worker,
                }));
                if stage.whole() {
                    stage.since = 0;
                    if !std::mem::replace(&mut stage.completed, true) {
                        out.push(Action::StageDone {
                            query: key.query,
                            stage: key.stage,
                        });
                    }
                    // Its readers have to learn where the outputs are now.
                    for reader in &mut q.stages {
                        if reader.inputs.contains(&key.stage) {
                            reader.told.clear();
                        }
                    }
                    self.advance(key.query, out);
                }
                return;
            }
            Err(Failure::Lost(lost)) if reads => {
                stage.waiting.insert(key.partition);
                q.give_up(lost);
                self.advance(key.query, out);
                return;
            }
            Err(Failure::Lost(lost)) => format!("cannot read {lost:?}, which is no input"),
            Err(Failure::Task(error)) => error,
        };
        task.failures += 1;
        if task.failures < MAX_ATTEMPTS {
            stage.waiting.insert(key.partition);
            return;
        }
        let error = format!(
            "task {} of stage {} failed {MAX_ATTEMPTS} times, the last time with: {error}",
            key.partition, key.stage
        );
        self.fail(key.query, error, out);
    }

    /// Drops `worker`: its tasks go to others, and the outputs it held are
    /// made again if something still reads them.
    fn lose(&mut self, worker: u64, out: &mut Vec<Action>) {
        let Some(gone) = self.workers.remove(&worker) else {
            return;
        };
        out.push(Action::Record(Record::WorkerLost { worker }));
        let mut failed = BTreeMap::new();
        for key in gone.running {
            let stage = self
                .queries
                .get_mut(&key.query)
                .and_then(|q| q.stage(key.stage));
            let Some(stage) = stage else { continue };
            stage.waiting.insert(key.partition);
            if let Some(task) = stage.task(key.partition) {
                task.losses += 1;
                if task.losses >= MAX_WORKER_LOSSES {
                    let error = format!(
                        "task {} of stage {} lost its worker {MAX_WORKER_LOSSES} times",
                        key.partition, key.stage
                    );
                    failed.insert(key.query, error);
                }
            }
        }
        let mut hit = Vec::new();
        for (&id, q) in &mut self.queries {
            if q.used.remove(&worker) {
                for stage in &mut q.stages {
                    stage.told.remove(&worker);
                    stage.give_up(|_, place| place.worker == worker);
                }
                hit.push(id);
            }
        }
        for query in hit {
            match failed.remove(&query) {
                Some(error) => self.fail(query, error, out),
                None => self.advance(query, out),
            }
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
            let waits = q.current.and_then(|i| q.stages.get(i));
            if none && waits.is_some_and(|s| !s.waiting.is_empty()) {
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
                let Some((i, stage)) = q.current.and_then(|i| Some((i, q.stages.get_mut(i)?)))
                else {
                    break;
                };
                let Some(partition) = stage.waiting.pop_first() else {
                    break;
                };
                let stage_attempt = stage.attempt;
                let Some(task) = stage.task(partition) else {
                    continue;
                };
                let key = TaskKey {
                    query,
                    stage: u32::try_from(i).unwrap_or(u32::MAX),
                    stage_attempt,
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
            for (worker, tasks) in given {
                let Some(&TaskKey {
                    stage,
                    stage_attempt,
                    ..
                }) = tasks.first()
                else {
                    continue;
                };
                let run = self.queries.get_mut(&query).and_then(|q| q.stage(stage));
                if run.is_some_and(|s| s.told.insert(worker)) {
                    out.push(Action::RunStage {
                        worker,
                        query,
                        stage,
                        stage_attempt,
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

    /// Submits query 1 as a chain: each stage reads the one before it, the
    /// root the last one.
    fn submit(s: &mut Sched, stages: &[u32]) -> Vec<Action> {
        let mut inputs = Vec::new();
        let mut specs = Vec::new();
        for (i, &tasks) in (0u32..).zip(stages) {
            specs.push(StageSpec { tasks, inputs });
            inputs = vec![i];
        }
        s.handle(
            T0,
            Event::Submit {
                query: 1,
                stages: specs,
                root_inputs: inputs,
            },
        )
    }

    /// Reports success for `run` and for all that follows from it, until no
    /// order comes any more; returns the last actions.
    fn finish(s: &mut Sched, mut run: Vec<(u64, TaskKey)>) -> Vec<Action> {
        let mut last = Vec::new();
        while !run.is_empty() {
            let mut next = Vec::new();
            for t in run {
                last = report(s, t, true);
                next.extend(orders(&last));
            }
            run = next;
        }
        last
    }

    fn fail_fetch(s: &mut Sched, (worker, key): (u64, TaskKey), lost: Lost) -> Vec<Action> {
        let outcome = Err(Failure::Lost(lost));
        s.handle(
            T0,
            Event::Report {
                worker,
                key,
                outcome,
            },
        )
    }

    fn lose(s: &mut Sched, worker: u64) -> Vec<Action> {
        s.handle(T0, Event::WorkerLost { worker })
    }

    fn reruns(actions: &[Action]) -> Vec<(u32, u32, Vec<u32>)> {
        let mut out = Vec::new();
        for a in actions {
            if let Action::Record(Record::Rerun {
                stage,
                stage_attempt,
                maps,
                ..
            }) = a
            {
                out.push((*stage, *stage_attempt, maps.clone()));
            }
        }
        out
    }

    const READY: Action = Action::RootReady { query: 1 };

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
            Err(Failure::Task("boom".into()))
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
    fn a_silent_worker_is_lost_and_its_tasks_move() {
        let mut s = sched(2, 1);
        let run = orders(&submit(&mut s, &[2]));
        s.handle(WORKER_TIMEOUT / 2, Event::Heartbeat { worker: 2 });
        let out = s.handle(WORKER_TIMEOUT, Event::Tick);
        assert_eq!(out, [Action::Record(Record::WorkerLost { worker: 1 })]);
        assert!(!s.knows(1) && s.knows(2));
        assert_eq!(report(&mut s, run[0], true), [], "a lost worker's report");
        let moved = orders(&report(&mut s, run[1], true));
        let again = TaskKey {
            attempt: 1,
            ..run[0].1
        };
        assert_eq!(moved, [(2, again)]);
        assert_eq!(finish(&mut s, moved).last(), Some(&READY));
    }

    #[test]
    fn a_lost_worker_costs_only_the_outputs_it_held() {
        let mut s = sched(2, 2);
        let first = orders(&submit(&mut s, &[4, 2]));
        let mut second = Vec::new();
        for t in first {
            second.extend(orders(&report(&mut s, t, true)));
        }
        assert_eq!(second.len(), 2);
        let out = lose(&mut s, 1);
        // Stage 0's outputs of worker 1 come first, as a new attempt; the
        // stage that reads them waits, but its running task goes on.
        assert_eq!(reruns(&out), [(0, 1, vec![0, 2])]);
        let rerun = orders(&out);
        assert_eq!(rerun.len(), 1, "worker 2 has one free slot");
        assert_eq!((rerun[0].1.stage, rerun[0].1.stage_attempt), (0, 1));
        let other = second.iter().find(|t| t.0 == 2).unwrap();
        let mut run = orders(&report(&mut s, *other, true));
        run.extend(rerun);
        let mut all = Vec::new();
        for t in run {
            all.extend(report(&mut s, t, true));
        }
        assert!(
            !all.iter()
                .any(|a| matches!(a, Action::StageDone { stage: 0, .. })),
            "a stage is done once"
        );
        // Worker 2 knew stage 1 already, but not where its inputs are now.
        assert!(all.iter().any(|a| matches!(
            a,
            Action::RunStage {
                worker: 2,
                stage: 1,
                stage_attempt: 0,
                ..
            }
        )));
        assert_eq!(finish(&mut s, orders(&all)).last(), Some(&READY));
    }

    #[test]
    fn an_output_nobody_reads_any_more_is_made_again_only_when_needed() {
        let mut s = sched(1, 1);
        let run = orders(&submit(&mut s, &[1, 1, 1]));
        let run = orders(&report(&mut s, run[0], true));
        s.handle(
            T0,
            Event::WorkerUp {
                worker: 2,
                slots: 1,
            },
        );
        // Worker 1 made stages 0 and 1, worker 2 runs nothing yet.
        let run = orders(&report(&mut s, run[0], true));
        assert_eq!((run[0].0, run[0].1.stage), (1, 2));
        // All it held is needed again, from the first stage on.
        let out = lose(&mut s, 1);
        assert_eq!(reruns(&out), [(0, 1, vec![0])]);
        let out = report(&mut s, orders(&out)[0], true);
        assert_eq!(reruns(&out), [(1, 1, vec![0])]);
        let out = report(&mut s, orders(&out)[0], true);
        assert_eq!(orders(&out)[0].1.stage, 2);
        assert_eq!(report(&mut s, orders(&out)[0], true).last(), Some(&READY));

        // Stage 0 on worker 1, the rest on worker 2: losing worker 1 costs
        // nothing.
        let mut s = sched(1, 1);
        let run = orders(&submit(&mut s, &[1, 1]));
        s.handle(
            T0,
            Event::WorkerUp {
                worker: 2,
                slots: 2,
            },
        );
        let run = orders(&report(&mut s, run[0], true));
        assert_eq!(run[0].0, 1);
        lose(&mut s, 1);
        let out = finish(&mut s, vec![]);
        assert_eq!(out, []);
    }

    #[test]
    fn a_failed_fetch_reruns_the_maps_and_does_not_count_for_the_reader() {
        let mut s = sched(2, 2);
        let first = orders(&submit(&mut s, &[4, 2]));
        let mut readers = Vec::new();
        for t in first {
            readers.extend(orders(&report(&mut s, t, true)));
        }
        let lost = Lost {
            stage: 0,
            worker: 1,
            stage_attempt: 0,
            partition: None,
        };
        let out = fail_fetch(&mut s, readers[0], lost);
        assert_eq!(reruns(&out), [(0, 1, vec![0, 2])]);
        // The other reader finds the same: nothing more is lost by that.
        let more = fail_fetch(&mut s, readers[1], lost);
        assert_eq!(reruns(&more), []);
        let mut run = orders(&out);
        run.extend(orders(&more));
        assert!(run.iter().all(|t| t.1.stage == 0));
        assert_eq!(run.len(), 2);
        let mut next = orders(&report(&mut s, run[0], true));
        next.extend(orders(&report(&mut s, run[1], true)));
        assert_eq!(
            next.iter()
                .map(|t| (t.1.stage, t.1.attempt))
                .collect::<Vec<_>>(),
            [(1, 1), (1, 1)]
        );
        // A late report of the old place does not touch the new outputs.
        let late = fail_fetch(&mut s, next[0], lost);
        assert_eq!(reruns(&late), []);
        next[0] = orders(&late)[0];
        assert_eq!(finish(&mut s, next).last(), Some(&READY));
    }

    #[test]
    fn a_stage_that_never_gets_whole_ends_the_query() {
        let mut s = sched(1, 1);
        let run = orders(&submit(&mut s, &[1, 1]));
        let mut run = orders(&report(&mut s, run[0], true));
        for attempt in 0.. {
            let lost = Lost {
                stage: 0,
                worker: 1,
                stage_attempt: attempt,
                partition: Some(0),
            };
            let out = fail_fetch(&mut s, run[0], lost);
            if attempt == MAX_RERUNS {
                assert!(out.iter().any(
                    |a| matches!(a, Action::Failed { error, .. } if error.contains("too often"))
                ));
                break;
            }
            assert_eq!(reruns(&out), [(0, attempt + 1, vec![0])]);
            run = orders(&report(&mut s, orders(&out)[0], true));
        }
    }

    #[test]
    fn a_stage_attempt_that_is_never_whole_is_limited_too() {
        // Two tasks: one finishes and is lost with its worker, again and
        // again, while the other one runs on.
        let mut s = sched(2, 1);
        submit(&mut s, &[2]);
        for n in 0..=MAX_STAGE_ATTEMPTS {
            let worker = if n == 0 { 1 } else { u64::from(n) + 2 };
            let key = TaskKey {
                query: 1,
                stage: 0,
                stage_attempt: n,
                partition: 0,
                attempt: n,
            };
            report(&mut s, (worker, key), true);
            let out = lose(&mut s, worker);
            let failed = out.iter().any(|a| matches!(a, Action::Failed { .. }));
            assert_eq!(failed, n == MAX_STAGE_ATTEMPTS);
            s.handle(
                T0,
                Event::WorkerUp {
                    worker: worker.max(2) + 1,
                    slots: 1,
                },
            );
        }
    }

    #[test]
    fn a_root_without_its_input_starts_again_once_it_is_back() {
        let mut s = sched(2, 1);
        let run = orders(&submit(&mut s, &[2]));
        assert_eq!(finish(&mut s, run).last(), Some(&READY));
        // The leader still reads when the worker goes: the outputs come back
        // first, the root starts only after it gave up.
        let run = orders(&lose(&mut s, 1));
        assert_eq!(run.len(), 1);
        assert!(!report(&mut s, run[0], true).contains(&READY));
        let lost = Lost {
            stage: 0,
            worker: 1,
            stage_attempt: 0,
            partition: None,
        };
        let out = s.handle(T0, Event::RootLost { query: 1, lost });
        assert_eq!(out, [READY]);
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
