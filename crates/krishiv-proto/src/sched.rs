// SPDX-License-Identifier: Apache-2.0
//! The task scheduler, as a state machine without I/O, clock or network:
//! events and the time go in, orders and records come out. The leader's actor
//! drives it; a test drives it the same way.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

mod gang;
mod pin;
mod slow;

use gang::{Assigned, Gang};
pub use gang::{PIPE_GRACE, Pipes};
use slow::Slow;
pub use slow::{Read, SlowPolicy};

/// A worker is lost when nothing was heard from it for this long.
pub const WORKER_TIMEOUT: Duration = Duration::from_secs(5);
/// A query fails when no worker could take its tasks for this long.
pub const NO_WORKER_TIMEOUT: Duration = Duration::from_secs(30);
/// The error class of a query whose task ran out of tries or of workers it ran on.
const TASK_RETRIES: &str = "KRISHIV_TASK_RETRIES_EXHAUSTED";
/// The error class of a query whose stage lost its outputs more often than it may run again.
const STAGE_RETRIES: &str = "KRISHIV_STAGE_RETRIES_EXHAUSTED";
/// The error class of a query that waited too long without any worker.
const NO_WORKER: &str = "KRISHIV_NO_WORKER_AVAILABLE";

/// Failures of a task before its query fails.
pub const MAX_ATTEMPTS: u32 = 4;
/// Workers lost under a task before its query fails.
pub const MAX_WORKER_LOSSES: u32 = 8;
/// New attempts of a stage since it was last complete.
pub const MAX_STAGE_ATTEMPTS: u32 = 4;
/// Reruns of a stage in one query, complete in between or not.
pub const MAX_RERUNS: u32 = 16;
/// How long the workers that hold a resumed query's outputs may take to
/// register with the new leader before their outputs count as lost.
pub const ABSENT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a task waits after its first failure; the wait doubles with each
/// further one.
pub const RETRY_WAIT: Duration = Duration::from_millis(100);
/// Tasks in one order.
pub const MAX_BATCH: usize = 256;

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
    /// Those of them whose rows may come over streams.
    pub piped: Vec<u32>,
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

/// Where a committed map output is, as an earlier leader recorded it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Made {
    /// The stage that made it.
    pub stage: u32,
    /// The attempt of the stage.
    pub stage_attempt: u32,
    /// The map partition.
    pub partition: u32,
    /// The worker that holds it.
    pub worker: u64,
}

/// Why a task attempt failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failure {
    /// Its own error; it counts towards [`MAX_ATTEMPTS`].
    Task(String),
    /// An error that every attempt would repeat, such as a failed cast: it
    /// ends the query at once.
    Final(String),
    /// An input is gone; the stage that made it answers for that.
    Lost(Lost),
    /// A stream broke because of the task at its other end, whose own report
    /// tells more. Only tasks of a group have streams.
    Pipe(String),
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
    /// A query that an earlier leader ran. Its recorded outputs count once
    /// their workers registered here.
    Resume {
        /// Its id.
        query: u64,
        /// The map stages.
        stages: Vec<StageSpec>,
        /// The stages the root reads.
        root_inputs: Vec<u32>,
        /// The committed outputs.
        outputs: Vec<Made>,
        /// The first number for a new attempt of any of its tasks: above all
        /// that earlier leaders gave out.
        first_attempt: u32,
    },
    /// A worker of an earlier leader registered and named all it has.
    Adopt {
        /// Its id.
        worker: u64,
        /// How many tasks it runs at once.
        slots: u32,
        /// The outputs it holds, each with its committed attempt.
        held: Vec<TaskKey>,
        /// The attempts it runs.
        running: Vec<TaskKey>,
    },
    /// The version of a worker that is about to come up; it never changes.
    Speaks {
        /// The worker.
        worker: u64,
        /// Its version.
        version: u32,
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
    /// What a worker's tasks read from other workers since it last said so.
    Reads {
        /// The worker that read.
        worker: u64,
        /// One entry per worker it read from.
        reads: Vec<Read>,
    },
    /// Task attempts ended. All of them count before free slots get new
    /// tasks, so that a worker gets these in one batch too.
    Reports {
        /// The worker that ran them.
        worker: u64,
        /// Each attempt with the committed attempt, or why it failed.
        reports: Vec<(TaskKey, Result<u32, Failure>)>,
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
        /// Its streams, if it runs in a group.
        pipes: Option<Pipes>,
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
    /// Stop one attempt: another one of the same task was first.
    CancelTask {
        /// The worker.
        worker: u64,
        /// The attempt.
        key: TaskKey,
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
    /// Stages joined by pipelined exchanges start together, or they turn out
    /// to need more slots than there are and run one after the other.
    Group {
        /// The query.
        query: u64,
        /// The stages; the last one keeps its output.
        stages: Vec<u32>,
        /// How often the group started before.
        generation: u32,
        /// Whether the exchanges between them are pipelined.
        pipelined: bool,
    },
    /// A group stopped and starts again as a whole.
    Regroup {
        /// The query.
        query: u64,
        /// The stages.
        stages: Vec<u32>,
        /// The number of the next start.
        generation: u32,
        /// Why it stopped.
        error: String,
    },
    /// A worker is slow and gets no new tasks for a while.
    WorkerSlow {
        /// The worker.
        worker: u64,
        /// Its time in percent of what the others need.
        percent: u64,
        /// What is slow: its `tasks`, or `reads` from it.
        reason: &'static str,
        /// The end of the exclusion.
        until: Duration,
    },
    /// The tasks of a query go to workers of one version only.
    Pinned {
        /// The query.
        query: u64,
        /// The version.
        version: u32,
    },
    /// An excluded worker gets tasks again.
    WorkerBack {
        /// The worker.
        worker: u64,
    },
    /// A late task got a second attempt.
    Duplicate {
        /// The second attempt.
        key: TaskKey,
        /// Its worker.
        worker: u64,
        /// The worker of the first attempt.
        from: u64,
        /// Why: the first is `late`, its worker is `excluded`, or its inputs
        /// `moved`.
        reason: &'static str,
    },
    /// Outputs at an excluded worker are made again elsewhere.
    OutputsMoved {
        /// The query.
        query: u64,
        /// The worker.
        worker: u64,
        /// Their stages.
        stages: Vec<u32>,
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
    /// The worker it failed on last: another one is preferred.
    avoid: Option<u64>,
    /// It gets no new attempt before this time.
    not_before: Duration,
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
    /// How many of them have no output.
    open: usize,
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
            open: usize::try_from(spec.tasks).unwrap_or(usize::MAX),
            waiting: (0..spec.tasks).collect(),
            ..Self::default()
        }
    }

    fn task(&mut self, partition: u32) -> Option<&mut Task> {
        self.tasks.get_mut(usize::try_from(partition).ok()?)
    }

    fn whole(&self) -> bool {
        self.open == 0
    }

    /// Notes where the output of a partition is.
    fn place(&mut self, partition: u32, place: Place) {
        let Some(task) = self.task(partition) else {
            return;
        };
        if task.done.replace(place).is_none() {
            self.open -= 1;
        }
        self.waiting.remove(&partition);
    }

    /// Whether an output of it is at one of `workers`.
    fn is_at(&self, workers: &BTreeMap<u64, Duration>) -> bool {
        let mut places = self.tasks.iter().filter_map(|t| t.done);
        !workers.is_empty() && places.any(|p| workers.contains_key(&p.worker))
    }

    /// Gives up the outputs that `gone` picks.
    fn give_up(&mut self, gone: impl Fn(u32, Place) -> bool) {
        for (partition, task) in (0u32..).zip(&mut self.tasks) {
            let Some(place) = task.done.filter(|&p| gone(partition, p)) else {
                continue;
            };
            task.done = None;
            self.open += 1;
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
    /// The groups of stages that run at once, by their last stage.
    gangs: BTreeMap<usize, Gang>,
    /// The stage that gets tasks now; `None` while the root runs.
    current: Option<usize>,
    root_runs: bool,
    /// The workers that ran a task of the query: they hold its outputs.
    used: BTreeSet<u64>,
    /// The version of the workers it runs on.
    version: Option<u32>,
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
            // A group runs, and runs again, as its last stage says.
            if self.sink_of(i).is_some_and(|sink| sink != i) {
                continue;
            }
            let is_read = u32::try_from(i).is_ok_and(|i| read.contains(&i));
            if !stage.completed || (is_read && !stage.whole()) {
                read.extend(self.needs(i));
                first = Some(i);
            }
        }
        first
    }

    /// The first task that waits and may run at `now`, and the worker that it
    /// should not go to.
    fn next_task(&self, now: Duration) -> Option<(u32, Option<u64>)> {
        let stage = self.stages.get(self.current?)?;
        stage.waiting.iter().find_map(|&partition| {
            let task = stage.tasks.get(usize::try_from(partition).ok()?)?;
            (task.not_before <= now).then_some((partition, task.avoid))
        })
    }

    /// Whether one of `stages` has an output at one of `workers`.
    fn any_at(&self, stages: &[u32], workers: &BTreeMap<u64, Duration>) -> bool {
        let mut stages = stages.iter().filter_map(|&i| usize::try_from(i).ok());
        stages.any(|i| self.stages.get(i).is_some_and(|s| s.is_at(workers)))
    }

    /// Whether the stage to run has to wait for a worker of an earlier
    /// leader: outputs it reads, or some of its own, are there.
    fn held_up(&self, absent: &BTreeMap<u64, Duration>) -> bool {
        let Some(i) = self.current else {
            return false;
        };
        self.stages.get(i).is_some_and(|s| s.is_at(absent)) || self.any_at(&self.needs(i), absent)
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
    /// Workers that hold outputs of resumed queries and did not register
    /// yet, and until when they may.
    absent: BTreeMap<u64, Duration>,
    slow: Slow,
    /// The version of each worker that said so.
    versions: BTreeMap<u64, u32>,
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
                        version: None,
                        starved: None,
                        gangs: gang::groups(&stages, &root_inputs),
                    },
                );
                out.push(Action::Record(Record::Submitted {
                    query,
                    stages,
                    root_inputs,
                }));
                self.advance(query, &mut out);
            }
            Event::Resume {
                query,
                stages,
                root_inputs,
                outputs,
                first_attempt,
            } => {
                let stages = stages.iter().map(Stage::new).collect();
                self.resume(
                    now,
                    query,
                    (stages, root_inputs),
                    &outputs,
                    first_attempt,
                    &mut out,
                );
            }
            Event::Adopt {
                worker,
                slots,
                held,
                running,
            } => {
                if let Some(w) = self.workers.get_mut(&worker) {
                    // The answer to the first call was lost.
                    w.seen = now;
                } else {
                    self.arrive(now, worker, slots, &mut out);
                    self.adopt(worker, &held, &running, &mut out);
                }
            }
            Event::Speaks { worker, version } => {
                self.versions.insert(worker, version);
            }
            Event::WorkerUp { worker, slots } => self.arrive(now, worker, slots, &mut out),
            Event::WorkerLost { worker } => self.lose(worker, &mut out),
            Event::Heartbeat { worker } => {
                if let Some(w) = self.workers.get_mut(&worker) {
                    w.seen = now;
                }
            }
            Event::Reads { worker, reads } => self.slow.read(worker, &reads),
            Event::Reports { worker, reports } => {
                if let Some(w) = self.workers.get_mut(&worker) {
                    w.seen = now;
                }
                for (key, outcome) in reports {
                    self.report(now, worker, key, outcome, &mut out);
                }
            }
            Event::RootLost { query, lost } => {
                if let Some(q) = self.queries.get_mut(&query) {
                    q.root_runs = false;
                    q.give_up(lost);
                    self.advance(query, &mut out);
                }
            }
            Event::Finished { query } => self.end(query, &mut out),
            Event::Tick => {
                self.judge(now, &mut out);
            }
        }
        self.expire(now, &mut out);
        self.assign(now, &mut out);
        self.duplicate(now, &mut out);
        self.watch(now);
        out
    }

    fn arrive(&mut self, now: Duration, worker: u64, slots: u32, out: &mut Vec<Action>) {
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

    fn resume(
        &mut self,
        now: Duration,
        query: u64,
        (stages, root_inputs): (Vec<Stage>, Vec<u32>),
        outputs: &[Made],
        first_attempt: u32,
        out: &mut Vec<Action>,
    ) {
        let mut q = Query {
            stages,
            root_inputs,
            gangs: BTreeMap::new(),
            current: None,
            root_runs: false,
            used: BTreeSet::new(),
            version: None,
            starved: None,
        };
        for task in q.stages.iter_mut().flat_map(|s| &mut s.tasks) {
            task.started = first_attempt;
        }
        for made in outputs {
            let Some(stage) = q.stage(made.stage) else {
                continue;
            };
            if stage.task(made.partition).is_none() {
                continue;
            }
            let place = Place {
                stage_attempt: made.stage_attempt,
                worker: made.worker,
            };
            stage.place(made.partition, place);
            stage.attempt = stage.attempt.max(made.stage_attempt);
            q.used.insert(made.worker);
            if !self.workers.contains_key(&made.worker) {
                let until = now.saturating_add(ABSENT_TIMEOUT);
                self.absent.entry(made.worker).or_insert(until);
            }
        }
        for (stage, s) in (0u32..).zip(&mut q.stages) {
            if !s.tasks.is_empty() && s.whole() {
                s.started = true;
                s.completed = true;
                out.push(Action::StageDone { query, stage });
            }
        }
        self.queries.insert(query, q);
        self.advance(query, out);
    }

    /// Takes over what a worker of an earlier leader has: outputs that no
    /// record names, and running attempts of tasks that nobody else got yet.
    fn adopt(&mut self, worker: u64, held: &[TaskKey], running: &[TaskKey], out: &mut Vec<Action>) {
        self.absent.remove(&worker);
        let has: BTreeSet<(u64, u32, u32, u32)> = held
            .iter()
            .map(|k| (k.query, k.stage, k.stage_attempt, k.partition))
            .collect();
        for (&id, q) in &mut self.queries {
            let kept = q.kept();
            for (i, stage) in (0u32..).zip(&mut q.stages) {
                if !kept.contains(&i) {
                    continue;
                }
                stage.give_up(|partition, place| {
                    place.worker == worker
                        && !has.contains(&(id, i, place.stage_attempt, partition))
                });
            }
        }
        // A group that lost a worker starts again as a whole: what the worker
        // still has of it is of no use.
        let single = |key: &&TaskKey| {
            let q = self.queries.get(&key.query);
            let stage = usize::try_from(key.stage).ok();
            !q.is_some_and(|q| stage.is_some_and(|i| q.sink_of(i).is_some()))
        };
        let held: Vec<TaskKey> = held.iter().filter(single).copied().collect();
        let running: Vec<TaskKey> = running.iter().filter(single).copied().collect();
        for key in held.iter().chain(&running) {
            let Some(q) = self.queries.get_mut(&key.query) else {
                continue;
            };
            q.used.insert(worker);
            let Some(stage) = q.stage(key.stage) else {
                continue;
            };
            if key.stage_attempt > stage.attempt {
                stage.attempt = key.stage_attempt;
                stage.stale = false;
                stage.told.clear();
            }
        }
        for key in held {
            let stage = self
                .queries
                .get_mut(&key.query)
                .and_then(|q| q.stage(key.stage));
            let open = stage.and_then(|s| s.task(key.partition));
            if open.is_some_and(|t| t.done.is_none()) {
                self.done(worker, key, out);
            }
        }
        for key in running {
            let stage = self
                .queries
                .get_mut(&key.query)
                .and_then(|q| q.stage(key.stage));
            if stage.is_some_and(|s| s.waiting.remove(&key.partition))
                && let Some(w) = self.workers.get_mut(&worker)
            {
                w.running.insert(key);
            }
        }
        let ids: Vec<u64> = self.queries.keys().copied().collect();
        for query in ids {
            self.advance(query, out);
        }
    }

    /// Whether `worker` is registered and not lost.
    #[must_use]
    pub fn knows(&self, worker: u64) -> bool {
        self.workers.contains_key(&worker)
    }

    /// Whether `worker` holds outputs of a resumed query and may still
    /// register.
    #[must_use]
    pub fn awaits(&self, worker: u64) -> bool {
        self.absent.contains_key(&worker)
    }

    /// Picks what `query` runs next: a stage, or the root once all it reads
    /// is there. Called whenever a stage got complete or lost an output.
    fn advance(&mut self, query: u64, out: &mut Vec<Action>) {
        let Some(q) = self.queries.get_mut(&query) else {
            return;
        };
        loop {
            q.current = q.next_stage();
            let Some(i) = q.current else {
                if !q.root_runs && !q.any_at(&q.root_inputs, &self.absent) {
                    q.root_runs = true;
                    out.push(Action::RootReady { query });
                }
                return;
            };
            for m in q.unit(i) {
                if let Some(s) = q.stages.get_mut(m).filter(|s| !s.started) {
                    s.started = true;
                    let stage = u32::try_from(m).unwrap_or(u32::MAX);
                    out.push(Action::Record(Record::StageStarted { query, stage }));
                }
            }
            let piped = q.gangs.contains_key(&i);
            let stage = u32::try_from(i).unwrap_or(u32::MAX);
            let Some(s) = q.stages.get_mut(i) else {
                return;
            };
            if s.tasks.is_empty() && !s.completed {
                s.completed = true;
                out.push(Action::StageDone { query, stage });
                continue;
            }
            if s.lost.is_empty() {
                return;
            }
            if piped {
                let error = format!("outputs of stage {stage} are lost");
                self.regroup(query, i, Duration::ZERO, &error, out);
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
                    "{STAGE_RETRIES}: stage {stage} lost outputs too often: {} attempts since it was last \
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

    /// The output of `key`, whose attempt is the committed one, is at
    /// `worker`.
    fn done(&mut self, worker: u64, key: TaskKey, out: &mut Vec<Action>) {
        let Some(q) = self.queries.get_mut(&key.query) else {
            return;
        };
        let Some(stage) = q.stage(key.stage) else {
            return;
        };
        if stage.task(key.partition).is_none() {
            return;
        }
        let place = Place {
            stage_attempt: key.stage_attempt,
            worker,
        };
        stage.place(key.partition, place);
        stage.lost.remove(&key.partition);
        out.push(Action::Record(Record::TaskDone { key, worker }));
        if !stage.whole() {
            return;
        }
        stage.since = 0;
        stage.started = true;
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

    fn report(
        &mut self,
        now: Duration,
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
        let twin = self.twin_runs(key);
        let Some(q) = self.queries.get_mut(&key.query) else {
            return;
        };
        let sink = usize::try_from(key.stage).ok().and_then(|i| q.sink_of(i));
        if let Some(sink) = sink {
            return self.gang_report(now, (worker, sink), key, outcome, out);
        }
        let how = if outcome.is_ok() {
            slow::Left::Done
        } else {
            slow::Left::Failed
        };
        self.slow.left(now, worker, key, how);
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
        let over = task.done.is_some();
        let error = match outcome {
            Ok(attempt) => {
                // A worker that came from an earlier leader may have named
                // this output meanwhile: the first one stays.
                if !over {
                    self.done(worker, TaskKey { attempt, ..key }, out);
                    self.cancel_twins(now, key, out);
                }
                return;
            }
            Err(Failure::Lost(lost)) if reads => {
                if !over && !twin {
                    stage.waiting.insert(key.partition);
                }
                q.give_up(lost);
                self.advance(key.query, out);
                return;
            }
            _ if over => return,
            Err(Failure::Final(error)) => {
                self.fail(key.query, error, out);
                return;
            }
            Err(Failure::Lost(lost)) => format!("cannot read {lost:?}, which is no input"),
            Err(Failure::Task(error) | Failure::Pipe(error)) => error,
        };
        task.failures += 1;
        if task.failures < MAX_ATTEMPTS {
            let wait = RETRY_WAIT.saturating_mul(1 << (task.failures - 1));
            task.not_before = now.saturating_add(wait);
            task.avoid = Some(worker);
            if !twin {
                stage.waiting.insert(key.partition);
            }
            return;
        }
        let error = format!(
            "{TASK_RETRIES}: task {} of stage {} failed {MAX_ATTEMPTS} times, the last time with: {error}",
            key.partition, key.stage
        );
        self.fail(key.query, error, out);
    }

    /// Drops `worker`: its tasks go to others, and the outputs it held are
    /// made again if something still reads them.
    fn lose(&mut self, worker: u64, out: &mut Vec<Action>) {
        let gone = self.workers.remove(&worker);
        self.slow.forget_worker(worker);
        self.versions.remove(&worker);
        let awaited = self.absent.remove(&worker).is_some();
        if gone.is_none() && !awaited {
            return;
        }
        out.push(Action::Record(Record::WorkerLost { worker }));
        let mut failed = BTreeMap::new();
        let mut ran: BTreeMap<u64, BTreeSet<u32>> = BTreeMap::new();
        for key in gone.map(|w| w.running).unwrap_or_default() {
            let twin = self.twin_runs(key);
            let stage = self
                .queries
                .get_mut(&key.query)
                .and_then(|q| q.stage(key.stage));
            let Some(stage) = stage else { continue };
            if let Some(task) = stage.task(key.partition) {
                if task.done.is_some() {
                    continue;
                }
                ran.entry(key.query).or_default().insert(key.stage);
                task.losses += 1;
                if task.losses >= MAX_WORKER_LOSSES {
                    let error = format!(
                        "{TASK_RETRIES}: task {} of stage {} lost its worker {MAX_WORKER_LOSSES} times",
                        key.partition, key.stage
                    );
                    failed.insert(key.query, error);
                }
            }
            if !twin {
                stage.waiting.insert(key.partition);
            }
        }
        let mut hit = Vec::new();
        for (&id, q) in &mut self.queries {
            if q.used.remove(&worker) {
                let kept = q.kept();
                for (i, stage) in (0u32..).zip(&mut q.stages) {
                    stage.told.remove(&worker);
                    if kept.contains(&i) {
                        stage.give_up(|_, place| place.worker == worker);
                    }
                }
                hit.push(id);
            }
        }
        for query in hit {
            match failed.remove(&query) {
                Some(error) => self.fail(query, error, out),
                None => {
                    let ran = ran.remove(&query).unwrap_or_default();
                    let hit = self.queries.get(&query).map(|q| q.gangs_hit(&ran));
                    for sink in hit.unwrap_or_default() {
                        let error = format!("worker {worker} is lost");
                        self.regroup(query, sink, Duration::ZERO, &error, out);
                    }
                    self.advance(query, out);
                }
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
        self.slow.forget_query(query);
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
            .chain(
                self.absent
                    .iter()
                    .filter(|&(_, &until)| now >= until)
                    .map(|(&id, _)| id),
            )
            .collect();
        for worker in silent {
            self.lose(worker, out);
        }
        self.expire_gangs(now, out);
        let ids = self.queries.keys().copied();
        let without: BTreeSet<u64> = ids.filter(|&q| !self.has_worker(q)).collect();
        let mut starved = Vec::new();
        for (&id, q) in &mut self.queries {
            let waits = q.current.and_then(|i| q.stages.get(i));
            if without.contains(&id) && waits.is_some_and(|s| !s.waiting.is_empty()) {
                let since = *q.starved.get_or_insert(now);
                if now.saturating_sub(since) >= NO_WORKER_TIMEOUT {
                    starved.push(id);
                }
            } else {
                q.starved = None;
            }
        }
        for query in starved {
            let error = format!(
                "{NO_WORKER}: no worker for {} s",
                NO_WORKER_TIMEOUT.as_secs()
            );
            self.fail(query, error, out);
        }
    }

    /// Hands waiting tasks to free slots: queries by age, tasks by
    /// partition, each to the worker with the fewest running tasks, and not
    /// to the one it failed on if another is free.
    fn assign(&mut self, now: Duration, out: &mut Vec<Action>) {
        let ids: Vec<u64> = self.queries.keys().copied().collect();
        for query in ids {
            let mut given: BTreeMap<u64, Vec<TaskKey>> = BTreeMap::new();
            if (self.queries.get(&query)).is_none_or(|q| q.held_up(&self.absent)) {
                continue;
            }
            self.pin(query, out);
            match self.assign_gang(now, query, out) {
                Assigned::Single => {}
                Assigned::Over => continue,
                Assigned::Waits => return,
            }
            loop {
                let next = self.queries.get(&query).and_then(|q| q.next_task(now));
                let Some((partition, avoid)) = next else {
                    break;
                };
                let free = self
                    .workers
                    .iter()
                    .filter(|&(&id, w)| w.running.len() < w.slots && self.eligible(query, id))
                    .min_by_key(|&(&id, w)| (Some(id) == avoid, w.running.len(), id))
                    .map(|(&id, _)| id);
                let Some(worker) = free else { break };
                let current = self.queries.get(&query).and_then(|q| q.current);
                let stage = current.and_then(|i| u32::try_from(i).ok());
                let key = stage.and_then(|stage| self.start(query, stage, partition, worker));
                let Some(key) = key else { break };
                given.entry(worker).or_default().push(key);
            }
            for (worker, tasks) in given {
                self.send(worker, &tasks, out);
            }
        }
    }

    /// Makes the next attempt of a task, which `worker` runs from now on.
    fn start(&mut self, query: u64, stage: u32, partition: u32, worker: u64) -> Option<TaskKey> {
        let q = self.queries.get_mut(&query)?;
        let of = q.stage(stage)?;
        of.waiting.remove(&partition);
        let stage_attempt = of.attempt;
        let task = of.task(partition)?;
        let key = TaskKey {
            query,
            stage,
            stage_attempt,
            partition,
            attempt: task.started,
        };
        task.started += 1;
        q.used.insert(worker);
        if let Some(w) = self.workers.get_mut(&worker) {
            w.running.insert(key);
        }
        Some(key)
    }

    /// Sends started tasks of one stage to `worker`, after the stage if it
    /// does not know that yet.
    fn send(&mut self, worker: u64, tasks: &[TaskKey], out: &mut Vec<Action>) {
        let Some(&TaskKey {
            query,
            stage,
            stage_attempt,
            ..
        }) = tasks.first()
        else {
            return;
        };
        let run = self.queries.get_mut(&query).and_then(|q| q.stage(stage));
        if run.is_some_and(|s| s.told.insert(worker)) {
            out.push(Action::RunStage {
                worker,
                query,
                stage,
                stage_attempt,
                pipes: None,
            });
        }
        out.extend(tasks.chunks(MAX_BATCH).map(|c| Action::RunTasks {
            worker,
            tasks: c.to_vec(),
        }));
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
            specs.push(StageSpec {
                tasks,
                inputs,
                ..StageSpec::default()
            });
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
            Event::Reports {
                worker,
                reports: vec![(key, outcome)],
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
        let mut out = s.handle(
            T0,
            Event::Reports {
                worker,
                reports: vec![(key, outcome)],
            },
        );
        if !ok {
            // The wait before the next try passes at once.
            out.extend(s.handle(LATER, Event::Tick));
        }
        out
    }

    /// After every wait between tries, before any worker counts as silent.
    const LATER: Duration = Duration::from_secs(2);

    fn key(stage: u32, stage_attempt: u32, partition: u32, attempt: u32) -> TaskKey {
        TaskKey {
            query: 1,
            stage,
            stage_attempt,
            partition,
            attempt,
        }
    }

    fn made(stage: u32, partition: u32, worker: u64) -> Made {
        Made {
            stage,
            stage_attempt: 0,
            partition,
            worker,
        }
    }

    /// Takes over query 1, a chain as in [`submit`], as the first new leader.
    fn resume(s: &mut Sched, stages: &[u32], outputs: Vec<Made>) -> Vec<Action> {
        let mut inputs = Vec::new();
        let mut specs = Vec::new();
        for (i, &tasks) in (0u32..).zip(stages) {
            specs.push(StageSpec {
                tasks,
                inputs,
                ..StageSpec::default()
            });
            inputs = vec![i];
        }
        s.handle(
            T0,
            Event::Resume {
                query: 1,
                stages: specs,
                root_inputs: inputs,
                outputs,
                first_attempt: 1024,
            },
        )
    }

    fn adopt(s: &mut Sched, worker: u64, held: &[TaskKey], running: &[TaskKey]) -> Vec<Action> {
        s.handle(
            T0,
            Event::Adopt {
                worker,
                slots: 2,
                held: held.to_vec(),
                running: running.to_vec(),
            },
        )
    }

    #[test]
    fn a_resumed_query_goes_on_once_the_workers_of_its_outputs_are_back() {
        let mut s = Sched::default();
        let out = resume(&mut s, &[2, 1], vec![made(0, 0, 7), made(0, 1, 7)]);
        assert!(out.contains(&Action::StageDone { query: 1, stage: 0 }));
        assert!(s.awaits(7) && !s.knows(7));
        let out = adopt(&mut s, 7, &[key(0, 0, 0, 0), key(0, 0, 1, 0)], &[]);
        assert!(!s.awaits(7) && s.knows(7));
        let run = orders(&out);
        assert_eq!(run, [(7, key(1, 0, 0, 1024))], "above every old attempt");
        assert_eq!(
            adopt(&mut s, 7, &[key(0, 0, 0, 0), key(0, 0, 1, 0)], &[]),
            []
        );
        assert_eq!(finish(&mut s, run).last(), Some(&READY));
    }

    #[test]
    fn a_resumed_root_waits_for_its_inputs() {
        let mut s = Sched::default();
        let out = resume(&mut s, &[1], vec![made(0, 0, 7)]);
        assert!(!out.contains(&READY));
        let out = adopt(&mut s, 7, &[key(0, 0, 0, 0)], &[]);
        // The root starts, and the record of its version is saved in the same step.
        assert!(out.contains(&READY), "{out:?}");
    }

    #[test]
    fn an_absent_worker_that_never_comes_costs_its_outputs() {
        let mut s = sched(1, 2);
        let out = resume(&mut s, &[2, 1], vec![made(0, 0, 1), made(0, 1, 7)]);
        assert_eq!(orders(&out), []);
        s.handle(LATER, Event::Heartbeat { worker: 1 });
        let out = s.handle(ABSENT_TIMEOUT, Event::Tick);
        assert!(!s.awaits(7));
        assert_eq!(reruns(&out), [(0, 1, vec![1])]);
        let run = orders(&out);
        assert_eq!(run, [(1, key(0, 1, 1, 1024))]);
        assert_eq!(finish(&mut s, run).last(), Some(&READY));
    }

    #[test]
    fn what_a_worker_holds_counts_even_when_no_record_names_it() {
        let mut s = Sched::default();
        resume(&mut s, &[3], vec![made(0, 0, 7)]);
        // Output 0 is recorded but gone, 1 is new, 2 still runs.
        let out = adopt(&mut s, 7, &[key(0, 0, 1, 3)], &[key(0, 0, 2, 0)]);
        assert!(out.contains(&Action::Record(Record::TaskDone {
            key: key(0, 0, 1, 3),
            worker: 7
        })));
        assert_eq!(reruns(&out), [(0, 1, vec![0])]);
        let run = orders(&out);
        assert_eq!(run, [(7, key(0, 1, 0, 1024))]);
        assert!(!report(&mut s, (7, key(0, 0, 2, 0)), true).contains(&READY));
        assert_eq!(report(&mut s, run[0], true).last(), Some(&READY));
    }

    #[test]
    fn a_newer_stage_attempt_at_a_worker_is_taken_over() {
        let mut s = Sched::default();
        resume(&mut s, &[2], Vec::new());
        let out = adopt(&mut s, 7, &[], &[key(0, 3, 0, 5)]);
        assert_eq!(orders(&out), [(7, key(0, 3, 1, 1024))]);
    }

    #[test]
    fn reports_that_come_together_are_answered_with_one_batch() {
        let mut s = sched(1, 8);
        let first = orders(&submit(&mut s, &[24]));
        assert_eq!(first.len(), 8);
        let reports = first.iter().map(|&(_, key)| (key, Ok(key.attempt)));
        let event = Event::Reports {
            worker: 1,
            reports: reports.collect(),
        };
        let out = s.handle(T0, event);
        let batches = out.iter().filter_map(|a| match a {
            Action::RunTasks { tasks, .. } => Some(tasks.len()),
            _ => None,
        });
        assert_eq!(batches.collect::<Vec<_>>(), [8]);
    }

    #[test]
    fn a_final_error_ends_the_query_at_once() {
        let mut s = sched(1, 1);
        let (worker, key) = orders(&submit(&mut s, &[1]))[0];
        let outcome = Err(Failure::Final("bad cast".into()));
        let out = s.handle(
            T0,
            Event::Reports {
                worker,
                reports: vec![(key, outcome)],
            },
        );
        assert!(matches!(&out[0], Action::Failed { error, .. } if error.contains("bad cast")));
        assert_eq!(orders(&out), []);
    }

    #[test]
    fn a_retry_waits_and_goes_to_another_worker() {
        let mut s = sched(2, 1);
        let (worker, key) = orders(&submit(&mut s, &[1]))[0];
        let outcome = Err(Failure::Task("boom".into()));
        let out = s.handle(
            T0,
            Event::Reports {
                worker,
                reports: vec![(key, outcome)],
            },
        );
        assert_eq!(orders(&out), []);
        assert_eq!(orders(&s.handle(RETRY_WAIT / 2, Event::Tick)), []);
        let run = orders(&s.handle(RETRY_WAIT, Event::Tick));
        assert_eq!(run.len(), 1);
        assert_ne!(run[0].0, worker);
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
                assert!(
                    matches!(&next[0], Action::Failed { error, .. } if error.starts_with(TASK_RETRIES) && error.contains("boom"))
                );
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
                    |a| matches!(a, Action::Failed { error, .. } if error.starts_with(STAGE_RETRIES))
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
        assert!(matches!(&out[0], Action::Failed { error, .. } if error.starts_with(NO_WORKER)));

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
        let tasks = u32::try_from(2 * MAX_BATCH + 22).unwrap();
        let mut s = sched(1, tasks);
        let out = submit(&mut s, &[tasks]);
        let sizes: Vec<usize> = out
            .iter()
            .filter_map(|a| match a {
                Action::RunTasks { tasks, .. } => Some(tasks.len()),
                _ => None,
            })
            .collect();
        assert_eq!(sizes, [MAX_BATCH, MAX_BATCH, 22]);
    }
}
