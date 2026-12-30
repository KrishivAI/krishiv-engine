// SPDX-License-Identifier: Apache-2.0
//! Slow workers (X4): which workers are slow, and the three answers to it,
//! each with a switch of its own and all off by default. A slow worker gets
//! no new tasks for a while, its running tasks get a second attempt
//! elsewhere, and outputs that are slow to read from it are made again.
//!
//! The evidence is relative: a task against the tasks of its stage on other
//! workers, a read against what its reader got from other workers meanwhile.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use super::{Action, Record, Sched, TaskKey};

/// Samples kept per worker and kind.
const RING: usize = 16;
/// Samples before a worker can count as slow.
const LEAST_SAMPLES: usize = 2;
/// Added to the bytes of a read: what a small read costs is mostly not its
/// bytes.
const READ_BASE: u64 = 256 * 1024;
/// Second attempts may cost this much in every query, on top of the share.
const FREE_EXTRA: Duration = Duration::from_secs(1);

/// What to do about slow workers. The default does nothing.
#[derive(Clone, Debug)]
pub struct SlowPolicy {
    /// Give a slow worker no new tasks for a while.
    pub exclude: bool,
    /// Start a second attempt of a late task; the first to commit wins.
    pub duplicate: bool,
    /// Make outputs again that are slow to read from an excluded worker.
    pub rerun: bool,
    /// How many times slower than the others is slow.
    pub ratio: f64,
    /// Time that must be lost before anything is done about it.
    pub least: Duration,
    /// How long an exclusion lasts.
    pub exclude_for: Duration,
    /// Second attempts may take this share of a query's task time.
    pub share: f64,
}

impl Default for SlowPolicy {
    fn default() -> Self {
        Self {
            exclude: false,
            duplicate: false,
            rerun: false,
            ratio: 3.0,
            least: Duration::from_millis(100),
            exclude_for: Duration::from_secs(30),
            share: 0.3,
        }
    }
}

impl SlowPolicy {
    /// Switches on the answers in a list such as `exclude,duplicate,rerun`.
    ///
    /// # Errors
    /// The name that is none of them, or `rerun` without `exclude`: only the
    /// outputs of excluded workers are made again.
    pub fn switch_on(&mut self, names: &str) -> Result<(), String> {
        for name in names.split(',').filter(|n| !n.is_empty()) {
            match name {
                "exclude" => self.exclude = true,
                "duplicate" => self.duplicate = true,
                "rerun" => self.rerun = true,
                _ => return Err(format!("unknown answer to a slow worker: {name}")),
            }
        }
        if self.rerun && !self.exclude {
            return Err("rerun needs exclude".to_owned());
        }
        Ok(())
    }

    fn on(&self) -> bool {
        self.exclude || self.duplicate || self.rerun
    }
}

/// What a worker read from another one since it last said so.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Read {
    /// The worker that served it.
    pub from: u64,
    /// The bytes.
    pub bytes: u64,
    /// How long the reader waited for them.
    pub time: Duration,
}

/// One comparison: a time, and what the others needed for the same.
#[derive(Clone, Copy, Debug)]
struct Sample {
    time: Duration,
    others: Duration,
}

impl Sample {
    /// In whole microseconds: 0.3 s / 0.1 s is less than 3 in floating point.
    fn ratio(self) -> f64 {
        let others = self.others.max(Duration::from_millis(1));
        self.time.as_micros() as f64 / others.as_micros() as f64
    }
}

/// A finished task. `others` is set when its query ends and the times of its
/// stage are dropped.
#[derive(Debug)]
struct Ran {
    stage: (u64, u32),
    time: Duration,
    others: Option<Duration>,
}

/// How a task left its worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Left {
    /// With an output.
    Done,
    /// Another attempt had an output first.
    Beaten,
    /// Without an output for any other reason.
    Failed,
}

/// What second attempts cost a query.
#[derive(Debug, Default)]
struct Cost {
    spent: Duration,
    extra: Duration,
}

/// The evidence and what follows from it.
#[derive(Debug, Default)]
pub(super) struct Slow {
    pub(super) policy: SlowPolicy,
    /// When the running tasks began.
    began: BTreeMap<TaskKey, Duration>,
    /// The times of the finished tasks of each stage.
    times: BTreeMap<(u64, u32), Vec<(u64, Duration)>>,
    ran: BTreeMap<u64, VecDeque<Ran>>,
    reads: BTreeMap<u64, VecDeque<Sample>>,
    /// The excluded workers, and until when.
    excluded: BTreeMap<u64, Duration>,
    /// Second attempts that run.
    twins: BTreeSet<TaskKey>,
    /// Running tasks that read outputs which were made again since.
    stuck: BTreeSet<TaskKey>,
    /// The stages whose outputs were moved away from a worker, once each.
    moved: BTreeSet<(u64, u32, u64)>,
    costs: BTreeMap<u64, Cost>,
}

fn median<T: Copy>(mut all: Vec<T>, by: impl Fn(&T, &T) -> std::cmp::Ordering) -> Option<T> {
    all.sort_by(by);
    all.get(all.len().checked_sub(1)? / 2).copied()
}

fn push<T>(ring: &mut VecDeque<T>, item: T) {
    if ring.len() == RING {
        ring.pop_front();
    }
    ring.push_back(item);
}

impl Slow {
    pub(super) fn excludes(&self, worker: u64) -> bool {
        self.excluded.contains_key(&worker)
    }

    /// The median time of a stage's tasks on workers other than `worker`.
    fn others(&self, stage: (u64, u32), worker: u64) -> Option<Duration> {
        let times = self.times.get(&stage)?.iter();
        let times: Vec<_> = times.filter(|t| t.0 != worker).map(|t| t.1).collect();
        if times.len() < LEAST_SAMPLES {
            return None;
        }
        median(times, Ord::cmp)
    }

    /// A task left `worker`.
    pub(super) fn left(&mut self, now: Duration, worker: u64, key: TaskKey, how: Left) {
        let (ok, lost) = (how == Left::Done, how == Left::Beaten);
        let stuck = self.stuck.remove(&key);
        let twin = self.twins.remove(&key);
        let Some(began) = self.began.remove(&key) else {
            return;
        };
        let time = now.saturating_sub(began);
        let cost = self.costs.entry(key.query).or_default();
        cost.spent += time;
        // A second attempt that won took the place of the first one.
        if twin && !ok {
            cost.extra += time;
        }
        if ok {
            let stage = (key.query, key.stage);
            self.times.entry(stage).or_default().push((worker, time));
            let others = None;
            push(
                self.ran.entry(worker).or_default(),
                Ran {
                    stage,
                    time,
                    others,
                },
            );
        } else if lost && !stuck {
            self.beaten(worker, (key.query, key.stage), time);
        }
    }

    /// An attempt of `worker` lost against another one. What it ran is less than it would have needed, but if that is
    /// too long already it counts: else a worker whose attempts always lose would never be found.
    fn beaten(&mut self, worker: u64, stage: (u64, u32), time: Duration) {
        let sample = self
            .others(stage, worker)
            .map(|others| Sample { time, others });
        if sample.is_some_and(|s| s.ratio() >= self.policy.ratio) {
            let others = None;
            push(
                self.ran.entry(worker).or_default(),
                Ran {
                    stage,
                    time,
                    others,
                },
            );
        }
    }

    /// `reader` says what it read. Each source is held against the others in
    /// the same message, so a slow reader blames nobody.
    pub(super) fn read(&mut self, reader: u64, reads: &[Read]) {
        if !self.policy.on() {
            return;
        }
        let cost = |r: &Read| r.time.as_secs_f64() / (r.bytes + READ_BASE) as f64;
        let remote = || reads.iter().filter(|r| r.from != reader);
        for read in remote() {
            let others = remote().filter(|r| r.from != read.from).map(cost).collect();
            let Some(others) = median(others, f64::total_cmp) else {
                continue;
            };
            let others = Duration::from_secs_f64(others * (read.bytes + READ_BASE) as f64);
            let sample = Sample {
                time: read.time,
                others,
            };
            push(self.reads.entry(read.from).or_default(), sample);
        }
    }

    pub(super) fn forget_worker(&mut self, worker: u64) {
        self.ran.remove(&worker);
        self.reads.remove(&worker);
        self.excluded.remove(&worker);
    }

    pub(super) fn forget_query(&mut self, query: u64) {
        let mut ran = std::mem::take(&mut self.ran);
        for (&worker, ring) in &mut ran {
            for r in ring.iter_mut().filter(|r| r.stage.0 == query) {
                r.others = self.others(r.stage, worker);
            }
            ring.retain(|r| r.stage.0 != query || r.others.is_some());
        }
        self.ran = ran;
        self.times.retain(|&(q, _), _| q != query);
        self.began.retain(|k, _| k.query != query);
        self.twins.retain(|k| k.query != query);
        self.stuck.retain(|k| k.query != query);
        self.moved.retain(|&(q, ..)| q != query);
        self.costs.remove(&query);
    }

    /// The ratio of `samples` if they say slow.
    fn verdict(&self, samples: &[Sample]) -> Option<f64> {
        if samples.len() < LEAST_SAMPLES {
            return None;
        }
        let ratio = median(samples.iter().map(|s| s.ratio()).collect(), f64::total_cmp)?;
        let lost: Duration = samples
            .iter()
            .map(|s| s.time.saturating_sub(s.others))
            .sum();
        (ratio >= self.policy.ratio && lost >= self.policy.least).then_some(ratio)
    }

    fn slow_reads(&self, worker: u64) -> Option<f64> {
        let reads: Vec<_> = self.reads.get(&worker)?.iter().copied().collect();
        self.verdict(&reads)
    }

    /// The finished tasks of `worker` and those that run too long already. A
    /// task that may still end in time says nothing.
    fn slow_tasks(&self, now: Duration, worker: u64, running: &BTreeSet<TaskKey>) -> Option<f64> {
        let ran = self.ran.get(&worker).into_iter().flatten();
        let mut samples: Vec<_> = ran
            .filter_map(|r| {
                let others = r.others.or_else(|| self.others(r.stage, worker))?;
                let time = r.time;
                Some(Sample { time, others })
            })
            .collect();
        samples.extend(running.iter().filter_map(|key| {
            let time = now.saturating_sub(*self.began.get(key)?);
            let others = self.others((key.query, key.stage), worker)?;
            let sample = Sample { time, others };
            (sample.ratio() >= self.policy.ratio).then_some(sample)
        }));
        self.verdict(&samples)
    }

    /// Whether one more attempt, about `expected` long, is within what
    /// second attempts may cost `query`.
    fn affords(&self, now: Duration, query: u64, expected: Duration) -> bool {
        let (mut spent, mut extra) = match self.costs.get(&query) {
            Some(cost) => (cost.spent, cost.extra),
            None => Default::default(),
        };
        for (key, &began) in self.began.iter().filter(|(k, _)| k.query == query) {
            let age = now.saturating_sub(began);
            spent += age;
            if self.twins.contains(key) {
                extra += age.max(expected);
            }
        }
        extra + expected <= FREE_EXTRA + spent.mul_f64(self.policy.share)
    }
}

impl Sched {
    /// Sets what to do about slow workers.
    #[must_use]
    pub fn with_slow(mut self, policy: SlowPolicy) -> Self {
        self.slow.policy = policy;
        self
    }

    /// Whether another attempt of the task of `key` runs.
    pub(super) fn twin_runs(&self, key: TaskKey) -> bool {
        self.twins_of(key).next().is_some()
    }

    fn twins_of(&self, key: TaskKey) -> impl Iterator<Item = (u64, TaskKey)> {
        let same = move |k: &TaskKey| {
            *k != key && (k.query, k.stage, k.partition) == (key.query, key.stage, key.partition)
        };
        let all = self.workers.iter();
        all.flat_map(move |(&id, w)| w.running.iter().copied().filter(same).map(move |k| (id, k)))
    }

    /// The task of `key` has an output: its other attempts stop.
    pub(super) fn cancel_twins(&mut self, now: Duration, key: TaskKey, out: &mut Vec<Action>) {
        if !self.slow.policy.duplicate {
            return;
        }
        let twins: Vec<_> = self.twins_of(key).collect();
        for (worker, key) in twins {
            if let Some(w) = self.workers.get_mut(&worker) {
                w.running.remove(&key);
            }
            // The attempt that lost is what the pair cost more than one.
            self.slow.twins.insert(key);
            self.slow.left(now, worker, key, Left::Beaten);
            out.push(Action::CancelTask { worker, key });
        }
    }

    /// Notes the tasks that began since the last call.
    pub(super) fn watch(&mut self, now: Duration) {
        if self.slow.policy.on() {
            let running = self.workers.values().flat_map(|w| &w.running);
            let running: BTreeSet<TaskKey> = running.copied().collect();
            self.slow.began.retain(|k, _| running.contains(k));
            self.slow.twins.retain(|k| running.contains(k));
            self.slow.stuck.retain(|k| running.contains(k));
            for key in running {
                self.slow.began.entry(key).or_insert(now);
            }
        }
    }

    /// Lifts exclusions that are over, finds slow workers and moves outputs
    /// away from them.
    pub(super) fn judge(&mut self, now: Duration, out: &mut Vec<Action>) {
        if !self.slow.policy.exclude {
            return;
        }
        let alone = self.workers.keys().all(|&w| self.slow.excludes(w));
        let over = self.slow.excluded.iter();
        let over: Vec<u64> = over
            .filter(|&(&w, &until)| alone || now >= until || self.needed(w))
            .map(|(&w, _)| w)
            .collect();
        for worker in over {
            self.slow.forget_worker(worker);
            out.push(Action::Record(Record::WorkerBack { worker }));
        }
        let mut found = Vec::new();
        for (&worker, w) in &self.workers {
            let tasks = self.slow.slow_tasks(now, worker, &w.running);
            let reads = self.slow.slow_reads(worker);
            let worst = tasks.unwrap_or(0.0).max(reads.unwrap_or(0.0));
            if worst > 0.0 {
                let reason = if reads.is_some() { "reads" } else { "tasks" };
                found.push((worker, worst, reason));
            }
        }
        // If most look slow, the comparison is wrong and not the workers.
        if found.len() * 2 <= self.workers.len() {
            found.retain(|f| !self.slow.excludes(f.0));
            found.sort_by(|a, b| b.1.total_cmp(&a.1));
            let most = (self.workers.len() / 10).max(1);
            let room = most.saturating_sub(self.slow.excluded.len());
            for (worker, ratio, reason) in found.into_iter().take(room) {
                let until = now.saturating_add(self.slow.policy.exclude_for);
                self.slow.excluded.insert(worker, until);
                #[expect(
                    clippy::cast_possible_truncation,
                    clippy::cast_sign_loss,
                    reason = "above zero, and only shown"
                )]
                let percent = (ratio * 100.0) as u64;
                out.push(Action::Record(Record::WorkerSlow {
                    worker,
                    percent,
                    reason,
                    until,
                }));
            }
        }
        if self.slow.policy.rerun {
            let excluded: Vec<u64> = self.slow.excluded.keys().copied().collect();
            for worker in excluded {
                if self.slow.slow_reads(worker).is_some() {
                    self.move_outputs(worker, out);
                }
            }
        }
    }

    /// Gives up the outputs at `worker` that a query still reads, once per
    /// stage. The files stay, so a task that reads them now can go on.
    fn move_outputs(&mut self, worker: u64, out: &mut Vec<Action>) {
        let mut hit = Vec::new();
        for (&query, q) in &mut self.queries {
            // The root reads what it was told; nothing is told to it again.
            let Some(current) = q.current.filter(|_| !q.root_runs) else {
                continue;
            };
            // What stages that are not whole read, and the root later.
            let mut read: BTreeSet<u32> = q.root_inputs.iter().copied().collect();
            for (i, stage) in q.stages.iter().enumerate() {
                // A stage that is made again here reads what is left from the
                // slow worker: moving its inputs too would cost ever more.
                let again =
                    u32::try_from(i).is_ok_and(|i| self.slow.moved.contains(&(query, i, worker)));
                if i >= current && !stage.whole() && !again {
                    read.extend(&stage.inputs);
                }
            }
            let mut stages = Vec::new();
            for i in read {
                let at = usize::try_from(i).unwrap_or(usize::MAX);
                if q.sink_of(at).is_some() {
                    continue;
                }
                let Some(stage) = q.stages.get_mut(at) else {
                    continue;
                };
                let here = stage.tasks.iter().filter_map(|t| t.done);
                if stage.whole()
                    && here.into_iter().any(|p| p.worker == worker)
                    && self.slow.moved.insert((query, i, worker))
                {
                    stage.give_up(|_, place| place.worker == worker);
                    stages.push(i);
                }
            }
            if stages.is_empty() {
                continue;
            }
            for w in self.workers.values() {
                let reads = |k: &&TaskKey| {
                    let stage = usize::try_from(k.stage).ok().and_then(|i| q.stages.get(i));
                    k.query == query
                        && stage.is_some_and(|s| s.inputs.iter().any(|i| stages.contains(i)))
                };
                self.slow.stuck.extend(w.running.iter().filter(reads));
            }
            out.push(Action::Record(Record::OutputsMoved {
                query,
                worker,
                stages,
            }));
            hit.push(query);
        }
        for query in hit {
            self.advance(query, out);
        }
    }

    /// Gives slots that are still free to second attempts of late tasks.
    pub(super) fn duplicate(&mut self, now: Duration, out: &mut Vec<Action>) {
        if !self.slow.policy.duplicate {
            return;
        }
        let mut late = Vec::new();
        for (&from, w) in &self.workers {
            for &key in &w.running {
                if let Some((reason, expected)) = self.late(now, from, key) {
                    late.push((key, from, reason, expected));
                }
            }
        }
        // The oldest attempt first.
        late.sort_by_key(|l| self.slow.began.get(&l.0).copied());
        for (key, from, reason, expected) in late {
            if !self.slow.affords(now, key.query, expected) {
                continue;
            }
            let free = self.workers.iter().filter(|&(&id, w)| {
                let other = id != from || reason == "moved";
                other && w.running.len() < w.slots && self.eligible(key.query, id)
            });
            let free = free.min_by_key(|&(&id, w)| (w.running.len(), id));
            let Some(worker) = free.map(|(&id, _)| id) else {
                continue;
            };
            let Some(twin) = self.start(key.query, key.stage, key.partition, worker) else {
                continue;
            };
            self.slow.twins.insert(twin);
            self.slow.began.insert(twin, now);
            out.push(Action::Record(Record::Duplicate {
                key: twin,
                worker,
                from,
                reason,
            }));
            self.send(worker, &[twin], out);
        }
    }

    /// Why the task of `key` should get a second attempt, and about how long
    /// that one takes.
    fn late(&self, now: Duration, worker: u64, key: TaskKey) -> Option<(&'static str, Duration)> {
        let q = self.queries.get(&key.query)?;
        let i = usize::try_from(key.stage).ok()?;
        let stage = q.stages.get(i)?;
        let task = stage.tasks.get(usize::try_from(key.partition).ok()?)?;
        if q.current != Some(i)
            || q.sink_of(i).is_some()
            || q.held_up(&self.absent)
            || task.done.is_some()
            || self.twin_runs(key)
        {
            return None;
        }
        let age = now.saturating_sub(*self.slow.began.get(&key)?);
        let others = self.slow.others((key.query, key.stage), worker);
        let expected = others.unwrap_or(self.slow.policy.least);
        if self.slow.stuck.contains(&key) {
            return Some(("moved", expected));
        }
        if self.slow.excludes(worker) {
            return Some(("excluded", expected));
        }
        let half = stage.open * 2 <= stage.tasks.len();
        let limit = others?.mul_f64(self.slow.policy.ratio);
        (half && age >= limit.max(self.slow.policy.least)).then_some(("late", expected))
    }
}

#[cfg(test)]
mod tests;
