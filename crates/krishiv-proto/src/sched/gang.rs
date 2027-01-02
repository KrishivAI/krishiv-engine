// SPDX-License-Identifier: Apache-2.0
//! Groups of stages joined by pipelined exchanges (PRE-9). All tasks of a
//! group run at once: they start together or not at all, and start again
//! together. Only the last stage of a group, its sink, has outputs that stay.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use super::{
    Action, Failure, MAX_ATTEMPTS, MAX_BATCH, MAX_RERUNS, MAX_STAGE_ATTEMPTS, Place, Query,
    RETRY_WAIT, Record, STAGE_RETRIES, Sched, StageSpec, TASK_RETRIES, TaskKey,
};

/// A task whose stream broke waits this long for the report of the task that
/// broke it: that one has the error which matters.
pub const PIPE_GRACE: Duration = Duration::from_millis(500);

/// How the tasks of a stage reach each other in a group.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Pipes {
    /// Which start of the group this is.
    pub generation: u32,
    /// The input stages whose rows come over streams.
    pub inputs: Vec<u32>,
    /// The worker of each task of the stage that reads this one; empty for
    /// the sink, whose output is kept as usual.
    pub targets: Vec<u64>,
}

/// A group, known by its sink.
#[derive(Debug, Default)]
pub(super) struct Gang {
    /// Its stages, in order; the sink is the last.
    members: Vec<usize>,
    /// For each stage but the sink, the one that reads it.
    reader: BTreeMap<usize, usize>,
    generation: u32,
    /// Its tasks were handed out.
    placed: bool,
    not_before: Duration,
    /// A stream broke: when the group starts again if no better reason comes.
    broken: Option<(Duration, String)>,
}

impl Gang {
    fn numbers(&self) -> Vec<u32> {
        self.members.iter().map(|&i| number(i)).collect()
    }
}

fn number(stage: usize) -> u32 {
    u32::try_from(stage).unwrap_or(u32::MAX)
}

/// The groups that the pipelined inputs of `stages` make, by sink. An input
/// that cannot be pipelined (it has a second reader, or a side without
/// tasks) is read as a kept output.
pub(super) fn groups(stages: &[StageSpec], root_inputs: &[u32]) -> BTreeMap<usize, Gang> {
    let mut reader = BTreeMap::new();
    for (i, stage) in stages.iter().enumerate() {
        for &input in &stage.piped {
            let Ok(from) = usize::try_from(input) else {
                continue;
            };
            let reads = |s: &StageSpec| s.inputs.iter().filter(|&&n| n == input).count();
            let once =
                stages.iter().map(reads).sum::<usize>() == 1 && !root_inputs.contains(&input);
            let runs = stage.tasks > 0 && stages.get(from).is_some_and(|s| s.tasks > 0);
            if once && runs && from < i && stage.inputs.contains(&input) {
                reader.insert(from, i);
            }
        }
    }
    let mut gangs: BTreeMap<usize, Gang> = BTreeMap::new();
    for i in 0..stages.len() {
        let mut sink = i;
        while let Some(&next) = reader.get(&sink) {
            sink = next;
        }
        let gang = gangs.entry(sink).or_default();
        gang.members.push(i);
        if let Some(&next) = reader.get(&i) {
            gang.reader.insert(i, next);
        }
    }
    gangs.retain(|_, g| g.members.len() > 1);
    gangs
}

impl Query {
    /// The sink of the group that `stage` is in.
    pub(super) fn sink_of(&self, stage: usize) -> Option<usize> {
        let mut gangs = self.gangs.iter();
        gangs.find_map(|(&sink, g)| g.members.contains(&stage).then_some(sink))
    }

    /// The stages that start with `stage`: its group, or itself.
    pub(super) fn unit(&self, stage: usize) -> Vec<usize> {
        self.gangs
            .get(&stage)
            .map_or_else(|| vec![stage], |g| g.members.clone())
    }

    /// The kept outputs that `stage` needs before it can start, with those of
    /// its group.
    pub(super) fn needs(&self, stage: usize) -> Vec<u32> {
        let unit = self.unit(stage);
        let stages = unit.iter().filter_map(|&i| self.stages.get(i));
        stages
            .flat_map(|s| &s.inputs)
            .filter(|&&input| !usize::try_from(input).is_ok_and(|i| unit.contains(&i)))
            .copied()
            .collect()
    }

    /// The stages whose outputs stay with the worker that made them: all but
    /// those that a reader in the same group took while they ran.
    pub(super) fn kept(&self) -> BTreeSet<u32> {
        let taken = |i: usize| self.gangs.values().any(|g| g.reader.contains_key(&i));
        (0..self.stages.len())
            .filter(|&i| !taken(i))
            .map(number)
            .collect()
    }

    /// The groups that break with a worker that ran tasks of the stages
    /// `ran`. A task that sent all its rows is no loss, and neither is one of
    /// a finished group.
    pub(super) fn gangs_hit(&self, ran: &BTreeSet<u32>) -> Vec<usize> {
        let hit = |(&sink, g): (&usize, &Gang)| {
            let whole = self.stages.get(sink)?.whole();
            let runs = g.numbers().iter().any(|n| ran.contains(n));
            (g.placed && !whole && runs).then_some(sink)
        };
        self.gangs.iter().filter_map(hit).collect()
    }
}

/// What [`Sched::assign_gang`] did.
pub(super) enum Assigned {
    /// The stage to run is in no group (any more): its tasks go one by one.
    Single,
    /// Nothing is left to hand out for this query now.
    Over,
    /// The group waits for slots, which no younger query may take.
    Waits,
}

impl Sched {
    /// Starts the group that `query` runs next, if all its tasks get a slot.
    /// Without enough slots in the whole cluster its exchanges are not
    /// pipelined.
    pub(super) fn assign_gang(
        &mut self,
        now: Duration,
        query: u64,
        out: &mut Vec<Action>,
    ) -> Assigned {
        let Some(q) = self.queries.get(&query) else {
            return Assigned::Over;
        };
        let Some((sink, gang)) = q.current.and_then(|i| Some((i, q.gangs.get(&i)?))) else {
            return Assigned::Single;
        };
        if gang.placed || gang.not_before > now {
            return Assigned::Over;
        }
        let stages = gang.numbers();
        let tasks = gang.members.iter().filter_map(|&i| q.stages.get(i));
        let needed: usize = tasks.map(|s| s.tasks.len()).sum();
        let (mut slots, mut free) = (0usize, 0usize);
        for (_, w) in self
            .workers
            .iter()
            .filter(|&(&id, _)| self.eligible(query, id))
        {
            slots = slots.saturating_add(w.slots);
            free = free.saturating_add(w.slots.saturating_sub(w.running.len()));
        }
        if slots == 0 {
            return Assigned::Over;
        }
        if needed > slots {
            let generation = gang.generation;
            if let Some(q) = self.queries.get_mut(&query) {
                q.gangs.remove(&sink);
            }
            out.push(Action::Record(Record::Group {
                query,
                stages,
                generation,
                pipelined: false,
            }));
            self.advance(query, out);
            // The stage to run now may be another group's sink.
            return self.assign_gang(now, query, out);
        }
        if needed > free {
            return Assigned::Waits;
        }
        self.place_gang(query, sink, out);
        Assigned::Over
    }

    /// Hands out every task of a group; there is a slot for each.
    fn place_gang(&mut self, query: u64, sink: usize, out: &mut Vec<Action>) {
        let eligible: BTreeSet<u64> = (self.workers.keys().copied())
            .filter(|&w| self.eligible(query, w))
            .collect();
        let Some(q) = self.queries.get_mut(&query) else {
            return;
        };
        let Some(gang) = q.gangs.get_mut(&sink) else {
            return;
        };
        gang.placed = true;
        gang.broken = None;
        out.push(Action::Record(Record::Group {
            query,
            stages: gang.numbers(),
            generation: gang.generation,
            pipelined: true,
        }));
        let mut placed: BTreeMap<usize, Vec<(u64, TaskKey)>> = BTreeMap::new();
        for &i in &gang.members {
            let Some(stage) = q.stages.get_mut(i) else {
                continue;
            };
            stage.waiting.clear();
            let keys = placed.entry(i).or_default();
            for (partition, task) in (0u32..).zip(&mut stage.tasks) {
                let free = (self.workers.iter_mut())
                    .filter(|(id, w)| eligible.contains(id) && w.running.len() < w.slots)
                    .min_by_key(|(id, w)| (Some(**id) == task.avoid, w.running.len(), **id));
                let Some((&worker, w)) = free else { continue };
                let key = TaskKey {
                    query,
                    stage: number(i),
                    stage_attempt: stage.attempt,
                    partition,
                    attempt: task.started,
                };
                task.started += 1;
                w.running.insert(key);
                q.used.insert(worker);
                stage.told.insert(worker);
                keys.push((worker, key));
            }
        }
        // Readers first: a stream finds its reader sooner.
        for &i in gang.members.iter().rev() {
            let targets = gang.reader.get(&i).and_then(|r| placed.get(r));
            let pipes = Pipes {
                generation: gang.generation,
                inputs: (gang.reader.iter())
                    .filter(|&(_, &r)| r == i)
                    .map(|(&from, _)| number(from))
                    .collect(),
                targets: targets.map_or_else(Vec::new, |t| t.iter().map(|&(w, _)| w).collect()),
            };
            let mut by_worker: BTreeMap<u64, Vec<TaskKey>> = BTreeMap::new();
            for &(worker, key) in placed.get(&i).into_iter().flatten() {
                by_worker.entry(worker).or_default().push(key);
            }
            for (worker, tasks) in by_worker {
                let Some(first) = tasks.first() else { continue };
                out.push(Action::RunStage {
                    worker,
                    query,
                    stage: first.stage,
                    stage_attempt: first.stage_attempt,
                    pipes: Some(pipes.clone()),
                });
                out.extend(tasks.chunks(MAX_BATCH).map(|c| Action::RunTasks {
                    worker,
                    tasks: c.to_vec(),
                }));
            }
        }
    }

    /// A task of a group ended. Its attempt is the current one: a restart
    /// forgets the others.
    pub(super) fn gang_report(
        &mut self,
        now: Duration,
        (worker, sink): (u64, usize),
        key: TaskKey,
        outcome: Result<u32, Failure>,
        out: &mut Vec<Action>,
    ) {
        let Some(q) = self.queries.get_mut(&key.query) else {
            return;
        };
        let over = q.stages.get(sink).is_some_and(super::Stage::whole);
        let Some(stage) = q.stage(key.stage) else {
            return;
        };
        let reads = match &outcome {
            Err(Failure::Lost(lost)) => stage.inputs.contains(&lost.stage),
            _ => false,
        };
        let failure = match outcome {
            Ok(attempt) if key.stage == number(sink) => {
                self.done(worker, TaskKey { attempt, ..key }, out);
                return self.unbroken(now, key.query, sink, out);
            }
            Ok(_) => {
                // Its rows are with their readers: there is no output to
                // record, and none to lose.
                let place = Place {
                    stage_attempt: key.stage_attempt,
                    worker,
                };
                stage.place(key.partition, place);
                return self.unbroken(now, key.query, sink, out);
            }
            // The rows of the group are all there, whatever happens to it.
            Err(_) if over => return,
            Err(failure) => failure,
        };
        let (error, wait) = match failure {
            Failure::Final(error) => return self.fail(key.query, error, out),
            Failure::Pipe(error) => {
                if let Some(gang) = q.gangs.get_mut(&sink) {
                    gang.broken
                        .get_or_insert((now.saturating_add(PIPE_GRACE), error));
                }
                return self.unbroken(now, key.query, sink, out);
            }
            Failure::Lost(lost) if reads => {
                q.give_up(lost);
                (format!("cannot read {lost:?}"), Duration::ZERO)
            }
            Failure::Lost(_) | Failure::Task(_) => {
                let error = match failure {
                    Failure::Task(error) => error,
                    other => format!("{other:?}, which is no input"),
                };
                let Some(task) = stage.task(key.partition) else {
                    return;
                };
                task.failures += 1;
                task.avoid = Some(worker);
                if task.failures >= MAX_ATTEMPTS {
                    let error = format!(
                        "{TASK_RETRIES}: task {} of stage {} failed {MAX_ATTEMPTS} times, the last time with: {error}",
                        key.partition, key.stage
                    );
                    return self.fail(key.query, error, out);
                }
                let wait = RETRY_WAIT.saturating_mul(1 << (task.failures - 1));
                (error, wait)
            }
        };
        self.regroup(key.query, sink, now.saturating_add(wait), &error, out);
        self.advance(key.query, out);
    }

    /// Starts a group with a broken stream again once its time is up, or once
    /// no task is left that could name the reason.
    fn unbroken(&mut self, now: Duration, query: u64, sink: usize, out: &mut Vec<Action>) {
        let Some(q) = self.queries.get(&query) else {
            return;
        };
        let Some(gang) = q.gangs.get(&sink) else {
            return;
        };
        let Some((until, error)) = gang.broken.clone() else {
            return;
        };
        if q.stages.get(sink).is_some_and(super::Stage::whole) {
            return;
        }
        let stages = gang.numbers();
        let mut running = self.workers.values().flat_map(|w| &w.running);
        if now < until && running.any(|k| k.query == query && stages.contains(&k.stage)) {
            return;
        }
        self.regroup(query, sink, now.saturating_add(RETRY_WAIT), &error, out);
        self.advance(query, out);
    }

    /// Looks at every group with a broken stream.
    pub(super) fn expire_gangs(&mut self, now: Duration, out: &mut Vec<Action>) {
        let broken: Vec<(u64, usize)> = (self.queries.iter())
            .flat_map(|(&id, q)| q.gangs.iter().map(move |(&sink, g)| (id, sink, g)))
            .filter(|(_, _, g)| g.broken.is_some())
            .map(|(id, sink, _)| (id, sink))
            .collect();
        for (query, sink) in broken {
            self.unbroken(now, query, sink, out);
        }
    }

    /// Stops what runs of a group and makes all its tasks wait for the next
    /// start, not before `not_before`. The caller advances the query.
    pub(super) fn regroup(
        &mut self,
        query: u64,
        sink: usize,
        not_before: Duration,
        error: &str,
        out: &mut Vec<Action>,
    ) {
        let Some(q) = self.queries.get_mut(&query) else {
            return;
        };
        let Some(gang) = q.gangs.get_mut(&sink) else {
            return;
        };
        gang.generation += 1;
        gang.placed = false;
        gang.broken = None;
        gang.not_before = not_before;
        let (stages, generation) = (gang.numbers(), gang.generation);
        // An order to cancel stops all that the worker runs of the query.
        for (&worker, w) in &mut self.workers {
            let mine = |k: &TaskKey| k.query == query;
            if !(w.running.iter()).any(|k| mine(k) && stages.contains(&k.stage)) {
                continue;
            }
            let stopped: Vec<TaskKey> = w.running.iter().copied().filter(mine).collect();
            w.running.retain(|k| !mine(k));
            for key in stopped {
                let stage = usize::try_from(key.stage)
                    .ok()
                    .and_then(|i| q.stages.get_mut(i));
                let Some(stage) = stage else { continue };
                if stage.task(key.partition).is_some_and(|t| t.done.is_none()) {
                    stage.waiting.insert(key.partition);
                }
            }
            out.push(Action::Cancel { worker, query });
        }
        for &n in &stages {
            let Some(stage) = usize::try_from(n).ok().and_then(|i| q.stages.get_mut(i)) else {
                continue;
            };
            for task in &mut stage.tasks {
                task.done = None;
            }
            stage.open = stage.tasks.len();
            stage.waiting = (0u32..).take(stage.tasks.len()).collect();
            stage.lost.clear();
            stage.stale = false;
            stage.told.clear();
            stage.attempt += 1;
        }
        let Some(last) = q.stages.get_mut(sink) else {
            return;
        };
        last.since += 1;
        last.reruns += 1;
        let spent = last.since > MAX_STAGE_ATTEMPTS || last.reruns > MAX_RERUNS;
        out.push(Action::Record(Record::Regroup {
            query,
            stages,
            generation,
            error: error.to_owned(),
        }));
        if spent {
            let error = format!(
                "{STAGE_RETRIES}: the pipelined stages up to {sink} started {generation} times, the last time they \
                 stopped with: {error}"
            );
            self.fail(query, error, out);
        }
    }
}

#[cfg(test)]
mod tests;
