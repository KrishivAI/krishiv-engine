// SPDX-License-Identifier: Apache-2.0
//! What happens when a task attempt or its worker fails.
//!
//! [`Recovery`] is one query's state machine: events and a time go in, orders
//! come out. It has no I/O, clock or network, so that the simulation and the
//! product run the same code. It lives in the leader's memory; a new leader
//! starts with new counts.
//!
//! So far it runs failed tasks again. An output that is lost after its task
//! has finished ends the query ([`GiveUp::OutputLost`]).

mod failure;
mod stall;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

pub use failure::{Blame, Failure, First, TaskError, Verdict};
pub use stall::{Doing, StallWatch};

/// A time or a duration in milliseconds. The start does not matter.
pub type Millis = u64;

/// How many attempts of a task a leader can name.
const NUMBERS: u32 = 1_024;

/// The wait before an attempt, by the failures that count before it. More
/// failures wait as long as the last entry.
const WAITS: [Millis; 4] = [0, 1_000, 2_000, 4_000];

/// How many workers may die under a task.
const MAX_DEATHS: usize = 2;

/// A task of the query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Task {
    /// The stage.
    pub stage: u32,
    /// The partition.
    pub partition: u32,
}

/// An attempt of a task. No number is used twice, by any leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Attempt {
    /// The task.
    pub task: Task,
    /// The takeover number of the query times 1,024, plus a count.
    pub number: u32,
}

/// A process of a worker.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkerId {
    /// The node.
    pub node: String,
    /// The process on it.
    pub incarnation: u64,
}

/// The limits, from the configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// How often a task may fail.
    pub max_failures: u32,
    /// How long an attempt may make no progress.
    pub stall_timeout: Millis,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_failures: 4,
            stall_timeout: 300_000,
        }
    }
}

/// Something that happened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Event {
    /// These tasks can run: their inputs are there.
    Ready(Vec<Task>),
    /// An attempt was sent to a worker.
    Sent {
        /// The attempt.
        attempt: Attempt,
        /// Its worker.
        worker: WorkerId,
    },
    /// The attempt has made a step since the last report about it.
    Progress(Attempt),
    /// The attempt is done and its output accepted.
    Finished(Attempt),
    /// The attempt has failed.
    Failed {
        /// The attempt.
        attempt: Attempt,
        /// Its error.
        error: TaskError,
    },
    /// The worker lives and does not know the attempt, and no report came.
    Forgotten(Attempt),
    /// The worker no longer answers.
    WorkerLost(WorkerId),
    /// It is proven that the worker's process has ended. It can have been
    /// lost before.
    WorkerDead(WorkerId),
    /// The worker answers, but its tasks have not been scheduled for longer
    /// than the stall timeout.
    WorkerStuck(WorkerId),
    /// Nothing but the time.
    Tick,
}

/// Why a query cannot go on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GiveUp {
    /// The error of a task, final or for the last time.
    Task {
        /// The task.
        task: Task,
        /// The last error, unchanged.
        error: TaskError,
        /// The workers on which it failed, in this order.
        workers: Vec<WorkerId>,
    },
    /// Workers died while they ran this task.
    KilledWorkers {
        /// The task.
        task: Task,
        /// The workers.
        workers: Vec<WorkerId>,
    },
    /// The task lost its worker too often.
    WorkersLost {
        /// The task.
        task: Task,
        /// The workers.
        workers: Vec<WorkerId>,
    },
    /// An input of the task is gone.
    OutputLost {
        /// The task that needed it.
        task: Task,
        /// What it said.
        error: TaskError,
    },
    /// All attempts wait, and none has moved.
    Stalled {
        /// The attempts.
        attempts: Vec<Attempt>,
    },
}

/// Something to do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Order {
    /// Start an attempt, and say so with [`Event::Sent`].
    Run {
        /// The attempt.
        attempt: Attempt,
        /// Not before this time.
        not_before: Millis,
        /// Nodes on which the task has failed. They count only while another
        /// active one exists.
        avoid: BTreeSet<String>,
    },
    /// Send the stage to the worker again, before other attempts of it.
    SendStage {
        /// The stage.
        stage: u32,
        /// The worker.
        worker: WorkerId,
    },
    /// Stop an attempt. What it still reports does not count.
    Cancel(Attempt),
    /// End the query.
    End(GiveUp),
}

#[derive(Debug, Clone)]
struct Running {
    number: u32,
    /// `None` until it is sent.
    worker: Option<WorkerId>,
}

#[derive(Debug, Clone, Default)]
struct TaskState {
    /// The numbers used by this leader.
    used: u32,
    running: Option<Running>,
    finished: bool,
    /// Where it failed in a way that counts.
    failed_on: Vec<WorkerId>,
    /// Nodes to stay away from.
    avoid: BTreeSet<String>,
    lost: Vec<WorkerId>,
    dead: Vec<WorkerId>,
    /// Whether the last attempt ended because the stage was not there.
    stage_unknown: bool,
}

/// One query's failures. See the module.
#[derive(Debug, Clone)]
pub struct Recovery {
    limits: Limits,
    /// The first attempt number of this leader.
    base: u32,
    tasks: BTreeMap<Task, TaskState>,
    /// When something last moved, or an attempt was sent.
    moved: Millis,
    ended: bool,
}

impl Recovery {
    /// A query without tasks, under a leader with this takeover number.
    #[must_use]
    pub const fn new(limits: Limits, takeover: u32) -> Self {
        Self {
            limits,
            base: takeover.saturating_mul(NUMBERS),
            tasks: BTreeMap::new(),
            moved: 0,
            ended: false,
        }
    }

    /// Whether [`Order::End`] was given.
    #[must_use]
    pub const fn has_ended(&self) -> bool {
        self.ended
    }

    /// Whether a report of this attempt still counts.
    #[must_use]
    pub fn is_outstanding(&self, attempt: Attempt) -> bool {
        !self.ended
            && self
                .tasks
                .get(&attempt.task)
                .and_then(|t| t.running.as_ref())
                .is_some_and(|r| r.number == attempt.number)
    }

    /// Takes an event. The orders are to be carried out in their order.
    /// Events about an attempt that is no longer outstanding do nothing.
    pub fn on_event(&mut self, event: Event, now: Millis) -> Vec<Order> {
        let mut orders = Vec::new();
        if self.ended {
            return orders;
        }
        let end = match event {
            Event::Ready(tasks) => self.ready(tasks, now, &mut orders),
            Event::Sent { attempt, worker } => {
                self.sent(attempt, worker, now);
                None
            }
            Event::Progress(attempt) => {
                if self.is_outstanding(attempt) {
                    self.moved = now;
                }
                None
            }
            Event::Finished(attempt) => {
                if self.take(attempt).is_some() {
                    self.moved = now;
                    if let Some(task) = self.tasks.get_mut(&attempt.task) {
                        task.finished = true;
                    }
                }
                None
            }
            Event::Failed { attempt, error } => self.failed(attempt, error, now, &mut orders),
            Event::Forgotten(attempt) => self
                .take(attempt)
                .and_then(|worker| self.lost(attempt.task, worker, now, &mut orders)),
            Event::WorkerLost(worker) => self.worker_gone(&worker, false, now, &mut orders),
            Event::WorkerStuck(worker) => {
                // It still runs them, so they have to be stopped.
                orders.extend(self.running_on(&worker).into_iter().map(Order::Cancel));
                self.worker_gone(&worker, false, now, &mut orders)
            }
            Event::WorkerDead(worker) => self.worker_gone(&worker, true, now, &mut orders),
            Event::Tick => self.all_wait(now),
        };
        if let Some(why) = end {
            self.ended = true;
            // Attempts of a stuck worker are no longer outstanding, but run.
            orders.retain(|order| matches!(order, Order::Cancel(_)));
            for (attempt, _) in self.outstanding() {
                let cancel = Order::Cancel(attempt);
                if !orders.contains(&cancel) {
                    orders.push(cancel);
                }
            }
            orders.push(Order::End(why));
        }
        orders
    }

    /// The attempts that were sent, with their workers.
    fn outstanding(&self) -> impl Iterator<Item = (Attempt, &WorkerId)> {
        self.tasks.iter().filter_map(|(task, state)| {
            let running = state.running.as_ref()?;
            let attempt = Attempt {
                task: *task,
                number: running.number,
            };
            Some((attempt, running.worker.as_ref()?))
        })
    }

    fn running_on(&self, worker: &WorkerId) -> Vec<Attempt> {
        self.outstanding()
            .filter(|(_, w)| *w == worker)
            .map(|(attempt, _)| attempt)
            .collect()
    }

    fn ready(&mut self, tasks: Vec<Task>, now: Millis, orders: &mut Vec<Order>) -> Option<GiveUp> {
        for task in tasks {
            let state = self.tasks.entry(task).or_default();
            if state.running.is_none() && !state.finished {
                orders.extend(self.run(task, now));
            }
        }
        None
    }

    fn sent(&mut self, attempt: Attempt, worker: WorkerId, now: Millis) {
        if !self.is_outstanding(attempt) {
            return;
        }
        // The wait for a slot or a worker is not a stall, and a new attempt
        // gets the whole time.
        self.moved = now;
        if let Some(running) = self
            .tasks
            .get_mut(&attempt.task)
            .and_then(|t| t.running.as_mut())
        {
            running.worker = Some(worker);
        }
    }

    /// Ends an outstanding attempt that was sent. Returns its worker.
    fn take(&mut self, attempt: Attempt) -> Option<WorkerId> {
        let state = self.tasks.get_mut(&attempt.task)?;
        let running = state.running.as_ref()?;
        if running.number != attempt.number || running.worker.is_none() {
            return None;
        }
        state.running.take().and_then(|r| r.worker)
    }

    /// The next attempt of a task, `None` when the numbers are used up.
    fn run(&mut self, task: Task, now: Millis) -> Option<Order> {
        let state = self.tasks.get_mut(&task)?;
        if state.used == NUMBERS {
            return None;
        }
        let number = self.base.saturating_add(state.used);
        state.used += 1;
        state.running = Some(Running {
            number,
            worker: None,
        });
        let wait = WAITS[state.failed_on.len().min(WAITS.len() - 1)];
        Some(Order::Run {
            attempt: Attempt { task, number },
            not_before: now.saturating_add(wait),
            avoid: state.avoid.clone(),
        })
    }

    fn failed(
        &mut self,
        attempt: Attempt,
        error: TaskError,
        now: Millis,
        orders: &mut Vec<Order>,
    ) -> Option<GiveUp> {
        let worker = self.take(attempt)?;
        let task = attempt.task;
        let state = self.tasks.get_mut(&task)?;
        let again = Failure::of(&error).verdict();
        let give_up = |state: &TaskState, error| GiveUp::Task {
            task,
            error,
            workers: state.failed_on.clone(),
        };
        let Verdict::Again {
            elsewhere,
            counts,
            first,
            ..
        } = again
        else {
            state.failed_on.push(worker);
            return Some(give_up(state, error));
        };
        // Once is a message that came too early, twice is a fault.
        let repeated = first == First::SendStage && state.stage_unknown;
        state.stage_unknown = first == First::SendStage;
        if elsewhere {
            state.avoid.insert(worker.node.clone());
        }
        match first {
            First::Nothing => {}
            First::MakeInput => return Some(GiveUp::OutputLost { task, error }),
            First::SendStage => orders.push(Order::SendStage {
                stage: task.stage,
                worker: worker.clone(),
            }),
        }
        if counts || repeated {
            state.failed_on.push(worker);
        }
        let failures = u32::try_from(state.failed_on.len()).unwrap_or(u32::MAX);
        if failures >= self.limits.max_failures || state.used == NUMBERS {
            return Some(give_up(state, error));
        }
        orders.extend(self.run(task, now));
        None
    }

    /// A task lost its worker.
    fn lost(
        &mut self,
        task: Task,
        worker: WorkerId,
        now: Millis,
        orders: &mut Vec<Order>,
    ) -> Option<GiveUp> {
        let state = self.tasks.get_mut(&task)?;
        state.avoid.insert(worker.node.clone());
        state.lost.push(worker);
        let losses = u32::try_from(state.lost.len()).unwrap_or(u32::MAX);
        if losses >= self.limits.max_failures.saturating_mul(2) || state.used == NUMBERS {
            return Some(GiveUp::WorkersLost {
                task,
                workers: state.lost.clone(),
            });
        }
        orders.extend(self.run(task, now));
        None
    }

    fn worker_gone(
        &mut self,
        worker: &WorkerId,
        proof: bool,
        now: Millis,
        orders: &mut Vec<Order>,
    ) -> Option<GiveUp> {
        let running = self.running_on(worker);
        if proof {
            // The proof can come after the loss: then the tasks that it ran
            // at that time are accused now.
            for (task, state) in &mut self.tasks {
                let ran = running.iter().any(|a| a.task == *task) || state.lost.contains(worker);
                if !ran || state.finished || state.dead.contains(worker) {
                    continue;
                }
                state.dead.push(worker.clone());
                if state.dead.len() >= MAX_DEATHS {
                    return Some(GiveUp::KilledWorkers {
                        task: *task,
                        workers: state.dead.clone(),
                    });
                }
            }
        }
        for attempt in running {
            let worker = self.take(attempt)?;
            if let Some(why) = self.lost(attempt.task, worker, now, orders) {
                return Some(why);
            }
        }
        None
    }

    /// Everybody waits for everybody.
    fn all_wait(&self, now: Millis) -> Option<GiveUp> {
        let attempts: Vec<_> = self.outstanding().map(|(a, _)| a).collect();
        let limit = self.limits.stall_timeout.saturating_mul(2);
        (!attempts.is_empty() && now.saturating_sub(self.moved) >= limit)
            .then_some(GiveUp::Stalled { attempts })
    }
}
