// SPDX-License-Identifier: Apache-2.0
//! Stateful Python code in a worker of the pool.
//!
//! **Threads.** A streaming task holds one worker, and so one relation slot, for its whole life: the pool job
//! ([`drive`]) owns the worker and its [`TaskPort`]. The state socket of `transformWithState` has a thread of its own
//! ([`socket::serve`]), so the worker can ask for state while the job waits for its next message.
//!
//! **End.** Dropping the caller kills the worker, which ends the job and the state thread.

use std::os::fd::{AsFd, OwnedFd};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use futures::executor::block_on;
use krishiv_exec::python_relation::{Frame, RelationSlot, RelationSlots};
use krishiv_memory::MemoryPool;

use super::host::{
    LaunchTask, LaunchedTask, Result, StatefulHost, TaskCall, TaskPort, breach, internal,
};
use super::socket::{self, Stopped};
use crate::artifacts::ArtifactSet;
use crate::calls::TaskSlot;
use crate::pool::{Owner, Pool};
use crate::relation::{PoolSlots, task_slot};
use crate::runtime::{CallState, CancelOnDrop, Registered, with_worker};
use crate::worker::Worker;
use crate::worker::stateful::{StatefulEvent, StatefulStart};

/// One registered function and the session's workers that run it.
#[derive(Clone)]
pub(crate) struct WorkerHost {
    pub(crate) pool: Pool,
    pub(crate) owner: Owner,
    pub(crate) registered: Registered,
    pub(crate) artifacts: Arc<ArtifactSet>,
    pub(crate) slots: Arc<PoolSlots>,
}

impl StatefulHost for WorkerHost {
    fn reserve(&self) -> Result<LaunchTask> {
        let slot = self.pool.calls().try_take_now(&self.owner).ok_or_else(|| {
            self.pool.worker_limit(
                "A stateful Python operator (one task per partition)",
                1,
                &self.owner,
            )
        })?;
        // As for `foreach`: the worker of a stream is charged to no query.
        Ok(self.launch_in(slot, None))
    }

    fn reserve_in(
        &self,
        slot: Option<RelationSlot>,
        memory: &Arc<dyn MemoryPool>,
    ) -> Result<LaunchTask> {
        let slot = task_slot(&self.pool, &self.owner, slot)?;
        Ok(self.launch_in(slot, Some(Arc::clone(memory))))
    }

    fn capacity(&self) -> Option<Arc<dyn RelationSlots>> {
        Some(Arc::clone(&self.slots) as Arc<dyn RelationSlots>)
    }
}

impl WorkerHost {
    fn launch_in(&self, slot: TaskSlot, memory: Option<Arc<dyn MemoryPool>>) -> LaunchTask {
        let host = self.clone();
        Box::new(move |port| host.launch(slot, memory, port))
    }

    fn launch(
        self,
        slot: TaskSlot,
        memory: Option<Arc<dyn MemoryPool>>,
        mut port: TaskPort,
    ) -> Result<LaunchedTask> {
        let (server, worker_end) =
            socket::pair().map_err(|e| internal(format!("cannot make a state socket: {e}")))?;
        // The worker's end is part of every task's start; without a state client nobody listens.
        let requests = match port.take_requests() {
            None => None,
            Some(send) => Some(
                std::thread::Builder::new()
                    .name("krishiv-udf-state".to_owned())
                    .spawn(move || socket::serve(server, send).or_else(stopped))
                    .map_err(|e| internal(format!("cannot start a state thread: {e}")))?,
            ),
        };
        let call = Arc::new(Mutex::new(CallState::default()));
        let guard = Box::new(CancelOnDrop(Arc::clone(&call)));
        let Self {
            pool,
            owner,
            registered,
            artifacts,
            ..
        } = self;
        let (jobs, job_owner) = (pool.clone(), owner.clone());
        jobs.submit_task(
            &job_owner,
            Box::new(move || {
                let mut port = port;
                let max_result = pool.max_result_bytes();
                let outcome = with_worker(
                    &pool,
                    &owner,
                    &registered,
                    &artifacts,
                    &call,
                    memory.as_ref(),
                    |worker| drive(worker, &mut port, registered.id, max_result, worker_end),
                );
                drop(slot);
                port.end(outcome);
            }),
        )?;
        Ok(LaunchedTask { guard, requests })
    }
}

/// The end of the state thread before the worker closed its socket: an error unless the worker or the operator left,
/// whose end the job reports.
fn stopped(why: Stopped) -> Result<()> {
    match why {
        Stopped::Closed => Ok(()),
        Stopped::Malformed(what) => Err(breach(what)),
        Stopped::Io(e) => Err(internal(format!(
            "cannot serve a Python worker's state requests: {e}"
        ))),
    }
}

/// `waited` of a task's port; the worker of a task that cannot go on is out of step.
fn or_abandon<T>(worker: &mut Worker, waited: Result<T>) -> Result<T> {
    waited.inspect_err(|_| worker.abandon())
}

/// Runs the task on `worker` until the operator ends it or is gone, which is an error; `state` is the worker's end of
/// the state socket.
fn drive(
    worker: &mut Worker,
    port: &mut TaskPort,
    udf: u64,
    max_result: u64,
    state: OwnedFd,
) -> Result<()> {
    let output = Arc::clone(port.output());
    worker.start_stateful(
        &StatefulStart {
            udf,
            spec: port.spec(),
            conf: &port.conf().settings,
            max_rows: port.conf().max_records_per_batch,
        },
        state.as_fd(),
    )?;
    // With this copy open, the state thread would not see the worker close its own.
    drop(state);
    // The rows still to send of the current call; `None` between calls, `Some(None)` after the end was sent.
    let mut call: Option<Option<std::vec::IntoIter<RecordBatch>>> = None;
    loop {
        match worker.stateful_event(&output, max_result)? {
            StatefulEvent::Want => match &mut call {
                None => match or_abandon(worker, block_on(port.next_call()))? {
                    Some(TaskCall { header, keys, rows }) => {
                        worker.send_call(header, keys.as_ref())?;
                        call = Some(Some(rows.into_iter()));
                    }
                    None => {
                        worker.send_frame(&Frame::End, false)?;
                        return match worker.stateful_event(&output, max_result)? {
                            StatefulEvent::Done => Ok(()),
                            _ => Err(worker.broke("a message after the end of its task")),
                        };
                    }
                },
                Some(None) => return Err(worker.broke("a request for rows after the last")),
                Some(rows) => match rows.as_mut().and_then(Iterator::next) {
                    // Only the scalar kinds take a VARIANT.
                    Some(batch) => worker.send_frame(&Frame::Batch { side: 0, batch }, false)?,
                    None => {
                        *rows = None;
                        worker.send_frame(&Frame::End, false)?;
                    }
                },
            },
            _ if call.is_none() => return Err(worker.broke("a message outside a call")),
            StatefulEvent::WantStates(from) => {
                let states = or_abandon(worker, block_on(port.states(from)))?;
                worker.send_states(&states)?;
            }
            StatefulEvent::Changes(changes) => {
                or_abandon(worker, block_on(port.changes(changes)))?;
            }
            StatefulEvent::Result(rows) => or_abandon(worker, block_on(port.result(rows)))?,
            StatefulEvent::Finished => {
                call = None;
                or_abandon(worker, block_on(port.finished()))?;
            }
            StatefulEvent::Done => return Err(worker.broke("the end of a task that goes on")),
        }
    }
}
