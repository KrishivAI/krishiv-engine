// SPDX-License-Identifier: Apache-2.0
//! The functions of the streaming `foreach` and `foreachBatch` sinks, run in a
//! sandboxed worker.
//!
//! One call is one task: the rows of one micro-batch go to the worker as
//! frames and the function sends no rows back. The function runs under the
//! same sandbox as every UDF, so it cannot open a network socket.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::python_relation::Frame;

use crate::artifacts::ArtifactSet;
use crate::calls::Refused;
use crate::pool::{Owner, Pool};
use crate::runtime::{CallState, NEXT_PAYLOAD, Registered, with_worker};
use crate::worker::{PythonPayload, TaskEvent, Worker};

/// The worker's name for a `foreach` function; not a Spark eval type.
const FOREACH_EVAL_TYPE: i32 = -2;

/// The worker's name for a `foreachBatch` function; not a Spark eval type.
const FOREACH_BATCH_EVAL_TYPE: i32 = -3;

/// The task conf keys that name a micro-batch's session and cached relation.
const SESSION_ID: &str = "krishiv.foreachBatch.sessionId";
const FRAME_ID: &str = "krishiv.foreachBatch.frameId";

/// Answers a Spark Connect call that a `foreachBatch` function makes. It takes
/// the method and the encoded request, which the worker wrote and nothing has
/// checked, and returns the encoded responses.
pub type ForeachRpc = Arc<dyn Fn(&str, &[u8]) -> Result<Vec<Vec<u8>>, RpcFailure> + Send + Sync>;

/// A refused Spark Connect call, as a gRPC status.
#[derive(Debug, Clone)]
pub struct RpcFailure {
    /// The gRPC status code.
    pub code: i32,
    /// The status message.
    pub message: String,
    /// The `grpc-status-details-bin` bytes; empty when there are none.
    pub details: Vec<u8>,
}

/// A micro-batch that a `foreachBatch` function reads over Spark Connect.
pub struct RemoteBatch {
    /// The id of the session the query belongs to, as its client knows it.
    pub session_id: String,
    /// The id of the cached relation that holds the micro-batch.
    pub frame_id: String,
    /// Where the function's calls go.
    pub rpc: ForeachRpc,
}

impl std::fmt::Debug for RemoteBatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteBatch")
            .field("frame_id", &self.frame_id)
            .finish_non_exhaustive()
    }
}

/// The `TaskContext` local property PySpark reads the batch id from.
const BATCH_ID: &str = "streaming.sql.batchId";

/// A session's `foreach` or `foreachBatch` function, ready to run over micro-batches.
pub struct ForeachFunction {
    pool: Pool,
    owner: Owner,
    artifacts: Arc<ArtifactSet>,
    conf: Arc<BTreeMap<String, String>>,
    registered: Registered,
}

impl std::fmt::Debug for ForeachFunction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ForeachFunction")
            .field("owner", &self.owner)
            .finish_non_exhaustive()
    }
}

impl ForeachFunction {
    pub(crate) fn new(
        pool: &Pool,
        owner: &Owner,
        artifacts: Arc<ArtifactSet>,
        conf: Arc<BTreeMap<String, String>>,
        command: Arc<[u8]>,
        python_ver: &str,
    ) -> Self {
        let registered = Registered {
            id: NEXT_PAYLOAD.fetch_add(1, Ordering::Relaxed),
            name: "foreach".into(),
            payload: PythonPayload {
                command,
                eval_type: FOREACH_EVAL_TYPE,
                python_ver: python_ver.into(),
            },
        };
        Self {
            pool: pool.clone(),
            owner: owner.clone(),
            artifacts,
            conf,
            registered,
        }
    }

    /// Runs the function over the rows of micro-batch `batch_id` and blocks
    /// until it ends. The columns of `batches` are in their client form.
    ///
    /// # Errors
    ///
    /// The function raised, the pool refused the task, or the worker died.
    pub fn run(&self, batches: Vec<RecordBatch>, batch_id: u64) -> Result<(), KrishivError> {
        self.submit(batches, batch_id, (*self.conf).clone(), None)
    }

    /// Makes this the function of a `foreachBatch` sink, which runs with
    /// [`ForeachFunction::run_batch`].
    #[must_use]
    pub fn for_each_batch(mut self) -> Self {
        self.registered.payload.eval_type = FOREACH_BATCH_EVAL_TYPE;
        self
    }

    /// Calls the function with the `DataFrame` of `batch` and `batch_id`, and
    /// blocks until it returns.
    ///
    /// # Errors
    ///
    /// The function raised, the pool refused the task, or the worker died.
    pub fn run_batch(&self, batch: RemoteBatch, batch_id: u64) -> Result<(), KrishivError> {
        let mut conf = (*self.conf).clone();
        conf.insert(SESSION_ID.to_owned(), batch.session_id);
        conf.insert(FRAME_ID.to_owned(), batch.frame_id);
        self.submit(Vec::new(), batch_id, conf, Some(batch.rpc))
    }

    fn submit(
        &self,
        batches: Vec<RecordBatch>,
        batch_id: u64,
        mut conf: BTreeMap<String, String>,
        rpc: Option<ForeachRpc>,
    ) -> Result<(), KrishivError> {
        conf.insert(BATCH_ID.to_owned(), batch_id.to_string());
        let (pool, owner, artifacts) = (
            self.pool.clone(),
            self.owner.clone(),
            Arc::clone(&self.artifacts),
        );
        let registered = self.registered.clone();
        let call = Arc::new(Mutex::new(CallState::default()));
        let (done, result) = mpsc::channel();
        let started = Arc::new(AtomicBool::new(false));
        // A callback's own queries make scalar calls on this pool, so its task holds a slot: the threads
        // keep one for them, and an owner with one call is refused them instead of waiting for itself.
        let _slot = match rpc {
            None => None,
            Some(_) => match self.pool.calls().take_callback_slot(&self.owner) {
                Some(slot) => Some(slot),
                None => {
                    return Err(self.pool.worker_limit(
                        "foreachBatch beside streaming queries that keep a Python worker",
                        2,
                        &self.owner,
                    ));
                }
            },
        };
        let has_slot = rpc.is_some();
        let job = {
            let started = Arc::clone(&started);
            Box::new(move || {
                started.store(true, Ordering::Release);
                let answer = with_worker(
                    &pool,
                    &owner,
                    &registered,
                    &artifacts,
                    &call,
                    // The sink hands over no memory pool, so this worker is charged to none.
                    None,
                    |worker| {
                        drive(
                            worker,
                            &registered,
                            &conf,
                            &batches,
                            rpc.as_ref(),
                            pool.max_result_bytes(),
                        )
                    },
                );
                let _ = done.send(answer);
            })
        };
        if has_slot {
            self.pool.submit_task(&self.owner, job)?;
        } else {
            // Without a slot it takes any free call, but it never waits for a streaming query to end: that may be
            // the query that runs this function.
            self.pool.submit_waited(&self.owner, job)?;
        }
        result.recv().unwrap_or_else(|_| {
            if !has_slot && !started.load(Ordering::Acquire) {
                return Err(self.pool.refused(Refused::Lasting, &self.owner));
            }
            Err(InternalError {
                message: "a foreach function's task ended without a result".to_owned(),
            }
            .into())
        })
    }
}

fn drive(
    worker: &mut Worker,
    udf: &Registered,
    conf: &BTreeMap<String, String>,
    batches: &[RecordBatch],
    rpc: Option<&ForeachRpc>,
    max_result: u64,
) -> Result<(), KrishivError> {
    let output: SchemaRef = Arc::new(Schema::empty());
    worker.start_task(udf.id, udf.payload.eval_type, 0, 0, 0, conf, None)?;
    let mut rows = batches.iter();
    let mut ended = false;
    loop {
        match worker.task_event(&output, None, max_result)? {
            TaskEvent::Want if ended => {
                return Err(worker.broke("a frame asked for after the end"));
            }
            TaskEvent::Want => {
                let frame = rows.next().map_or(Frame::End, |batch| Frame::Batch {
                    side: 0,
                    batch: batch.clone(),
                });
                ended = matches!(frame, Frame::End);
                // The worker makes plain rows and no `VariantVal`, so a VARIANT column is refused.
                worker.send_frame(&frame, false)?;
            }
            TaskEvent::Result(..) => {
                return Err(worker.broke("rows from a foreach function"));
            }
            TaskEvent::Rpc { method, request } => {
                let Some(rpc) = rpc else {
                    return Err(worker.broke("a call from a foreach function"));
                };
                let reply = rpc(&method, &request);
                worker.send_rpc_reply(&reply)?;
            }
            TaskEvent::Done => return Ok(()),
        }
    }
}
