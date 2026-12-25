// SPDX-License-Identifier: Apache-2.0
//! The function of a streaming `foreach` sink, run in a sandboxed worker.
//!
//! One call is one task: the rows of one micro-batch go to the worker as
//! frames and the function sends no rows back. The function runs under the
//! same sandbox as every UDF, so it cannot open a network socket.

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, mpsc};

use arrow_array::RecordBatch;
use arrow_schema::{Schema, SchemaRef};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::python_relation::Frame;

use crate::artifacts::ArtifactSet;
use crate::pool::{Owner, Pool};
use crate::runtime::{CallState, NEXT_PAYLOAD, Registered, with_worker};
use crate::worker::{PythonPayload, TaskEvent, Worker};

/// The worker's name for a `foreach` function; not a Spark eval type.
const FOREACH_EVAL_TYPE: i32 = -2;

/// The `TaskContext` local property PySpark reads the batch id from.
const BATCH_ID: &str = "streaming.sql.batchId";

/// A session's `foreach` function, ready to run over micro-batches.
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
        let mut conf = (*self.conf).clone();
        conf.insert(BATCH_ID.to_owned(), batch_id.to_string());
        let (pool, owner, artifacts) = (
            self.pool.clone(),
            self.owner.clone(),
            Arc::clone(&self.artifacts),
        );
        let registered = self.registered.clone();
        let call = Arc::new(Mutex::new(CallState::default()));
        let (done, result) = mpsc::channel();
        self.pool.submit_task(
            &self.owner,
            Box::new(move || {
                let answer = with_worker(&pool, &owner, &registered, &artifacts, &call, |worker| {
                    drive(
                        worker,
                        registered.id,
                        &conf,
                        &batches,
                        pool.max_result_bytes(),
                    )
                });
                let _ = done.send(answer);
            }),
        )?;
        result.recv().unwrap_or_else(|_| {
            Err(InternalError {
                message: "a foreach function's task ended without a result".to_owned(),
            }
            .into())
        })
    }
}

fn drive(
    worker: &mut Worker,
    udf: u64,
    conf: &BTreeMap<String, String>,
    batches: &[RecordBatch],
    max_result: u64,
) -> Result<(), KrishivError> {
    let output: SchemaRef = Arc::new(Schema::empty());
    worker.start_task(udf, FOREACH_EVAL_TYPE, 0, 0, 0, conf, None)?;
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
                worker.send_frame(&frame)?;
            }
            TaskEvent::Result(_) => {
                return Err(worker.broke("rows from a foreach function"));
            }
            TaskEvent::Done => return Ok(()),
        }
    }
}
