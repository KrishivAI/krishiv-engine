// SPDX-License-Identifier: Apache-2.0
//! The streaming reader of a Spark Connect client's Python data source: [`SourceInstance::open_stream`] makes the
//! reader a query plans with, a [`PythonStream`].
//!
//! Spark keeps that reader in one Python process for the whole query, and sources keep state on it. So its worker
//! is held as long as the [`PythonStream`] lives, idle between calls, and is never reused. It takes one of the
//! session's relation task slots (`calls.rs`), which always leave a worker for the partitions' reads. The calls run
//! one after the other, in the order they were made. The first one that fails ends the planner, after the reader's
//! `stop()`, as in Spark. A partition is read by a call of its own, with a reader of its own.
//!
//! The Python side is `python/krishiv/_udf/stream_source.py`.

use std::sync::mpsc::{Receiver, Sender, channel};
use std::sync::{Arc, Mutex};

use futures::channel::oneshot;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_types::DataType;
use serde_json::{Value, json};

use crate::runtime::{CallState, CancelOnDrop, with_worker};
use crate::source_read::{BatchSender, PartitionRead, SpillTo, partition_read};
use crate::sources::{
    Host, MAX_STEP_RESULT, SourceInstance, SourceReadLimits, StepAnswer, internal, pieces_of,
};
use crate::worker::Worker;

/// When the query runs batches: it decides which read limit PySpark 4.2's readers are given.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamTrigger {
    /// One batch after the other: the reader's own default limit.
    ProcessingTime,
    /// One batch with everything there is.
    Once,
    /// Batches until the end known at the start: the reader's own limit when it supports the trigger, else as
    /// [`StreamTrigger::Once`].
    AvailableNow,
}

impl StreamTrigger {
    fn name(self) -> &'static str {
        match self {
            StreamTrigger::ProcessingTime => "processing_time",
            StreamTrigger::Once => "once",
            StreamTrigger::AvailableNow => "available_now",
        }
    }
}

/// The partitions of one batch, each its pickled `InputPartition`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamBatch {
    /// The pickled partitions; none for a batch without rows.
    pub partitions: Vec<Arc<[u8]>>,
    /// A simple reader has read the batch's rows ahead: [`PythonStream::fetched_rows`] gives them, so its one
    /// partition need not be read.
    pub fetched: bool,
}

/// What the planner's thread is asked to do.
enum Command {
    /// A call of the reader.
    Call(Value, oneshot::Sender<Result<StepAnswer, KrishivError>>),
    /// The rows a simple reader read ahead.
    Rows(Value, BatchSender),
}

/// The planning reader of one streaming query. Offsets are the JSON text Python's `json.dumps` wrote, passed back
/// unchanged. Dropping it kills the reader's worker, without a call of `stop()`.
pub struct PythonStream {
    instance: SourceInstance,
    trigger: StreamTrigger,
    limits: SourceReadLimits,
    commands: Sender<Command>,
    _cancel: CancelOnDrop,
}

impl std::fmt::Debug for PythonStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PythonStream")
            .field("instance", &self.instance)
            .finish_non_exhaustive()
    }
}

impl SourceInstance {
    /// Makes the reader a query plans with: `streamReader()`, or `simpleStreamReader()` when the source has no other.
    /// `limits` holds for the rows of the whole query.
    ///
    /// # Errors
    /// `PYTHON_DATA_SOURCE_ERROR` when the source gives no reader; `KRISHIV_PYTHON_WORKER_LIMIT` when the session has
    /// no worker to keep for the query; otherwise as [`SourceClass::create`](crate::SourceClass::create).
    pub fn open_stream(
        &self,
        trigger: StreamTrigger,
        limits: SourceReadLimits,
    ) -> BoxFuture<'static, Result<PythonStream, KrishivError>> {
        let host = Arc::clone(&self.host);
        // The reads and writes of the query need a worker beside the planner's.
        let calls = host.pool.calls();
        let slot = calls
            .runs_beside_a_task(&host.owner)
            .then(|| calls.try_take_now(&host.owner))
            .flatten();
        let Some(slot) = slot else {
            let e = host.pool.worker_limit(
                "A streaming query that reads a Python data source",
                2,
                &host.owner,
            );
            return Box::pin(std::future::ready(Err(e)));
        };
        let request = json!({
            "schema": DataType::Struct(self.schema().clone()).json(),
            "trigger": trigger.name(),
            "max_rows": limits.max_rows(),
            "conf": *host.conf,
        });
        let spill = limits.clone().spill_to(&host.registered.name);
        let (commands, next) = channel();
        let (opened, result) = oneshot::channel();
        let call = Arc::new(Mutex::new(CallState::default()));
        let cancel = CancelOnDrop(Arc::clone(&call));
        let instance = self.clone();
        let pickled = self.pickled.clone();
        let owner = host.owner.clone();
        let pool = host.pool.clone();
        let submitted = pool.submit_task(
            &owner,
            Box::new(move || {
                let _slot = slot;
                let mut opened = Some(opened);
                let served = with_worker(
                    &host.pool,
                    &host.owner,
                    &host.registered,
                    &host.artifacts,
                    &call,
                    None,
                    |worker| {
                        worker.source_step(
                            &host.registered,
                            "stream_open",
                            pickled.as_slice(),
                            &request,
                            MAX_STEP_RESULT,
                        )?;
                        if let Some(opened) = opened.take() {
                            let _ = opened.send(Ok(()));
                        }
                        serve(worker, &host, &next, &spill);
                        // The reader and what the user's code left behind live in it.
                        worker.abandon();
                        Ok(())
                    },
                );
                if let (Some(opened), Err(e)) = (opened, served) {
                    let _ = opened.send(Err(e));
                }
            }),
        );
        if let Err(e) = submitted {
            return Box::pin(std::future::ready(Err(e)));
        }
        Box::pin(async move {
            result.await.unwrap_or_else(|_| Err(ended()))?;
            Ok(PythonStream {
                instance,
                trigger,
                limits,
                commands,
                _cancel: cancel,
            })
        })
    }
}

/// Runs the planner's calls until its [`PythonStream`] is dropped or one fails.
fn serve(worker: &mut Worker, host: &Host, next: &Receiver<Command>, spill: &SpillTo) {
    while let Ok(command) = next.recv() {
        let failed = match command {
            Command::Call(mut request, reply) => {
                request["conf"] = json!(*host.conf);
                let answer = worker.source_step(
                    &host.registered,
                    "stream_call",
                    &[],
                    &request,
                    MAX_STEP_RESULT,
                );
                let failed = answer.is_err();
                let _ = reply.send(answer);
                failed
            }
            Command::Rows(mut request, sender) => {
                request["conf"] = json!(*host.conf);
                let sent = send_rows(worker, host, &request, &sender, spill);
                let failed = sent.is_err();
                sender.finish(sent);
                failed
            }
        };
        if failed {
            return;
        }
    }
}

/// Sends the rows a simple reader read ahead to `sender`. A consumer that went away gets no more, but the worker
/// is asked for the rest, so that it stays in step for the next batch.
fn send_rows(
    worker: &mut Worker,
    host: &Host,
    request: &Value,
    sender: &BatchSender,
    spill: &SpillTo,
) -> Result<(), KrishivError> {
    worker.start_source_read(&host.registered, "stream_rows", &[], request)?;
    let max = host.pool.max_result_bytes();
    let mut wanted = true;
    while let Some(batch) = worker.source_batch(max)? {
        if wanted {
            wanted = sender.put(batch, || host.pool.calls().contended(&host.owner), spill)?;
        }
        worker.send_next()?;
    }
    Ok(())
}

fn ended() -> KrishivError {
    internal("the Python reader of this streaming query has ended")
}

impl PythonStream {
    /// The source.
    #[must_use]
    pub fn instance(&self) -> &SourceInstance {
        &self.instance
    }

    /// The trigger the reader was made for.
    #[must_use]
    pub fn trigger(&self) -> StreamTrigger {
        self.trigger
    }

    fn call(&self, request: Value) -> BoxFuture<'static, Result<StepAnswer, KrishivError>> {
        let (reply, answer) = oneshot::channel();
        if self.commands.send(Command::Call(request, reply)).is_err() {
            return Box::pin(std::future::ready(Err(ended())));
        }
        Box::pin(async move { answer.await.unwrap_or_else(|_| Err(ended())) })
    }

    fn offset(&self, request: Value) -> BoxFuture<'static, Result<String, KrishivError>> {
        let answer = self.call(request);
        Box::pin(async move {
            answer
                .await?
                .json
                .offset
                .ok_or_else(|| internal("the Python worker answered without an offset"))
        })
    }

    /// Where a new query starts (`initialOffset`).
    ///
    /// Every call here fails with `PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR` when the user's code fails, after
    /// which each later one fails.
    pub fn initial_offset(&self) -> BoxFuture<'static, Result<String, KrishivError>> {
        self.offset(json!({"call": "initialOffset"}))
    }

    /// The end of a batch that starts at `start` (`latestOffset`). A simple reader reads the batch's rows here.
    pub fn latest_offset(&self, start: &str) -> BoxFuture<'static, Result<String, KrishivError>> {
        self.offset(json!({"call": "latestOffset", "start": start}))
    }

    /// The partitions between two offsets (`partitions`).
    pub fn plan_batch(
        &self,
        start: &str,
        end: &str,
    ) -> BoxFuture<'static, Result<StreamBatch, KrishivError>> {
        let answer = self.call(json!({"call": "partitions", "start": start, "end": end}));
        Box::pin(async move {
            let answer = answer.await?;
            let (pieces, ends) = pieces_of(&answer)?;
            let bytes = pieces.as_slice();
            let partitions = ends
                .iter()
                .zip(ends.iter().skip(1))
                .map(|(from, to)| bytes.get(*from..*to).map(Arc::from))
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| internal("a stream's partition outside its answer"))?;
            if answer.json.fetched && partitions.len() != 1 {
                // Each partition would give the batch's rows again.
                return Err(internal(
                    "the Python worker read a batch ahead that is not one partition",
                ));
            }
            Ok(StreamBatch {
                partitions,
                fetched: answer.json.fetched,
            })
        })
    }

    /// Tells the reader that the rows up to `end` are done (`commit`).
    pub fn commit(&self, end: &str) -> BoxFuture<'static, Result<(), KrishivError>> {
        let answer = self.call(json!({"call": "commit", "end": end}));
        Box::pin(async move { answer.await.map(|_| ()) })
    }

    /// The rows of a batch planned with [`StreamBatch::fetched`]. They come from the planner's worker, which takes no
    /// other call until they are sent. After another batch was planned they are read again (`readBetweenOffsets`).
    ///
    /// # Errors
    /// When the planner has ended.
    pub fn fetched_rows(&self, start: &str, end: &str) -> Result<PartitionRead, KrishivError> {
        // The planner's worker outlives this read, so dropping the read cancels nothing.
        let cancel = CancelOnDrop(Arc::default());
        let (sender, rows) = partition_read(self.instance.arrow_schema(), cancel);
        self.commands
            .send(Command::Rows(json!({"start": start, "end": end}), sender))
            .map_err(|_| ended())?;
        Ok(rows)
    }

    /// Reads one partition of a [`StreamBatch`], as [`SourceRead::open`](crate::SourceRead::open) reads a batch
    /// source's.
    ///
    /// # Errors
    /// As [`SourceRead::open`](crate::SourceRead::open).
    pub fn read(&self, partition: &[u8]) -> Result<PartitionRead, KrishivError> {
        let instance = self.instance.pickled.as_slice();
        self.instance.open_read(
            "stream_read",
            [instance, partition].concat(),
            instance.len(),
            self.limits.clone(),
        )
    }
}
