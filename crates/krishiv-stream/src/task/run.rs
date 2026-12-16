// SPDX-License-Identifier: Apache-2.0
//! [`StreamTask`]: the long-running loop of one streaming task (S3, ADR 0015 §6). It reads a frame,
//! hands it to its [`FrameStep`], and sends what the step produced before it reads again, so a
//! slow receiver's missing credit stops the loop's reads, which stops its senders' credit in turn:
//! backpressure reaches the sources through the await chain, with no buffer of its own.
//!
//! Every wait is timed into a [`TaskMeter`] (ST-8(a)): reading is *idle*, the step is *busy*,
//! sending is *backpressured*. The meter is shared, so a reporter reads it while the task runs.
//!
//! Each wait races the query's cancellation: cancelling the query ends [`StreamTask::run`] with the
//! query's cancellation error at its next await, and dropping the task (or the `run` future)
//! drops its reader and writer, which release their credit reservations.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use futures::future::{BoxFuture, Either, select};
use krishiv_common::error::KrishivError;
use krishiv_exec::QueryContext;
use krishiv_exec::exchange::stream::{StreamExchangeReader, StreamExchangeWriter, StreamFrame};
use krishiv_memory::Clock;
use krishiv_types::batch::Batch;

/// Where a task's frames come from: the merged, aligned input of a stream exchange, or (S2) a
/// source's epoch driver.
pub trait FrameInput: Send {
    /// The next frame; `None` once the input is finished (after its `End`).
    ///
    /// # Errors
    /// The input's error (a protocol violation, a lost sender, a source failure).
    fn next(&mut self) -> BoxFuture<'_, Result<Option<StreamFrame>, KrishivError>>;
}

/// Where a task's frames go: the next stage's stream exchange, or (S6) a sink.
pub trait FrameOutput: Send {
    /// Sends `frame`, waiting for credit first (control frames take none).
    ///
    /// # Errors
    /// The output's error (a receiver gone, a routing error, an oversized row).
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>>;
}

/// What a task does with each frame: the seam S2's barrier step and the stateful operators
/// (S0 §3.2) plug into. Sync and bounded, as batch operators are: the loop does the waiting.
pub trait FrameStep: Send {
    /// Rows: pushes the frames to send onto `out`.
    ///
    /// # Errors
    /// The operator's error; it ends the task.
    fn on_data(&mut self, batch: Batch, out: &mut Vec<StreamFrame>) -> Result<(), KrishivError>;

    /// A control frame (`EpochStart`, `Barrier`, `Watermark`, `End`): pushes the frames to send
    /// onto `out`. A step that drops `End` keeps the task running until its input ends.
    ///
    /// # Errors
    /// The operator's error; it ends the task.
    fn on_control(
        &mut self,
        frame: StreamFrame,
        out: &mut Vec<StreamFrame>,
    ) -> Result<(), KrishivError>;
}

/// A step that forwards every frame unchanged (a stateless stage before S2's barrier step).
#[derive(Debug, Default, Clone, Copy)]
pub struct PassThrough;

impl FrameStep for PassThrough {
    fn on_data(&mut self, batch: Batch, out: &mut Vec<StreamFrame>) -> Result<(), KrishivError> {
        out.push(StreamFrame::Data(batch));
        Ok(())
    }

    fn on_control(
        &mut self,
        frame: StreamFrame,
        out: &mut Vec<StreamFrame>,
    ) -> Result<(), KrishivError> {
        out.push(frame);
        Ok(())
    }
}

impl FrameInput for StreamExchangeReader {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<StreamFrame>, KrishivError>> {
        Box::pin(self.recv())
    }
}

impl FrameOutput for StreamExchangeWriter {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(StreamExchangeWriter::send(self, frame))
    }
}

/// The running totals of one task (ST-8(a)), shared with whoever reports them.
#[derive(Debug, Default)]
pub struct TaskMeter {
    busy_ns: AtomicU64,
    backpressured_ns: AtomicU64,
    idle_ns: AtomicU64,
    rows_in: AtomicU64,
    bytes_in: AtomicU64,
    rows_out: AtomicU64,
    bytes_out: AtomicU64,
}

/// A reading of a [`TaskMeter`]. Bytes are the Arrow memory size of the frames' batches.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TaskTimes {
    /// Nanoseconds in the step.
    pub busy_ns: u64,
    /// Nanoseconds waiting to send (no credit downstream).
    pub backpressured_ns: u64,
    /// Nanoseconds waiting for input.
    pub idle_ns: u64,
    /// Rows read.
    pub rows_in: u64,
    /// Bytes read.
    pub bytes_in: u64,
    /// Rows sent.
    pub rows_out: u64,
    /// Bytes sent.
    pub bytes_out: u64,
}

impl TaskMeter {
    /// The totals now.
    pub fn read(&self) -> TaskTimes {
        let get = |a: &AtomicU64| a.load(Ordering::Relaxed);
        TaskTimes {
            busy_ns: get(&self.busy_ns),
            backpressured_ns: get(&self.backpressured_ns),
            idle_ns: get(&self.idle_ns),
            rows_in: get(&self.rows_in),
            bytes_in: get(&self.bytes_in),
            rows_out: get(&self.rows_out),
            bytes_out: get(&self.bytes_out),
        }
    }
}

fn add(counter: &AtomicU64, value: u64) {
    counter.fetch_add(value, Ordering::Relaxed);
}

fn nanos(from: Instant, to: Instant) -> u64 {
    u64::try_from(to.saturating_duration_since(from).as_nanos()).unwrap_or(u64::MAX)
}

fn rows_and_bytes(frame: &StreamFrame) -> Option<(u64, u64)> {
    match frame {
        StreamFrame::Data(batch) => Some((
            batch.num_rows() as u64,
            batch.data().get_array_memory_size() as u64,
        )),
        _ => None,
    }
}

/// One streaming task's loop: an input, a step and an output (see the module docs).
pub struct StreamTask<I, S, O> {
    input: I,
    step: S,
    output: O,
    clock: Arc<dyn Clock>,
    meter: Arc<TaskMeter>,
}

impl<I, S, O> std::fmt::Debug for StreamTask<I, S, O> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamTask")
            .field("meter", &self.meter)
            .finish_non_exhaustive()
    }
}

impl<I: FrameInput, S: FrameStep, O: FrameOutput> StreamTask<I, S, O> {
    /// A task over `input`, `step` and `output`, timed by `clock` (the executor's, so a
    /// simulation's times replay).
    pub fn new(input: I, step: S, output: O, clock: Arc<dyn Clock>) -> Self {
        Self {
            input,
            step,
            output,
            clock,
            meter: Arc::default(),
        }
    }

    /// The task's meter, readable while it runs.
    pub fn meter(&self) -> Arc<TaskMeter> {
        Arc::clone(&self.meter)
    }

    /// The input, step and output back, for a caller that inspects them after the run.
    pub fn into_parts(self) -> (I, S, O) {
        (self.input, self.step, self.output)
    }

    /// Runs until the step has passed on an `End` (or the input finished), and returns the totals.
    ///
    /// # Errors
    /// The input's, step's or output's first error, or the query's cancellation error once
    /// `query` is cancelled. The task is finished after an error; drop it.
    pub async fn run(&mut self, query: &QueryContext) -> Result<TaskTimes, KrishivError> {
        let mut out = Vec::new();
        loop {
            query.check_cancelled()?;
            let t0 = self.clock.now();
            let frame = cancellable(query, self.input.next()).await?;
            let t1 = self.clock.now();
            add(&self.meter.idle_ns, nanos(t0, t1));
            let Some(frame) = frame else {
                return Ok(self.meter.read());
            };
            let mut ended = false;
            if let Some((rows, bytes)) = rows_and_bytes(&frame) {
                add(&self.meter.rows_in, rows);
                add(&self.meter.bytes_in, bytes);
            }
            let stepped = match frame {
                StreamFrame::Data(batch) => self.step.on_data(batch, &mut out),
                control => self.step.on_control(control, &mut out),
            };
            let t2 = self.clock.now();
            add(&self.meter.busy_ns, nanos(t1, t2));
            stepped?;
            for frame in out.drain(..) {
                ended |= matches!(frame, StreamFrame::End);
                if let Some((rows, bytes)) = rows_and_bytes(&frame) {
                    add(&self.meter.rows_out, rows);
                    add(&self.meter.bytes_out, bytes);
                }
                let sent = cancellable(query, self.output.send(frame)).await;
                if let Err(e) = sent {
                    add(&self.meter.backpressured_ns, nanos(t2, self.clock.now()));
                    return Err(e);
                }
            }
            add(&self.meter.backpressured_ns, nanos(t2, self.clock.now()));
            if ended {
                return Ok(self.meter.read());
            }
        }
    }
}

/// `work`, or the query's cancellation error once the query is cancelled first.
async fn cancellable<T>(
    query: &QueryContext,
    work: BoxFuture<'_, Result<T, KrishivError>>,
) -> Result<T, KrishivError> {
    let cancelled = Box::pin(query.cancelled());
    match select(work, cancelled).await {
        Either::Left((result, _)) => result,
        Either::Right(((), _)) => Err(query.cancellation()),
    }
}
