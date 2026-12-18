// SPDX-License-Identifier: Apache-2.0
//! [`StreamTask`]: the long-running loop of one streaming task (S3, ADR 0015 §6). It reads a frame,
//! hands it to its [`FrameStep`], and sends what the step produced before it reads again, so a
//! slow receiver's missing credit stops the loop's reads, which stops its senders' credit in turn:
//! backpressure reaches the sources through the await chain, with no buffer of its own.
//!
//! Every wait is timed into a [`TaskMeter`] (ST-8(a)): reading is *idle*, the step is *busy*,
//! sending is *backpressured*. The meter is shared, so a reporter reads it while the task runs.
//! A task that runs an operator ([`StreamTask::for_operator`]) also counts its busy time as the
//! operator's `compute_time`, with its rows and batches, in plain fields merged into the query's
//! `EXPLAIN ANALYZE` metrics once, when [`StreamTask::run`] returns (S3 design item 4; idle and
//! backpressured time mean nothing per operator).
//! A source task's read includes its `SplitReader`'s work (decoding, a fetch), so a CPU-bound
//! source shows as idle, not busy; Flink counts a source's reads as busy. Timing only the `Idle`
//! back-off as idle is left for when ST-8(a) reports sources.
//!
//! Each wait races the query's cancellation: cancelling the query ends [`StreamTask::run`] with the
//! query's cancellation error at its next await, and dropping the task (or the `run` future)
//! drops its reader and writer, which release their credit reservations.
//!
//! **Cancel safety.** A pending output send is never dropped except when the task itself is
//! cancelled, and a task whose `run` was dropped mid-send refuses to run again: a `Data` send
//! hands over its slices (and routed parts) across awaits, so a dropped send would deliver part
//! of a batch and lose the rest. The loop therefore races a send only
//! against the query's cancellation, which ends the task; the receivers then see their sender gone
//! without `End` and fail the epoch. Barrier requests, timers and coordinator messages reach a task
//! through its [`FrameInput`] (a source's [`SourceInput`](super::SourceInput)), which the loop
//! reads only between sends. Head-of-line blocking follows: a writer sends its routed parts in task
//! order, so one slow downstream task stalls the others, and that time is the whole task's
//! *backpressured* time (as in Flink; skew shows up as backpressure).
//!
//! **Memory.** The receivers' credit reservations bound what is queued between tasks. What a task
//! holds while it waits for credit (the step's output, up to a whole routed batch) is charged to
//! its in-flight reservation ([`StreamTask::with_in_flight`]) until each frame is sent, so the
//! memory pool sees it and the bound is real: credit plus one output per task. The whole output is
//! grown at once before the first send, through the pool's arbitration: an output it cannot make
//! room for fails the task with a memory error (`UNABLE_TO_ACQUIRE_MEMORY`); the task does not
//! wait for downstream credit to free memory first.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures::future::{BoxFuture, Either, select};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::{StreamExchangeReader, StreamExchangeWriter, StreamFrame};
use krishiv_exec::{OperatorId, OperatorMetrics, QueryContext};
use krishiv_memory::{Clock, Reservation};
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
    barrier_ns: AtomicU64,
    backpressured_ns: AtomicU64,
    idle_ns: AtomicU64,
    rows_in: AtomicU64,
    bytes_in: AtomicU64,
    rows_out: AtomicU64,
    bytes_out: AtomicU64,
    held_bytes: AtomicU64,
}

/// A reading of a [`TaskMeter`]. Bytes are the Arrow memory size of the frames' batches.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct TaskTimes {
    /// Nanoseconds in the step.
    pub busy_ns: u64,
    /// The part of `busy_ns` spent on `Barrier` frames (the per-epoch work S3-B's epoch sizing
    /// weighs).
    pub barrier_ns: u64,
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
    /// Bytes of the step's output the task holds now, not yet sent (a gauge, not a total).
    pub held_bytes: u64,
}

impl TaskMeter {
    /// The totals now.
    pub fn read(&self) -> TaskTimes {
        let get = |a: &AtomicU64| a.load(Ordering::Relaxed);
        TaskTimes {
            busy_ns: get(&self.busy_ns),
            barrier_ns: get(&self.barrier_ns),
            backpressured_ns: get(&self.backpressured_ns),
            idle_ns: get(&self.idle_ns),
            rows_in: get(&self.rows_in),
            bytes_in: get(&self.bytes_in),
            rows_out: get(&self.rows_out),
            bytes_out: get(&self.bytes_out),
            held_bytes: get(&self.held_bytes),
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
    in_flight: Option<Reservation>,
    operator: Option<(OperatorId, OperatorMetrics)>,
    /// Set while a send is under way and after any error: a `run` dropped mid-send (or one that
    /// failed) leaves part of the step's output unsent, so the task must not read on and let a
    /// `Barrier` follow a partly sent batch.
    poisoned: bool,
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
            in_flight: None,
            operator: None,
            poisoned: false,
        }
    }

    /// The same task, charging the batches it holds until they are sent to `reservation` (see
    /// the module docs). Waiting for that memory counts as backpressured time.
    #[must_use]
    pub fn with_in_flight(mut self, reservation: Reservation) -> Self {
        self.in_flight = Some(reservation);
        self
    }

    /// The same task, reporting its step as operator `op`: the step's time is the operator's
    /// `compute_time`, the frames' rows and batches its input and output, merged into the
    /// query's metrics as one driver's when [`run`](Self::run) returns, error or not (a `run`
    /// future dropped before it returns reports nothing).
    #[must_use]
    pub fn for_operator(mut self, op: OperatorId) -> Self {
        self.operator = Some((op, OperatorMetrics::default()));
        self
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
    /// `query` is cancelled. The task is finished after an error, or after a `run` future dropped
    /// while it was sending: a later `run` is an `INTERNAL_ERROR`.
    pub async fn run(&mut self, query: &QueryContext) -> Result<TaskTimes, KrishivError> {
        if self.poisoned {
            return Err(InternalError {
                message: "stream task: run after a failed run or one dropped while it was \
                          sending; the task is finished"
                    .into(),
            }
            .into());
        }
        let result = self.run_frames(query).await;
        if result.is_err() {
            self.poisoned = true;
        }
        // `run` returns only once the task is done (its input ended, `End`
        // went out, or it failed), so its counters are one driver's, merged
        // once: a later `run` adds no driver.
        if let Some((op, metrics)) = self.operator.take() {
            query.merge_operator_metrics(op, &metrics);
        }
        result
    }

    async fn run_frames(&mut self, query: &QueryContext) -> Result<TaskTimes, KrishivError> {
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
                if let Some((_, m)) = self.operator.as_mut() {
                    m.rows_in += rows;
                    m.batches_in += 1;
                }
            }
            let barrier = matches!(frame, StreamFrame::Barrier(_));
            let stepped = match frame {
                StreamFrame::Data(batch) => self.step.on_data(batch, &mut out),
                control => self.step.on_control(control, &mut out),
            };
            let t2 = self.clock.now();
            add(&self.meter.busy_ns, nanos(t1, t2));
            if let Some((_, m)) = self.operator.as_mut() {
                m.compute_time += Duration::from_nanos(nanos(t1, t2));
            }
            if barrier {
                add(&self.meter.barrier_ns, nanos(t1, t2));
            }
            stepped?;
            let sent = self.send_all(query, &mut out, &mut ended).await;
            add(&self.meter.backpressured_ns, nanos(t2, self.clock.now()));
            sent?;
            if ended {
                return Ok(self.meter.read());
            }
        }
    }
}

impl<I: FrameInput, S: FrameStep, O: FrameOutput> StreamTask<I, S, O> {
    /// Sends `out` in order, holding its unsent batches in the in-flight reservation.
    async fn send_all(
        &mut self,
        query: &QueryContext,
        out: &mut Vec<StreamFrame>,
        ended: &mut bool,
    ) -> Result<(), KrishivError> {
        // Cleared only once every frame went: a future dropped in between leaves it set.
        self.poisoned = true;
        let mut held: usize = out
            .iter()
            .filter_map(rows_and_bytes)
            .map(|(_, bytes)| usize::try_from(bytes).unwrap_or(usize::MAX))
            .fold(0, usize::saturating_add);
        self.meter.held_bytes.store(held as u64, Ordering::Relaxed);
        if let Some(reservation) = self.in_flight.as_mut()
            && held > 0
        {
            let grow = async { reservation.grow(held).await.map_err(KrishivError::from) };
            if let Err(e) = cancellable(query, Box::pin(grow)).await {
                out.clear();
                self.meter.held_bytes.store(0, Ordering::Relaxed);
                return Err(e);
            }
        }
        let mut sent = Ok(());
        for frame in out.drain(..) {
            *ended |= matches!(frame, StreamFrame::End);
            let counted = rows_and_bytes(&frame);
            if sent.is_err() {
                continue;
            }
            sent = cancellable(query, self.output.send(frame)).await;
            if let (Ok(()), Some((rows, bytes))) = (&sent, counted) {
                add(&self.meter.rows_out, rows);
                add(&self.meter.bytes_out, bytes);
                if let Some((_, m)) = self.operator.as_mut() {
                    m.rows_out += rows;
                    m.batches_out += 1;
                }
                let bytes = usize::try_from(bytes).unwrap_or(usize::MAX).min(held);
                held -= bytes;
                self.meter.held_bytes.store(held as u64, Ordering::Relaxed);
                if let Some(reservation) = self.in_flight.as_mut() {
                    reservation.shrink(bytes);
                }
            }
        }
        if let Some(reservation) = self.in_flight.as_mut() {
            reservation.shrink(held);
        }
        self.meter.held_bytes.store(0, Ordering::Relaxed);
        if sent.is_ok() {
            self.poisoned = false;
        }
        sent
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
