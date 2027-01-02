// SPDX-License-Identifier: Apache-2.0
//! [`StreamTask`]: the long-running loop of one streaming task (S3, ADR 0015 §6). It reads a frame,
//! hands it to its [`FrameStep`], and sends each output the step produces before it asks for the
//! next and before it reads again, so a
//! slow receiver's missing credit stops the loop's reads, which stops its senders' credit in turn:
//! backpressure reaches the sources through the await chain, with no buffer of its own.
//!
//! Every wait is timed into a [`TaskMeter`] (ST-8(a)): reading is *idle*, the step is *busy*,
//! sending (and handing an ack to the [`AckSink`]) is *backpressured*. The meter is shared, so a reporter reads it while the task runs.
//! A task that runs an operator ([`StreamTask::for_operator`]) also counts its busy time as the
//! operator's `compute_time`, with its rows and batches, in plain fields merged into the query's
//! `EXPLAIN ANALYZE` metrics once, when [`StreamTask::run`] returns (S3 design item 4; idle and
//! backpressured time mean nothing per operator).
//! A source task's read includes its `SplitReader`'s work (decoding, a fetch), so a CPU-bound
//! source shows as idle, not busy; Flink counts a source's reads as busy. Timing only the `Idle`
//! back-off as idle is left for when ST-8(a) reports sources.
//!
//! Each wait races the query's cancellation: cancelling the query ends [`StreamTask::run`] with the
//! query's cancellation error at its next await. The task owns its reader and writer: dropping
//! the task drops them, which releases their credit reservations and closes the exchange, but a
//! failed `run`, or a dropped `run` future, does not (`run` only borrows the task). A caller
//! drops the task after a failed or cancelled `run` before it waits on the task's peers, which
//! otherwise see neither `End` nor a closed sender. After a normal finish the `End` went out
//! before the task is dropped.
//!
//! **Cancel safety.** A pending output send, and a pending step or ack future, is never dropped
//! except when the task itself is cancelled, and a task whose `run` was dropped between a frame's
//! `accept` and its last output refuses to run again: a `Data` send
//! hands over its slices (and routed parts) across awaits, so a dropped send would deliver part
//! of a batch and lose the rest. The loop therefore races a send only
//! against the query's cancellation, which ends the task; the receivers then see their sender gone
//! without `End` and fail the epoch. Barrier requests, timers and coordinator messages reach a task
//! through its [`FrameInput`] (a source's [`SourceInput`](super::SourceInput)), which the loop
//! reads only between sends. Head-of-line blocking follows: a writer sends its routed parts in task
//! order, so one slow downstream task stalls the others, and that time is the whole task's
//! *backpressured* time (as in Flink; skew shows up as backpressure).
//!
//! **Memory.** The receivers' credit reservations bound what is queued between tasks. The step
//! hands the loop one output at a time ([`FrameStep::next_output`]), and is asked for the next only
//! after the last was sent, so an emit larger than memory stays stepped. The output the task holds
//! while it waits for credit (up to a whole routed batch) is charged to its in-flight reservation
//! ([`StreamTask::with_in_flight`]) until it is sent, so the memory pool sees it and the bound is
//! real: credit plus one output per task. The output is grown through the pool's arbitration
//! before its send: an output it cannot make room for fails the task with a memory error
//! (`UNABLE_TO_ACQUIRE_MEMORY`); the task does not wait for downstream credit to free memory first.
//!
//! **Acks** (S2 §2, S0 §2.2). At a barrier the loop reads the input's positions
//! ([`FrameInput::barrier_cut`], a source task's cut) and hands them to the step with the
//! frame. After a `Barrier` went out on the output, the loop takes the step's ack
//! ([`FrameStep::take_ack`]) and hands it to the task's [`AckSink`] as [`AckKind::Barrier`]; after
//! an `End` went out, as [`AckKind::Ended`] (the ended task's last ack, S2 R15), so the rows after
//! its last barrier reach a manifest. A step that returns an ack in a task without a sink is an
//! `INTERNAL_ERROR`: the ack would be lost. So is an ack after `Barrier(e)` whose epoch is not
//! `e` (it would carry another epoch's positions under this barrier), and an output after a sent
//! `End` (the task has ended; a second `End` would be a second `Ended` ack).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures::future::{BoxFuture, Either, select};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::{
    AlignmentSpan, InputState, StreamExchangeReader, StreamExchangeWriter, StreamFrame,
};
use krishiv_exec::{OperatorId, OperatorMetrics, QueryContext};
use krishiv_memory::{Clock, Reservation};
use krishiv_types::stream::{SourceOffset, SourceSplit, WatermarkId};

use crate::ack::BarrierAck;
use crate::data_loss::SourceGap;
use crate::source::ReadUnit;

/// Per read unit, a source's position at a barrier.
pub type SourcePositions = Vec<(SourceSplit, ReadUnit, SourceOffset)>;

/// Where a task's frames come from: the merged, aligned input of a stream exchange, or (S2) a
/// source's epoch driver.
pub trait FrameInput: Send {
    /// The next frame with the index of the input it came from (the aligner's index over every
    /// edge of the task; 0 for an input with one); `None` once the input is finished (after its
    /// `End`).
    ///
    /// # Errors
    /// The input's error (a protocol violation, a lost sender, a source failure).
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>>;

    /// Called right after `next` returned a `Barrier` or an `End`: per read unit, the input's
    /// position, which covers exactly the rows it returned before that frame (a source task's
    /// cut), and the splits that ended since the last cut. Taken: the next cut starts empty.
    /// Empty for an input that reads no source.
    fn barrier_cut(&mut self) -> SourceCut {
        SourceCut::default()
    }

    /// The task's clock, given once before the first `next`: an input that aligns several others
    /// times its alignments by it.
    fn set_clock(&mut self, _clock: &Arc<dyn Clock>) {}

    /// Called right after `next` returned a `Barrier`: how long that barrier took to align, from
    /// the first one the input read to the last. Taken. `None` for an input that aligns nothing.
    fn take_alignment(&mut self) -> Option<AlignmentSpan> {
        None
    }
}

/// A source task's cut at a barrier or at `End` ([`FrameInput::barrier_cut`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SourceCut {
    /// Per read unit, the position after the last row returned before the frame.
    pub positions: SourcePositions,
    /// Splits whose end the reader reported since the last cut (S2 R3), into the ack's
    /// `ended_splits`.
    pub ended_splits: Vec<SourceSplit>,
    /// Gaps the readers found since the last cut.
    pub gaps: Vec<SourceGap>,
    /// The watermark the task forwards, if it assigns one
    /// ([`WatermarkAssigner`](super::WatermarkAssigner)).
    pub watermarks: Vec<(WatermarkId, i64, InputState)>,
    /// The watermark of each of the task's splits that has not ended, if it assigns one (F24).
    pub split_watermarks: Vec<(SourceSplit, i64, InputState)>,
    /// Per read unit whose reader counts them, the requests it has sent
    /// ([`SplitReader::requests`](crate::SplitReader::requests)).
    pub requests: Vec<(SourceSplit, u64)>,
}

/// Where a task's frames go: the next stage's stream exchange, or (S6) a sink.
pub trait FrameOutput: Send {
    /// Sends `frame`, waiting for credit first (control frames take none).
    ///
    /// # Errors
    /// The output's error (a receiver gone, a routing error, an oversized row).
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<(), KrishivError>>;
}

/// What the loop hands a step with a frame.
#[derive(Debug, Clone, Copy, Default)]
pub struct StepInput<'a> {
    /// At a barrier or `End`: the positions of the input's [`barrier_cut`](FrameInput::barrier_cut)
    /// (for an epoch-batched source task, the ends of the epoch's units). Empty for every other
    /// frame.
    pub source_positions: &'a [(SourceSplit, ReadUnit, SourceOffset)],
    /// At a barrier or `End`: the splits of the cut that reached their end. Empty otherwise.
    pub ended_splits: &'a [SourceSplit],
    /// At a barrier or `End`: the gaps of the cut. Empty otherwise.
    pub source_gaps: &'a [SourceGap],
    /// At a barrier or `End`: the watermarks of the cut. Empty otherwise.
    pub watermarks: &'a [(WatermarkId, i64, InputState)],
    /// At a barrier or `End`: the split watermarks of the cut. Empty otherwise.
    pub split_watermarks: &'a [(SourceSplit, i64, InputState)],
    /// At a barrier or `End`: the request counts of the cut. Empty otherwise.
    pub source_requests: &'a [(SourceSplit, u64)],
}

/// What a task does with each frame: the seam S2's barrier step and the stateful operators
/// (S0 §3.2) plug into (S2 §2). The loop calls [`accept`](Self::accept) with a frame, then
/// [`next_output`](Self::next_output) until it returns `None`, sending each output before it asks
/// for the next. A step's future is dropped only when the task is cancelled.
pub trait FrameStep: Send {
    /// Takes `frame`, read from input `input`.
    ///
    /// # Errors
    /// The operator's error; it ends the task.
    fn accept<'a>(
        &'a mut self,
        input: usize,
        frame: StreamFrame,
        at: &'a StepInput<'a>,
    ) -> BoxFuture<'a, Result<(), KrishivError>>;

    /// The next output for the frame accepted last; `None` when there is none left. Asked again
    /// only after the previous output was sent, so one output is in flight per task. A step that
    /// never passes on `End` keeps the task running until its input ends.
    ///
    /// # Errors
    /// The operator's error; it ends the task.
    fn next_output(&mut self) -> BoxFuture<'_, Result<Option<StreamFrame>, KrishivError>>;

    /// After a `Barrier` (or an `End`) the step returned was sent: the ack of that barrier (or the
    /// ended task's last ack), if it has one.
    fn take_ack(&mut self) -> Option<BarrierAck>;
}

/// Which frame an ack follows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckKind {
    /// A `Barrier(e)`: the task's ack of epoch `e`.
    Barrier,
    /// The task's `End`: its last ack (S2 R15), taken after the `End` went out.
    Ended,
}

/// Where a task's acks go: S2's epoch coordinator.
pub trait AckSink: Send {
    /// Hands `ack` over.
    ///
    /// # Errors
    /// The coordinator is gone; it ends the task.
    fn ack(&self, ack: BarrierAck, kind: AckKind) -> BoxFuture<'_, Result<(), KrishivError>>;
}

/// A step that forwards every frame unchanged (a stateless stage before S2's barrier step).
#[derive(Debug, Default, Clone)]
pub struct PassThrough {
    pending: Option<StreamFrame>,
}

impl FrameStep for PassThrough {
    fn accept<'a>(
        &'a mut self,
        _input: usize,
        frame: StreamFrame,
        _at: &'a StepInput<'a>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        self.pending = Some(frame);
        Box::pin(std::future::ready(Ok(())))
    }

    fn next_output(&mut self) -> BoxFuture<'_, Result<Option<StreamFrame>, KrishivError>> {
        Box::pin(std::future::ready(Ok(self.pending.take())))
    }

    fn take_ack(&mut self) -> Option<BarrierAck> {
        None
    }
}

impl FrameInput for StreamExchangeReader {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        // One edge, already aligned; a task with several reads them through `TaskAligner` (R4).
        Box::pin(async move { Ok(self.recv().await?.map(|frame| (0, frame))) })
    }

    fn set_clock(&mut self, clock: &Arc<dyn Clock>) {
        StreamExchangeReader::set_clock(self, Arc::clone(clock));
    }

    fn take_alignment(&mut self) -> Option<AlignmentSpan> {
        StreamExchangeReader::take_alignment(self)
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
    align_ns: AtomicU64,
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
    /// Nanoseconds waiting to send (no credit downstream), and handing acks to the sink.
    pub backpressured_ns: u64,
    /// Nanoseconds waiting for input.
    pub idle_ns: u64,
    /// The time its barriers took to align, from the first one read to the last. A part of the
    /// elapsed time, not a fourth share of it: rows of the inputs still open keep the task busy
    /// (or idle, or backpressured) meanwhile, and count there too. 0 for a task with one input.
    pub align_ns: u64,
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
            align_ns: get(&self.align_ns),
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
    acks: Option<Box<dyn AckSink>>,
    operator: Option<(OperatorId, OperatorMetrics)>,
    /// Set from a frame's `accept` until its last output and ack went, and after any error: a
    /// `run` dropped in between (or one that failed) may leave part of the step's output unsent,
    /// so the task must not read on and let a `Barrier` follow a partly sent batch.
    poisoned: bool,
    /// The totals of the `run` that finished (its input ended or `End` went out): a later `run`
    /// returns them without reading or sending.
    finished: Option<TaskTimes>,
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
    pub fn new(mut input: I, step: S, output: O, clock: Arc<dyn Clock>) -> Self {
        input.set_clock(&clock);
        Self {
            input,
            step,
            output,
            clock,
            meter: Arc::default(),
            in_flight: None,
            acks: None,
            operator: None,
            poisoned: false,
            finished: None,
        }
    }

    /// The same task, charging the batches it holds until they are sent to `reservation` (see
    /// the module docs). Waiting for that memory counts as backpressured time.
    #[must_use]
    pub fn with_in_flight(mut self, reservation: Reservation) -> Self {
        self.in_flight = Some(reservation);
        self
    }

    /// The same task, handing its step's acks to `sink` (see the module docs).
    #[must_use]
    pub fn with_acks(mut self, sink: Box<dyn AckSink>) -> Self {
        self.acks = Some(sink);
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
    /// between a frame's `accept` and its last output or ack: a later `run` is an
    /// `INTERNAL_ERROR`. A `run` after one that finished reads and sends nothing and returns the
    /// same totals.
    pub async fn run(&mut self, query: &QueryContext) -> Result<TaskTimes, KrishivError> {
        if self.poisoned {
            return Err(InternalError {
                message: "stream task: run after a failed run or one dropped between a frame's \
                          accept and its last output or ack; the task is finished"
                    .into(),
            }
            .into());
        }
        if let Some(times) = self.finished {
            return Ok(times);
        }
        let result = self.run_frames(query).await;
        match &result {
            Ok(times) => self.finished = Some(*times),
            Err(_) => self.poisoned = true,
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
        loop {
            query.check_cancelled()?;
            let t0 = self.clock.now();
            let next = cancellable(query, self.input.next()).await;
            let t1 = self.clock.now();
            add(&self.meter.idle_ns, nanos(t0, t1));
            let Some((input, frame)) = next? else {
                return Ok(self.meter.read());
            };
            if let Some((rows, bytes)) = rows_and_bytes(&frame) {
                add(&self.meter.rows_in, rows);
                add(&self.meter.bytes_in, bytes);
                if let Some((_, m)) = self.operator.as_mut() {
                    m.rows_in += rows;
                    m.batches_in += 1;
                }
            }
            let barrier = matches!(frame, StreamFrame::Barrier(_));
            let cut = if barrier || matches!(frame, StreamFrame::End) {
                self.input.barrier_cut()
            } else {
                SourceCut::default()
            };
            if barrier && let Some(span) = self.input.take_alignment() {
                add(&self.meter.align_ns, nanos(span.start, span.end));
            }
            // Cleared only once the frame's last output and ack went: a future dropped in
            // between leaves it set.
            self.poisoned = true;
            let at = StepInput {
                source_positions: &cut.positions,
                ended_splits: &cut.ended_splits,
                source_gaps: &cut.gaps,
                watermarks: &cut.watermarks,
                split_watermarks: &cut.split_watermarks,
                source_requests: &cut.requests,
            };
            let accepted = cancellable(query, self.step.accept(input, frame, &at)).await;
            self.busy(t1, self.clock.now(), barrier);
            accepted?;
            let ended = self.drain(query, barrier).await?;
            self.poisoned = false;
            if ended {
                return Ok(self.meter.read());
            }
        }
    }
}

impl<I: FrameInput, S: FrameStep, O: FrameOutput> StreamTask<I, S, O> {
    fn busy(&mut self, from: Instant, to: Instant, barrier: bool) {
        let ns = nanos(from, to);
        add(&self.meter.busy_ns, ns);
        if barrier {
            add(&self.meter.barrier_ns, ns);
        }
        if let Some((_, m)) = self.operator.as_mut() {
            m.compute_time += Duration::from_nanos(ns);
        }
    }

    /// Asks the step for its outputs one at a time and sends each before asking again; hands the
    /// step's ack over after each `Barrier` and `End`. Returns whether an `End` went out.
    async fn drain(&mut self, query: &QueryContext, barrier: bool) -> Result<bool, KrishivError> {
        let mut ended = false;
        loop {
            let t0 = self.clock.now();
            let next = cancellable(query, self.step.next_output()).await;
            let t1 = self.clock.now();
            self.busy(t0, t1, barrier);
            let Some(frame) = next? else {
                return Ok(ended);
            };
            if ended {
                return Err(InternalError {
                    message: format!(
                        "stream task: the step returned an output ({}) after its End went out",
                        frame_kind(&frame)
                    ),
                }
                .into());
            }
            let kind = match &frame {
                StreamFrame::Barrier(b) => Some((AckKind::Barrier, Some(b.epoch.0))),
                StreamFrame::End => Some((AckKind::Ended, None)),
                _ => None,
            };
            ended = matches!(kind, Some((AckKind::Ended, _)));
            let sent = self.send_one(query, frame).await;
            let sent = match (sent, kind) {
                (Ok(()), Some((kind, epoch))) => self.hand_ack(query, kind, epoch).await,
                (sent, _) => sent,
            };
            add(&self.meter.backpressured_ns, nanos(t1, self.clock.now()));
            sent?;
        }
    }

    /// Hands the step's ack, if any, to the sink as `kind`; after `Barrier(e)` (`barrier` is `e`)
    /// the ack must be epoch `e`'s.
    async fn hand_ack(
        &mut self,
        query: &QueryContext,
        kind: AckKind,
        barrier: Option<u64>,
    ) -> Result<(), KrishivError> {
        let Some(ack) = self.step.take_ack() else {
            return Ok(());
        };
        if let Some(e) = barrier.filter(|e| *e != ack.epoch.0) {
            return Err(InternalError {
                message: format!(
                    "stream task: the step returned an ack of epoch {} after Barrier({e}) went out",
                    ack.epoch.0
                ),
            }
            .into());
        }
        let Some(sink) = self.acks.as_ref() else {
            return Err(InternalError {
                message: format!(
                    "stream task: the step returned an ack of epoch {} ({kind:?}) but the task \
                     has no ack sink",
                    ack.epoch.0
                ),
            }
            .into());
        };
        cancellable(query, sink.ack(ack, kind)).await
    }

    /// Sends one output, holding its batch in the in-flight reservation until it went.
    async fn send_one(
        &mut self,
        query: &QueryContext,
        frame: StreamFrame,
    ) -> Result<(), KrishivError> {
        let counted = rows_and_bytes(&frame);
        let held = counted.map_or(0, |(_, bytes)| usize::try_from(bytes).unwrap_or(usize::MAX));
        self.meter.held_bytes.store(held as u64, Ordering::Relaxed);
        // Resets the gauge and gives the charge back however the send ends: sent, failed, or
        // its `run` future dropped while it waits for memory or credit.
        let mut charge = HeldCharge {
            reservation: None,
            charged: 0,
            meter: &self.meter,
        };
        if let Some(reservation) = self.in_flight.as_mut()
            && held > 0
        {
            // A cancelled `grow` refunds what it took, so nothing is charged until it returns.
            let grow = async { reservation.grow(held).await.map_err(KrishivError::from) };
            cancellable(query, Box::pin(grow)).await?;
            charge.reservation = Some(reservation);
            charge.charged = held;
        }
        let sent = cancellable(query, self.output.send(frame)).await;
        if let (Ok(()), Some((rows, bytes))) = (&sent, counted) {
            add(&self.meter.rows_out, rows);
            add(&self.meter.bytes_out, bytes);
            if let Some((_, m)) = self.operator.as_mut() {
                m.rows_out += rows;
                m.batches_out += 1;
            }
        }
        drop(charge);
        sent
    }
}

/// The in-flight charge of one output being sent; dropping it shrinks the reservation by the
/// charge and zeroes the held-bytes gauge.
struct HeldCharge<'a> {
    reservation: Option<&'a mut Reservation>,
    charged: usize,
    meter: &'a TaskMeter,
}

impl Drop for HeldCharge<'_> {
    fn drop(&mut self) {
        if let Some(reservation) = self.reservation.as_mut() {
            reservation.shrink(self.charged);
        }
        self.meter.held_bytes.store(0, Ordering::Relaxed);
    }
}

/// The name of `frame`'s kind, for errors.
fn frame_kind(frame: &StreamFrame) -> &'static str {
    match frame {
        StreamFrame::Data(_) => "Data",
        StreamFrame::Barrier(_) => "Barrier",
        StreamFrame::Watermark(_) => "Watermark",
        StreamFrame::EpochStart(_) => "EpochStart",
        StreamFrame::End => "End",
    }
}

/// `work`, or the query's cancellation error once the query is cancelled first.
pub(super) async fn cancellable<T>(
    query: &QueryContext,
    work: BoxFuture<'_, Result<T, KrishivError>>,
) -> Result<T, KrishivError> {
    let cancelled = Box::pin(query.cancelled());
    match select(work, cancelled).await {
        Either::Left((result, _)) => result,
        Either::Right(((), _)) => Err(query.cancellation()),
    }
}
