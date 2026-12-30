// SPDX-License-Identifier: Apache-2.0
//! Streaming exchange frames and the pipelined stream channel (0.4 S0 §1,
//! ADR 0015 §6). Internal: no stability promise (ADR 0026).
//!
//! The batch [`Exchange`](super::Exchange) is commit-then-read and carries no
//! control frames. A streaming query moves [`StreamFrame`]s over a
//! [`StreamChannel`] instead: pipelined, bounded and credit-based.
//!
//! - **Ordering** (S0 §1.2, checked by every sender): frames of one input
//!   arrive in send order; barrier epochs rise by one, or skip to the epoch
//!   an `EpochStart` named (a replay planned past a damaged checkpoint);
//!   watermarks never fall (a smaller value is `INTERNAL_ERROR`); after
//!   `Barrier(e)` exactly one `EpochStart` of a later epoch comes before the
//!   next rows, and the next barrier closes that epoch; `End` is the last frame,
//!   and an input whose sender is dropped without `End` fails the receiver.
//! - **Credit** (S0 §1.3). The receiver reserves, on its own [`Reservation`],
//!   a floor of `min_input_bytes` per input plus a shared part of
//!   `receiver_bytes`. An unblocked, non-ended input is granted its unused
//!   floor plus an equal part of the *free* shared bytes, so granted plus
//!   buffered bytes never exceed the reservation. The shared credit one input
//!   holds unused is capped at `receiver_bytes / (2 × inputs)`, so idle inputs
//!   cannot keep the shared part from the active ones. A blocked input gets no new
//!   credit but keeps what it holds: its sender may still spend an earlier
//!   grant (on the next epoch's rows), never another input's floor.
//! - **Slicing.** A sender slices `Data` to `min(max_frame_bytes, credit)`
//!   once its credit reaches `min_input_bytes`. A single row larger than the
//!   credit of an input with an empty queue is sent alone and the receiver
//!   grows its reservation by the excess; a failed grow is a memory error.
//! - **Control frames** take no credit. At most one `Watermark` per input is
//!   pending between two barriers: a newer one replaces it and moves to the
//!   end of the queue (a watermark may be delayed, never advanced past rows).
//!
//! [`LocalStreamChannel`] is the in-process implementation; the distributed
//! one (Arrow Flight `DoExchange`) is krishiv-shuffle's. Batch plans never
//! build a stream channel.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{DataType, SchemaRef};
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EdgeId, EpochContext, EpochId};
use tokio::sync::Notify;

use crate::error::{Result, internal};
use crate::sync::{Mutex, lock};

mod align;
mod bridge;
mod reader;
mod route;
mod writer;

pub use align::{AlignmentSpan, EpochAligner, Step};
pub use bridge::{BridgedInput, Grant};
pub use reader::StreamExchangeReader;
pub use route::{route, stream_targets};
pub use writer::StreamExchangeWriter;

/// The frame format version of a stream channel (S0 §1.4).
pub const FRAME_VERSION: u8 = 1;

/// One frame of a stream channel.
#[derive(Debug, Clone)]
pub enum StreamFrame {
    /// Rows, with optional signed weights (a changelog).
    Data(Batch),
    /// The end of an epoch.
    Barrier(BarrierFrame),
    /// The merged event-time watermark of the sending task.
    Watermark(WatermarkFrame),
    /// The context of the epoch whose rows follow (sent by the sources).
    EpochStart(Arc<EpochContext>),
    /// The input is finished (triggered profile, bounded source).
    End,
}

/// The end of epoch `epoch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BarrierFrame {
    /// The epoch that ends.
    pub epoch: EpochId,
    /// Whether the barrier also takes a checkpoint.
    pub kind: BarrierKind,
}

/// What a barrier asks of the operators it passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BarrierKind {
    /// Ends the epoch only.
    EpochOnly,
    /// Ends the epoch and snapshots state.
    Checkpoint,
}

/// A merged watermark (S0 §1.1): microseconds, floored to milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatermarkFrame {
    /// Event time in microseconds (a multiple of 1,000).
    pub event_time_us: i64,
    /// The state of the inputs the value was merged over.
    pub state: InputState,
}

/// Whether a watermark's inputs are making progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputState {
    /// At least one counted input is active and none is paused.
    Active,
    /// A counted input is paused (back-pressured, not finished).
    Paused,
    /// Every input is idle: the value does not hold others back.
    Idle,
}

/// The most barriers one input of a receiver queues (S0 §1.3: control
/// frames take no credit, so this bounds them). Per epoch an input queues
/// at most one `EpochStart`, one `Watermark` and one `Barrier`, so the
/// control queue holds at most `3 * MAX_QUEUED_BARRIERS + 1` frames. The
/// epoch coordinator keeps at most this many epochs between their barrier
/// request and their alignment (S2), so a sender past it is a bug:
/// `INTERNAL_ERROR`, as Spark fails a continuous query whose epoch backlog
/// passes `spark.sql.streaming.continuous.epochBacklogQueueSize`.
pub const MAX_QUEUED_BARRIERS: usize = 64;

/// The byte budgets of a stream channel (S0 §1.3; config keys land in S3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamChannelConfig {
    /// Floor reserved per input (`krishiv.stream.minInputBytes`).
    pub min_input_bytes: usize,
    /// Shared part on top of the floors (`krishiv.stream.receiverBytes`).
    pub receiver_bytes: usize,
    /// Largest data frame (`krishiv.stream.maxFrameBytes`).
    pub max_frame_bytes: usize,
}

impl Default for StreamChannelConfig {
    fn default() -> Self {
        Self {
            min_input_bytes: 256 << 10,
            receiver_bytes: 8 << 20,
            max_frame_bytes: 4 << 20,
        }
    }
}

/// Builds the two ends of each (edge, from, to) stream.
pub trait StreamChannel: Send + Sync + fmt::Debug {
    /// The sending end of input `from` of task `to` on `edge`.
    ///
    /// # Errors
    /// The sender already exists, or the channel cannot reach `to`.
    fn sender(
        &self,
        edge: EdgeId,
        from: u32,
        to: u32,
        schema: SchemaRef,
    ) -> Result<Box<dyn StreamSender>>;
    /// The receiving end of task `to` over inputs `inputs`. The floors and
    /// the shared part are reserved on `memory` (S0 names a
    /// `StreamTaskContext`, which is krishiv-stream's and above this layer).
    ///
    /// # Errors
    /// A memory error if the reservation cannot be made; the receiver
    /// already exists, or a sender was built for an input outside `inputs`.
    fn receiver(
        &self,
        edge: EdgeId,
        to: u32,
        inputs: Range<u32>,
        memory: Reservation,
    ) -> Result<Box<dyn StreamReceiver>>;
}

/// The sending end of one input.
pub trait StreamSender: Send {
    /// Waits for credit, then sends. Control frames cost no credit.
    ///
    /// # Errors
    /// An ordering violation (`INTERNAL_ERROR`), a frame after `End`, the
    /// receiver gone, or a memory error for an oversized row.
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<()>>;
}

/// The receiving end of one task.
pub trait StreamReceiver: Send {
    /// The next frame of an unblocked input; `None` once every input sent
    /// `End`.
    ///
    /// # Errors
    /// An input's sender was dropped without `End`.
    fn recv(&mut self) -> BoxFuture<'_, Result<Option<(u32, StreamFrame)>>>;
    /// Stops returning frames of `input` until [`unblock`](Self::unblock);
    /// its buffered frames stay buffered and it gets no new credit.
    fn block(&mut self, input: u32);
    /// Undoes [`block`](Self::block).
    fn unblock(&mut self, input: u32);
}

/// A frame in a receiver queue with the bytes it holds.
#[derive(Debug)]
struct Queued {
    frame: StreamFrame,
    floor: usize,
    shared: usize,
    excess: usize,
}

/// One input of a port.
#[derive(Debug, Default)]
struct Input {
    queue: VecDeque<Queued>,
    /// Floor bytes buffered or granted (≤ the floor).
    floor_held: usize,
    /// Shared bytes buffered or granted.
    shared_held: usize,
    /// Unused credit from the floor and from the shared part.
    grant_floor: usize,
    grant_shared: usize,
    blocked: bool,
    /// `End` was sent / returned by `recv`.
    sent_end: bool,
    received_end: bool,
    /// The sender was dropped.
    sender_gone: bool,
    has_sender: bool,
    /// Ordering state of the sender.
    last_barrier: Option<EpochId>,
    /// The `EpochStart` that came after the last barrier: that epoch's rows
    /// may follow, then its barrier (S0 §1.2 rule 5).
    epoch_started: Option<EpochId>,
    last_watermark: Option<i64>,
    /// Barriers in `queue` ([`MAX_QUEUED_BARRIERS`] at most).
    queued_barriers: usize,
    /// Credit told to a remote sender and not yet spent (a bridged input,
    /// [`BridgedInput`]; always ≤ the grant).
    advertised: usize,
    sender_wake: Arc<Notify>,
}

impl Input {
    fn grant(&self) -> usize {
        self.grant_floor + self.grant_shared
    }
}

#[derive(Debug, Default)]
struct PortState {
    inputs: HashMap<u32, Input>,
    /// Set by the receiver.
    range: Option<Range<u32>>,
    memory: Option<Reservation>,
    receiver_gone: bool,
    next: u32,
}

/// The receiving side of one (edge, to): shared by its senders.
#[derive(Debug, Default)]
struct Port {
    state: Mutex<PortState>,
    receiver_wake: Notify,
}

/// The in-process [`StreamChannel`]: bounded queues with the credit rules of
/// the module docs.
#[derive(Debug, Default)]
pub struct LocalStreamChannel {
    config: StreamChannelConfig,
    ports: Mutex<HashMap<(EdgeId, u32), Arc<Port>>>,
}

impl LocalStreamChannel {
    /// A channel with the given budgets.
    pub fn new(config: StreamChannelConfig) -> Self {
        Self {
            config,
            ports: Mutex::default(),
        }
    }

    fn port(&self, edge: EdgeId, to: u32) -> Arc<Port> {
        Arc::clone(lock(&self.ports).entry((edge, to)).or_default())
    }

    /// The port of `(edge, to)` with input `from`'s one sender registered.
    fn register_sender(&self, edge: EdgeId, from: u32, to: u32) -> Result<Arc<Port>> {
        let port = self.port(edge, to);
        let mut st = lock(&port.state);
        if let Some(range) = &st.range
            && !range.contains(&from)
        {
            return Err(internal(format!(
                "stream edge {}: input {from} is not an input of task {to}",
                edge.0
            )));
        }
        let input = st.inputs.entry(from).or_default();
        if input.has_sender {
            return Err(internal(format!(
                "stream edge {}: a second sender for input {from} of task {to}",
                edge.0
            )));
        }
        input.has_sender = true;
        drop(st);
        Ok(port)
    }

    /// The receiving host's end of input `from` of task `to` whose sender is
    /// on another host: a bridge feeds it the frames that arrive and tells
    /// the remote sender the credit it may spend. Takes the place of
    /// [`sender`](StreamChannel::sender) for that input.
    ///
    /// # Errors
    /// As [`sender`](StreamChannel::sender).
    pub fn bridged_input(
        &self,
        edge: EdgeId,
        from: u32,
        to: u32,
        schema: SchemaRef,
    ) -> Result<BridgedInput> {
        let port = self.register_sender(edge, from, to)?;
        Ok(BridgedInput {
            port,
            from,
            schema,
            config: self.config,
            seen: 0,
            told_empty: false,
        })
    }
}

impl StreamChannel for LocalStreamChannel {
    fn sender(
        &self,
        edge: EdgeId,
        from: u32,
        to: u32,
        schema: SchemaRef,
    ) -> Result<Box<dyn StreamSender>> {
        let port = self.register_sender(edge, from, to)?;
        Ok(Box::new(LocalSender {
            port,
            from,
            schema,
            config: self.config,
        }))
    }

    fn receiver(
        &self,
        edge: EdgeId,
        to: u32,
        inputs: Range<u32>,
        mut memory: Reservation,
    ) -> Result<Box<dyn StreamReceiver>> {
        let shared = self.config.receiver_bytes / inputs.len().max(1).saturating_mul(2);
        if self.config.min_input_bytes == 0 && shared == 0 {
            return Err(internal(format!(
                "stream edge {}: task {to} cannot give its {} inputs any credit \
                 (min_input_bytes 0, receiver_bytes {})",
                edge.0,
                inputs.len(),
                self.config.receiver_bytes
            )));
        }
        let port = self.port(edge, to);
        let floors = self.config.min_input_bytes.saturating_mul(inputs.len());
        memory
            .try_grow(floors.saturating_add(self.config.receiver_bytes))
            .map_err(KrishivError::from)?;
        let mut st = lock(&port.state);
        if st.range.is_some() {
            return Err(internal(format!(
                "stream edge {}: a second receiver for task {to}",
                edge.0
            )));
        }
        if let Some(stray) = st.inputs.keys().find(|i| !inputs.contains(i)) {
            return Err(internal(format!(
                "stream edge {}: input {stray} is not an input of task {to}",
                edge.0
            )));
        }
        for i in inputs.clone() {
            st.inputs.entry(i).or_default();
        }
        st.next = inputs.start;
        st.range = Some(inputs);
        st.memory = Some(memory);
        regrant(&mut st, &self.config);
        drop(st);
        Ok(Box::new(LocalReceiver {
            port: Arc::clone(&port),
            config: self.config,
        }))
    }
}

/// The most shared credit one input may hold unused: half the shared part
/// over the port's inputs. Credit an idle input holds is lost to the others
/// until it sends, so the idle inputs together never hold more than half of
/// the shared part; the rest stays for the rows the active ones buffer.
fn unused_shared_cap(st: &PortState, config: &StreamChannelConfig) -> usize {
    let inputs = st.range.as_ref().map_or(1, |r| r.len().max(1));
    config.receiver_bytes / inputs.saturating_mul(2)
}

/// Grants every unblocked, non-ended input its unused floor plus an equal
/// part of the free shared bytes, the unused shared credit it holds capped
/// by [`unused_shared_cap`], and wakes the senders that got credit.
fn regrant(st: &mut PortState, config: &StreamChannelConfig) {
    if st.range.is_none() {
        return;
    }
    let held: usize = st.inputs.values().map(|i| i.shared_held).sum();
    let free = config.receiver_bytes.saturating_sub(held);
    let open = st
        .inputs
        .values()
        .filter(|i| !i.blocked && !i.sent_end)
        .count();
    let share = free.checked_div(open).unwrap_or(0);
    let cap = unused_shared_cap(st, config);
    for input in st.inputs.values_mut().filter(|i| !i.blocked && !i.sent_end) {
        let floor = config.min_input_bytes.saturating_sub(input.floor_held);
        input.grant_floor += floor;
        input.floor_held += floor;
        let share = share.min(cap.saturating_sub(input.grant_shared));
        input.grant_shared += share;
        input.shared_held += share;
        if floor + share > 0 {
            input.sender_wake.notify_one();
        }
    }
}

/// `batch` with the string and binary views it holds (also inside structs,
/// lists and maps) copied out of the buffers they share, so what a frame
/// holds, and what Arrow IPC writes of it, is its own values and not every
/// buffer of the batch it was cut from: a filter or a slice of a view column
/// keeps them all. A batch without view columns is returned as it is.
///
/// # Errors
/// The compacted columns do not fit the schema (`INTERNAL_ERROR`).
pub fn compact_batch(batch: &Batch) -> Result<Batch> {
    fn has_views(t: &DataType) -> bool {
        match t {
            DataType::Utf8View | DataType::BinaryView => true,
            DataType::Struct(fields) => fields.iter().any(|f| has_views(f.data_type())),
            DataType::List(f)
            | DataType::LargeList(f)
            | DataType::FixedSizeList(f, _)
            | DataType::Map(f, _) => has_views(f.data_type()),
            _ => false,
        }
    }
    let data = batch.data();
    if !data
        .schema()
        .fields()
        .iter()
        .any(|f| has_views(f.data_type()))
    {
        return Ok(batch.clone());
    }
    let columns = data
        .columns()
        .iter()
        .cloned()
        .map(crate::views::compact_views)
        .collect();
    let options = RecordBatchOptions::new().with_row_count(Some(data.num_rows()));
    let compacted = RecordBatch::try_new_with_options(data.schema(), columns, &options)
        .map_err(|e| internal(format!("stream batch compaction: {e}")))?;
    Ok(Batch::with_weights(compacted, batch.weights().clone())?.with_split(batch.split()))
}

/// The estimated bytes of `rows` rows of `batch`.
fn rows_bytes(batch: &Batch, rows: usize) -> usize {
    let total = batch.data().get_array_memory_size().max(1);
    let n = batch.num_rows().max(1);
    total.div_ceil(n).saturating_mul(rows)
}

/// The next frame a sender cuts from a batch: `rows` rows charged `bytes`
/// of credit, and `excess` bytes the receiver grows its reservation by (an
/// oversized row, sent alone).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Slice {
    /// Rows in the frame.
    pub rows: usize,
    /// Credit the frame spends.
    pub bytes: usize,
    /// Bytes past the credit (an oversized row); 0 otherwise.
    pub excess: usize,
}

/// The slicing rule of the module docs, shared by every sender: the frame
/// to cut from the `rest` rows of `batch` with `grant` bytes of credit, or
/// `None` to wait for more. `may_oversize` says a row larger than the credit
/// may go alone now (the receiver's queue for the input is empty and the
/// input is not blocked; a remote sender says yes and the receiving bridge
/// waits for that).
#[must_use]
pub fn next_slice(
    batch: &Batch,
    rest: usize,
    grant: usize,
    may_oversize: bool,
    config: &StreamChannelConfig,
) -> Option<Slice> {
    if rest == 0 {
        return None;
    }
    let one = rows_bytes(batch, 1);
    let want = rows_bytes(batch, rest).min(config.min_input_bytes);
    if grant >= want.max(1) && one <= grant {
        let budget = grant.min(config.max_frame_bytes).max(one);
        let rows = (budget / one.max(1)).clamp(1, rest);
        Some(Slice {
            rows,
            bytes: rows_bytes(batch, rows),
            excess: 0,
        })
    } else if one > grant && may_oversize && grant > 0 {
        Some(Slice {
            rows: 1,
            bytes: grant,
            excess: one - grant,
        })
    } else {
        None
    }
}

/// Checks `frame` against the ordering rules for input `from` and records it.
fn check_order(
    input: &mut Input,
    from: u32,
    schema: &SchemaRef,
    frame: &StreamFrame,
) -> Result<()> {
    if input.sent_end {
        return Err(internal(format!("stream input {from}: a frame after End")));
    }
    match frame {
        StreamFrame::Barrier(b) => {
            if let Some(last) = input.last_barrier
                && input.epoch_started.or(last.next()) != Some(b.epoch)
            {
                return Err(internal(format!(
                    "stream input {from}: barrier {} after barrier {}",
                    b.epoch.0, last.0
                )));
            }
            input.last_barrier = Some(b.epoch);
            input.epoch_started = None;
        }
        StreamFrame::EpochStart(ctx) => {
            if let Some(last) = input.last_barrier {
                // A planned replay may skip epochs, so any later one may start.
                if input.epoch_started.is_some() || ctx.epoch <= last {
                    return Err(internal(format!(
                        "stream input {from}: EpochStart({}) after barrier {}{}",
                        ctx.epoch.0,
                        last.0,
                        if input.epoch_started.is_some() {
                            " and its EpochStart"
                        } else {
                            ""
                        }
                    )));
                }
            }
            input.epoch_started = Some(ctx.epoch);
        }
        StreamFrame::Data(_) if input.last_barrier.is_some() && input.epoch_started.is_none() => {
            return Err(internal(format!(
                "stream input {from}: rows after barrier {} before the next EpochStart",
                input.last_barrier.map_or(0, |e| e.0)
            )));
        }
        StreamFrame::Watermark(w) => {
            if input
                .last_watermark
                .is_some_and(|last| w.event_time_us < last)
            {
                return Err(internal(format!(
                    "stream input {from}: the watermark fell to {}",
                    w.event_time_us
                )));
            }
            input.last_watermark = Some(w.event_time_us);
        }
        StreamFrame::Data(batch) if batch.schema() != *schema => {
            return Err(internal(format!(
                "stream input {from}: a batch with another schema"
            )));
        }
        StreamFrame::Data(_) | StreamFrame::End => {}
    }
    Ok(())
}

/// Enqueues a control frame of input `from` (no credit).
fn push_control(
    port: &Port,
    config: &StreamChannelConfig,
    from: u32,
    schema: &SchemaRef,
    frame: StreamFrame,
) -> Result<()> {
    let mut st = lock(&port.state);
    if st.receiver_gone {
        return Err(internal(format!(
            "stream input {from}: the receiver is gone"
        )));
    }
    let input = st.inputs.entry(from).or_default();
    let barrier = matches!(frame, StreamFrame::Barrier(_));
    if barrier && input.queued_barriers >= MAX_QUEUED_BARRIERS {
        return Err(internal(format!(
            "stream input {from}: more than {MAX_QUEUED_BARRIERS} barriers queued \
             (the receiver lags by more epochs than the coordinator allows)"
        )));
    }
    check_order(input, from, schema, &frame)?;
    if barrier {
        input.queued_barriers += 1;
    }
    if matches!(frame, StreamFrame::Watermark(_)) {
        // Latest wins, never across a barrier.
        let since = input
            .queue
            .iter()
            .rposition(|q| matches!(q.frame, StreamFrame::Barrier(_)))
            .map_or(0, |p| p + 1);
        if let Some(p) = input
            .queue
            .iter()
            .skip(since)
            .position(|q| matches!(q.frame, StreamFrame::Watermark(_)))
        {
            input.queue.remove(since + p);
        }
    }
    let ended = matches!(frame, StreamFrame::End);
    if ended {
        input.sent_end = true;
        input.floor_held -= input.grant_floor;
        input.shared_held -= input.grant_shared;
        input.grant_floor = 0;
        input.grant_shared = 0;
        input.advertised = 0;
    }
    input.queue.push_back(Queued {
        frame,
        floor: 0,
        shared: 0,
        excess: 0,
    });
    if ended {
        regrant(&mut st, config);
    }
    drop(st);
    port.receiver_wake.notify_one();
    Ok(())
}

/// Spends `bytes` of `input`'s credit, the floor first, on `frame`.
fn enqueue_charged(input: &mut Input, frame: StreamFrame, bytes: usize, excess: usize) {
    let floor = bytes.min(input.grant_floor);
    let shared = bytes - floor;
    input.grant_floor -= floor;
    input.grant_shared -= shared;
    input.queue.push_back(Queued {
        frame,
        floor,
        shared,
        excess,
    });
}

/// Marks input `from`'s sender gone and wakes the receiver.
fn sender_dropped(port: &Port, from: u32) {
    let mut st = lock(&port.state);
    if let Some(input) = st.inputs.get_mut(&from) {
        input.sender_gone = true;
    }
    drop(st);
    port.receiver_wake.notify_one();
}

struct LocalSender {
    port: Arc<Port>,
    from: u32,
    schema: SchemaRef,
    config: StreamChannelConfig,
}

impl LocalSender {
    async fn send_data(&self, batch: Batch) -> Result<()> {
        {
            let mut st = lock(&self.port.state);
            let input = st.inputs.entry(self.from).or_default();
            check_order(
                input,
                self.from,
                &self.schema,
                &StreamFrame::Data(batch.clone()),
            )?;
        }
        let mut offset = 0;
        while offset < batch.num_rows() {
            let rest = batch.num_rows() - offset;
            let wake = {
                let mut st = lock(&self.port.state);
                if st.receiver_gone {
                    return Err(internal(format!(
                        "stream input {}: the receiver is gone",
                        self.from
                    )));
                }
                let PortState { inputs, memory, .. } = &mut *st;
                let input = inputs.entry(self.from).or_default();
                let may_oversize = input.queue.is_empty() && !input.blocked;
                match next_slice(&batch, rest, input.grant(), may_oversize, &self.config) {
                    Some(slice) => {
                        if slice.excess > 0 {
                            let memory = memory
                                .as_mut()
                                .ok_or_else(|| internal("stream port without memory".into()))?;
                            memory.try_grow(slice.excess).map_err(KrishivError::from)?;
                        }
                        let frame = StreamFrame::Data(batch.slice(offset, slice.rows)?);
                        enqueue_charged(input, frame, slice.bytes, slice.excess);
                        offset += slice.rows;
                        None
                    }
                    None => Some(Arc::clone(&input.sender_wake)),
                }
            };
            match wake {
                Some(wake) => wake.notified().await,
                None => self.port.receiver_wake.notify_one(),
            }
        }
        Ok(())
    }
}

impl StreamSender for LocalSender {
    fn send(&mut self, frame: StreamFrame) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            match frame {
                StreamFrame::Data(batch) => self.send_data(batch).await,
                frame => push_control(&self.port, &self.config, self.from, &self.schema, frame),
            }
        })
    }
}

impl Drop for LocalSender {
    fn drop(&mut self) {
        sender_dropped(&self.port, self.from);
    }
}

struct LocalReceiver {
    port: Arc<Port>,
    config: StreamChannelConfig,
}

impl LocalReceiver {
    /// The next frame if one is ready; `Err` on a dead sender; `Ok(None)`
    /// inside when every input ended.
    fn poll_frame(&self) -> Result<Option<Option<(u32, StreamFrame)>>> {
        let mut st = lock(&self.port.state);
        let Some(range) = st.range.clone() else {
            return Err(internal("stream receiver without inputs".into()));
        };
        if st.inputs.values().all(|i| i.received_end) {
            return Ok(Some(None));
        }
        let len = range.end - range.start;
        let start = st.next;
        for k in 0..len {
            let id = range.start + (start - range.start + k) % len;
            let Some(input) = st.inputs.get_mut(&id) else {
                continue;
            };
            if input.received_end {
                continue;
            }
            // A blocked input's queue waits for its unblock, which may never
            // come once its sender failed: report the failure now.
            if input.blocked {
                if input.sender_gone && !input.sent_end {
                    return Err(internal(format!(
                        "stream input {id} ended without End (its sender is gone)"
                    )));
                }
                continue;
            }
            if let Some(q) = input.queue.pop_front() {
                input.floor_held -= q.floor;
                input.shared_held -= q.shared;
                match q.frame {
                    StreamFrame::End => input.received_end = true,
                    StreamFrame::Barrier(_) => input.queued_barriers -= 1,
                    _ => {}
                }
                if input.queue.is_empty() {
                    // An oversized row waits for an empty queue; a control
                    // frame frees no credit, so the regrant may not wake it.
                    input.sender_wake.notify_one();
                }
                st.next = range.start + (id - range.start + 1) % len;
                if q.excess > 0
                    && let Some(m) = st.memory.as_mut()
                {
                    m.shrink(q.excess);
                }
                regrant(&mut st, &self.config);
                return Ok(Some(Some((id, q.frame))));
            }
            if input.sender_gone && !input.sent_end {
                return Err(internal(format!(
                    "stream input {id} ended without End (its sender is gone)"
                )));
            }
        }
        Ok(None)
    }
}

impl StreamReceiver for LocalReceiver {
    fn recv(&mut self) -> BoxFuture<'_, Result<Option<(u32, StreamFrame)>>> {
        Box::pin(async move {
            loop {
                if let Some(next) = self.poll_frame()? {
                    return Ok(next);
                }
                self.port.receiver_wake.notified().await;
            }
        })
    }

    fn block(&mut self, input: u32) {
        if let Some(i) = lock(&self.port.state).inputs.get_mut(&input) {
            i.blocked = true;
        }
    }

    fn unblock(&mut self, input: u32) {
        let mut st = lock(&self.port.state);
        if let Some(i) = st.inputs.get_mut(&input) {
            i.blocked = false;
            // An oversized row waits for the input to be unblocked even when
            // the regrant gives it nothing new.
            i.sender_wake.notify_one();
        }
        regrant(&mut st, &self.config);
        drop(st);
        self.port.receiver_wake.notify_one();
    }
}

impl Drop for LocalReceiver {
    fn drop(&mut self) {
        let mut st = lock(&self.port.state);
        st.receiver_gone = true;
        // The port outlives the receiver (the channel keeps it): give the
        // floors, the shared part and any grown excess back now.
        // The queued frames are detached under the lock and dropped outside
        // it, so freeing their batches never runs while a sender waits on it.
        let memory = st.memory.take();
        let mut queued = Vec::new();
        for input in st.inputs.values_mut() {
            let q = std::mem::take(&mut input.queue);
            input.queued_barriers = 0;
            input.floor_held -= q.iter().map(|q| q.floor).sum::<usize>();
            input.shared_held -= q.iter().map(|q| q.shared).sum::<usize>();
            queued.push(q);
            input.sender_wake.notify_one();
        }
        drop(st);
        drop(queued);
        drop(memory);
    }
}

#[cfg(all(test, not(loom)))]
#[expect(
    clippy::disallowed_methods,
    reason = "test-only runtime plumbing via #[tokio::test]; never runs on a compute worker"
)]
mod tests;
