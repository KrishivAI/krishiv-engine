// SPDX-License-Identifier: Apache-2.0
//! The pipelined batch exchange (PRE-9): a map task sends its rows to running reduce tasks over the credit-based
//! `DoExchange` channel of `krishiv-shuffle`, and nothing is stored.
//!
//! - **One pair, one stream.** Every (map, reduce) pair has a stream of its own, also between two tasks of one worker.
//!   A pair costs [`PipeLimits::pair`] bytes, half of them the producer's queue and half the receiver's, reserved from
//!   the query's pool before the first row moves.
//! - **Receivers first.** A reduce task registers its inputs when it is created. A producer that comes earlier is told
//!   the input is unknown and asks again until [`PipeLimits::connect`] runs out.
//! - **Backpressure.** `write` never waits. The writer reports itself full once its queues together hold more than
//!   their share, and the driver then waits for room. One input batch, a spill or the last flush may pass the bound.
//! - **Early stop.** A reduce task that ends drops its receiver. Its producers take that as "no more rows wanted",
//!   not as a failure: a reduce task that failed is the leader's to notice, and it restarts the whole group. A broken
//!   connection is an error on both sides.
//! - **No retry.** Rows are gone once sent, so a failure ends the attempt of every connected stage. The next attempt
//!   has a higher generation, and streams of the older one are refused.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_exec::exchange::stream::{
    LocalStreamChannel, StreamChannel as _, StreamChannelConfig, StreamFrame, StreamReceiver,
    StreamSender as _,
};
use krishiv_exec::exchange::{
    Exchange, ExchangeFrame, ExchangeReader, ExchangeWriter, MapOutputId, WriterStatus,
};
use krishiv_exec::physical::ExchangeId;
use krishiv_memory::{MemoryPool, Reservation};
use krishiv_shuffle::stream_flight::{StreamInputKey, StreamInputs, connect, no_such_input};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EdgeId, QueryId};
use tokio::runtime::Handle;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tonic::transport::Channel;

use crate::{Result, internal};

/// How long a producer waits before it asks again for an input that is not registered yet.
const CONNECT_PAUSE: Duration = Duration::from_millis(20);

/// What the streams of one pipelined exchange may use. Both ends must be given the same value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PipeLimits {
    /// Bytes per (map, reduce) pair.
    pub pair: usize,
    /// How long a producer waits for its receivers to be registered.
    pub connect: Duration,
}

impl PipeLimits {
    /// The producer's part of a pair.
    fn queue(self) -> usize {
        self.pair / 2
    }

    /// The receiver's part, for a task with `inputs` producers: half of it a floor per input, half shared.
    fn channel(self, inputs: u32) -> StreamChannelConfig {
        let quarter = self.pair / 4;
        StreamChannelConfig {
            min_input_bytes: quarter,
            receiver_bytes: quarter.saturating_mul(inputs as usize),
            max_frame_bytes: quarter,
        }
    }
}

/// Which attempt of which query a stream belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PipeScope {
    /// The query.
    pub query: u64,
    /// Raised by each restart of the connected stages.
    pub generation: u32,
}

impl PipeScope {
    /// The query as the streams name it.
    fn query(self) -> QueryId {
        QueryId(u128::from(self.query))
    }

    fn key(self, exchange: ExchangeId, from: u32, to: u32) -> Result<StreamInputKey> {
        Ok(StreamInputKey {
            query: self.query(),
            generation: self.generation,
            edge: edge(exchange)?,
            from,
            to,
        })
    }

    /// Forgets every input of the query that no producer took, up to this generation.
    pub fn forget(self, inputs: &StreamInputs) {
        inputs.drop_until(self.query(), self.generation);
    }
}

fn edge(exchange: ExchangeId) -> Result<EdgeId> {
    u32::try_from(exchange.0)
        .map(EdgeId)
        .map_err(|_| internal(format!("exchange {} is no stream edge", exchange.0)))
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn reserve(pool: &Arc<dyn MemoryPool>, what: &str) -> Reservation {
    let id = pool.register(what, None);
    Reservation::new(Arc::clone(pool), id)
}

/// The rows and bytes a task sent into a pipelined exchange.
#[derive(Debug, Default)]
pub struct PipeSent {
    rows: AtomicU64,
    bytes: AtomicU64,
}

impl PipeSent {
    /// Rows handed to the streams so far.
    #[must_use]
    pub fn rows(&self) -> u64 {
        self.rows.load(Ordering::Relaxed)
    }

    /// Their size in memory.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }
}

/// The exchange a task writes into: where each reduce partition's task runs.
#[derive(Debug)]
pub struct PipeOutput {
    /// The exchange.
    pub exchange: ExchangeId,
    /// The connection to the worker of each reduce partition, in partition order.
    pub targets: Vec<Channel>,
}

/// An exchange a task reads.
#[derive(Debug, Clone)]
pub struct PipeInput {
    /// The exchange.
    pub exchange: ExchangeId,
    /// Its map partitions.
    pub maps: u32,
    /// The one reduce partition this task reads.
    pub reduce: u32,
    /// The schema of its rows.
    pub schema: SchemaRef,
}

/// The exchange of one task with pipelined edges; its other edges go through `blocking`.
pub struct PipeExchange {
    blocking: Arc<dyn Exchange>,
    scope: PipeScope,
    limits: PipeLimits,
    runtime: Handle,
    memory: Arc<dyn MemoryPool>,
    output: Option<PipeOutput>,
    sent: Arc<PipeSent>,
    /// See [`broken`](Self::broken).
    broken: Arc<AtomicBool>,
    sources: HashMap<ExchangeId, Source>,
}

impl fmt::Debug for PipeExchange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipeExchange")
            .field("scope", &self.scope)
            .field("limits", &self.limits)
            .field("output", &self.output.as_ref().map(|o| o.exchange))
            .field("sources", &self.sources.keys())
            .finish_non_exhaustive()
    }
}

/// The streams of one input: every reader of the task takes the next batch of any producer.
struct Source {
    maps: u32,
    reduce: u32,
    rows: Arc<Rows>,
}

/// `None` once every producer ended.
type Rows = tokio::sync::Mutex<Option<Box<dyn StreamReceiver>>>;

impl PipeExchange {
    /// Registers `inputs` at once, so producers can connect whatever the task reads first.
    ///
    /// # Errors
    /// The query's pool has no room for the receivers, or an input is registered already.
    #[expect(
        clippy::too_many_arguments,
        reason = "the parts of one task, each used once"
    )]
    pub fn new(
        blocking: Arc<dyn Exchange>,
        scope: PipeScope,
        limits: PipeLimits,
        runtime: Handle,
        memory: Arc<dyn MemoryPool>,
        registry: &StreamInputs,
        output: Option<PipeOutput>,
        inputs: &[PipeInput],
    ) -> Result<Self> {
        let mut sources = HashMap::with_capacity(inputs.len());
        for input in inputs {
            let id = edge(input.exchange)?;
            let channel = LocalStreamChannel::new(limits.channel(input.maps));
            let receiver =
                channel.receiver(id, input.reduce, 0..input.maps, reserve(&memory, "pipe-in"))?;
            for from in 0..input.maps {
                let bridged =
                    channel.bridged_input(id, from, input.reduce, Arc::clone(&input.schema))?;
                registry.register(scope.key(input.exchange, from, input.reduce)?, bridged)?;
            }
            let source = Source {
                maps: input.maps,
                reduce: input.reduce,
                rows: Arc::new(Rows::new((input.maps > 0).then_some(receiver))),
            };
            if sources.insert(input.exchange, source).is_some() {
                return Err(internal(format!(
                    "exchange {} is read twice by one task",
                    input.exchange.0
                )));
            }
        }
        Ok(Self {
            blocking,
            scope,
            limits,
            runtime,
            memory,
            output,
            sent: Arc::default(),
            broken: Arc::default(),
            sources,
        })
    }

    /// What the task sent into its pipelined output.
    #[must_use]
    pub fn sent(&self) -> Arc<PipeSent> {
        Arc::clone(&self.sent)
    }

    /// Whether one of the task's streams failed. The error of the task then only says that another task went away.
    #[must_use]
    pub fn broken(&self) -> bool {
        self.broken.load(Ordering::Acquire)
    }
}

impl Exchange for PipeExchange {
    fn writer(
        &self,
        output: MapOutputId,
        partitions: u32,
        schema: SchemaRef,
    ) -> Result<Box<dyn ExchangeWriter>> {
        let Some(pipe) = (self.output.as_ref()).filter(|o| o.exchange == output.exchange) else {
            return self.blocking.writer(output, partitions, schema);
        };
        if pipe.targets.len() != partitions as usize {
            return Err(internal(format!(
                "exchange {} has {partitions} reduce partitions and {} readers",
                output.exchange.0,
                pipe.targets.len()
            )));
        }
        let mut memory = reserve(&self.memory, "pipe-out");
        let limit = self.limits.queue().saturating_mul(pipe.targets.len());
        memory.try_grow(limit)?;
        let shared = Arc::new(Shared {
            limit,
            open: AtomicU32::new(partitions),
            queued: Mutex::default(),
            room: Notify::new(),
            broken: Arc::clone(&self.broken),
        });
        let mut sends = JoinSet::new();
        let mut queues = Vec::with_capacity(pipe.targets.len());
        for (to, channel) in (0..partitions).zip(&pipe.targets) {
            let (queue, rows) = mpsc::unbounded_channel();
            let stream = Stream {
                shared: Arc::clone(&shared),
                channel: channel.clone(),
                key: self.scope.key(output.exchange, output.map, to)?,
                limits: self.limits,
            };
            sends.spawn_on(stream.run(rows), &self.runtime);
            queues.push(queue);
        }
        Ok(Box::new(PipeWriter {
            queues,
            shared,
            sends,
            sent: Arc::clone(&self.sent),
            _memory: memory,
        }))
    }

    fn reader(
        &self,
        exchange: ExchangeId,
        stage_attempt: u32,
        map: u32,
        reduce: u32,
    ) -> Result<Box<dyn ExchangeReader>> {
        let Some(source) = self.sources.get(&exchange) else {
            return self.blocking.reader(exchange, stage_attempt, map, reduce);
        };
        if map >= source.maps || reduce != source.reduce {
            return Err(internal(format!(
                "exchange {}: map {map}, reduce {reduce} is not an input of this task",
                exchange.0
            )));
        }
        Ok(Box::new(PipeReader {
            rows: Arc::clone(&source.rows),
            broken: Arc::clone(&self.broken),
        }))
    }

    fn committed_bytes(
        &self,
        exchange: ExchangeId,
        stage_attempt: u32,
        reduce: u32,
    ) -> Option<u64> {
        if self.sources.contains_key(&exchange) {
            return None;
        }
        self.blocking
            .committed_bytes(exchange, stage_attempt, reduce)
    }
}

/// Reads whatever comes next from any producer, whichever map partition it was opened for: together the readers of a
/// task return every row once.
struct PipeReader {
    rows: Arc<Rows>,
    broken: Arc<AtomicBool>,
}

impl ExchangeReader for PipeReader {
    fn next(&mut self) -> BoxFuture<'_, Result<ExchangeFrame>> {
        Box::pin(async move {
            let mut rows = self.rows.lock().await;
            while let Some(receiver) = rows.as_mut() {
                let next = receiver.recv().await;
                if next.is_err() {
                    self.broken.store(true, Ordering::Release);
                }
                match next? {
                    Some((_, StreamFrame::Data(batch))) => {
                        return Ok(ExchangeFrame::Data(batch.into_parts().0));
                    }
                    Some((_, StreamFrame::End)) => {}
                    Some((from, frame)) => {
                        return Err(internal(format!("producer {from} sent {frame:?}")));
                    }
                    None => *rows = None,
                }
            }
            Ok(ExchangeFrame::End)
        })
    }
}

/// A message from the writer to one stream.
enum Queued {
    Rows(RecordBatch, usize),
    End,
}

/// What the writer and its streams share.
struct Shared {
    limit: usize,
    /// Streams whose receiver still wants rows.
    open: AtomicU32,
    queued: Mutex<Queues>,
    room: Notify,
    /// The task's flag.
    broken: Arc<AtomicBool>,
}

#[derive(Default)]
struct Queues {
    bytes: usize,
    /// The first failure.
    failed: Option<String>,
}

impl Shared {
    fn has_room(&self) -> bool {
        let queued = lock(&self.queued);
        queued.bytes <= self.limit || queued.failed.is_some() || self.closed()
    }

    fn closed(&self) -> bool {
        self.open.load(Ordering::Acquire) == 0
    }

    fn check(&self) -> Result<()> {
        match &lock(&self.queued).failed {
            Some(message) => Err(internal(message.clone())),
            None => Ok(()),
        }
    }

    fn release(&self, bytes: usize) {
        let mut queued = lock(&self.queued);
        queued.bytes = queued.bytes.saturating_sub(bytes);
        drop(queued);
        self.room.notify_waiters();
    }

    /// Resolves once the queues are within their bound, or nothing will ever empty them.
    async fn wait(self: Arc<Self>) {
        loop {
            let mut changed = std::pin::pin!(self.room.notified());
            // Listens before it looks, so no change between the two is missed.
            changed.as_mut().enable();
            if self.has_room() {
                return;
            }
            changed.await;
        }
    }
}

/// How a stream ended without an error.
enum Ended {
    /// The receiver took every row and the end, or wanted no more; or the writer was dropped.
    Done,
    /// The receiver left early: later rows are dropped.
    Closed,
}

/// The sending task of one (map, reduce) pair.
struct Stream {
    shared: Arc<Shared>,
    channel: Channel,
    key: StreamInputKey,
    limits: PipeLimits,
}

impl Stream {
    async fn run(self, mut rows: mpsc::UnboundedReceiver<Queued>) {
        match self.send(&mut rows).await {
            Ok(Ended::Done) => return,
            Ok(Ended::Closed) => {
                self.shared.open.fetch_sub(1, Ordering::AcqRel);
            }
            Err(e) => {
                self.shared.broken.store(true, Ordering::Release);
                let mut queued = lock(&self.shared.queued);
                queued.failed.get_or_insert_with(|| {
                    format!("the stream to reduce partition {}: {e}", self.key.to)
                });
            }
        }
        self.shared.room.notify_waiters();
        // Rows for a receiver that left: they only have to give their bytes back.
        while let Some(queued) = rows.recv().await {
            match queued {
                Queued::Rows(_, bytes) => self.shared.release(bytes),
                Queued::End => return,
            }
        }
    }

    async fn send(&self, rows: &mut mpsc::UnboundedReceiver<Queued>) -> Result<Ended> {
        let deadline = Instant::now() + self.limits.connect;
        // `receiver_bytes` is the receiver's business; the frame bounds are what both ends must agree on.
        let config = self.limits.channel(1);
        let mut sender = loop {
            match connect(self.channel.clone(), self.key, config).await {
                Ok(sender) => break sender,
                Err(e) if receiver_left(&e) => return Ok(Ended::Closed),
                Err(e) if no_such_input(&e) && Instant::now() < deadline => {
                    tokio::time::sleep(CONNECT_PAUSE).await;
                }
                Err(e) => return Err(e),
            }
        };
        while let Some(queued) = rows.recv().await {
            let (frame, bytes) = match queued {
                Queued::Rows(batch, bytes) => (StreamFrame::Data(Batch::new(batch)), bytes),
                Queued::End => (StreamFrame::End, 0),
            };
            let last = matches!(frame, StreamFrame::End);
            let sent = sender.send(frame).await;
            self.shared.release(bytes);
            match sent {
                Ok(()) if last => return Ok(Ended::Done),
                Ok(()) => {}
                Err(e) if receiver_left(&e) && last => return Ok(Ended::Done),
                Err(e) if receiver_left(&e) => return Ok(Ended::Closed),
                Err(e) => return Err(e),
            }
        }
        // Dropped without an end: the receiver sees the stream break off.
        Ok(Ended::Done)
    }
}

/// Whether `e` is the clean "nobody reads this any more" of the stream channel, as against a broken connection.
fn receiver_left(e: &krishiv_common::error::KrishivError) -> bool {
    e.to_string().contains("the receiver is gone")
}

/// The writer of one map task. Dropped without [`finish`](ExchangeWriter::finish), it aborts its streams, and the
/// receivers fail.
struct PipeWriter {
    queues: Vec<mpsc::UnboundedSender<Queued>>,
    shared: Arc<Shared>,
    sends: JoinSet<()>,
    sent: Arc<PipeSent>,
    _memory: Reservation,
}

impl ExchangeWriter for PipeWriter {
    fn write(&mut self, reduce: u32, batch: &RecordBatch) -> Result<()> {
        self.shared.check()?;
        let queue = (self.queues.get(reduce as usize))
            .ok_or_else(|| internal(format!("reduce partition {reduce} out of range")))?;
        let bytes = batch.get_array_memory_size();
        self.sent
            .rows
            .fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
        self.sent.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
        lock(&self.shared.queued).bytes += bytes;
        if queue.send(Queued::Rows(batch.clone(), bytes)).is_err() {
            self.shared.release(bytes);
        }
        Ok(())
    }

    fn commit(self: Box<Self>) -> Result<()> {
        Err(internal(
            "a pipelined exchange is finished, not committed".to_owned(),
        ))
    }

    fn status(&mut self) -> WriterStatus {
        if self.shared.closed() {
            WriterStatus::Closed
        } else if self.shared.has_room() {
            WriterStatus::Ready
        } else {
            WriterStatus::Full(Box::pin(Arc::clone(&self.shared).wait()))
        }
    }

    fn finish(mut self: Box<Self>) -> BoxFuture<'static, Result<()>> {
        Box::pin(async move {
            for queue in &self.queues {
                // A stream that failed took its queue with it; its error is reported below.
                let _ = queue.send(Queued::End);
            }
            while let Some(ended) = self.sends.join_next().await {
                ended.map_err(|e| internal(format!("a stream of the exchange: {e}")))?;
                self.shared.check()?;
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests;
