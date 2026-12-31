// SPDX-License-Identifier: Apache-2.0
//! `LookupJoinInput`: the streaming lookup join (0.4 S18 part B, design note §3 L1, L2), a [`FrameInput`] adaptor.
//!
//! A lookup join reads an external table by key at processing time ([`LookupSource`]). The calls are async I/O, so
//! the join wraps the task's input rather than run as a [`FrameStep`](super::FrameStep): a step is only polled
//! between reads, so its calls would stall while the loop waits on input, and a barrier step's stages are
//! synchronous. [`LookupJoinInput::next`] races the wrapped input against the calls in flight:
//! - a `Data` batch's rows with a null key make no call (an inner join drops them, a left outer join null-extends
//!   them); its distinct keys go out in calls of at most [`LookupSource::max_batch_keys`] keys,
//!   and at most `capacity`;
//! - the wrapped input is not read while the keys of unemitted batches reach [`LookupJoinConfig::capacity`], so
//!   backpressure reaches the sources through the awaits (S3), and calls in flight hold at most `capacity`
//!   keys;
//! - each call has up to [`LookupJoinConfig::max_attempts`] attempts, [`LookupJoinConfig::retry_delay`] apart, and
//!   [`LookupJoinConfig::timeout`] on the executor's clock for all of them together (so a drain is bounded by it);
//!   the last failure fails the query with `KRISHIV_LOOKUP_FAILED`, never a row without its lookup values; with
//!   [`LookupJoinConfig::retry_on_miss`] the keys with no row are asked for again, and a miss stands (and is
//!   cached) once no attempt, or no time for one, is left;
//! - with a cache ([`LookupJoinInput::with_cache`], `lookup_cache.rs`) only the distinct keys it does not hold go
//!   out; a batch it answers whole makes no call, and keeps its place in the order all the same;
//! - [`LookupOutputMode::Ordered`] emits batches in input order; [`LookupOutputMode::Unordered`] as their calls
//!   complete, but no row passes a control frame either way: a `Watermark`, `Barrier`, `EpochStart` or `End`
//!   goes out once every row read before it is out;
//! - after a `Barrier` or an `End` the wrapped input is not read until the frame is out (the drain): its
//!   [`barrier_cut`](FrameInput::barrier_cut), taken when the wrapped input returned it, covers exactly the rows
//!   joined before it. The drain's time is [`LookupJoinStats::barrier_drain`] (`lookupBarrierDrainMs`).
//!
//! Dropping the adaptor drops the calls in flight (the source's cancel-safe contract); `next` itself is
//! cancel-safe: it changes state only after an await returned.
//!
//! The output is the input's columns, then the source's (nullable in a left outer join), each row with its input
//! row's weight; the planner projects it. One input row matching `n` source rows gives `n` output rows, and a
//! joined batch leaves in batches of at most 8,192 rows.

use std::collections::{HashMap, VecDeque, hash_map::Entry as Slot};
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_cast::cast;
use arrow_row::{RowConverter, SortField};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use arrow_select::take::{take, take_record_batch};
use futures::future::{BoxFuture, Either, select};
use futures::stream::{FuturesUnordered, StreamExt};
use krishiv_common::error::{InternalError, KrishivError, KrishivLookupFailed};
use krishiv_connector_sdk::{LookupAnswer, LookupSource};
use krishiv_exec::exchange::stream::{AlignmentSpan, StreamFrame, compact_batch};
use krishiv_exec::physical::StreamLookupJoinPlan;
pub use krishiv_exec::physical::{LookupJoinType, LookupOutputMode};
use krishiv_memory::{Clock, Reservation};
use krishiv_types::batch::{Batch, Weights};

use super::lookup_cache::{LookupCache, LookupCacheConfig};
use super::{FrameInput, SourceCut};

/// A lookup join's settings (the `LOOKUP` hint, design note §3 L1).
#[derive(Debug, Clone)]
pub struct LookupJoinConfig {
    /// The source's name, for errors.
    pub relation: String,
    /// Inner or left outer.
    pub join_type: LookupJoinType,
    /// Ordered or unordered.
    pub output_mode: LookupOutputMode,
    /// The input's key columns by index, one per [`LookupSource::lookup_key`] column, in that order.
    pub left_keys: Vec<usize>,
    /// The most keys of unemitted batches before the input is no longer read; at least 1.
    pub capacity: usize,
    /// One call's time limit, from its first attempt to the end of its last.
    pub timeout: Duration,
    /// Attempts per call before the query fails; at least 1.
    pub max_attempts: u32,
    /// The wait between an attempt and the next.
    pub retry_delay: Duration,
    /// Ask again, within `max_attempts` and `timeout`, for keys the source has no row for.
    pub retry_on_miss: bool,
}

impl LookupJoinConfig {
    /// The settings of a planned lookup join, and its cache's if it has one. Sizes past the platform's `usize`
    /// saturate.
    #[must_use]
    pub fn from_plan(plan: &StreamLookupJoinPlan) -> (Self, Option<LookupCacheConfig>) {
        let config = Self {
            relation: plan.relation.clone(),
            join_type: plan.join_type,
            output_mode: plan.output_mode,
            left_keys: plan.left_keys.clone(),
            capacity: usize::try_from(plan.capacity).unwrap_or(usize::MAX),
            timeout: Duration::from_millis(plan.timeout_ms),
            max_attempts: plan.max_attempts,
            retry_delay: Duration::from_millis(plan.retry_delay_ms),
            retry_on_miss: plan.retry_on_miss,
        };
        let cache = plan.cache.as_ref().map(|c| LookupCacheConfig {
            ttl: c.ttl_ms.map(Duration::from_millis),
            max_bytes: usize::try_from(c.max_bytes).unwrap_or(usize::MAX),
            missing_keys: c.missing_keys,
        });
        (config, cache)
    }
}

/// What a lookup join did, for the query's metrics.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LookupJoinStats {
    /// Calls that returned an answer.
    pub calls: u64,
    /// Keys sent in those calls.
    pub keys: u64,
    /// Attempts after a call's first.
    pub retries: u64,
    /// Distinct keys of a batch the cache answered; 0 without a cache.
    pub cache_hits: u64,
    /// Distinct keys of a batch the cache did not hold; 0 without a cache.
    pub cache_misses: u64,
    /// Barriers and ends passed.
    pub barriers: u64,
    /// The time from reading each barrier or end to emitting it, summed (`lookupBarrierDrainMs`).
    pub barrier_drain: Duration,
    /// The longest single drain.
    pub max_barrier_drain: Duration,
}

/// The streaming lookup join over the frames of `I` (module docs).
pub struct LookupJoinInput<I> {
    inner: I,
    source: Arc<dyn LookupSource>,
    config: LookupJoinConfig,
    clock: Arc<dyn Clock>,
    output_schema: SchemaRef,
    /// The source's key fields: the key batches' schema.
    key_schema: SchemaRef,
    converter: RowConverter,
    max_batch_keys: usize,
    /// Frames read and not yet emitted; an emitted unordered batch leaves a `None` until it reaches the front.
    entries: VecDeque<Option<Entry>>,
    /// The batch whose output is going out.
    joining: Option<Joining>,
    /// The sequence number of `entries[0]`.
    front_seq: u64,
    /// Calls not yet started: (entry sequence, chunk, keys).
    waiting: VecDeque<(u64, usize, RecordBatch)>,
    in_flight: FuturesUnordered<BoxFuture<'static, CallResult>>,
    keys_in_flight: usize,
    /// Keys (at least 1 per batch) of the batches read and not yet emitted.
    keys_unemitted: usize,
    /// A `Barrier` or `End` is read and not yet emitted.
    draining: bool,
    inner_done: bool,
    cut: SourceCut,
    cache: Option<LookupCache>,
    stats: LookupJoinStats,
}

enum Entry {
    Data(DataEntry),
    Control {
        frame: StreamFrame,
        index: usize,
        read_at: Instant,
    },
}

struct DataEntry {
    index: usize,
    left: Batch,
    /// Per input row, its distinct key, or `None` for a null key.
    key_of_row: Vec<Option<u32>>,
    distinct: usize,
    /// The distinct keys sent to the source, in the order sent; the cache answered the others.
    sent: Vec<u32>,
    /// With a cache, the row bytes of `sent`; else empty.
    sent_bytes: Vec<Arc<[u8]>>,
    /// The cached rows by distinct key; a key cached as missing has none.
    cached: Vec<(u32, RecordBatch)>,
    /// The first of each chunk's keys in `sent`.
    chunk_starts: Vec<usize>,
    answers: Vec<Option<LookupAnswer>>,
    unanswered: usize,
    /// What this entry adds to `keys_unemitted`.
    weight: usize,
}

/// The most rows of one output batch: a batch whose keys match many rows leaves in several.
const OUTPUT_ROWS: usize = 8_192;

/// An answered batch being emitted.
struct Joining {
    index: usize,
    left: Batch,
    /// As [`DataEntry::key_of_row`].
    key_of_row: Vec<Option<u32>>,
    /// The source's rows of all answers.
    right: RecordBatch,
    /// Key `k` matches `matches[starts[k]..starts[k + 1]]`, rows of `right`.
    starts: Vec<usize>,
    matches: Vec<u32>,
    /// The next input row, and how many of its matches went out.
    row: usize,
    taken: usize,
}

struct CallResult {
    seq: u64,
    chunk: usize,
    keys: usize,
    retries: u32,
    /// When the first attempt the source answered started.
    asked_at: Instant,
    answer: Result<LookupAnswer, KrishivError>,
}

impl<I: FrameInput> LookupJoinInput<I> {
    /// A lookup join reading `inner`'s frames (rows in `left_schema`) and calling `source`, timed on `clock`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the settings do not fit the schemas: a key count other than the source's, a key
    /// index out of range, a source key that is not a source column, an input key type that could change value
    /// when cast to the source's, a zero capacity or attempt count.
    pub fn new(
        inner: I,
        left_schema: &SchemaRef,
        source: Arc<dyn LookupSource>,
        config: LookupJoinConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, KrishivError> {
        let right = source.schema();
        let names = source.lookup_key();
        if names.is_empty() || names.len() != config.left_keys.len() {
            return Err(internal(format!(
                "lookup join on {}: {} input key(s) for source key {names:?}",
                config.relation,
                config.left_keys.len()
            )));
        }
        if config.capacity == 0 || config.max_attempts == 0 {
            return Err(internal(format!(
                "lookup join on {}: capacity and attempts must be at least 1",
                config.relation
            )));
        }
        if let Some(bad) = config
            .left_keys
            .iter()
            .find(|i| **i >= left_schema.fields().len())
        {
            return Err(internal(format!(
                "lookup join on {}: key column {bad} is past the input's {} columns",
                config.relation,
                left_schema.fields().len()
            )));
        }
        let mut key_fields = Vec::with_capacity(names.len());
        for (name, &left) in names.iter().zip(&config.left_keys) {
            let field = right.field_with_name(name).map_err(|_| {
                internal(format!(
                    "lookup join on {}: the source has no key column `{name}`",
                    config.relation
                ))
            })?;
            let from = left_schema.field(left).data_type();
            if !keeps_values(from, field.data_type()) {
                return Err(internal(format!(
                    "lookup join on {}: an input key of type {from} can change value as {} of `{name}`",
                    config.relation,
                    field.data_type()
                )));
            }
            key_fields.push(field.clone().with_nullable(false));
        }
        let converter = RowConverter::new(
            key_fields
                .iter()
                .map(|f| SortField::new(f.data_type().clone()))
                .collect(),
        )
        .map_err(|e| internal(format!("lookup join on {}: {e}", config.relation)))?;
        let nullable = config.join_type == LookupJoinType::LeftOuter;
        let fields: Vec<Arc<Field>> = left_schema
            .fields()
            .iter()
            .cloned()
            .chain(right.fields().iter().map(|f| {
                if nullable && !f.is_nullable() {
                    Arc::new(f.as_ref().clone().with_nullable(true))
                } else {
                    Arc::clone(f)
                }
            }))
            .collect();
        // No call may be over the in-flight limit on its own.
        let max_batch_keys = source.max_batch_keys().clamp(1, config.capacity);
        Ok(Self {
            inner,
            source,
            config,
            clock,
            output_schema: Arc::new(Schema::new(fields)),
            key_schema: Arc::new(Schema::new(key_fields)),
            converter,
            max_batch_keys,
            entries: VecDeque::new(),
            joining: None,
            front_seq: 0,
            waiting: VecDeque::new(),
            in_flight: FuturesUnordered::new(),
            keys_in_flight: 0,
            keys_unemitted: 0,
            draining: false,
            inner_done: false,
            cut: SourceCut::default(),
            cache: None,
            stats: LookupJoinStats::default(),
        })
    }

    /// Answers keys from a cache first, its memory held by `reservation` (module docs of `lookup_cache.rs`).
    #[must_use]
    pub fn with_cache(mut self, config: LookupCacheConfig, reservation: Reservation) -> Self {
        self.cache = Some(LookupCache::new(config, reservation));
        self
    }

    /// The output's schema: the input's columns, then the source's.
    pub fn schema(&self) -> &SchemaRef {
        &self.output_schema
    }

    /// What the join did so far.
    pub fn stats(&self) -> &LookupJoinStats {
        &self.stats
    }

    async fn next_frame(&mut self) -> Result<Option<(usize, StreamFrame)>, KrishivError> {
        loop {
            if let Some(out) = self.pop_ready()? {
                return Ok(Some(out));
            }
            self.start_calls();
            let read = !self.inner_done
                && !self.draining
                && self.waiting.is_empty()
                && self.keys_unemitted < self.config.capacity;
            match (read, self.in_flight.is_empty()) {
                (false, true) => {
                    if self.inner_done && self.entries.is_empty() {
                        return Ok(None);
                    }
                    return Err(internal(format!(
                        "lookup join on {}: nothing to read and no call in flight",
                        self.config.relation
                    )));
                }
                (true, true) => {
                    let next = self.inner.next().await?;
                    self.on_input(next)?;
                }
                (false, false) => {
                    if let Some(done) = self.in_flight.next().await {
                        self.on_answer(done)?;
                    }
                }
                (true, false) => {
                    // The losing future borrows `self`: drop it before handling the winner.
                    let won = match select(self.inner.next(), self.in_flight.next()).await {
                        Either::Left((next, _)) => Either::Left(next),
                        Either::Right((done, _)) => Either::Right(done),
                    };
                    match won {
                        Either::Left(next) => self.on_input(next?)?,
                        Either::Right(Some(done)) => self.on_answer(done)?,
                        Either::Right(None) => {}
                    }
                }
            }
        }
    }

    fn on_input(&mut self, next: Option<(usize, StreamFrame)>) -> Result<(), KrishivError> {
        let seq = self.front_seq + self.entries.len() as u64;
        let Some((index, frame)) = next else {
            self.inner_done = true;
            return Ok(());
        };
        let entry = match frame {
            StreamFrame::Data(batch) => Entry::Data(self.data_entry(seq, index, batch)?),
            frame => {
                if matches!(frame, StreamFrame::Barrier(_) | StreamFrame::End) {
                    let cut = self.inner.barrier_cut();
                    self.cut = cut;
                    self.draining = true;
                    if matches!(frame, StreamFrame::End) {
                        self.inner_done = true;
                    }
                }
                Entry::Control {
                    frame,
                    index,
                    read_at: self.clock.now(),
                }
            }
        };
        self.entries.push_back(Some(entry));
        Ok(())
    }

    fn data_entry(
        &mut self,
        seq: u64,
        index: usize,
        left: Batch,
    ) -> Result<DataEntry, KrishivError> {
        let rows = left.num_rows();
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.config.left_keys.len());
        for (i, field) in self
            .config
            .left_keys
            .iter()
            .zip(self.key_schema.fields().iter())
        {
            let column = left.data().column(*i);
            let column = if column.data_type() == field.data_type() {
                Arc::clone(column)
            } else {
                cast(column, field.data_type()).map_err(|e| self.arrow(&e))?
            };
            columns.push(column);
        }
        let key_rows = self
            .converter
            .convert_columns(&columns)
            .map_err(|e| self.arrow(&e))?;
        // A dictionary's NULL values and a NULL array have no validity buffer of their own.
        let nulls: Vec<_> = columns
            .iter()
            .filter_map(arrow_array::Array::logical_nulls)
            .collect();
        let mut seen: HashMap<&[u8], u32> = HashMap::new();
        let mut firsts: Vec<u32> = Vec::new();
        let mut key_of_row = Vec::with_capacity(rows);
        for row in 0..rows {
            if nulls.iter().any(|n| n.is_null(row)) {
                key_of_row.push(None);
                continue;
            }
            let next = u32::try_from(firsts.len()).map_err(|_| self.too_many())?;
            let id = match seen.entry(key_rows.row(row).data()) {
                Slot::Occupied(entry) => *entry.get(),
                Slot::Vacant(entry) => {
                    firsts.push(u32::try_from(row).map_err(|_| self.too_many())?);
                    *entry.insert(next)
                }
            };
            key_of_row.push(Some(id));
        }
        let distinct = firsts.len();
        let mut sent = Vec::with_capacity(distinct);
        let mut sent_bytes = Vec::new();
        let mut cached = Vec::new();
        if let Some(cache) = &mut self.cache {
            let now = self.clock.now();
            let mut send = Vec::with_capacity(distinct);
            for (id, first) in (0_u32..).zip(firsts) {
                let row = key_rows.row(first as usize);
                match cache.get(row.data(), now) {
                    Some(rows) => {
                        self.stats.cache_hits += 1;
                        cached.extend(rows.map(|rows| (id, rows)));
                    }
                    None => {
                        self.stats.cache_misses += 1;
                        sent.push(id);
                        sent_bytes.push(Arc::from(row.data()));
                        send.push(first);
                    }
                }
            }
            firsts = send;
        } else {
            sent.extend((0_u32..).take(distinct));
        }
        let mut chunk_starts = Vec::new();
        if !firsts.is_empty() {
            let firsts = UInt32Array::from(firsts);
            let keys: Vec<ArrayRef> = columns
                .iter()
                .map(|c| take(c.as_ref(), &firsts, None))
                .collect::<Result<_, _>>()
                .map_err(|e| self.arrow(&e))?;
            let keys = RecordBatch::try_new(Arc::clone(&self.key_schema), keys)
                .map_err(|e| self.arrow(&e))?;
            let mut start = 0;
            while start < sent.len() {
                let len = self.max_batch_keys.min(sent.len() - start);
                self.waiting
                    .push_back((seq, chunk_starts.len(), keys.slice(start, len)));
                chunk_starts.push(start);
                start += len;
            }
        }
        let weight = distinct.max(1);
        self.keys_unemitted += weight;
        Ok(DataEntry {
            index,
            left,
            key_of_row,
            distinct,
            sent,
            sent_bytes,
            cached,
            answers: vec![None; chunk_starts.len()],
            unanswered: chunk_starts.len(),
            chunk_starts,
            weight,
        })
    }

    fn start_calls(&mut self) {
        let capacity = self.config.capacity;
        // A call has at most `capacity` keys (`max_batch_keys`), so with none in flight the next one always fits.
        while let Some((seq, chunk, keys)) = self
            .waiting
            .pop_front_if(|(_, _, keys)| self.keys_in_flight + keys.num_rows() <= capacity)
        {
            self.keys_in_flight += keys.num_rows();
            self.in_flight.push(call(
                Arc::clone(&self.source),
                keys,
                Arc::clone(&self.clock),
                self.config.clone(),
                seq,
                chunk,
            ));
        }
    }

    fn on_answer(&mut self, done: CallResult) -> Result<(), KrishivError> {
        self.keys_in_flight = self.keys_in_flight.saturating_sub(done.keys);
        self.stats.retries += u64::from(done.retries);
        let answer = done.answer?;
        self.stats.calls += 1;
        self.stats.keys += done.keys as u64;
        let slot = done
            .seq
            .checked_sub(self.front_seq)
            .and_then(|i| usize::try_from(i).ok())
            .and_then(|i| self.entries.get_mut(i));
        let Some(Some(Entry::Data(entry))) = slot else {
            return Err(internal(format!(
                "lookup join on {}: an answer for no pending batch",
                self.config.relation
            )));
        };
        match entry.answers.get_mut(done.chunk) {
            Some(a @ None) => {
                if let Some(cache) = &mut self.cache {
                    let start = entry.chunk_starts.get(done.chunk).copied().unwrap_or(0);
                    let keys = entry
                        .sent_bytes
                        .get(start..start + done.keys)
                        .unwrap_or(&[]);
                    fill_cache(cache, keys, &answer, done.asked_at, self.clock.now())
                        .map_err(|e| lookup_error(&self.config, &e))?;
                }
                *a = Some(answer);
                entry.unanswered -= 1;
                Ok(())
            }
            _ => Err(internal(format!(
                "lookup join on {}: a second answer for one call",
                self.config.relation
            ))),
        }
    }

    /// The next frame that may go out, if any (module docs: order and control frames).
    fn pop_ready(&mut self) -> Result<Option<(usize, StreamFrame)>, KrishivError> {
        loop {
            // A joined batch goes out whole before anything after it.
            if let Some(mut joining) = self.joining.take()
                && let Some(batch) = self.next_output(&mut joining)?
            {
                let index = joining.index;
                self.joining = Some(joining);
                return Ok(Some((index, StreamFrame::Data(batch))));
            }
            while matches!(self.entries.front(), Some(None)) {
                self.entries.pop_front();
                self.front_seq += 1;
            }
            let pick = match self.entries.front() {
                // `Some(None)` cannot be at the front: the loop above popped them.
                None | Some(None) => return Ok(None),
                Some(Some(Entry::Control { .. })) => 0,
                Some(Some(Entry::Data(_))) => {
                    let limit = match self.config.output_mode {
                        LookupOutputMode::Ordered => 1,
                        LookupOutputMode::Unordered => self.entries.len(),
                    };
                    let found = self
                        .entries
                        .iter()
                        .take(limit)
                        .take_while(|e| !matches!(e, Some(Entry::Control { .. })))
                        .position(|e| matches!(e, Some(Entry::Data(d)) if d.unanswered == 0));
                    match found {
                        Some(i) => i,
                        None => return Ok(None),
                    }
                }
            };
            let Some(entry) = self.entries.get_mut(pick).and_then(Option::take) else {
                return Ok(None);
            };
            match entry {
                Entry::Control {
                    frame,
                    index,
                    read_at,
                } => {
                    if matches!(frame, StreamFrame::Barrier(_) | StreamFrame::End) {
                        self.draining = false;
                        let drain = self.clock.now().saturating_duration_since(read_at);
                        self.stats.barriers += 1;
                        self.stats.barrier_drain += drain;
                        self.stats.max_barrier_drain = self.stats.max_barrier_drain.max(drain);
                    }
                    return Ok(Some((index, frame)));
                }
                Entry::Data(entry) => {
                    self.keys_unemitted = self.keys_unemitted.saturating_sub(entry.weight);
                    self.joining = Some(self.join(entry)?);
                }
            }
        }
    }

    /// The matches of one answered batch, to be emitted by [`Self::next_output`].
    fn join(&self, entry: DataEntry) -> Result<Joining, KrishivError> {
        let mut parts = Vec::with_capacity(entry.answers.len());
        // Per distinct key, its answer rows in the concatenated answers (CSR: `starts`, `rows`).
        let mut counts = vec![0_usize; entry.distinct + 1];
        let mut offset = 0_usize;
        let mut pairs: Vec<(usize, u32)> = Vec::new();
        for (chunk, answer) in entry.answers.into_iter().enumerate() {
            let Some(answer) = answer else {
                return Err(internal(format!(
                    "lookup join on {}: a batch joined before its answers",
                    self.config.relation
                )));
            };
            let start = entry.chunk_starts.get(chunk).copied().unwrap_or(0);
            for (row, key) in answer.key_index.values().iter().enumerate() {
                let sent = entry.sent.get(start + *key as usize);
                let key = *sent.ok_or_else(|| self.unknown_key())? as usize;
                let at = u32::try_from(offset + row).map_err(|_| self.too_many())?;
                pairs.push((key, at));
                if let Some(c) = counts.get_mut(key + 1) {
                    *c += 1;
                }
            }
            offset += answer.rows.num_rows();
            parts.push(answer.rows);
        }
        for (key, rows) in entry.cached {
            let key = key as usize;
            for row in 0..rows.num_rows() {
                let at = u32::try_from(offset + row).map_err(|_| self.too_many())?;
                pairs.push((key, at));
            }
            if let Some(c) = counts.get_mut(key + 1) {
                *c += rows.num_rows();
            }
            offset += rows.num_rows();
            parts.push(rows);
        }
        for i in 1..counts.len() {
            counts[i] += counts[i - 1];
        }
        let mut fill = counts.clone();
        let mut matches = vec![0_u32; pairs.len()];
        for (key, at) in pairs {
            if let Some(slot) = fill.get_mut(key) {
                if let Some(m) = matches.get_mut(*slot) {
                    *m = at;
                }
                *slot += 1;
            }
        }
        let right = concat_batches(&self.source.schema(), &parts).map_err(|e| self.arrow(&e))?;
        Ok(Joining {
            index: entry.index,
            left: entry.left,
            key_of_row: entry.key_of_row,
            right,
            starts: counts,
            matches,
            row: 0,
            taken: 0,
        })
    }

    /// The next at most [`OUTPUT_ROWS`] output rows of a joined batch; `None` when none are left.
    fn next_output(&self, joining: &mut Joining) -> Result<Option<Batch>, KrishivError> {
        let outer = self.config.join_type == LookupJoinType::LeftOuter;
        let mut left_rows: Vec<u32> = Vec::new();
        let mut right_rows: Vec<Option<u32>> = Vec::new();
        while left_rows.len() < OUTPUT_ROWS {
            let Some(key) = joining.key_of_row.get(joining.row) else {
                break;
            };
            let row = u32::try_from(joining.row).map_err(|_| self.too_many())?;
            let found = key.map_or(&[][..], |k| {
                let k = k as usize;
                (joining.starts.get(k).zip(joining.starts.get(k + 1)))
                    .and_then(|(&from, &to)| joining.matches.get(from..to))
                    .unwrap_or(&[])
            });
            let rest = found.get(joining.taken..).unwrap_or(&[]);
            let room = OUTPUT_ROWS - left_rows.len();
            for at in rest.iter().take(room) {
                left_rows.push(row);
                right_rows.push(Some(*at));
            }
            if found.is_empty() && outer {
                left_rows.push(row);
                right_rows.push(None);
            }
            if rest.len() > room {
                joining.taken += room;
            } else {
                joining.row += 1;
                joining.taken = 0;
            }
        }
        if left_rows.is_empty() {
            return Ok(None);
        }
        let left = &joining.left;
        let left_rows = UInt32Array::from(left_rows);
        let right_rows = UInt32Array::from(right_rows);
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.output_schema.fields().len());
        for column in left.data().columns() {
            columns.push(take(column.as_ref(), &left_rows, None).map_err(|e| self.arrow(&e))?);
        }
        for column in joining.right.columns() {
            columns.push(take(column.as_ref(), &right_rows, None).map_err(|e| self.arrow(&e))?);
        }
        let data = RecordBatch::try_new_with_options(
            Arc::clone(&self.output_schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(left_rows.len())),
        )
        .map_err(|e| self.arrow(&e))?;
        let weights = match left.weights() {
            Weights::Const(w) => Weights::Const(*w),
            Weights::Column(w) => {
                let taken = take(w, &left_rows, None).map_err(|e| self.arrow(&e))?;
                let taken = taken
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .cloned()
                    .ok_or_else(|| internal("lookup join: weights are not Int64".to_owned()))?;
                Weights::Column(taken)
            }
        };
        let batch = Batch::with_weights(data, weights)?.with_split(left.split());
        Ok(Some(batch))
    }

    fn arrow(&self, e: &ArrowError) -> KrishivError {
        lookup_error(&self.config, e)
    }

    fn unknown_key(&self) -> KrishivError {
        internal(format!(
            "lookup join on {}: an answer for a key not asked for",
            self.config.relation
        ))
    }

    fn too_many(&self) -> KrishivError {
        internal(format!(
            "lookup join on {}: a batch past 2^32 rows",
            self.config.relation
        ))
    }
}

impl<I> fmt::Debug for LookupJoinInput<I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LookupJoinInput")
            .field("config", &self.config)
            .field("pending", &self.entries.len())
            .field("waiting", &self.waiting.len())
            .field("in_flight", &self.in_flight.len())
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

impl<I: FrameInput> FrameInput for LookupJoinInput<I> {
    fn next(&mut self) -> BoxFuture<'_, Result<Option<(usize, StreamFrame)>, KrishivError>> {
        Box::pin(self.next_frame())
    }

    fn barrier_cut(&mut self) -> SourceCut {
        std::mem::take(&mut self.cut)
    }

    fn set_clock(&mut self, clock: &Arc<dyn Clock>) {
        self.inner.set_clock(clock);
    }

    /// The wrapped input's: it is not read past a barrier until that barrier is out, so the span
    /// is still this one's. The drain is not a part of it.
    fn take_alignment(&mut self) -> Option<AlignmentSpan> {
        self.inner.take_alignment()
    }
}

/// Caches one call's answer to `keys` (row bytes, in the call's order), each key's rows copied out of the answer.
fn fill_cache(
    cache: &mut LookupCache,
    keys: &[Arc<[u8]>],
    answer: &LookupAnswer,
    read_at: Instant,
    now: Instant,
) -> Result<(), ArrowError> {
    let mut rows_of_key: Vec<Vec<u32>> = vec![Vec::new(); keys.len()];
    for (row, key) in (0_u32..).zip(answer.key_index.values().iter()) {
        if let Some(rows) = rows_of_key.get_mut(*key as usize) {
            rows.push(row);
        }
    }
    for (key, rows) in keys.iter().zip(rows_of_key) {
        let rows = if rows.is_empty() {
            if !cache.missing_keys() {
                continue;
            }
            None
        } else {
            let copy = take_record_batch(&answer.rows, &UInt32Array::from(rows))?;
            // `take` keeps a view column's buffers: without this one row would pin the whole answer.
            let copy = compact_batch(&Batch::new(copy))
                .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
            Some(copy.data().clone())
        };
        cache.insert(Arc::clone(key), rows, read_at, now);
    }
    Ok(())
}

/// Whether an answer's columns are the source's: as many, of the same types, and without a NULL where the source
/// has none.
fn check_columns(rows: &RecordBatch, schema: &Schema) -> Result<(), String> {
    let fits = rows.num_columns() == schema.fields().len()
        && (rows.columns().iter().zip(schema.fields())).all(|(column, field)| {
            column.data_type() == field.data_type()
                && (field.is_nullable() || column.logical_null_count() == 0)
        });
    if fits {
        Ok(())
    } else {
        Err(format!(
            "invalid lookup answer: columns {:?} do not fit the source's {:?}",
            rows.schema().fields(),
            schema.fields()
        ))
    }
}

/// One call with its retries under one timeout; `'static`, so it owns what it reads.
fn call(
    source: Arc<dyn LookupSource>,
    keys: RecordBatch,
    clock: Arc<dyn Clock>,
    config: LookupJoinConfig,
    seq: u64,
    chunk: usize,
) -> BoxFuture<'static, CallResult> {
    Box::pin(async move {
        let mut asked_at = clock.now();
        let mut attempt = 1;
        let answer = match sleep(clock.as_ref(), config.timeout) {
            Err(e) => Err(e),
            Ok(mut expiry) => {
                let mut found = Found::new(&keys);
                let deadline = asked_at + config.timeout;
                loop {
                    let start = clock.now();
                    // The call's future ends here: it borrows `found`. `None` is the timeout.
                    // The timer is polled first: a call that resolves at once must not outlast it.
                    let asked = match select(&mut expiry, source.lookup(&found.asking)).await {
                        Either::Left(((), _)) => None,
                        Either::Right((answer, _)) => Some(answer),
                    };
                    // `None` when only misses are left to retry.
                    let cause = match asked {
                        Some(Ok(answer)) => {
                            let checked = answer
                                .validate(found.asking.num_rows())
                                .map_err(|e| e.to_string())
                                .and_then(|()| check_columns(&answer.rows, &source.schema()));
                            if let Err(e) = checked {
                                break Err(failed(&config, attempt, &e));
                            }
                            if found.parts.is_empty() {
                                asked_at = start;
                            }
                            match found.add(answer, config.retry_on_miss) {
                                Ok(true) => None,
                                Ok(false) => break found.answer(&config),
                                Err(e) => break Err(lookup_error(&config, &e)),
                            }
                        }
                        Some(Err(e)) => Some(e.to_string()),
                        None => {
                            let cause = format!("the call timed out after {:?}", config.timeout);
                            break Err(failed(&config, attempt, &cause));
                        }
                    };
                    if attempt >= config.max_attempts {
                        break match cause {
                            Some(cause) => Err(failed(&config, attempt, &cause)),
                            None => found.answer(&config),
                        };
                    }
                    if !config.retry_delay.is_zero() {
                        let pause = match sleep(clock.as_ref(), config.retry_delay) {
                            Ok(pause) => pause,
                            Err(e) => break Err(e),
                        };
                        if let Either::Right(_) = select(pause, &mut expiry).await {
                            break match cause {
                                Some(cause) => {
                                    let cause = format!(
                                        "{cause}; no time for another attempt within {:?}",
                                        config.timeout
                                    );
                                    Err(failed(&config, attempt, &cause))
                                }
                                None => found.answer(&config),
                            };
                        }
                    }
                    // The timer may not have run when a retry without a delay is due.
                    if clock.now() >= deadline {
                        break match cause {
                            Some(cause) => Err(failed(&config, attempt, &cause)),
                            None => found.answer(&config),
                        };
                    }
                    attempt += 1;
                }
            }
        };
        CallResult {
            seq,
            chunk,
            keys: keys.num_rows(),
            retries: attempt - 1,
            asked_at,
            answer,
        }
    })
}

/// What one call has found so far, and the keys it still asks for.
struct Found {
    /// The keys of the next attempt.
    asking: RecordBatch,
    /// Per row of `asking`, its row in the call's keys.
    rows: Vec<u32>,
    /// The answers, their key indices those of the call's keys.
    parts: Vec<LookupAnswer>,
}

impl Found {
    fn new(keys: &RecordBatch) -> Self {
        Self {
            asking: keys.clone(),
            rows: (0_u32..).take(keys.num_rows()).collect(),
            parts: Vec::new(),
        }
    }

    /// Takes a validated answer to `asking`; with `retry_misses`, whether keys with no row are left to ask for.
    fn add(&mut self, mut answer: LookupAnswer, retry_misses: bool) -> Result<bool, ArrowError> {
        let mut missed = vec![true; self.rows.len()];
        for key in answer.key_index.values() {
            if let Some(m) = missed.get_mut(*key as usize) {
                *m = false;
            }
        }
        if !self.parts.is_empty() {
            answer.key_index = answer
                .key_index
                .values()
                .iter()
                .filter_map(|k| self.rows.get(*k as usize).copied())
                .collect::<Vec<u32>>()
                .into();
        }
        self.parts.push(answer);
        if !retry_misses || !missed.contains(&true) {
            return Ok(false);
        }
        let misses: Vec<u32> = (0_u32..)
            .zip(&missed)
            .filter_map(|(row, m)| m.then_some(row))
            .collect();
        self.rows = misses
            .iter()
            .filter_map(|m| self.rows.get(*m as usize).copied())
            .collect();
        self.asking = take_record_batch(&self.asking, &UInt32Array::from(misses))?;
        Ok(true)
    }

    fn answer(mut self, config: &LookupJoinConfig) -> Result<LookupAnswer, KrishivError> {
        if self.parts.len() == 1
            && let Some(answer) = self.parts.pop()
        {
            return Ok(answer);
        }
        let Some(first) = self.parts.first() else {
            return Err(internal(format!(
                "lookup join on {}: a call ended with no answer",
                config.relation
            )));
        };
        let rows = concat_batches(&first.rows.schema(), self.parts.iter().map(|p| &p.rows))
            .map_err(|e| lookup_error(config, &e))?;
        let mut answer = first.clone();
        answer.key_index = self
            .parts
            .iter()
            .flat_map(|p| p.key_index.values().iter().copied())
            .collect::<Vec<u32>>()
            .into();
        answer.rows = rows;
        Ok(answer)
    }
}

/// A sleep of `time` from now on `clock`.
fn sleep(clock: &dyn Clock, time: Duration) -> Result<BoxFuture<'static, ()>, KrishivError> {
    let deadline = clock
        .now()
        .checked_add(time)
        .ok_or_else(|| internal(format!("lookup wait {time:?} past the clock's range")))?;
    clock.sleep_until(deadline).map_err(KrishivError::from)
}

fn lookup_error(config: &LookupJoinConfig, e: &ArrowError) -> KrishivError {
    internal(format!("lookup join on {}: {e}", config.relation))
}

fn failed(config: &LookupJoinConfig, attempts: u32, cause: &str) -> KrishivError {
    KrishivLookupFailed {
        relation: config.relation.clone(),
        attempts: attempts.to_string(),
        timeout: format!("{:?}", config.timeout),
        cause: cause.to_owned(),
    }
    .into()
}

/// Whether casting a key of type `from` to `to` keeps every value apart and unchanged, so that a match means the
/// input's key equals the source's.
fn keeps_values(from: &DataType, to: &DataType) -> bool {
    use DataType as T;
    match (from, to) {
        _ if from.equals_datatype(to) => true,
        (T::Dictionary(_, value), _) => keeps_values(value, to),
        (T::Int8, T::Int16 | T::Int32 | T::Int64)
        | (T::Int16, T::Int32 | T::Int64)
        | (T::Int32, T::Int64)
        | (T::UInt8, T::UInt16 | T::UInt32 | T::UInt64 | T::Int16 | T::Int32 | T::Int64)
        | (T::UInt16, T::UInt32 | T::UInt64 | T::Int32 | T::Int64)
        | (T::UInt32, T::UInt64 | T::Int64)
        | (T::Float32, T::Float64)
        | (T::Utf8 | T::LargeUtf8 | T::Utf8View, T::Utf8 | T::LargeUtf8 | T::Utf8View)
        | (
            T::Binary | T::LargeBinary | T::BinaryView,
            T::Binary | T::LargeBinary | T::BinaryView,
        ) => true,
        (T::Decimal128(p, s), T::Decimal128(to_p, to_s)) => {
            to_s >= s && i16::from(*to_p) - i16::from(*to_s) >= i16::from(*p) - i16::from(*s)
        }
        // One unit, and both instants or both local times; the zone's name does not change a value.
        (T::Timestamp(unit, zone), T::Timestamp(to_unit, to_zone)) => {
            unit == to_unit && zone.is_some() == to_zone.is_some()
        }
        _ => false,
    }
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}
