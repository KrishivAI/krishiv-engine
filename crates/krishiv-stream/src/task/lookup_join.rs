// SPDX-License-Identifier: Apache-2.0
//! `LookupJoinInput`: the streaming lookup join (0.4 S18 part B, design note §3 L1, L2), a [`FrameInput`] adaptor.
//!
//! A lookup join reads an external table by key at processing time ([`LookupSource`]). The calls are async I/O, so
//! the join wraps the task's input rather than run as a [`FrameStep`](super::FrameStep): a step is only polled
//! between reads, so its calls would stall while the loop waits on input, and a barrier step's stages are
//! synchronous. [`LookupJoinInput::next`] races the wrapped input against the calls in flight:
//! - a `Data` batch's rows with a null key make no call (an inner join drops them, a left outer join null-extends
//!   them); its distinct keys go out in calls of at most [`LookupSource::max_batch_keys`] keys;
//! - the wrapped input is not read while the keys of unemitted batches reach [`LookupJoinConfig::capacity`], so
//!   backpressure reaches the sources through the awaits (S3), and calls in flight hold at most `capacity` keys
//!   (at least one call);
//! - each call has [`LookupJoinConfig::timeout`] on the executor's clock and up to
//!   [`LookupJoinConfig::max_attempts`] attempts; the last failure fails the query with `KRISHIV_LOOKUP_FAILED`,
//!   never a row without its lookup values;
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
//! row's weight; the planner projects it. One input row matching `n` source rows gives `n` output rows.

use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions, UInt32Array};
use arrow_cast::cast;
use arrow_row::{RowConverter, SortField};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use arrow_select::take::take;
use futures::future::{BoxFuture, Either, select};
use futures::stream::{FuturesUnordered, StreamExt};
use krishiv_common::error::{InternalError, KrishivError, KrishivLookupFailed};
use krishiv_connector_sdk::{LookupAnswer, LookupSource};
use krishiv_exec::exchange::stream::StreamFrame;
use krishiv_memory::Clock;
use krishiv_types::batch::{Batch, Weights};

use super::{FrameInput, SourceCut};

/// Which input rows a lookup join keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupJoinType {
    /// Rows with at least one match.
    Inner,
    /// Every row; one with no match (or a null key) gets nulls for the source's columns.
    LeftOuter,
}

/// The order a lookup join emits rows in (the `LOOKUP` hint's `output-mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupOutputMode {
    /// Input order.
    Ordered,
    /// As the calls complete; rows never pass a control frame.
    Unordered,
}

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
    /// One call's time limit.
    pub timeout: Duration,
    /// Attempts per call before the query fails; at least 1.
    pub max_attempts: u32,
}

/// What a lookup join did, for the query's metrics.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LookupJoinStats {
    /// Calls that returned an answer.
    pub calls: u64,
    /// Keys sent in those calls.
    pub keys: u64,
    /// Attempts that failed or timed out and were tried again.
    pub retries: u64,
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
    /// The first distinct key of each chunk.
    chunk_starts: Vec<usize>,
    answers: Vec<Option<LookupAnswer>>,
    unanswered: usize,
    /// What this entry adds to `keys_unemitted`.
    weight: usize,
}

struct CallResult {
    seq: u64,
    chunk: usize,
    keys: usize,
    retries: u32,
    answer: Result<LookupAnswer, KrishivError>,
}

impl<I: FrameInput> LookupJoinInput<I> {
    /// A lookup join reading `inner`'s frames (rows in `left_schema`) and calling `source`, timed on `clock`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the settings do not fit the schemas: a key count other than the source's, a key
    /// index out of range, a source key that is not a source column, a zero capacity or attempt count.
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
        for name in names {
            let field = right.field_with_name(name).map_err(|_| {
                internal(format!(
                    "lookup join on {}: the source has no key column `{name}`",
                    config.relation
                ))
            })?;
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
        let max_batch_keys = source.max_batch_keys().max(1);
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
            front_seq: 0,
            waiting: VecDeque::new(),
            in_flight: FuturesUnordered::new(),
            keys_in_flight: 0,
            keys_unemitted: 0,
            draining: false,
            inner_done: false,
            cut: SourceCut::default(),
            stats: LookupJoinStats::default(),
        })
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
        let mut seen: HashMap<&[u8], u32> = HashMap::new();
        let mut firsts: Vec<u32> = Vec::new();
        let mut key_of_row = Vec::with_capacity(rows);
        for row in 0..rows {
            if columns.iter().any(|c| c.is_null(row)) {
                key_of_row.push(None);
                continue;
            }
            let next = u32::try_from(firsts.len()).map_err(|_| self.too_many())?;
            let id = *seen.entry(key_rows.row(row).data()).or_insert_with(|| {
                firsts.push(u32::try_from(row).unwrap_or(u32::MAX));
                next
            });
            key_of_row.push(Some(id));
        }
        let distinct = firsts.len();
        let mut chunk_starts = Vec::new();
        if distinct > 0 {
            let firsts = UInt32Array::from(firsts);
            let keys: Vec<ArrayRef> = columns
                .iter()
                .map(|c| take(c.as_ref(), &firsts, None))
                .collect::<Result<_, _>>()
                .map_err(|e| self.arrow(&e))?;
            let keys = RecordBatch::try_new(Arc::clone(&self.key_schema), keys)
                .map_err(|e| self.arrow(&e))?;
            let mut start = 0;
            while start < distinct {
                let len = self.max_batch_keys.min(distinct - start);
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
            answers: vec![None; chunk_starts.len()],
            unanswered: chunk_starts.len(),
            chunk_starts,
            weight,
        })
    }

    fn start_calls(&mut self) {
        while self.in_flight.is_empty() || self.keys_in_flight < self.config.capacity {
            let Some((seq, chunk, keys)) = self.waiting.pop_front() else {
                return;
            };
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
                    let index = entry.index;
                    if let Some(batch) = self.join(entry)? {
                        return Ok(Some((index, StreamFrame::Data(batch))));
                    }
                }
            }
        }
    }

    /// The output rows of one answered batch; `None` when it has none.
    fn join(&self, entry: DataEntry) -> Result<Option<Batch>, KrishivError> {
        let outer = self.config.join_type == LookupJoinType::LeftOuter;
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
                let key = start + *key as usize;
                let at = u32::try_from(offset + row).map_err(|_| self.too_many())?;
                pairs.push((key, at));
                if let Some(c) = counts.get_mut(key + 1) {
                    *c += 1;
                }
            }
            offset += answer.rows.num_rows();
            parts.push(answer.rows);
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
        let mut left_rows: Vec<u32> = Vec::new();
        let mut right_rows: Vec<Option<u32>> = Vec::new();
        for (row, key) in entry.key_of_row.iter().enumerate() {
            let row = u32::try_from(row).map_err(|_| self.too_many())?;
            let found = key.map_or(&[][..], |k| {
                let k = k as usize;
                matches.get(counts[k]..counts[k + 1]).unwrap_or(&[])
            });
            if found.is_empty() {
                if outer {
                    left_rows.push(row);
                    right_rows.push(None);
                }
                continue;
            }
            for at in found {
                left_rows.push(row);
                right_rows.push(Some(*at));
            }
        }
        if left_rows.is_empty() {
            return Ok(None);
        }
        let right = concat_batches(&self.source.schema(), &parts).map_err(|e| self.arrow(&e))?;
        let left_rows = UInt32Array::from(left_rows);
        let right_rows = UInt32Array::from(right_rows);
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(self.output_schema.fields().len());
        for column in entry.left.data().columns() {
            columns.push(take(column.as_ref(), &left_rows, None).map_err(|e| self.arrow(&e))?);
        }
        for column in right.columns() {
            columns.push(take(column.as_ref(), &right_rows, None).map_err(|e| self.arrow(&e))?);
        }
        let data = RecordBatch::try_new_with_options(
            Arc::clone(&self.output_schema),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(left_rows.len())),
        )
        .map_err(|e| self.arrow(&e))?;
        let weights = match entry.left.weights() {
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
        let batch = Batch::with_weights(data, weights)?.with_split(entry.left.split());
        Ok(Some(batch))
    }

    fn arrow(&self, e: &arrow_schema::ArrowError) -> KrishivError {
        internal(format!("lookup join on {}: {e}", self.config.relation))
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
}

/// One call with its timeout and retries; `'static`, so it owns what it reads.
fn call(
    source: Arc<dyn LookupSource>,
    keys: RecordBatch,
    clock: Arc<dyn Clock>,
    config: LookupJoinConfig,
    seq: u64,
    chunk: usize,
) -> BoxFuture<'static, CallResult> {
    Box::pin(async move {
        let mut cause = String::new();
        let mut retries = 0;
        let mut answer = None;
        for attempt in 1..=config.max_attempts {
            if attempt > 1 {
                retries += 1;
            }
            let sleep = match clock
                .now()
                .checked_add(config.timeout)
                .ok_or_else(|| {
                    internal(format!(
                        "lookup timeout {:?} past the clock's range",
                        config.timeout
                    ))
                })
                .and_then(|deadline| clock.sleep_until(deadline).map_err(KrishivError::from))
            {
                Ok(sleep) => sleep,
                Err(e) => {
                    answer = Some(Err(e));
                    break;
                }
            };
            match select(source.lookup(&keys), sleep).await {
                Either::Left((Ok(found), _)) => {
                    answer = Some(match found.validate(keys.num_rows()) {
                        Ok(()) => Ok(found),
                        Err(e) => Err(failed(&config, attempt, &e.to_string())),
                    });
                    break;
                }
                Either::Left((Err(e), _)) => cause = e.to_string(),
                Either::Right(((), _)) => {
                    cause = format!("the call timed out after {:?}", config.timeout);
                }
            }
        }
        let answer = answer.unwrap_or_else(|| Err(failed(&config, config.max_attempts, &cause)));
        CallResult {
            seq,
            chunk,
            keys: keys.num_rows(),
            retries,
            answer,
        }
    })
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

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}
