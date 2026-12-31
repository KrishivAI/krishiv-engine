// SPDX-License-Identifier: Apache-2.0
//! `SessionAggregate`: a stream grouped by keys and a session window, in append and complete mode.
//!
//! A row arrives with its own window, `[t, t + gap)`, in the session column of the grouping keys. A row without a
//! window, or with an empty one (a NULL time, a NULL gap, a gap of zero or less), belongs to no session and is dropped
//! without being counted. In append mode a row is late when its **own** window ends at or before the late-event
//! watermark, also when a session it would have joined is still open: Spark filters before it reads the state.
//!
//! The rows of a batch are aggregated by key and window, then merged with the sessions of the key that they overlap or
//! touch, in the order of the starts. The merged session replaces its parts. A batch is taken in slices when its keys'
//! sessions pass the prefetch budget; the order in which an order-dependent function such as `collect_list` sees the
//! rows is by start inside one slice, not over the slices.
//!
//! A batch emits nothing. The barrier does: in append mode the sessions that end at or before the eviction watermark,
//! which leave the state, in complete mode every session. Complete mode drops no late row and evicts nothing, so its
//! state grows with the number of sessions, and a key's older sessions are read, though not held, with each batch of
//! the key.
//!
//! The state is described in [`layout`]. Both modes write the same entries, so a query may change its mode at a
//! restart; it may change its gap too, as in Spark, because a session keeps the end it was stored with.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray, RecordBatch, RecordBatchOptions};
use arrow_buffer::BooleanBuffer;
use arrow_schema::SchemaRef;
use arrow_select::filter::filter_record_batch;
use arrow_select::interleave::interleave;
use bytes::Bytes;
use futures::future::{BoxFuture, try_join_all};
use krishiv_common::error::KrishivUnsupportedFeature;
use krishiv_exec::aggregate::AggregateSpec;
use krishiv_exec::aggregate::keyed_state::KeyedAggregate;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::rows::norm_key::{NormKeyEncoder, check_state_key_len, prefix_successor};
use krishiv_exec::rows::row_value::{decode_rows, encode_row};
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_memory::Reservation;
use krishiv_state::key::{encode_key, group_start, key_group_of};
use krishiv_state::{
    KeyGroup, KeyRef, StateBackend, StateNamespace, StateOperatorId, StateSnapshot,
};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, NoDataEpoch, WatermarkView};

use crate::context::StreamTaskContext;
use crate::ivm_state::{
    LAST_COMMIT, LOAD_SLICE_BYTES, Table, arrow_error, corrupt, internal, own_group,
};
use crate::join::layout::expired_buckets;
use crate::join::overlay::{Chunk, Overlay, Span};
use crate::late_rows::LateRows;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};

mod layout;
mod merge;

pub(crate) use layout::session_state_names;
use layout::{
    Bounds, INDEX_KEY_EXTRA, Stored, index_key, index_value, indexed_session, is_window,
    read_bounds, session_key, state_row, value_header, window_column,
};
use merge::{Part, Session, sessions};

/// The scans that run at once: the keys of a prefetch, or the key groups of a barrier's step.
const SCANS: usize = 16;

/// The most sessions one step of a barrier emits.
const OUTPUT_ROWS: usize = 8_192;

/// The state bytes after which one step of a barrier stops.
const STEP_BYTES: usize = 1 << 20;

/// The closing sessions one state read of a barrier looks up.
const CLOSING_ROWS: usize = 1_024;

/// What a prefetched session costs beyond its key and value.
const STORED_BYTES: usize = 128;

/// What a barrier emits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionOutput {
    /// The sessions the watermark closed, once.
    Append,
    /// Every session.
    Complete,
}

/// What a [`SessionAggregate`] is made from.
#[derive(Debug, Clone)]
pub struct SessionAggregateSpec {
    /// The operator's id, which names its state.
    pub operator: StateOperatorId,
    /// The aggregate, with final output. Its grouping keys include the session column, a
    /// `struct<start: timestamp, end: timestamp>` with each row's own window.
    pub aggregate: AggregateSpec,
    /// The types of the grouping keys, in the order of `aggregate.group_by`.
    pub key_types: Vec<DataType>,
    /// The place of the session among the grouping keys. The exchange in front of the operator hashes the other keys.
    pub session: usize,
    /// What a barrier emits.
    pub output: SessionOutput,
    /// Where the state lives.
    pub backend: Arc<dyn StateBackend>,
    /// The snapshots of the checkpoint the query starts from; empty for a new query.
    pub restore: Vec<StateSnapshot>,
}

/// The session window operator.
#[derive(Debug)]
pub struct SessionAggregate {
    spec: SessionAggregateSpec,
    keyed: KeyedAggregate,
    /// Of the grouping keys without the session.
    encoder: NormKeyEncoder,
    /// The names of the sessions and of the index.
    names: [String; 2],
}

/// One task's state.
struct Task {
    groups: Range<u32>,
    sessions: Table,
    index: Table,
    /// Holds the bytes of both overlays.
    memory: Reservation,
    /// Holds what one step needs while it runs.
    scratch: Scratch,
    epoch: Option<EpochId>,
    watermark: WatermarkView,
    cursor: Option<Cursor>,
    /// Holds the bytes of `cursor`.
    pinned: Reservation,
    /// The first row of the batch the next prefetch reads.
    resume: usize,
    /// The late rows of the slices taken since the driver last asked.
    late: Vec<LateRows>,
    /// The key groups with a session the epoch changed.
    touched: BTreeSet<u32>,
    /// The watermark up to which every session has left the state.
    swept_us: Option<i64>,
    emission: Option<Emission>,
}

/// A prefetched slice of a batch.
struct Cursor {
    num_rows: usize,
    /// The row of the batch the next slice starts at.
    end: usize,
    /// The rows of the slice that belong to a session and are not late.
    kept: Batch,
    late: Option<Batch>,
    /// By key, the sessions that a row of the slice may join.
    open: BTreeMap<Bytes, Vec<Stored>>,
    /// The bytes held here.
    bytes: usize,
}

/// The rows of a batch that belong to a session, sorted out.
struct Sorted {
    kept: RecordBatch,
    /// The window of each kept row, and the row of the batch it came from.
    windows: Vec<(usize, Bounds)>,
    /// The late rows, as a mask over the batch.
    late: BooleanBuffer,
}

/// The writes of one slice.
#[derive(Default)]
struct Writes {
    sessions: Vec<(Bytes, Option<Bytes>)>,
    index: Vec<(Bytes, Option<Bytes>)>,
    touched: BTreeSet<u32>,
}

/// How far a barrier has read.
struct Emission {
    /// The key ranges left, one a key group.
    spans: VecDeque<(Bytes, Bytes)>,
    /// Whether committed entries can be in them.
    committed: bool,
}

/// One step's read of an [`Emission`].
struct Wave {
    /// The entries, with the place of their span.
    entries: Vec<(usize, Bytes, Bytes)>,
    /// Each span's first key left unread, and its end.
    rest: Vec<(Option<Bytes>, Bytes)>,
}

/// The memory of one step.
struct Scratch {
    memory: Reservation,
    /// The bytes the last refused request lacked.
    refused: usize,
}

impl Scratch {
    /// Raises the held bytes to `total`; `false` when the pool refuses.
    fn hold(&mut self, total: usize) -> bool {
        let more = total.saturating_sub(self.memory.size());
        if more == 0 || self.memory.try_grow(more).is_ok() {
            return true;
        }
        self.refused = more;
        false
    }

    /// Gives everything back and returns how much it was.
    fn release(&mut self) -> usize {
        let held = self.memory.size();
        self.memory.shrink(held);
        held
    }
}

impl Task {
    fn settle_memory(&mut self) {
        let held = self.sessions.overlay.held_bytes() + self.index.overlay.held_bytes();
        self.memory.shrink(self.memory.size().saturating_sub(held));
    }

    /// Goes on behind the `taken` first entries of `wave`.
    fn advance(&mut self, wave: Wave, taken: usize) {
        let Some(emission) = &mut self.emission else {
            return;
        };
        let mut rest = wave.rest;
        for (span, key, _) in wave.entries.into_iter().skip(taken).rev() {
            if let Some((from, _)) = rest.get_mut(span) {
                *from = Some(key);
            }
        }
        emission.spans.drain(..rest.len());
        for (from, to) in rest.into_iter().rev() {
            if let Some(from) = from {
                emission.spans.push_front((from, to));
            }
        }
    }
}

impl SessionAggregate {
    /// Checks `spec` and makes the operator.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the spec contradicts itself, has no grouping key besides the session (the planner refuses
    /// such a query first) or a key type without a state key; `KRISHIV_UNSUPPORTED_FEATURE` for a collated key and for
    /// a map with unsorted keys.
    pub fn new(spec: SessionAggregateSpec) -> Result<Self> {
        let keys = &spec.aggregate.group_by;
        if spec.key_types.len() != keys.len() || spec.session >= keys.len() {
            return Err(internal(format!(
                "a session aggregate has {} grouping keys, {} key types and its session at {}",
                keys.len(),
                spec.key_types.len(),
                spec.session
            )));
        }
        if keys.len() < 2 {
            return Err(internal(
                "a session aggregate has no key besides its session",
            ));
        }
        let keyed = KeyedAggregate::new(spec.aggregate.clone())?;
        let window = keyed.state_schema().field(spec.session).data_type();
        if !is_window(window) {
            return Err(internal(format!(
                "the session of a stream aggregate is a {window}"
            )));
        }
        let types: Vec<DataType> = (spec.key_types.iter().enumerate())
            .filter(|&(place, _)| place != spec.session)
            .map(|(_, data_type)| data_type.clone())
            .collect();
        let encoder = NormKeyEncoder::new(&types)?;
        // `KeyedAggregate` groups by the keys' bytes: two keys the state holds as one would overwrite each other.
        if encoder.collated() || spec.aggregate.unsorted_map_keys_from < spec.key_types.len() {
            return Err(KrishivUnsupportedFeature {
                feature:
                    "a session window grouped by a collated key or by a map with unsorted keys"
                        .to_owned(),
            }
            .into());
        }
        let names = session_state_names(&encoder);
        Ok(Self {
            spec,
            keyed,
            encoder,
            names,
        })
    }

    async fn open(&self, name: &str, ctx: &StreamTaskContext) -> Result<Table> {
        let namespace = StateNamespace {
            query: ctx.query,
            operator: self.spec.operator,
            name: name.into(),
        };
        Table::open(
            self.spec.backend.as_ref(),
            &self.spec.restore,
            namespace,
            ctx,
        )
        .await
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<Task> {
        let [sessions, index] = &self.names;
        Ok(Task {
            groups: ctx.key_groups.clone(),
            sessions: self.open(sessions, ctx).await?,
            index: self.open(index, ctx).await?,
            memory: ctx.exec.consumer().reservation(),
            scratch: Scratch {
                memory: ctx.exec.consumer().reservation(),
                refused: 0,
            },
            epoch: None,
            watermark: WatermarkView {
                for_late_events_us: i64::MIN,
                for_eviction_us: i64::MIN,
            },
            cursor: None,
            pinned: ctx.exec.consumer().reservation(),
            resume: 0,
            late: Vec::new(),
            touched: BTreeSet::new(),
            swept_us: None,
            emission: None,
        })
    }

    /// The state key prefix of each of the `num_rows` rows of the grouping keys `keys`, which include the session.
    fn prefixes(
        &self,
        keys: &[ArrayRef],
        num_rows: usize,
        groups: &Range<u32>,
    ) -> Result<Vec<Bytes>> {
        let others: Vec<ArrayRef> = (keys.iter().enumerate())
            .filter(|&(place, _)| place != self.spec.session)
            .map(|(_, column)| Arc::clone(column))
            .collect();
        let norm = self.encoder.encode(&others, num_rows)?;
        let key_groups = self.encoder.key_groups(&others, num_rows)?;
        norm.iter()
            .zip(key_groups)
            .map(|(norm, group)| {
                let prefix = encode_key(own_group(group, groups)?, norm);
                let longest = prefix.len() + INDEX_KEY_EXTRA;
                check_state_key_len(longest, self.spec.operator.0, &self.names[1])?;
                Ok(prefix)
            })
            .collect()
    }

    /// Parts the rows of `rows` without a session and the late ones from the rest.
    fn sort_out(&self, rows: &RecordBatch, watermark: WatermarkView) -> Result<Sorted> {
        let ordinal = self.spec.aggregate.group_by[self.spec.session];
        let bounds = read_bounds(rows.column(ordinal))?;
        let late_us = match self.spec.output {
            SessionOutput::Append => watermark.for_late_events_us,
            // Spark's aggregate has no late-row filter in complete mode.
            SessionOutput::Complete => i64::MIN,
        };
        let valid = |row: usize| {
            let bounds: Option<Bounds> = bounds.get(row).copied().flatten();
            bounds.filter(|bounds| bounds.end > bounds.start)
        };
        let late = BooleanBuffer::collect_bool(bounds.len(), |row| {
            valid(row).is_some_and(|bounds| bounds.end <= late_us)
        });
        let windows: Vec<(usize, Bounds)> = (0..bounds.len())
            .filter(|&row| !late.value(row))
            .filter_map(|row| Some((row, valid(row)?)))
            .collect();
        let kept = if windows.len() == bounds.len() {
            rows.clone()
        } else {
            let keep = BooleanBuffer::collect_bool(bounds.len(), |row| {
                !late.value(row) && valid(row).is_some()
            });
            filter(rows, keep)?
        };
        Ok(Sorted {
            kept,
            windows,
            late,
        })
    }

    /// Reads the sessions that the next rows of `batch` may join, until they hold `budget` bytes.
    async fn look_up(&self, batch: &Batch, budget: usize, task: &mut Task) -> Result<PrefetchStep> {
        if task.epoch.is_none() {
            return Err(internal(
                "a batch reached a session aggregate before its epoch",
            ));
        }
        if !batch.is_unweighted() {
            return Err(internal("a session aggregate reads append-only input"));
        }
        let data = batch.data();
        let input = &self.spec.aggregate.input;
        if data.num_columns() != input.fields().len() {
            return Err(internal(format!(
                "a session aggregate of {} columns was given {}",
                input.fields().len(),
                data.num_columns()
            )));
        }
        let num_rows = data.num_rows();
        let start = task.resume.min(num_rows);
        let rows = data.slice(start, num_rows - start);
        let sorted = self.sort_out(&rows, task.watermark)?;
        let keys: Vec<ArrayRef> = (self.spec.aggregate.group_by.iter())
            .map(|&ordinal| Arc::clone(sorted.kept.column(ordinal)))
            .collect();
        let prefixes = self.prefixes(&keys, sorted.kept.num_rows(), &task.groups)?;
        // What the rows of each key span: a session outside it joins none of them.
        let mut reach: BTreeMap<&Bytes, Bounds> = BTreeMap::new();
        for (prefix, (_, bounds)) in prefixes.iter().zip(&sorted.windows) {
            let all = reach.entry(prefix).or_insert(*bounds);
            all.start = all.start.min(bounds.start);
            all.end = all.end.max(bounds.end);
        }
        let mut open: BTreeMap<Bytes, Vec<Stored>> = BTreeMap::new();
        let mut bytes = if sorted.kept.num_rows() == rows.num_rows() {
            0
        } else {
            sorted.kept.get_array_memory_size()
        };
        let mut taken = 0;
        while taken < prefixes.len() {
            let mut wave = Vec::new();
            for prefix in prefixes.iter().skip(taken) {
                if !open.contains_key(prefix) {
                    if wave.len() == SCANS {
                        break;
                    }
                    open.insert(prefix.clone(), Vec::new());
                    wave.push((prefix, reach.get(prefix).copied()));
                }
                taken += 1;
            }
            for (prefix, stored) in Load::plan(&wave)?.finish(&mut task.sessions).await? {
                bytes += STORED_BYTES + stored.key.len() + stored.value.len();
                open.entry(prefix).or_default().push(stored);
            }
            if bytes >= budget {
                break;
            }
        }
        // The slice ends in front of the first kept row whose key was not read.
        let length = sorted
            .windows
            .get(taken)
            .map_or(rows.num_rows(), |(row, _)| *row);
        let late = sorted.late.slice(0, length);
        let late = if late.count_set_bits() == 0 {
            None
        } else {
            Some(Batch::new(filter(&rows.slice(0, length), late)?))
        };
        // What was found is kept on a refusal: the driver holds the reservation `budget` came from until the slice is
        // processed, and does not read it again. `process` refuses until these bytes are charged as well.
        task.pinned.shrink(task.pinned.size());
        let _refused = task.pinned.try_grow(bytes);
        let end = start + length;
        task.cursor = Some(Cursor {
            num_rows,
            end,
            kept: Batch::new(sorted.kept.slice(0, taken)),
            late,
            open,
            bytes,
        });
        Ok(if end < num_rows {
            PrefetchStep::More
        } else {
            PrefetchStep::Ready
        })
    }

    /// Merges the prefetched slice of `batch` into the sessions of its keys.
    fn take(&self, batch: &Batch, task: &mut Task) -> Result<OperatorOutput> {
        let cursor = (task.cursor.as_ref())
            .filter(|cursor| cursor.num_rows == batch.num_rows())
            .ok_or_else(|| internal("a batch of a session aggregate was not prefetched"))?;
        let missing = cursor.bytes.saturating_sub(task.pinned.size());
        if task.pinned.try_grow(missing).is_err() {
            return Ok(OperatorOutput::NeedMemory { bytes: missing });
        }
        let Some(writes) = self.merge(cursor, &task.groups, &mut task.scratch)? else {
            return Ok(OperatorOutput::NeedMemory {
                bytes: task.scratch.refused,
            });
        };
        let bytes = (writes.sessions.iter().chain(&writes.index))
            .map(|(key, value)| write_bytes(key, value.as_ref()))
            .sum();
        if task.memory.try_grow(bytes).is_err() {
            return Ok(OperatorOutput::NeedMemory { bytes });
        }
        // Nothing was changed up to here, and nothing fails from here on.
        if let Some(cursor) = task.cursor.take() {
            task.resume = if cursor.end < cursor.num_rows {
                cursor.end
            } else {
                0
            };
            if let Some(late) = cursor.late {
                task.late.push(LateRows {
                    operator: self.spec.operator.0,
                    rows: u64::try_from(late.num_rows()).unwrap_or(u64::MAX),
                    batch: Some(late),
                    watermark_us: task.watermark.for_late_events_us,
                });
            }
        }
        task.pinned.shrink(task.pinned.size());
        write(&mut task.sessions.overlay, writes.sessions);
        write(&mut task.index.overlay, writes.index);
        task.touched.extend(writes.touched);
        task.settle_memory();
        Ok(OperatorOutput::NeedMoreInput(None))
    }

    /// The writes that put the rows of `cursor` into the sessions of their keys; `None` when `scratch` was refused.
    fn merge(
        &self,
        cursor: &Cursor,
        groups: &Range<u32>,
        scratch: &mut Scratch,
    ) -> Result<Option<Writes>> {
        if cursor.kept.num_rows() == 0 {
            return Ok(Some(Writes::default()));
        }
        let Some(new) = (self.keyed).partial(&cursor.kept, &mut |total| scratch.hold(total))?
        else {
            return Ok(None);
        };
        let prefixes =
            self.prefixes(&new.columns()[..self.keyed.keys()], new.num_rows(), groups)?;
        let mut rows: BTreeMap<&Bytes, Vec<(usize, Bounds)>> = BTreeMap::new();
        let windows = read_bounds(new.column(self.spec.session))?;
        for (row, (prefix, bounds)) in prefixes.iter().zip(windows).enumerate() {
            let bounds =
                bounds.ok_or_else(|| internal("a session aggregate kept a NULL window"))?;
            rows.entry(prefix).or_default().push((row, bounds));
        }
        let mut merged: Vec<(&Bytes, Session<'_>)> = Vec::new();
        for (prefix, new) in &rows {
            let stored = (cursor.open.get(*prefix))
                .ok_or_else(|| internal("a key of a session aggregate was not looked up"))?;
            merged.extend(
                sessions(stored, new)
                    .into_iter()
                    .map(|session| (*prefix, session)),
            );
        }
        let Some(states) = self.merge_states(&merged, &new, scratch)? else {
            return Ok(None);
        };
        let mut writes = Writes::default();
        for (row, (prefix, session)) in merged.iter().enumerate() {
            let bounds = session.bounds;
            let mut indexed = false;
            for part in &session.parts {
                let Part::Stored(stored) = part else { continue };
                if stored.bounds.start != bounds.start {
                    writes.sessions.push((stored.key.clone(), None));
                }
                if stored.bounds == bounds {
                    indexed = true;
                } else {
                    writes.index.push((index_key(prefix, stored.bounds), None));
                }
            }
            let mut value = value_header(bounds.end);
            encode_row(states.columns(), row, &mut value)
                .map_err(|e| internal(format!("a session's state row has no encoding: {e}")))?;
            let key = session_key(prefix, bounds.start);
            writes.sessions.push((key, Some(value.into())));
            if !indexed {
                writes
                    .index
                    .push((index_key(prefix, bounds), Some(index_value())));
            }
            writes
                .touched
                .extend(key_group_of(prefix).map(|group| u32::from(group.get())));
        }
        Ok(Some(writes))
    }

    /// One state row for each of `sessions`, over the partial rows `new`; `None` when `scratch` was refused.
    fn merge_states(
        &self,
        sessions: &[(&Bytes, Session<'_>)],
        new: &RecordBatch,
        scratch: &mut Scratch,
    ) -> Result<Option<RecordBatch>> {
        // The last part of each session is the row the merge answers with; the parts before it are folded first.
        let mut entries: Vec<(&Bytes, &Bytes)> = Vec::new();
        let mut before: Vec<((usize, usize), Bounds)> = Vec::new();
        let mut last = Vec::with_capacity(sessions.len());
        for (_, session) in sessions {
            let mut at = None;
            for part in &session.parts {
                let place = match part {
                    Part::New(row) => (1, *row),
                    Part::Stored(stored) => {
                        entries.push((&stored.key, &stored.value));
                        (0, entries.len() - 1)
                    }
                };
                before.extend(at.replace((place, session.bounds)));
            }
            last.push(at.ok_or_else(|| internal("a session without parts"))?);
        }
        let held = new.get_array_memory_size();
        let Some(stored) = self.decode(&entries, held, scratch)? else {
            return Ok(None);
        };
        // The parts are copied once, with the session they became.
        let held = 2 * (held + stored.get_array_memory_size());
        if !scratch.hold(held) {
            return Ok(None);
        }
        let before = self.gather(&stored, new, &before)?;
        let last = self.gather(&stored, new, &last)?;
        let merged = (self.keyed).merge(&before, &last, &mut |total| scratch.hold(held + total))?;
        let Some(merged) = merged else {
            return Ok(None);
        };
        // The rows' bytes, about as large as the columns they come from.
        Ok(scratch
            .hold(held + 2 * merged.get_array_memory_size())
            .then_some(merged))
    }

    /// The state rows at `places`, each in `stored` (0) or `new` (1), with their session replaced.
    fn gather(
        &self,
        stored: &RecordBatch,
        new: &RecordBatch,
        places: &[((usize, usize), Bounds)],
    ) -> Result<RecordBatch> {
        let schema = self.keyed.state_schema();
        let rows: Vec<(usize, usize)> = places.iter().map(|(place, _)| *place).collect();
        let columns = (stored.columns().iter().zip(new.columns()).enumerate())
            .map(|(place, (stored, new))| {
                if place == self.spec.session {
                    let bounds = places.iter().map(|(_, bounds)| *bounds);
                    return window_column(schema.field(place).data_type(), bounds);
                }
                interleave(&[stored.as_ref(), new.as_ref()], &rows).map_err(|e| arrow_error(&e))
            })
            .collect::<Result<Vec<_>>>()?;
        let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
        RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options)
            .map_err(|e| arrow_error(&e))
    }

    /// The state rows of `entries`, over `held` bytes the step already holds; `None` when `scratch` was refused.
    fn decode(
        &self,
        entries: &[(&Bytes, &Bytes)],
        held: usize,
        scratch: &mut Scratch,
    ) -> Result<Option<RecordBatch>> {
        let schema = self.keyed.state_schema();
        let Some((first, _)) = entries.first() else {
            return Ok(Some(RecordBatch::new_empty(Arc::clone(schema))));
        };
        let bytes: usize = entries.iter().map(|(_, value)| value.len()).sum();
        if !scratch.hold(held + bytes) {
            return Ok(None);
        }
        let values = (entries.iter())
            .map(|(_, value)| state_row(value))
            .collect::<Result<Vec<_>>>()?;
        let columns = decode_rows(schema.fields(), &values).map_err(|e| {
            let group = key_group_of(first).map_or(0, KeyGroup::get);
            e.into_state_corrupt(self.spec.operator.0, &self.names[0], group)
        })?;
        let options = RecordBatchOptions::new().with_row_count(Some(entries.len()));
        let rows = RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options)
            .map_err(|e| corrupt(format!("stored sessions do not fit their schema: {e}")))?;
        Ok(scratch
            .hold(held + rows.get_array_memory_size())
            .then_some(rows))
    }

    /// The results of the sessions `entries`; `None` when `scratch` was refused.
    fn results(
        &self,
        entries: &[(&Bytes, &Bytes)],
        held: usize,
        scratch: &mut Scratch,
    ) -> Result<Option<Batch>> {
        let Some(states) = self.decode(entries, held, scratch)? else {
            return Ok(None);
        };
        let held = held + states.get_array_memory_size();
        let output = (self.keyed).finish(&states, &mut |total| scratch.hold(held + total))?;
        Ok(output.map(Batch::new))
    }

    /// What a barrier has to read.
    fn emission(&self, task: &Task) -> Result<Emission> {
        let mut spans = VecDeque::new();
        if self.spec.output == SessionOutput::Complete {
            for group in task.groups.clone() {
                let from = group_start(key_group(group)?);
                let to = after(&from)?;
                spans.push_back((from, to));
            }
            return Ok(Emission {
                spans,
                committed: true,
            });
        }
        let closed_us = task.watermark.for_eviction_us;
        // Without a new watermark only a session the epoch changed can be closed: the others were looked at before,
        // and what the epoch wrote is not committed yet.
        let committed = task.swept_us.is_none_or(|swept| swept < closed_us);
        let groups: Vec<u32> = if closed_us == i64::MIN {
            Vec::new()
        } else if committed {
            task.groups.clone().collect()
        } else {
            task.touched.iter().copied().collect()
        };
        for group in groups {
            spans.push_back(expired_buckets(key_group(group)?, closed_us));
        }
        Ok(Emission { spans, committed })
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut Task) -> Result<EmitStep> {
        if task.emission.is_none() {
            if task.cursor.is_some() || task.resume != 0 {
                return Err(internal(
                    "a barrier reached a session aggregate inside a batch",
                ));
            }
            if task.epoch != Some(frame.epoch) {
                return Err(internal(format!(
                    "a barrier of epoch {} reached a session aggregate in {:?}",
                    frame.epoch.0, task.epoch
                )));
            }
            task.emission = Some(self.emission(task)?);
        }
        if (task.emission.as_ref()).is_some_and(|emission| !emission.spans.is_empty()) {
            let step = match self.spec.output {
                SessionOutput::Append => self.close(task).await,
                SessionOutput::Complete => self.emit_all(task).await,
            };
            let held = task.scratch.release();
            return Ok(match step? {
                // The retry asks again for what was released here.
                EmitStep::NeedMemory { bytes } => EmitStep::NeedMemory {
                    bytes: held.saturating_add(bytes),
                },
                step => step,
            });
        }
        if frame.kind == BarrierKind::Checkpoint {
            let sessions = task.sessions.commit(frame.epoch).await?;
            let index = task.index.commit(frame.epoch).await?;
            self.end_epoch(task);
            return Ok(EmitStep::Done(Some(vec![sessions, index])));
        }
        self.end_epoch(task);
        Ok(EmitStep::Done(None))
    }

    fn end_epoch(&self, task: &mut Task) {
        task.emission = None;
        task.touched.clear();
        if self.spec.output == SessionOutput::Append {
            let closed_us = task.watermark.for_eviction_us;
            task.swept_us = Some(
                task.swept_us
                    .map_or(closed_us, |swept| swept.max(closed_us)),
            );
        }
        task.settle_memory();
    }

    /// Emits the next sessions of the whole state.
    async fn emit_all(&self, task: &mut Task) -> Result<EmitStep> {
        let wave = read_wave(&mut task.sessions, task.emission.as_ref()).await?;
        let taken = wave.entries.len().min(OUTPUT_ROWS);
        if taken == 0 {
            task.advance(wave, 0);
            return Ok(EmitStep::Continue);
        }
        let entries: Vec<(&Bytes, &Bytes)> = (wave.entries.iter().take(taken))
            .map(|(_, key, value)| (key, value))
            .collect();
        let bytes = entries
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum();
        let Some(batch) = self.results(&entries, bytes, &mut task.scratch)? else {
            return Ok(EmitStep::NeedMemory {
                bytes: task.scratch.refused,
            });
        };
        task.advance(wave, taken);
        Ok(EmitStep::Batch(batch))
    }

    /// Emits the next sessions the watermark closed, and deletes them.
    async fn close(&self, task: &mut Task) -> Result<EmitStep> {
        let wave = read_wave(&mut task.index, task.emission.as_ref()).await?;
        let mut closed: Vec<(Bytes, Bytes)> = Vec::new();
        let mut bytes = 0;
        let most = wave.entries.len().min(OUTPUT_ROWS);
        while closed.len() < most && bytes < STEP_BYTES {
            let next = wave.entries.iter().take(most).skip(closed.len());
            let wanted = next
                .take(CLOSING_ROWS)
                .map(|(_, key, _)| indexed_session(key))
                .collect::<Result<Vec<_>>>()?;
            for (key, value) in values(&mut task.sessions, wanted).await? {
                bytes += key.len() + value.len();
                closed.push((key, value));
            }
        }
        if closed.is_empty() {
            task.advance(wave, 0);
            return Ok(EmitStep::Continue);
        }
        let entries: Vec<(&Bytes, &Bytes)> =
            closed.iter().map(|(key, value)| (key, value)).collect();
        let Some(batch) = self.results(&entries, bytes, &mut task.scratch)? else {
            return Ok(EmitStep::NeedMemory {
                bytes: task.scratch.refused,
            });
        };
        let index = wave
            .entries
            .iter()
            .take(closed.len())
            .map(|(_, key, _)| key);
        let index: Vec<Bytes> = index.cloned().collect();
        let deletes = (closed.iter().map(|(key, _)| key).chain(&index))
            .map(|key| write_bytes(key, None))
            .sum();
        if task.memory.try_grow(deletes).is_err() {
            return Ok(EmitStep::NeedMemory { bytes: deletes });
        }
        for (key, _) in &closed {
            task.sessions.overlay.delete(key.clone());
        }
        for key in index {
            task.index.overlay.delete(key);
        }
        task.settle_memory();
        task.advance(wave, closed.len());
        Ok(EmitStep::Batch(batch))
    }
}

impl StreamStateOp for SessionAggregate {
    fn schema(&self) -> SchemaRef {
        Arc::clone(self.keyed.output_schema())
    }

    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async move { Ok(Box::new(self.start(ctx).await?) as LocalState) })
    }

    fn prefetch<'a>(
        &'a self,
        _input: u32,
        batch: &'a Batch,
        budget: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        Box::pin(async move { self.look_up(batch, budget, task_of(local)?).await })
    }

    fn process(
        &self,
        _input: u32,
        batch: &Batch,
        local: &mut LocalState,
    ) -> Result<OperatorOutput> {
        let task = task_of(local)?;
        let output = self.take(batch, task);
        let held = task.scratch.release();
        Ok(match output? {
            // The retry asks again for what was released here.
            OperatorOutput::NeedMemory { bytes } => OperatorOutput::NeedMemory {
                bytes: held.saturating_add(bytes),
            },
            output => output,
        })
    }

    fn emit<'a>(
        &'a self,
        trigger: &'a EmitTrigger,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<EmitStep>> {
        Box::pin(async move {
            let task = task_of(local)?;
            match trigger {
                EmitTrigger::EpochStart(epoch) => {
                    task.epoch = Some(epoch.epoch);
                    task.watermark = epoch.watermark;
                }
                EmitTrigger::Watermark(view) => task.watermark = *view,
                EmitTrigger::Barrier(frame) => return self.barrier(*frame, task).await,
                EmitTrigger::ProcessingTime { .. } => {}
            }
            Ok(EmitStep::Done(None))
        })
    }

    /// Nothing: the writes since the last checkpoint must stay readable, and are written out by the next one.
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }

    fn no_data_epoch(&self) -> NoDataEpoch {
        match self.spec.output {
            SessionOutput::Append => NoDataEpoch::OnWatermarkAdvance,
            SessionOutput::Complete => NoDataEpoch::Never,
        }
    }

    fn take_late(&self, local: &mut LocalState) -> Vec<LateRows> {
        task_of(local).map_or_else(|_| Vec::new(), |task| std::mem::take(&mut task.late))
    }
}

/// The scans of a prefetch.
struct Load {
    scans: Vec<Scan>,
}

/// One key's scan.
struct Scan {
    prefix: Bytes,
    from: Bytes,
    to: Bytes,
    /// A session that ends before this joins no row.
    first_end: i64,
}

impl Load {
    /// The scans of `keys`, each with what its rows span.
    fn plan(keys: &[(&Bytes, Option<Bounds>)]) -> Result<Self> {
        let scans = keys
            .iter()
            .map(|&(prefix, reach)| {
                let reach =
                    reach.ok_or_else(|| internal("a key of a session aggregate has no rows"))?;
                // A session that starts where the last row's window ends touches it.
                let to = match reach.end.checked_add(1) {
                    Some(end) => session_key(prefix, end),
                    None => after(prefix)?,
                };
                Ok(Scan {
                    prefix: prefix.clone(),
                    from: prefix.clone(),
                    to,
                    first_end: reach.start,
                })
            })
            .collect::<Result<_>>()?;
        Ok(Self { scans })
    }

    /// The sessions of the scans that a row may join, with their key's prefix, in key order for each key.
    async fn finish(mut self, table: &mut Table) -> Result<Vec<(Bytes, Stored)>> {
        let mut found = Vec::new();
        while !self.scans.is_empty() {
            let spans = self.scans.iter().map(|scan| (&scan.from, &scan.to));
            let chunks = scan(table, spans, true, LOAD_SLICE_BYTES).await?;
            let mut rest = Vec::new();
            for (scan, chunk) in self.scans.into_iter().zip(chunks) {
                for (key, value) in chunk.entries {
                    let stored = Stored::read(key, value)?;
                    if stored.bounds.end >= scan.first_end {
                        found.push((scan.prefix.clone(), stored));
                    }
                }
                if let Some(from) = chunk.next {
                    rest.push(Scan { from, ..scan });
                }
            }
            self.scans = rest;
        }
        Ok(found)
    }
}

/// Reads `spans` of `table` at once, each up to `budget` bytes. The scans start here and not in the future: a state
/// handle is not `Sync`, so the future must not hold it.
fn scan<'a>(
    table: &'a Table,
    spans: impl Iterator<Item = (&'a Bytes, &'a Bytes)>,
    committed: bool,
    budget: usize,
) -> BoxFuture<'a, Result<Vec<Chunk>>> {
    let reads: Vec<_> = spans
        .map(|(from, to)| {
            let span = Span {
                from,
                to,
                committed_from: if committed { from } else { to },
            };
            let handle = table.handle.as_ref();
            table.overlay.read(handle, LAST_COMMIT, span, budget)
        })
        .collect();
    Box::pin(try_join_all(reads))
}

/// Reads the first spans of `emission`, [`SCANS`] at a time, until they fill a batch: most key groups have little.
///
/// `&mut`, because a state handle is not `Sync`: a shared borrow held over the await would not be `Send`.
async fn read_wave(table: &mut Table, emission: Option<&Emission>) -> Result<Wave> {
    let emission =
        emission.ok_or_else(|| internal("a session aggregate emits outside a barrier"))?;
    let mut wave = Wave {
        entries: Vec::new(),
        rest: Vec::new(),
    };
    let mut bytes = 0;
    while wave.rest.len() < emission.spans.len()
        && wave.entries.len() < OUTPUT_ROWS
        && bytes < STEP_BYTES
    {
        let spans = emission.spans.iter().skip(wave.rest.len()).take(SCANS);
        let reads = spans.clone().map(|(from, to)| (from, to));
        let chunks = scan(table, reads, emission.committed, STEP_BYTES / SCANS).await?;
        for (chunk, (_, to)) in chunks.into_iter().zip(spans) {
            let place = wave.rest.len();
            bytes += chunk.read;
            let entries = chunk.entries.into_iter();
            (wave.entries).extend(entries.map(|(key, value)| (place, key, value)));
            wave.rest.push((chunk.next, to.clone()));
        }
    }
    Ok(wave)
}

/// The values of the sessions `wanted`, each a key and the end the index has for it, in their order.
///
/// `&mut`, because a state handle is not `Sync`: a shared borrow held over the await would not be `Send`.
async fn values(table: &mut Table, wanted: Vec<(Bytes, i64)>) -> Result<Vec<(Bytes, Bytes)>> {
    let committed: BTreeSet<&Bytes> = (wanted.iter().map(|(key, _)| key))
        .filter(|key| table.overlay.get(key).is_none())
        .collect();
    let refs: Vec<KeyRef<'_>> = committed.iter().map(|key| KeyRef(key)).collect();
    let read = if refs.is_empty() {
        Vec::new()
    } else {
        table.handle.multi_get(&refs, LAST_COMMIT).await?
    };
    if read.len() != refs.len() {
        return Err(internal(format!(
            "a state read of {} keys returned {} values",
            refs.len(),
            read.len()
        )));
    }
    let committed: BTreeMap<&Bytes, Option<Bytes>> = committed.into_iter().zip(read).collect();
    wanted
        .iter()
        .map(|(key, end)| {
            let value = match table.overlay.get(key) {
                Some(value) => value,
                None => committed.get(key).and_then(Option::as_ref),
            };
            let value = value.ok_or_else(|| corrupt("the session index names no session"))?;
            let stored = Stored::read(key.clone(), value.clone())?;
            if stored.bounds.end != *end {
                return Err(corrupt(
                    "the session index has another end than its session",
                ));
            }
            Ok((stored.key, stored.value))
        })
        .collect()
}

/// What a write costs; `None` is a delete.
fn write_bytes(key: &Bytes, value: Option<&Bytes>) -> usize {
    Overlay::entry_bytes(key, value.unwrap_or(&Bytes::new()))
}

fn write(overlay: &mut Overlay, writes: Vec<(Bytes, Option<Bytes>)>) {
    for (key, value) in writes {
        match value {
            Some(value) => overlay.put(key, value),
            None => overlay.delete(key),
        }
    }
}

fn filter(rows: &RecordBatch, keep: BooleanBuffer) -> Result<RecordBatch> {
    filter_record_batch(rows, &BooleanArray::new(keep, None)).map_err(|e| arrow_error(&e))
}

fn task_of(local: &mut LocalState) -> Result<&mut Task> {
    local
        .downcast_mut::<Task>()
        .ok_or_else(|| internal("a session aggregate was given another operator's state"))
}

fn key_group(group: u32) -> Result<KeyGroup> {
    KeyGroup::new(group).ok_or_else(|| internal(format!("{group} is not a key group")))
}

/// The first key after every key that starts with `prefix`.
fn after(prefix: &[u8]) -> Result<Bytes> {
    prefix_successor(prefix)
        .map(Bytes::from)
        .ok_or_else(|| internal("a state key without a successor"))
}

#[cfg(test)]
mod tests;
