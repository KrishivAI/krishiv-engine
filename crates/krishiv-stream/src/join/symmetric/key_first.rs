// SPDX-License-Identifier: Apache-2.0
//! The symmetric join for sides without a time bound on both ends: a one-sided bound, or none.
//!
//! A row reads its whole key on the other side, or the part above or below a time, so a side is stored key first
//! ([`KeyFirstSide`]). The rows of a batch probe one after another, and each slice stores its own rows whose probes are
//! done. Rows of a side with a lower bound are evicted at a barrier through the side's expiry index; the others stay
//! for ever. The late filter, the join of the pairs and the output are those of the bucketed layout.

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::physical::StreamJoinPredicates;
use krishiv_exec::rows::norm_key::check_state_key_len;
use krishiv_exec::rows::row_value::{ROW_VALUE_V1, encode_row_body};
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_memory::Reservation;
use krishiv_state::wide::{OverlaySpill, Row, WideKeyLimits};
use krishiv_state::{KeyGroup, KeyRef, StateHandle, put_schema_id};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, EpochId, WatermarkView};

use super::super::bounds::{JoinSide, SideBound};
use super::super::layout::{JoinMeta, KeyFirstMeta, NULL_TIME};
use super::input::InputRow;
use super::outer::preserves;
use super::{
    JoinCounters, LAST_COMMIT, Pairs, Pinned, SCAN_BYTES, SymmetricJoin, corrupt, groups, index,
    input_side, internal, other_bounds,
};
use crate::context::StreamTaskContext;
use crate::join_key_first::{KeyFirstExpiry, KeyFirstSide};
use crate::operator::{EmitStep, PrefetchStep};
use crate::released::ReleasedThrough;
use crate::state_layout::open_state;

const SIDES: [JoinSide; 2] = [JoinSide::Left, JoinSide::Right];
/// How many bytes one step of a barrier reads, about.
const STEP_BYTES: usize = 1 << 20;
/// How many expired keys the eviction takes from the index at once.
const EVICT_KEYS: usize = 256;
/// The most rows whose keys are loaded at once.
const LOAD_ROWS: usize = 256;
/// What a loaded key counts against a slice's budget when it is decided how many to load: the most a key keeps in its
/// header.
const HEADER_BYTES: usize = 4096;
/// The memory of a stored row beyond its key and its columns, and of a mark or delete beyond its key: about.
const ENTRY_BYTES: usize = 192;
/// The bytes of a stored row's key beyond the escaped join key: key group, slot, tag, time, `seq` and the marker's tag.
const ROW_KEY_BYTES: usize = 22;
/// The writes that make a spill run. The unit tests hold little, and are to read it back from runs.
const RUN_BYTES: usize = if cfg!(test) { 256 } else { 1 << 20 };

/// One task's state.
pub(super) struct KeyFirstTask {
    /// Left, then right.
    sides: [KeyFirstSide; 2],
    /// Both sides' rows, their expiry and the layout records.
    handle: Box<dyn StateHandle>,
    memory: Reservation,
    epoch: Option<EpochId>,
    pub(super) predicates: StreamJoinPredicates,
    watermark: WatermarkView,
    cursor: Option<Cursor>,
    /// The place in [`SIDES`] of the side the barrier under way evicts from.
    evicting: usize,
    counters: JoinCounters,
    released: ReleasedThrough,
    /// Whether the epoch's writes can go to disk.
    spills: bool,
    /// The `seq` of the epoch's first left row of each key, for a left semi join whose right side expires: a right row
    /// that is not stored matches the rows below it only.
    first_seq: HashMap<(KeyGroup, Bytes), u64>,
    /// The memory of `first_seq`.
    first_seq_bytes: usize,
}

/// How far the current batch got.
struct Cursor {
    pairs: Pairs,
    /// The stored row of each of the pinned pairs.
    stored: Vec<Row>,
    /// The row that probes; those before it are done.
    at: usize,
    /// Where its probe goes on.
    next: Option<Bytes>,
    /// The rows before it are stored on their own side.
    stored_to: usize,
    /// The keys of the rows before it are loaded on both sides.
    loaded: usize,
    /// What the slice's reads cost so far, against its budget.
    work: usize,
}

pub(super) fn task_of(local: &mut LocalState) -> Result<&mut KeyFirstTask> {
    local
        .downcast_mut::<KeyFirstTask>()
        .ok_or_else(|| internal("a stream join was given another operator's state"))
}

/// The keys of `rows`.
fn keys(rows: &[InputRow]) -> Vec<(KeyGroup, &[u8])> {
    rows.iter()
        .map(|row| (row.group, row.key.as_slice()))
        .collect()
}

/// The bytes `key` takes in a stored row's key, as [`push_escaped`](krishiv_state::wide::encode::push_escaped) writes it: one
/// more for each zero byte, and two behind it.
fn escaped_len(key: &[u8]) -> usize {
    key.len() + key.iter().filter(|&&byte| byte == 0).count() + 2
}

/// What tells a stored row from every other one: its key group, join key, time and `seq`.
fn row_id(row: &InputRow, stored: &Row) -> Bytes {
    let mut id = Vec::with_capacity(row.key.len() + ROW_KEY_BYTES);
    id.extend_from_slice(&row.group.get().to_be_bytes());
    id.extend_from_slice(&row.key);
    id.extend_from_slice(stored.full_sort());
    id.extend_from_slice(&stored.seq.to_be_bytes());
    Bytes::from(id)
}

impl KeyFirstTask {
    pub(super) fn counters(&self) -> JoinCounters {
        self.counters
    }

    pub(super) fn set_watermark(&mut self, watermark: WatermarkView) {
        self.watermark = watermark;
    }

    pub(super) fn begin(&mut self, epoch: &EpochContext) {
        self.epoch = Some(epoch.epoch);
        self.watermark = epoch.watermark;
        self.first_seq.clear();
        self.first_seq_bytes = 0;
    }

    /// How many rows a side holds under `keys`, all the keys its input had.
    #[cfg(test)]
    pub(super) async fn rows_of(
        &mut self,
        side: JoinSide,
        keys: impl Iterator<Item = (KeyGroup, &[u8])>,
    ) -> Result<usize> {
        let state = &mut self.sides[index(side)];
        let mut rows = 0;
        for (group, key) in keys {
            let handle = self.handle.as_ref();
            state.load(handle, &[(group, key)]).await?;
            let read = state.probe(handle, group, key, (None, None), None, usize::MAX);
            rows += read.await?.0.len();
        }
        Ok(rows)
    }

    /// The memory the task has reserved.
    #[cfg(test)]
    pub(super) fn reserved(&self) -> usize {
        self.memory.size()
    }

    fn held(&self) -> usize {
        let sides: usize = self.sides.iter().map(KeyFirstSide::memory_bytes).sum();
        sides + self.first_seq_bytes
    }

    /// Reserves what the state holds and `added` bytes more.
    ///
    /// # Errors
    /// The bytes that are missing.
    fn reserve(&mut self, added: usize) -> std::result::Result<(), usize> {
        let missing = (self.held() + added).saturating_sub(self.memory.size());
        self.memory.try_grow(missing).map_err(|_| missing)
    }

    /// Fits the reservation to what is held. What an estimate fell short of and the pool does not have is asked for by
    /// the next [`KeyFirstTask::reserve`].
    fn settle_memory(&mut self) {
        let held = self.held();
        let size = self.memory.size();
        if held > size {
            let _ = self.memory.try_grow(held - size);
        } else {
            self.memory.shrink(size - held);
        }
    }

    /// Moves the epoch's writes to disk, and returns the bytes freed.
    pub(super) async fn spill(&mut self) -> Result<usize> {
        if !self.spills {
            return Ok(0);
        }
        let before = self.held();
        for side in &mut self.sides {
            side.spill(self.handle.as_mut()).await?;
        }
        self.handle.flush().await?;
        if let Some(cursor) = &self.cursor {
            // The slice under way goes on without another prefetch.
            let rows = cursor.pairs.rows.get(cursor.stored_to..cursor.loaded);
            let keys = keys(rows.unwrap_or_default());
            for side in &mut self.sides {
                side.load(self.handle.as_ref(), &keys).await?;
            }
        }
        self.settle_memory();
        Ok(before.saturating_sub(self.held()))
    }
}

impl SymmetricJoin {
    fn key_first_meta(&self, side: JoinSide) -> KeyFirstMeta {
        KeyFirstMeta {
            expiry_us: self.expiry_offset(side),
            matched: self.matched_rows(side),
        }
    }

    pub(super) async fn start_key_first(&self, ctx: &StreamTaskContext) -> Result<KeyFirstTask> {
        let owned = groups(&ctx.key_groups)?;
        let spec = &self.spec;
        let mut handle = open_state(
            spec.backend.as_ref(),
            ctx,
            spec.operator,
            &spec.layout,
            spec.restore.as_ref(),
        )
        .await?;
        for side in SIDES {
            self.check_key_first_meta(&owned, side, handle.as_mut())
                .await?;
        }
        let spill = self.spec.spill.clone().map(|scope| {
            let (exec, blocking) = (Arc::clone(&ctx.exec), ctx.exec.blocking());
            let runtime = ctx.exec.executor().compute_handle().clone();
            OverlaySpill::new(
                scope,
                RUN_BYTES,
                move || exec.consumer().reservation(),
                move |work| {
                    let blocking = blocking.clone();
                    runtime.spawn(async move {
                        // Work that did not run is dropped, which its caller sees.
                        let _ = blocking
                            .run(move || {
                                work();
                                Ok(())
                            })
                            .await;
                    });
                },
            )
        });
        Ok(KeyFirstTask {
            sides: SIDES.map(|side| self.start_key_first_side(ctx, side, spill.clone())),
            handle,
            memory: ctx.exec.consumer().reservation(),
            epoch: None,
            predicates: self.predicates(),
            watermark: WatermarkView {
                for_late_events_us: i64::MIN,
                for_eviction_us: i64::MIN,
            },
            cursor: None,
            evicting: 0,
            counters: JoinCounters::default(),
            released: ctx.released.clone(),
            spills: spill.is_some(),
            first_seq: HashMap::new(),
            first_seq_bytes: 0,
        })
    }

    fn start_key_first_side(
        &self,
        ctx: &StreamTaskContext,
        side: JoinSide,
        spill: Option<OverlaySpill>,
    ) -> KeyFirstSide {
        let place = self.expiry[index(side)];
        let expiry = (place.zip(self.expiry_offset(side))).map(|(place, offset)| KeyFirstExpiry {
            slot: place.slot,
            groups: ctx.key_groups.clone(),
            offset,
        });
        let preserved = preserves(self.spec.join_type, side);
        let limits = WideKeyLimits::default();
        let rows = self.rows[index(side)].slot;
        KeyFirstSide::new(rows, expiry, preserved, limits, spill)
    }

    /// Writes the layout records of new state, or checks those of the state the run goes on from.
    async fn check_key_first_meta(
        &self,
        owned: &[KeyGroup],
        side: JoinSide,
        store: &mut dyn StateHandle,
    ) -> Result<()> {
        let new = self.key_first_meta(side);
        let slot = self.meta.slot;
        if (self.spec.restore.as_ref()).is_none_or(|r| r.snapshots.is_empty()) {
            for &group in owned {
                store.put(JoinMeta::key(group, slot, side), new.encode());
            }
            return Ok(());
        }
        let keys: Vec<Bytes> = owned
            .iter()
            .map(|&g| JoinMeta::key(g, slot, side))
            .collect();
        let keys: Vec<KeyRef<'_>> = keys.iter().map(|k| KeyRef(k)).collect();
        let found = store.multi_get(&keys, LAST_COMMIT).await?;
        for (&group, value) in owned.iter().zip(found) {
            let value = value.as_deref();
            let Some(stored) = value.and_then(KeyFirstMeta::decode) else {
                if value.and_then(JoinMeta::decode).is_some() {
                    return Err(other_bounds());
                }
                return Err(corrupt(format!(
                    "the join's layout record of key group {group:?} is missing or unreadable"
                )));
            };
            // The rows carry the watermark they expire at.
            if stored.expiry_us != new.expiry_us {
                return Err(other_bounds());
            }
            if !new.matched.goes_on_from(stored.matched) {
                return Err(super::other_type(side));
            }
            if stored != new {
                store.put(JoinMeta::key(group, slot, side), new.encode());
            }
        }
        Ok(())
    }

    /// The event times of the other side's rows that `row` reads, or `None` when it reads none.
    fn probe_times(&self, side: JoinSide, row: &InputRow) -> Option<(Option<i64>, Option<i64>)> {
        let bound = self.spec.bounds.side(side.other());
        if matches!(bound, SideBound::None) {
            return Some((None, None));
        }
        if row.event_us == NULL_TIME {
            // A NULL time meets no condition.
            return None;
        }
        let (from, to) = bound.probe_range(row.event_us)?;
        let to = to.min(NULL_TIME - 1);
        (from <= to).then_some((Some(from), Some(to)))
    }

    pub(super) async fn read_key_first(
        &self,
        input: u32,
        batch: &Batch,
        budget: usize,
        task: &mut KeyFirstTask,
    ) -> Result<PrefetchStep> {
        let side = input_side(input, batch, task.epoch)?;
        let mut cursor = match task.cursor.take() {
            Some(cursor) if cursor.pairs.side == side => cursor,
            Some(_) => return Err(internal("a stream join's batch changed between slices")),
            None => Cursor {
                pairs: self.pairs(
                    side,
                    batch.data(),
                    &task.predicates,
                    &task.watermark,
                    &mut task.counters,
                )?,
                stored: Vec::new(),
                at: 0,
                next: None,
                stored_to: 0,
                loaded: 0,
                work: 0,
            },
        };
        let step = self.fill_key_first(&mut cursor, budget, task).await;
        task.cursor = Some(cursor);
        step
    }

    async fn fill_key_first(
        &self,
        cursor: &mut Cursor,
        budget: usize,
        task: &mut KeyFirstTask,
    ) -> Result<PrefetchStep> {
        let side = cursor.pairs.side;
        let (own, other) = (index(side), index(side.other()));
        let unstored = self.unstored_us(&task.watermark, side);
        while let Some(row) = cursor.pairs.rows.get(cursor.at) {
            if cursor.work >= budget.max(1) {
                return Ok(PrefetchStep::More);
            }
            let left = budget.saturating_sub(cursor.work);
            if cursor.at >= cursor.loaded {
                let end = cursor.at + (left / HEADER_BYTES).clamp(1, LOAD_ROWS);
                let end = end.min(cursor.pairs.rows.len());
                let rows = cursor.pairs.rows.get(cursor.at..end).unwrap_or_default();
                let keys = keys(rows);
                let handle = task.handle.as_ref();
                task.sides[other].load(handle, &keys).await?;
                task.sides[own].load(handle, &keys).await?;
                cursor.loaded = end;
            }
            let Some(times) = self.probe_times(side, row) else {
                cursor.at += 1;
                continue;
            };
            let (handle, from) = (task.handle.as_ref(), cursor.next.take());
            let read = task.sides[other].probe(handle, row.group, &row.key, times, from, left);
            let (rows, next) = read.await?;
            // Such a row matches the other side's rows of earlier epochs only: see `unstored_us`.
            let below = if unstored.is_some_and(|expired| row.event_us <= expired) {
                let key = (row.group, Bytes::copy_from_slice(&row.key));
                task.first_seq.get(&key).copied()
            } else {
                None
            };
            let counters = &mut task.counters.sides[own];
            counters.scans += 1;
            counters.probed_rows += rows.len() as u64;
            cursor.work = cursor.work.saturating_add(SCAN_BYTES);
            for stored in rows {
                let size = usize::try_from(stored.size()).unwrap_or(usize::MAX);
                cursor.work = cursor.work.saturating_add(size);
                if below.is_some_and(|first| stored.seq >= first) {
                    continue;
                }
                cursor.pairs.pinned.push(Pinned {
                    at: cursor.at,
                    key: row_id(row, &stored),
                    value: stored.value.payload.clone(),
                    marked: stored.value.matched,
                });
                cursor.stored.push(stored);
            }
            cursor.next = next;
            if cursor.next.is_none() {
                cursor.at += 1;
            }
        }
        Ok(PrefetchStep::Ready)
    }

    /// The rows `rows` of the batch that go into their own side's state, with their columns encoded.
    fn new_rows(
        &self,
        batch: &Batch,
        pairs: &Pairs,
        rows: Range<usize>,
        matched: &[bool],
        unstored: Option<i64>,
    ) -> Result<Vec<(usize, Bytes)>> {
        let name = self.state_name(pairs.side);
        let mut new = Vec::with_capacity(rows.len());
        for at in rows {
            let (Some(row), Some(&matched)) = (pairs.rows.get(at), matched.get(at)) else {
                return Err(internal("a stream join stores a row it does not have"));
            };
            if matched && self.returned_at_match(pairs.side)
                || unstored.is_some_and(|expired| row.event_us <= expired)
            {
                continue;
            }
            let key_len = escaped_len(&row.key) + ROW_KEY_BYTES;
            check_state_key_len(key_len, self.spec.operator.0, &name)?;
            let mut value = vec![ROW_VALUE_V1];
            put_schema_id(self.rows[index(pairs.side)].value_schema, &mut value);
            encode_row_body(batch.data().columns(), row.row as usize, &mut value)
                .map_err(|e| internal(format!("a join row cannot be stored: {e}")))?;
            new.push((at, Bytes::from(value)));
        }
        Ok(new)
    }

    pub(super) fn process_key_first(
        &self,
        input: u32,
        batch: &Batch,
        task: &mut KeyFirstTask,
    ) -> Result<OperatorOutput> {
        // Taken for the step, so that the state can change next to it; every return but an error puts it back.
        let Some(mut cursor) = task.cursor.take() else {
            return Err(internal("a stream join's batch was not prefetched"));
        };
        let pairs = &cursor.pairs;
        let side = pairs.side;
        if side.input() != input {
            return Err(internal("a stream join's batch changed between slices"));
        }
        let own = index(side);
        let last = cursor.at >= pairs.rows.len();
        let joined = self.join(batch.data(), pairs, task.predicates.residual.as_ref())?;
        let matched = pairs.matched_with(&joined.matched);
        let done = cursor.stored_to..cursor.at;
        let unstored = self.unstored_us(&task.watermark, side);
        let new = self.new_rows(batch, pairs, done.clone(), &matched, unstored)?;
        let mut output = joined.output;
        if last {
            output = self.with_rejected(output, batch.data(), pairs)?;
        }

        let key_len = |at: usize| pairs.rows.get(at).map_or(0, |row| row.key.len());
        let new_bytes = |(at, value): &(usize, Bytes)| 2 * key_len(*at) + value.len() + ENTRY_BYTES;
        let added = new.iter().map(new_bytes).sum::<usize>()
            + (joined.other.keys().map(|key| 2 * key.len() + ENTRY_BYTES)).sum::<usize>();
        if let Err(bytes) = task.reserve(added) {
            task.cursor = Some(cursor);
            return Ok(OperatorOutput::NeedMemory { bytes });
        }

        let deletes = self.returned_at_match(side.other());
        for &pair in joined.other.values() {
            let row = pairs.pinned_row(pair)?;
            let stored = (cursor.stored.get(pair))
                .ok_or_else(|| internal("a stream join pinned a pair of no stored row"))?;
            let (state, handle) = (&mut task.sides[index(side.other())], task.handle.as_mut());
            if deletes {
                state.delete(handle, row.group, &row.key, stored)?;
            } else {
                state.mark_matched(handle, row.group, &row.key, stored)?;
            }
        }
        let first_seqs = self.returned_at_match(side) && self.expires(side.other());
        for (at, value) in new {
            let (Some(row), Some(&matched)) = (pairs.rows.get(at), matched.get(at)) else {
                return Err(internal("a stream join stores a row it does not have"));
            };
            let state = &mut task.sides[own];
            if first_seqs {
                let key = (row.group, Bytes::copy_from_slice(&row.key));
                if !task.first_seq.contains_key(&key) {
                    task.first_seq_bytes += row.key.len() + size_of::<((KeyGroup, Bytes), u64)>();
                    let seq = state.next_seq(row.group, &row.key)?;
                    task.first_seq.insert(key, seq);
                }
            }
            let handle = task.handle.as_mut();
            state.store(handle, row.group, &row.key, row.event_us, value, matched)?;
        }
        let counters = &mut task.counters.sides[own];
        counters.stored_rows += self.kept_rows(pairs, done, &matched, &task.watermark);
        if last {
            counters.null_rows += pairs.rejected.len() as u64;
        } else {
            cursor.stored_to = cursor.at;
            cursor.pairs.pinned.clear();
            cursor.stored.clear();
            cursor.work = 0;
            if self.returned_at_match(side) && matched.get(cursor.at) == Some(&true) {
                // A returned row reads no further.
                cursor.next = None;
                cursor.at += 1;
            }
            cursor.pairs.matched = matched;
            task.cursor = Some(cursor);
        }
        task.settle_memory();
        Ok(OperatorOutput::NeedMoreInput(output.map(Batch::new)))
    }

    /// The barrier's next step over the rows it evicts; `None` once they are gone.
    async fn evict_key_first(&self, task: &mut KeyFirstTask) -> Result<Option<EmitStep>> {
        let watermark = task.watermark.for_eviction_us;
        if watermark == i64::MIN {
            // Nothing is older than the first watermark.
            return Ok(None);
        }
        let mut rows: Vec<Bytes> = Vec::new();
        let mut read = 0;
        while let Some(&side) = SIDES.get(task.evicting) {
            if read >= STEP_BYTES {
                break;
            }
            if let Err(bytes) = task.reserve(0) {
                if rows.is_empty() {
                    return Ok(Some(EmitStep::NeedMemory { bytes }));
                }
                break;
            }
            let state = &mut task.sides[index(side)];
            let (handle, budget) = (task.handle.as_mut(), STEP_BYTES - read);
            let step = state.evict_step(handle, watermark, EVICT_KEYS, budget);
            let Some(step) = step.await? else {
                if !rows.is_empty() {
                    // A batch has rows of one side. The next step finds this one done and goes on.
                    break;
                }
                task.evicting += 1;
                continue;
            };
            let counters = &mut task.counters.sides[index(side)];
            counters.eviction_scanned_rows += step.scanned;
            counters.null_rows += step.rows.len() as u64;
            read += SCAN_BYTES;
            for row in step.rows {
                read += row.value.payload.len();
                rows.push(row.value.payload);
            }
        }
        task.settle_memory();
        let Some(&side) = SIDES.get(task.evicting) else {
            return Ok(None);
        };
        if rows.is_empty() {
            return Ok(Some(EmitStep::Continue));
        }
        let own = self.stored_rows(side, self.rows[index(side)], rows.iter())?;
        let batch = self.null_extended(side, own, rows.len())?;
        Ok(Some(EmitStep::Batch(Batch::new(batch))))
    }

    pub(super) async fn barrier_key_first(
        &self,
        frame: BarrierFrame,
        task: &mut KeyFirstTask,
    ) -> Result<EmitStep> {
        super::check_barrier(frame, task.epoch, task.cursor.is_some())?;
        if let Some(step) = self.evict_key_first(task).await? {
            return Ok(step);
        }
        task.evicting = 0;
        if frame.kind == BarrierKind::EpochOnly {
            for side in &mut task.sides {
                side.unload_headers(task.handle.as_mut());
            }
            task.settle_memory();
            return Ok(EmitStep::Done(None));
        }
        for side in &mut task.sides {
            side.barrier(task.handle.as_mut()).await?;
        }
        let commit = task.released.commit(task.handle.as_mut(), frame.epoch);
        let snapshot = commit.await?;
        for side in &mut task.sides {
            side.committed();
        }
        task.settle_memory();
        Ok(EmitStep::Done(Some(vec![snapshot])))
    }
}
