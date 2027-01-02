// SPDX-License-Identifier: Apache-2.0
//! The symmetric stream-stream join (S13): each side's rows are stored and probed by the other side's rows.
//!
//! A batch goes through late filter, one-sided predicate and key, reads the other side's stored rows in budgeted slices,
//! and is stored on its own side after its last slice, so a pair that arrives in one epoch meets once whatever the
//! order. Writes wait in an [`Overlay`] until the next checkpoint barrier; every barrier drops the state the watermark
//! passed. An outer join returns its unmatched rows as they are evicted (`outer`); a left semi join returns a left row
//! at its first match and keeps it no longer. Built for joins whose state is laid out by time buckets.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array};
use arrow_schema::{FieldRef, Schema, SchemaRef};
use bytes::Bytes;
use futures::future::{BoxFuture, try_join_all};
use krishiv_common::error::{
    CannotLoadStateStoreUncategorized, InternalError, KrishivError, KrishivUnsupportedFeature,
};
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::physical::{StreamJoinConditions, StreamJoinPredicates, StreamJoinType};
use krishiv_exec::rows::norm_key::{NormKeyEncoder, check_state_key_len};
use krishiv_exec::rows::row_value::{ROW_VALUE_V1, decode_row_bodies, encode_row_body};
use krishiv_exec::{LocalState, OperatorOutput, Predicate, Result};
use krishiv_memory::Reservation;
use krishiv_state::{
    KeyGroup, KeyRef, StateBackend, StateHandle, StateOperatorId, put_schema_id, take_schema_id,
};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, EpochId, NoDataEpoch, WatermarkView};

use super::bounds::{JoinSide, JoinStateBounds, SideBound, state_watermark};
use super::layout::{Buckets, JoinMeta, MatchedRows, NULL_TIME, RowKey, marker_key, probe_scan};
use super::overlay::{Overlay, Span};
use crate::context::StreamTaskContext;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::released::ReleasedThrough;
use crate::state_layout::{OperatorLayout, RestoreFrom, StatePlace, open_state};

mod input;
mod outer;
mod restored;

use input::{Input, InputRow};
pub use input::{JoinKeyPart, JoinSideSpec, NullTime, SideTime};
use outer::{Eviction, preserves};

/// Reads see the newest committed epoch; what came after it is in the overlay.
const LAST_COMMIT: EpochId = EpochId(u64::MAX);
/// The state that holds a [`JoinMeta`] per side and key group.
pub(crate) const META: &str = "join_meta";

/// The state that holds the rows of `side`, whose keys `encoder` writes.
pub(crate) fn rows_state(encoder: &NormKeyEncoder, side: JoinSide) -> String {
    encoder.state_name(match side {
        JoinSide::Left => "left_rows",
        JoinSide::Right => "right_rows",
    })
}

/// The columns of a pair: the left ones, then the right ones, nullable where the join returns the other side's rows
/// without a match.
fn joined_schema(join: StreamJoinType, left: &SchemaRef, right: &SchemaRef) -> SchemaRef {
    let sides = [(JoinSide::Left, left), (JoinSide::Right, right)];
    let fields = sides.into_iter().flat_map(|(side, schema)| {
        let nulls = preserves(join, side.other());
        schema.fields().iter().map(move |field| {
            if nulls && !field.is_nullable() {
                Arc::new(field.as_ref().clone().with_nullable(true))
            } else {
                Arc::clone(field)
            }
        })
    });
    Arc::new(Schema::new(fields.collect::<Vec<FieldRef>>()))
}

/// The columns a join of `left` and `right` returns.
pub(crate) fn output_schema(
    join: StreamJoinType,
    left: &SchemaRef,
    right: &SchemaRef,
) -> SchemaRef {
    match join {
        StreamJoinType::LeftSemi => Arc::clone(left),
        _ => joined_schema(join, left, right),
    }
}

/// What a [`SymmetricJoin`] joins and where it keeps its rows.
#[derive(Debug)]
pub struct SymmetricJoinSpec {
    /// The operator's id in the checkpoint.
    pub operator: StateOperatorId,
    /// Which rows the join returns.
    pub join_type: StreamJoinType,
    /// The left input.
    pub left: JoinSideSpec,
    /// The right input.
    pub right: JoinSideSpec,
    /// How long each side's rows are kept and which of them a row of the other side reads.
    pub bounds: JoinStateBounds,
    /// The conditions over both sides that keys and time bounds do not cover, over the left columns, then the
    /// right ones.
    pub residual: Option<Arc<dyn Predicate>>,
    /// The conditions to compile for each epoch, in place of [`Self::residual`] and the sides' predicates.
    pub conditions: Option<StreamJoinConditions>,
    /// The bucket width for new state, microseconds; the interval's quarter when unset.
    pub bucket_us: Option<i64>,
    /// Where the state lives.
    pub backend: Arc<dyn StateBackend>,
    /// The places of the join's states ([`SymmetricJoin::state_names`]).
    pub layout: OperatorLayout,
    /// The snapshots to start from; none for a first start.
    pub restore: Option<RestoreFrom>,
}

/// The stream-stream join operator.
#[derive(Debug)]
pub struct SymmetricJoin {
    spec: SymmetricJoinSpec,
    schema: SchemaRef,
    /// The columns of a pair: the output's, except that a left semi join returns only the left ones.
    joined: SchemaRef,
    encoder: NormKeyEncoder,
    buckets: Buckets,
    /// Where the layout records are.
    meta: StatePlace,
    /// Where each side's rows are: left, then right.
    rows: [StatePlace; 2],
}

/// What one task's join did since it started: plain numbers that the driver reads and adds up.
///
/// How many rows are removed is not among them: eviction drops whole buckets without reading them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct JoinCounters {
    /// Left, then right.
    pub sides: [SideCounters; 2],
}

/// [`JoinCounters`] of one side's input.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SideCounters {
    /// Rows at or below the late-event watermark, dropped (Spark's `numRowsDroppedByWatermark`).
    pub late_rows: u64,
    /// Rows put into this side's state (Spark's `numRowsUpdated`). A right row that the batch's own state watermark has
    /// already passed is not counted, as Spark does not store it. A left semi join does not store it either; the other
    /// joins hold it until the barrier, because its match may arrive later in the epoch.
    pub stored_rows: u64,
    /// Reads of the other side's state for this side's rows. One bucket takes several when the budget splits it.
    pub scans: u64,
    /// Rows those reads returned, before the rest of the join condition.
    pub probed_rows: u64,
    /// This side's rows returned with NULLs for the other side.
    pub null_rows: u64,
    /// This side's stored rows that barriers read to find the unmatched ones: none unless the join preserves the side.
    pub eviction_scanned_rows: u64,
}

/// One task's state.
struct JoinTask {
    /// Left, then right.
    sides: [SideState; 2],
    /// Both sides' rows and the layout records.
    handle: Box<dyn StateHandle>,
    memory: Reservation,
    epoch: Option<EpochId>,
    /// The first epoch of this run: rows of earlier ones come from the checkpoint.
    first: Option<EpochId>,
    predicates: StreamJoinPredicates,
    watermark: WatermarkView,
    cursor: Option<Cursor>,
    /// The barrier under way.
    eviction: Option<Eviction>,
    counters: JoinCounters,
    /// The epoch through which the checkpoints are gone: every commit goes through it.
    released: ReleasedThrough,
}

struct SideState {
    place: StatePlace,
    overlay: Overlay,
    /// By key group.
    meta: BTreeMap<KeyGroup, JoinMeta>,
    /// The `evicted_us` of each group's record at the start. The checkpoint's rows at or below it are gone for the run
    /// that wrote it, and for this one whatever its interval, though the bucket the bound fell into still holds them.
    /// It says nothing of the rows of this run: where this run evicts less, its first barrier deletes those old rows,
    /// takes the group from here and goes on with its own bound (`restored`).
    restored_us: BTreeMap<KeyGroup, i64>,
    /// Where the deletion of the old rows goes on in its group; `None` at a group's start.
    restored_from: Option<Bytes>,
    /// The groups whose `evicted_us` moved since the last checkpoint, which deletes their rows and stores the record.
    moved: BTreeSet<KeyGroup>,
    /// The groups the overlay may hold rows of.
    held: BTreeSet<KeyGroup>,
    /// Rows stored in this epoch, by key group: the tail of a row's key.
    stored: HashMap<KeyGroup, u32>,
}

/// What a read of the other side's state counts against a slice's budget beyond the bytes it reads, so a row whose
/// buckets are all empty takes several slices too.
const SCAN_BYTES: usize = 256;

/// The most reads of the other side's state in flight at once. Most of a read of a remote store is waiting.
const PROBE_CONCURRENCY: usize = 16;

/// The least budget a read gets when several run at once. What does not fit a share is read again alone, so a slice with
/// little budget left reads one range at a time.
const PROBE_SHARE: usize = 4 << 10;

/// How far the current batch got.
struct Cursor {
    side: JoinSide,
    rows: Vec<InputRow>,
    /// The row that probes.
    at: usize,
    /// The buckets the row has yet to read; `None` before its first.
    buckets: Option<Box<dyn Iterator<Item = i64> + Send>>,
    /// The scans to do next, in the order of the rows and their buckets: either ones that no read has begun, or the
    /// rests of ones that did not fit their share of the budget.
    scans: VecDeque<Probe>,
    /// The pairs to join next, in the order of the rows and then of the stored keys once the slice is read.
    pinned: Vec<Pinned>,
    /// What the slice's reads cost so far, against its budget: the bytes read, and [`SCAN_BYTES`] for each read.
    work: usize,
    /// Which rows had a match in an earlier slice.
    matched: Vec<bool>,
    /// Rows of the batch to return without a match.
    rejected: Vec<u32>,
}

/// A range of the other side's state that a row of the batch reads.
struct Probe {
    /// The place in [`Cursor::rows`].
    at: usize,
    from: Bytes,
    to: Bytes,
    bucket: i64,
    /// Whether this is the rest of a range whose first part was read.
    rest: bool,
}

/// A row of the batch and a stored row of the other side.
struct Pinned {
    /// The place in [`Cursor::rows`].
    at: usize,
    key: Bytes,
    value: Bytes,
    /// Whether the stored row had a match before.
    marked: bool,
}

/// What a slice's pairs come to; nothing is changed yet.
#[derive(Default)]
struct Joined {
    output: Option<RecordBatch>,
    /// Places in [`Cursor::rows`] that found a match.
    matched: Vec<usize>,
    /// Entries of the other side to change, with their key group: markers to put, or a left semi join's rows to delete.
    other: BTreeMap<Bytes, KeyGroup>,
}

pub(super) fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

/// The refusal of a join whose state has no bound on both ends.
pub(super) fn unbounded() -> KrishivError {
    KrishivUnsupportedFeature {
        feature: "a stream join without a time bound on both ends".to_owned(),
    }
    .into()
}

fn corrupt(message: String) -> KrishivError {
    KrishivError::from(CannotLoadStateStoreUncategorized {}).with_cause(internal(message))
}

fn index(side: JoinSide) -> usize {
    match side {
        JoinSide::Left => 0,
        JoinSide::Right => 1,
    }
}

fn task_of(local: &mut LocalState) -> Result<&mut JoinTask> {
    local
        .downcast_mut::<JoinTask>()
        .ok_or_else(|| internal("a stream join was given another operator's state"))
}

fn groups(range: &Range<u32>) -> Result<Vec<KeyGroup>> {
    range
        .clone()
        .map(|g| KeyGroup::new(g).ok_or_else(|| internal(format!("key group {g} does not exist"))))
        .collect()
}

/// The layout records' state, then the left and the right rows'.
fn names_of(encoder: &NormKeyEncoder) -> [String; 3] {
    [
        META.to_owned(),
        rows_state(encoder, JoinSide::Left),
        rows_state(encoder, JoinSide::Right),
    ]
}

/// State entries to store, and the rows each key group has stored in the epoch with them.
type NewEntries = (Vec<(Bytes, Bytes)>, HashMap<KeyGroup, u32>);

impl SymmetricJoin {
    /// Checks the spec and builds the operator.
    ///
    /// # Errors
    /// An internal error when the sides do not fit together. `KRISHIV_UNSUPPORTED_FEATURE` when the join has no time bound
    /// on both ends: it needs a state layout that is not built.
    pub fn new(spec: SymmetricJoinSpec) -> Result<Self> {
        let types = spec.left.key_types();
        if types != spec.right.key_types() {
            return Err(internal("the join keys of the two sides differ in type"));
        }
        spec.left.check()?;
        spec.right.check()?;
        let buckets = match (&spec.bounds.left, &spec.bounds.right) {
            (SideBound::KeyWatermark { .. }, SideBound::KeyWatermark { .. }) => {
                match (&spec.left.time, &spec.right.time) {
                    (Some(l), Some(r)) if l.window && r.window => Buckets::WindowEnd,
                    (Some(l), Some(r)) if !l.window && !r.window => {
                        width(spec.bucket_us, Buckets::for_interval(0))?
                    }
                    _ => {
                        return Err(internal(
                            "a join on a watermarked key needs that key's time on both sides",
                        ));
                    }
                }
            }
            (SideBound::Interval { lower, upper }, SideBound::Interval { .. }) => {
                // A probe reads rows that a barrier evicted but left in their bucket, and trusts that only a late row
                // could match them. So both sides must have a watermark, without which Spark derives no such bound.
                if ![&spec.left, &spec.right]
                    .iter()
                    .all(|side| side.time.as_ref().is_some_and(|time| time.late))
                {
                    return Err(internal(
                        "a stream join over a time interval needs a watermark on both sides",
                    ));
                }
                let interval = upper.offset_us.saturating_sub(lower.offset_us);
                width(spec.bucket_us, Buckets::for_interval(interval))?
            }
            _ => return Err(unbounded()),
        };
        let encoder = NormKeyEncoder::new(&types)?;
        let [meta, left_rows, right_rows] = names_of(&encoder);
        let (left, right) = (&spec.left.schema, &spec.right.schema);
        Ok(Self {
            schema: output_schema(spec.join_type, left, right),
            joined: joined_schema(spec.join_type, left, right),
            meta: spec.layout.place(&meta)?,
            rows: [
                spec.layout.place(&left_rows)?,
                spec.layout.place(&right_rows)?,
            ],
            encoder,
            buckets,
            spec,
        })
    }

    /// The names of the states of a join on keys of the types `keys`, which its layout must place.
    ///
    /// # Errors
    /// A key type that has no key encoding.
    pub fn state_names(keys: &[DataType]) -> Result<[String; 3]> {
        Ok(names_of(&NormKeyEncoder::new(keys)?))
    }

    /// What the task that owns `local` did so far.
    ///
    /// # Errors
    ///
    /// An internal error when `local` is another operator's.
    pub fn counters(&self, local: &mut LocalState) -> Result<JoinCounters> {
        Ok(task_of(local)?.counters)
    }

    fn side(&self, side: JoinSide) -> &JoinSideSpec {
        match side {
            JoinSide::Left => &self.spec.left,
            JoinSide::Right => &self.spec.right,
        }
    }

    fn state_name(&self, side: JoinSide) -> String {
        rows_state(&self.encoder, side)
    }

    /// How the join keeps the matched rows of `side`.
    fn matched_rows(&self, side: JoinSide) -> MatchedRows {
        if self.returned_at_match(side) {
            MatchedRows::Dropped
        } else if preserves(self.spec.join_type, side) {
            MatchedRows::Marked
        } else {
            MatchedRows::Unmarked
        }
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<JoinTask> {
        let owned = groups(&ctx.key_groups)?;
        let spec = &self.spec;
        let backend = spec.backend.as_ref();
        let mut handle = open_state(
            backend,
            ctx,
            spec.operator,
            &spec.layout,
            spec.restore.as_ref(),
        )
        .await?;
        let left = self.start_side(JoinSide::Left, &owned, &mut handle);
        let left = left.await?;
        let right = self.start_side(JoinSide::Right, &owned, &mut handle);
        let right = right.await?;
        Ok(JoinTask {
            sides: [left, right],
            handle,
            memory: ctx.exec.consumer().reservation(),
            epoch: None,
            first: None,
            predicates: StreamJoinPredicates {
                left: spec.left.predicate.clone(),
                right: spec.right.predicate.clone(),
                residual: spec.residual.clone(),
            },
            watermark: WatermarkView {
                for_late_events_us: i64::MIN,
                for_eviction_us: i64::MIN,
            },
            cursor: None,
            eviction: None,
            counters: JoinCounters::default(),
            released: ctx.released.clone(),
        })
    }

    async fn start_side(
        &self,
        side: JoinSide,
        owned: &[KeyGroup],
        store: &mut Box<dyn StateHandle>,
    ) -> Result<SideState> {
        let mut meta = BTreeMap::new();
        let mut restored_us = BTreeMap::new();
        let matched = self.matched_rows(side);
        if (self.spec.restore.as_ref()).is_none_or(|r| r.snapshots.is_empty()) {
            let new = JoinMeta {
                buckets: self.buckets,
                evicted_us: i64::MIN,
                matched,
            };
            for &group in owned {
                store.put(JoinMeta::key(group, self.meta.slot, side), new.encode());
                meta.insert(group, new);
            }
        } else {
            let keys: Vec<Bytes> = owned
                .iter()
                .map(|&g| JoinMeta::key(g, self.meta.slot, side))
                .collect();
            let keys: Vec<KeyRef<'_>> = keys.iter().map(|k| KeyRef(k)).collect();
            let read = store.multi_get(&keys, LAST_COMMIT);
            let found = read.await?;
            for (&group, value) in owned.iter().zip(found) {
                let stored = value.as_deref().and_then(JoinMeta::decode).filter(|m| {
                    // Window ends and widths are different layouts; two widths are not.
                    matches!(m.buckets, Buckets::WindowEnd)
                        == matches!(self.buckets, Buckets::WindowEnd)
                });
                let mut stored = stored.ok_or_else(|| {
                    corrupt(format!(
                        "the join's layout record of key group {group:?} is missing or unreadable"
                    ))
                })?;
                if !matched.goes_on_from(stored.matched) {
                    return Err(KrishivUnsupportedFeature {
                        feature: format!(
                            "restarting a stream join as another join type whose {side:?} rows without a match \
                             cannot be told from the checkpoint's state"
                        ),
                    }
                    .into());
                }
                // Rows this run adds have no marker, so a later run must not take the state for a marked one.
                if stored.matched != matched {
                    stored.matched = matched;
                    store.put(JoinMeta::key(group, self.meta.slot, side), stored.encode());
                }
                restored_us.insert(group, stored.evicted_us);
                meta.insert(group, stored);
            }
        }
        Ok(SideState {
            place: self.rows[index(side)],
            overlay: Overlay::default(),
            meta,
            restored_us,
            restored_from: None,
            moved: BTreeSet::new(),
            held: BTreeSet::new(),
            stored: HashMap::new(),
        })
    }

    /// The scan the cursor's row does next, moving over rows and buckets that have none; `None` when the batch is done.
    fn next_scan(
        &self,
        cursor: &mut Cursor,
        other: &SideState,
        late_us: i64,
    ) -> Result<Option<Probe>> {
        while let Some(row) = cursor.rows.get(cursor.at) {
            let bound = self.spec.bounds.side(cursor.side.other());
            let by_key = matches!(bound, SideBound::KeyWatermark { .. });
            let range = if by_key {
                Some((i64::MIN, i64::MAX))
            } else if row.event_us == NULL_TIME {
                // A NULL time is in no interval.
                None
            } else {
                bound
                    .probe_range(row.event_us)
                    .map(|(from, to)| (from, to.min(NULL_TIME - 1)))
            };
            let Some((from, to)) = range.filter(|(from, to)| from <= to) else {
                cursor.at += 1;
                continue;
            };
            let meta = other
                .meta
                .get(&row.group)
                .ok_or_else(|| internal(format!("{:?} is not this task's", row.group)))?;
            // Rows that match by key share one time. At or below both bounds the other side's rows of that time were
            // evicted by an earlier barrier, though the bucket the bound fell into still holds them, and this epoch
            // stored no pair: one of the two sides has a watermark, so its rows of that time are late.
            if by_key && row.event_us <= meta.evicted_us.min(late_us) {
                cursor.at += 1;
                continue;
            }
            let buckets = cursor.buckets.get_or_insert_with(|| {
                if by_key {
                    Box::new(std::iter::once(bucket_of(meta.buckets, row.event_us)))
                } else {
                    Box::new(meta.buckets.ends_of(from, to))
                }
            });
            if let Some(bucket) = buckets.next() {
                let (from, to) =
                    probe_scan(row.group, other.place.slot, bucket, &row.key, from, to);
                return Ok(Some(Probe {
                    at: cursor.at,
                    from,
                    to,
                    bucket,
                    rest: false,
                }));
            }
            cursor.buckets = None;
            cursor.at += 1;
        }
        Ok(None)
    }

    async fn read(
        &self,
        input: u32,
        batch: &Batch,
        budget: usize,
        task: &mut JoinTask,
    ) -> Result<PrefetchStep> {
        let side = [JoinSide::Left, JoinSide::Right]
            .into_iter()
            .find(|s| s.input() == input)
            .ok_or_else(|| internal(format!("a stream join has no input {input}")))?;
        if task.epoch.is_none() {
            return Err(internal("a stream join got a batch before an epoch began"));
        }
        if !batch.is_unweighted() {
            return Err(internal("a stream join reads append-only input"));
        }
        let mut cursor = match task.cursor.take() {
            Some(cursor) if cursor.side == side => cursor,
            Some(_) => return Err(internal("a stream join's batch changed between slices")),
            None => {
                let input = self.side(side).rows(
                    batch.data(),
                    match side {
                        JoinSide::Left => task.predicates.left.as_ref(),
                        JoinSide::Right => task.predicates.right.as_ref(),
                    },
                    &self.encoder,
                    task.watermark.for_late_events_us,
                    preserves(self.spec.join_type, side),
                )?;
                let Input {
                    rows,
                    late,
                    rejected,
                } = input;
                task.counters.sides[index(side)].late_rows += late;
                Cursor {
                    side,
                    matched: vec![false; rows.len()],
                    rejected,
                    rows,
                    at: 0,
                    buckets: None,
                    scans: VecDeque::new(),
                    pinned: Vec::new(),
                    work: 0,
                }
            }
        };
        let step = self.fill(&mut cursor, budget, task).await;
        // The rest of a range is read after the ranges behind it.
        cursor
            .pinned
            .sort_by(|a, b| (a.at, &a.key).cmp(&(b.at, &b.key)));
        task.cursor = Some(cursor);
        step
    }

    /// Reads the next slice. Ranges are read several at a time, each with an equal share of what is left of the budget;
    /// the rest of one that does not fit its share is then read alone with all that is left, before any new range.
    /// Only a read alone may pass the budget, by one entry, so a slice does too.
    async fn fill(
        &self,
        cursor: &mut Cursor,
        budget: usize,
        task: &mut JoinTask,
    ) -> Result<PrefetchStep> {
        let other = index(cursor.side.other());
        let late_us = task.watermark.for_late_events_us;
        let unstored = self.unstored_us(task, cursor.side);
        let epoch = task.epoch.map(|epoch| epoch.0);
        let first_epoch = task.first.map_or(0, |epoch| epoch.0);
        loop {
            if cursor.scans.is_empty() {
                let next = self.next_scan(cursor, &task.sides[other], late_us)?;
                cursor.scans.extend(next);
            }
            let Some(first) = cursor.scans.front() else {
                return Ok(PrefetchStep::Ready);
            };
            if cursor.work >= budget.max(1) {
                return Ok(PrefetchStep::More);
            }
            let left = budget.saturating_sub(cursor.work);
            let mut at_once = 1;
            if !first.rest {
                let most = (left / PROBE_SHARE).clamp(1, PROBE_CONCURRENCY);
                while cursor.scans.len() < most {
                    let Some(next) = self.next_scan(cursor, &task.sides[other], late_us)? else {
                        break;
                    };
                    cursor.scans.push_back(next);
                }
                at_once = cursor.scans.len().min(most);
            }
            let reads = {
                let state = &task.sides[other];
                let mut reads = Vec::with_capacity(at_once);
                for probe in cursor.scans.iter().take(at_once) {
                    let evicted = cursor
                        .rows
                        .get(probe.at)
                        .and_then(|row| state.meta.get(&row.group))
                        .is_some_and(|meta| probe.bucket <= meta.evicted_us);
                    let span = Span {
                        from: &probe.from,
                        to: &probe.to,
                        committed_from: if evicted { &probe.to } else { &probe.from },
                    };
                    let handle = task.handle.as_ref();
                    reads.push(if at_once == 1 {
                        state.overlay.read(handle, LAST_COMMIT, span, left)
                    } else {
                        let share = left / at_once;
                        state.overlay.read_within(handle, LAST_COMMIT, span, share)
                    });
                }
                try_join_all(reads)
            };
            let chunks = reads.await?;
            let counters = &mut task.counters.sides[index(cursor.side)];
            let read: Vec<Probe> = cursor.scans.drain(..at_once).collect();
            let mut rests = VecDeque::new();
            for (probe, chunk) in read.into_iter().zip(chunks) {
                // Such a row matches the other side's rows of earlier epochs only: see `unstored_us`.
                let passed = unstored.is_some_and(|expired| {
                    let row = cursor.rows.get(probe.at);
                    row.is_some_and(|row| row.event_us <= expired)
                });
                let gone_us = (cursor.rows.get(probe.at))
                    .and_then(|row| task.sides[other].restored_us.get(&row.group));
                let gone = |row: &RowKey<'_>| {
                    row.epoch < first_epoch
                        && row.event_us != NULL_TIME
                        && gone_us.is_some_and(|&at| row.event_us <= at)
                };
                counters.scans += 1;
                cursor.work = cursor.work.saturating_add(chunk.read + SCAN_BYTES);
                let mut entries = chunk.entries.into_iter().peekable();
                while let Some((key, value)) = entries.next() {
                    counters.probed_rows += 1;
                    // A read never parts a row from the marker behind it.
                    let marker = entries.next_if(|(next, _)| next.starts_with(&key));
                    let row = RowKey::decode(&key);
                    if passed && row.as_ref().is_none_or(|row| Some(row.epoch) == epoch)
                        || row.as_ref().is_some_and(gone)
                    {
                        continue;
                    }
                    cursor.pinned.push(Pinned {
                        at: probe.at,
                        key,
                        value,
                        marked: marker.is_some(),
                    });
                }
                if let Some(from) = chunk.next {
                    rests.push_back(Probe {
                        from,
                        rest: true,
                        ..probe
                    });
                }
            }
            rests.append(&mut cursor.scans);
            cursor.scans = rests;
        }
    }

    /// The columns of stored rows of `side`.
    fn stored_rows<'a>(
        &self,
        side: JoinSide,
        place: StatePlace,
        values: impl Iterator<Item = &'a Bytes>,
    ) -> Result<Vec<ArrayRef>> {
        let bodies = values
            .map(|value| match value.split_first() {
                Some((&ROW_VALUE_V1, rest)) => Ok(take_schema_id(rest, &[place.value_schema])?.1),
                _ => Err(corrupt("a stored join row has no known format".to_owned())),
            })
            .collect::<Result<Vec<&[u8]>>>()?;
        decode_row_bodies(self.side(side).schema.fields(), &bodies)
            .map_err(|e| corrupt(format!("a stored join row is unreadable: {e}")))
    }

    /// The pinned pairs that pass the residual condition.
    fn join(
        &self,
        batch: &RecordBatch,
        cursor: &Cursor,
        residual: Option<&Arc<dyn Predicate>>,
    ) -> Result<Joined> {
        if cursor.pinned.is_empty() {
            return Ok(Joined::default());
        }
        let own: UInt32Array = cursor
            .pinned
            .iter()
            .map(|pair| cursor.rows.get(pair.at).map(|row| row.row))
            .collect();
        let own = taken(batch, &own)?;
        let other = cursor.side.other();
        let values = cursor.pinned.iter().map(|pair| &pair.value);
        let stored = self.stored_rows(other, self.rows[index(other)], values)?;
        let (mut columns, right) = match cursor.side {
            JoinSide::Left => (own, stored),
            JoinSide::Right => (stored, own),
        };
        columns.extend(right);
        let options =
            arrow_array::RecordBatchOptions::new().with_row_count(Some(cursor.pinned.len()));
        let joined = RecordBatch::try_new_with_options(Arc::clone(&self.joined), columns, &options)
            .map_err(|e| internal(format!("a stream join built a bad batch: {e}")))?;
        let passed = match residual {
            Some(residual) => Some(residual.evaluate(&joined)?),
            None => None,
        };
        let mut result = Joined::default();
        let keep = if self.spec.join_type == StreamJoinType::Inner {
            passed
        } else {
            Some(self.settle(cursor, passed.as_ref(), &mut result)?)
        };
        let joined = match &keep {
            Some(keep) => Batch::new(joined).filter(keep)?.into_parts().0,
            None => joined,
        };
        if joined.num_rows() > 0 {
            result.output = Some(self.output(joined)?);
        }
        Ok(result)
    }

    /// The batch's rows `rows`, with NULLs for the other side.
    fn unmatched(&self, batch: &RecordBatch, side: JoinSide, rows: &[u32]) -> Result<RecordBatch> {
        self.null_extended(
            side,
            taken(batch, &UInt32Array::from(rows.to_vec()))?,
            rows.len(),
        )
    }

    /// A pair's columns to the output's.
    fn output(&self, joined: RecordBatch) -> Result<RecordBatch> {
        if self.spec.join_type != StreamJoinType::LeftSemi {
            return Ok(joined);
        }
        let options =
            arrow_array::RecordBatchOptions::new().with_row_count(Some(joined.num_rows()));
        let columns = joined.columns().iter().take(self.schema.fields().len());
        RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            columns.cloned().collect(),
            &options,
        )
        .map_err(|e| internal(format!("a stream join built a bad semi batch: {e}")))
    }

    /// Which pairs an outer or semi join returns, and what their matches change; `passed` is the residual's answer.
    fn settle(
        &self,
        cursor: &Cursor,
        passed: Option<&BooleanArray>,
        result: &mut Joined,
    ) -> Result<BooleanArray> {
        let semi = self.spec.join_type == StreamJoinType::LeftSemi;
        let mark_own = preserves(self.spec.join_type, cursor.side) || semi;
        let mark_other = preserves(self.spec.join_type, cursor.side.other());
        let mut keep = Vec::with_capacity(cursor.pinned.len());
        for (i, pair) in cursor.pinned.iter().enumerate() {
            if passed.is_some_and(|p| p.is_null(i) || !p.value(i)) {
                keep.push(false);
                continue;
            }
            let group = cursor
                .rows
                .get(pair.at)
                .ok_or_else(|| internal("a stream join pinned a pair of no row"))?
                .group;
            // Pairs come in the order of the batch's rows, so a row's earlier match in this slice is the last one.
            let first = result.matched.last() != Some(&pair.at)
                && !cursor.matched.get(pair.at).copied().unwrap_or(false);
            if mark_own && first {
                result.matched.push(pair.at);
            }
            if semi {
                keep.push(match cursor.side {
                    JoinSide::Left => first,
                    JoinSide::Right => result.other.insert(pair.key.clone(), group).is_none(),
                });
                continue;
            }
            if mark_other && !pair.marked {
                result.other.insert(marker_key(&pair.key), group);
            }
            keep.push(true);
        }
        Ok(BooleanArray::from(keep))
    }

    /// Whether a row of `side` is done with at its first match.
    fn returned_at_match(&self, side: JoinSide) -> bool {
        self.spec.join_type == StreamJoinType::LeftSemi && side == JoinSide::Left
    }

    /// The batch's kept rows as entries of their own side, those with a match (`matched`) of a preserved side with
    /// their marker, but for the rows at or below `unstored`.
    fn entries(
        &self,
        batch: &RecordBatch,
        cursor: &Cursor,
        matched: &[bool],
        epoch: EpochId,
        unstored: Option<i64>,
        state: &SideState,
    ) -> Result<NewEntries> {
        let marks = preserves(self.spec.join_type, cursor.side);
        let name = self.state_name(cursor.side);
        let mut stored = state.stored.clone();
        let mut entries = Vec::with_capacity(cursor.rows.len());
        for (row, &matched) in cursor.rows.iter().zip(matched) {
            if matched && self.returned_at_match(cursor.side)
                || unstored.is_some_and(|expired| row.event_us <= expired)
            {
                continue;
            }
            let meta = state
                .meta
                .get(&row.group)
                .ok_or_else(|| internal(format!("{:?} is not this task's", row.group)))?;
            let next = stored.entry(row.group).or_default();
            let counter = *next;
            *next = counter
                .checked_add(1)
                .ok_or_else(|| internal("a stream join stored too many rows in one epoch"))?;
            let key = RowKey {
                group: row.group,
                slot: state.place.slot,
                bucket_end_us: bucket_of(meta.buckets, row.event_us),
                join_key: &row.key,
                event_us: row.event_us,
                epoch: epoch.0,
                counter,
            }
            .encode();
            check_state_key_len(key.len(), self.spec.operator.0, &name)?;
            let mut value = vec![ROW_VALUE_V1];
            put_schema_id(state.place.value_schema, &mut value);
            encode_row_body(batch.columns(), row.row as usize, &mut value)
                .map_err(|e| internal(format!("a join row cannot be stored: {e}")))?;
            let marker = (matched && marks).then(|| (marker_key(&key), Bytes::new()));
            entries.push((key, Bytes::from(value)));
            entries.extend(marker);
        }
        Ok((entries, stored))
    }

    /// The event time at or below which this epoch's barrier evicts the side's rows, if any can be.
    fn expired_us(&self, task: &JoinTask, side: JoinSide) -> Option<i64> {
        let watermark = task.watermark.for_eviction_us;
        // Nothing is older than the first watermark.
        state_watermark(&self.spec.bounds, side, watermark).filter(|_| watermark != i64::MIN)
    }

    /// The event time at or below which a row of `side` is not stored at all, only joined to the other side's rows of
    /// earlier epochs: Spark's left semi join reads its right side first, drops the right rows its own state watermark
    /// passed, and then reads the left side, which never sees them. Here either side may come first, so such a right
    /// row must not match this epoch's left rows either.
    fn unstored_us(&self, task: &JoinTask, side: JoinSide) -> Option<i64> {
        if self.spec.join_type == StreamJoinType::LeftSemi && side == JoinSide::Right {
            self.expired_us(task, side)
        } else {
            None
        }
    }

    /// Drops the rows the watermark passed: whole buckets, without reading them.
    ///
    /// Committed rows are only marked here: a probe skips them from now on, and the next checkpoint deletes them. So
    /// a barrier costs what the epochs since the checkpoint stored, not a delete for every key group.
    fn evict(&self, task: &mut JoinTask) {
        for side in [JoinSide::Left, JoinSide::Right] {
            let Some(expired) = self.expired_us(task, side) else {
                continue;
            };
            let state = &mut task.sides[index(side)];
            for (&group, meta) in &mut state.meta {
                if expired > meta.evicted_us {
                    meta.evicted_us = expired;
                    state.moved.insert(group);
                }
            }
            // Also at an unmoved watermark: an on-time row may have come in below it.
            for &group in &state.held {
                if let Some(meta) = state.meta.get(&group) {
                    let (from, to) = state.place.expired(group, meta.evicted_us);
                    state.overlay.forget_range(&from, &to);
                }
            }
        }
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut JoinTask) -> Result<EmitStep> {
        if task.cursor.is_some() {
            return Err(internal("a barrier reached a stream join inside a batch"));
        }
        if task.epoch != Some(frame.epoch) {
            return Err(internal(format!(
                "a barrier of epoch {} reached a stream join in {:?}",
                frame.epoch.0, task.epoch
            )));
        }
        if task.eviction.is_none()
            && let Some(step) = self.forget_restored(task).await?
        {
            return Ok(step);
        }
        if let Some(step) = self.return_expired(task).await? {
            return Ok(step);
        }
        self.evict(task);
        if frame.kind == BarrierKind::EpochOnly {
            task.settle_memory();
            return Ok(EmitStep::Done(None));
        }
        for side in [JoinSide::Left, JoinSide::Right] {
            let state = &mut task.sides[index(side)];
            for group in std::mem::take(&mut state.moved) {
                if let Some(meta) = state.meta.get(&group) {
                    let (from, to) = state.place.expired(group, meta.evicted_us);
                    task.handle.delete_range(KeyRef(&from), KeyRef(&to));
                    let key = JoinMeta::key(group, self.meta.slot, side);
                    task.handle.put(key, meta.encode());
                }
            }
            state.held.clear();
            state.overlay.drain_into(task.handle.as_mut());
        }
        let commit = task.released.commit(task.handle.as_mut(), frame.epoch);
        let snapshots = vec![commit.await?];
        task.settle_memory();
        Ok(EmitStep::Done(Some(snapshots)))
    }
}

/// The columns of the batch's rows `rows`.
fn taken(batch: &RecordBatch, rows: &UInt32Array) -> Result<Vec<ArrayRef>> {
    batch
        .columns()
        .iter()
        .map(|column| arrow_select::take::take(column, rows, None))
        .collect::<std::result::Result<_, _>>()
        .map_err(|e| internal(format!("a stream join could not gather its input: {e}")))
}

/// The width the conf sets, else the default.
fn width(set: Option<i64>, default: Buckets) -> Result<Buckets> {
    match set {
        None => Ok(default),
        Some(width) if width > 0 => Ok(Buckets::Width(width)),
        Some(width) => Err(internal(format!("a join bucket of {width} us"))),
    }
}

/// The bucket of a row; NULL times have their own, which never expires.
fn bucket_of(buckets: Buckets, event_us: i64) -> i64 {
    if event_us == NULL_TIME {
        NULL_TIME
    } else {
        buckets.end_of(event_us)
    }
}

impl JoinTask {
    fn held(&self) -> usize {
        self.sides.iter().map(|s| s.overlay.held_bytes()).sum()
    }

    /// Reserves what the overlays grow by when `keys` are deleted or marked on `side` and `added` bytes of new entries
    /// are stored. A write takes the place of an earlier one at its key, so only the difference is asked for: a full
    /// pool does not stop a change that frees memory.
    ///
    /// # Errors
    /// The bytes that are missing.
    fn reserve<'a>(
        &mut self,
        side: JoinSide,
        keys: impl Iterator<Item = &'a Bytes>,
        added: usize,
    ) -> std::result::Result<(), usize> {
        let overlay = &self.sides[index(side)].overlay;
        let (mut added, mut freed) = (added, 0);
        for key in keys {
            added += Overlay::entry_bytes(key, &Bytes::new());
            freed += overlay.replaced_bytes(key);
        }
        let held = (self.held() + added).saturating_sub(freed);
        let missing = held.saturating_sub(self.memory.size());
        self.memory.try_grow(missing).map_err(|_| missing)
    }

    /// Gives back what the overlays no longer hold.
    fn settle_memory(&mut self) {
        let spare = self.memory.size().saturating_sub(self.held());
        self.memory.shrink(spare);
    }

    fn begin(&mut self, epoch: &EpochContext) {
        self.epoch = Some(epoch.epoch);
        self.first.get_or_insert(epoch.epoch);
        self.watermark = epoch.watermark;
        for side in &mut self.sides {
            side.stored.clear();
        }
    }
}

impl StreamStateOp for SymmetricJoin {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async move { Ok(Box::new(self.start(ctx).await?) as LocalState) })
    }

    fn prefetch<'a>(
        &'a self,
        input: u32,
        batch: &'a Batch,
        budget: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        Box::pin(async move { self.read(input, batch, budget, task_of(local)?).await })
    }

    fn process(&self, input: u32, batch: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        let task = task_of(local)?;
        let (Some(cursor), Some(epoch)) = (&task.cursor, task.epoch) else {
            return Err(internal("a stream join's batch was not prefetched"));
        };
        if cursor.side.input() != input {
            return Err(internal("a stream join's batch changed between slices"));
        }
        let last = cursor.scans.is_empty() && cursor.at >= cursor.rows.len();
        let (side, own) = (cursor.side, index(cursor.side));
        let joined = self.join(batch.data(), cursor, task.predicates.residual.as_ref())?;
        let mut matched = cursor.matched.clone();
        for at in joined.matched {
            if let Some(matched) = matched.get_mut(at) {
                *matched = true;
            }
        }
        let mut output = joined.output;
        let mut entries = NewEntries::default();
        let mut rejected = 0;
        if last {
            let state = &task.sides[own];
            let unstored = self.unstored_us(task, side);
            entries = self.entries(batch.data(), cursor, &matched, epoch, unstored, state)?;
            rejected = cursor.rejected.len();
            if rejected > 0 {
                let unmatched = self.unmatched(batch.data(), side, &cursor.rejected)?;
                output = Some(match output {
                    Some(joined) => {
                        arrow_select::concat::concat_batches(&self.schema, [&joined, &unmatched])
                            .map_err(|e| internal(format!("a stream join's output: {e}")))?
                    }
                    None => unmatched,
                });
            }
        }
        let (entries, stored) = entries;
        let added = entries.iter().map(|(k, v)| Overlay::entry_bytes(k, v));
        if let Err(bytes) = task.reserve(side.other(), joined.other.keys(), added.sum()) {
            return Ok(OperatorOutput::NeedMemory { bytes });
        }
        let other = &mut task.sides[index(side.other())];
        for (key, group) in joined.other {
            other.held.insert(group);
            if self.returned_at_match(side.other()) {
                other.overlay.delete(key);
            } else {
                other.overlay.put(key, Bytes::new());
            }
        }
        if last {
            let expired = match side {
                JoinSide::Left => None,
                JoinSide::Right => self.expired_us(task, side),
            };
            let preserved = preserves(self.spec.join_type, side);
            let kept = task.cursor.take().map_or(0, |cursor| {
                let rows = cursor.rows.iter().zip(&matched);
                rows.filter(|&(row, &matched)| {
                    !(matched && self.returned_at_match(side))
                        && (expired.is_none_or(|at| row.event_us > at) || preserved && !matched)
                })
                .count()
            });
            let counters = &mut task.counters.sides[own];
            counters.stored_rows += kept as u64;
            counters.null_rows += rejected as u64;
            let state = &mut task.sides[own];
            state.held.extend(stored.keys().copied());
            state.stored = stored;
            for (key, value) in entries {
                state.overlay.put(key, value);
            }
        } else if let Some(cursor) = &mut task.cursor {
            cursor.pinned.clear();
            cursor.work = 0;
            if self.returned_at_match(side) {
                // A returned row reads no further.
                let returned = |at: usize| matched.get(at) == Some(&true);
                cursor.scans.retain(|probe| !returned(probe.at));
                if returned(cursor.at) {
                    cursor.buckets = None;
                    cursor.at += 1;
                }
            }
            cursor.matched = matched;
        }
        task.settle_memory();
        Ok(OperatorOutput::NeedMoreInput(output.map(Batch::new)))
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
                    if let Some(conditions) = &self.spec.conditions {
                        task.predicates = conditions.at(epoch.batch_timestamp_us)?;
                    }
                    task.begin(epoch);
                }
                EmitTrigger::Watermark(view) => task.watermark = *view,
                EmitTrigger::Barrier(frame) => return self.barrier(*frame, task).await,
                EmitTrigger::ProcessingTime { .. } => {}
            }
            Ok(EmitStep::Done(None))
        })
    }

    /// As in Spark, a watermark that moved gets an epoch of its own when it expires rows of either side: outer joins
    /// return their unmatched rows then.
    fn no_data_epoch(&self) -> NoDataEpoch {
        let expires = [JoinSide::Left, JoinSide::Right]
            .into_iter()
            .any(|side| state_watermark(&self.spec.bounds, side, 0).is_some());
        if expires {
            NoDataEpoch::OnWatermarkAdvance
        } else {
            NoDataEpoch::Never
        }
    }

    /// Frees nothing: rows wait in memory for the next checkpoint, which empties the overlays.
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }
}

#[cfg(test)]
mod tests;
