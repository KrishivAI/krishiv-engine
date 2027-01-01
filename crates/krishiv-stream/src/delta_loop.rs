// SPDX-License-Identifier: Apache-2.0
//! [`StreamDeltaLoop`]: a recursive CTE over changing inputs, kept up to date (0.4 M1).
//!
//! The result is the sum of its levels: level 0 is the anchor and level `i + 1` is the recursive term over level `i`.
//! The term is linear in the previous level, so `ΔLᵢ₊₁ = term(Lᵢ + ΔLᵢ, B + ΔB) − term(Lᵢ, B)` is the term run over
//! the changes of its inputs, where every join in it is a delta join. The side of a join that reads the loop has one
//! arrangement per level, the other side has one for all levels. An epoch follows the levels up from the changed
//! anchor until none can change.
//!
//! The levels of one row are not known before the epoch runs, so the whole loop runs in the one task that owns the
//! key group of rows without a key. The epoch's rows are held until its barrier, and the state changes only when the
//! whole epoch has run: a refused reservation or an error leaves it as it was.

use std::collections::BTreeSet;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::Int64Array;
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::ivm::arrangement::Arrangement;
use krishiv_exec::ivm::fixpoint::{LoopBounds, LoopDelta, LoopEpoch, LoopState};
use krishiv_exec::ivm::weighted::{LateRetraction, PreparedDelta};
use krishiv_exec::rows::norm_key::{NormKeyEncoder, check_state_key_len};
use krishiv_exec::{LocalState, Operator, OperatorOutput, Result, TaskContext};
use krishiv_memory::Reservation;
use krishiv_state::key::encode_key;
use krishiv_state::{KeyGroup, StateBackend, StateHandle, StateOperatorId};
use krishiv_types::batch::{Batch, Weights};
use krishiv_types::stream::EpochId;

use crate::context::StreamTaskContext;
use crate::delta_join::{
    Changes, Joined, StreamDeltaJoin, Writes, build_bytes, counted_batch, joined_size, write_bytes,
    writes,
};
use crate::ivm_state::{
    Evaluated, Table, concat, epoch_scratch, internal, own_group, refused, resize, take_dropped,
};
use crate::late_rows::LateRows;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::released::ReleasedThrough;
use crate::state_layout::{OperatorLayout, RestoreFrom, StatePlace, open_state};
use crate::task::yield_once;

pub mod lower;
#[cfg(test)]
mod tests;

/// The state with the number of rows of each level.
pub(crate) const LEVELS: &str = "loop_levels.k1";

/// What a row of a level's change takes besides its encoding.
const ROW_BYTES: usize = 64;

/// What a [`StreamDeltaLoop`] is built from.
#[derive(Clone)]
pub struct StreamDeltaLoopSpec {
    /// The operator, for its state's names.
    pub operator: StateOperatorId,
    /// The columns of the inputs: the anchor, then the relations the recursive term reads besides the loop.
    pub inputs: Vec<SchemaRef>,
    /// The output: the loop's columns.
    pub schema: SchemaRef,
    /// The bounds of the recursion.
    pub bounds: LoopBounds,
    /// Where the state is kept.
    pub backend: Arc<dyn StateBackend>,
    /// The slots of its states: the levels, then each side of each join.
    pub layout: OperatorLayout,
    /// The checkpoint to start from; `None` starts empty.
    pub restore: Option<RestoreFrom>,
    /// The recursive term.
    pub(crate) term: Term,
    /// The joins of the term, which [`Term::Join`] names by place.
    pub(crate) joins: Vec<TermJoin>,
    /// The stateless chains of the term, which [`Term::Chain`] names by place.
    pub(crate) chains: Vec<Vec<Arc<dyn Operator>>>,
}

impl fmt::Debug for StreamDeltaLoopSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StreamDeltaLoopSpec")
            .field("operator", &self.operator)
            .field("term", &self.term)
            .finish_non_exhaustive()
    }
}

/// The recursive term over the changes of its inputs.
#[derive(Debug, Clone)]
pub(crate) enum Term {
    /// The change of the previous level (0), or the epoch's changes of another input of the loop.
    Input(usize),
    /// A chain of stateless operators over the term below it.
    Chain(usize, Box<Term>),
    /// The rows of every branch.
    Union(Vec<Term>),
    /// An inner join of two or more sides.
    Join(usize),
}

/// A join of the recursive term.
#[derive(Clone)]
pub(crate) struct TermJoin {
    pub(crate) join: Arc<StreamDeltaJoin>,
    pub(crate) sides: Vec<TermSide>,
}

/// One side of a [`TermJoin`].
#[derive(Debug, Clone)]
pub(crate) struct TermSide {
    pub(crate) term: Term,
    /// Whether the side reads the loop: its rows are kept for each level.
    pub(crate) looped: bool,
}

/// The name of the state that a side of the term's join `join` keeps, whose arrangement is called `side`.
pub(crate) fn join_state(join: usize, side: &str) -> String {
    format!("loop_{join}_{side}")
}

/// The names of the states of a loop whose term has `joins`: the levels, then the sides of each join in order.
fn state_names(joins: &[TermJoin]) -> Result<Vec<String>> {
    let mut names = vec![LEVELS.to_owned()];
    for (at, join) in joins.iter().enumerate() {
        let arrangements = join.join.arrangements()?;
        names.extend(arrangements.iter().map(|a| join_state(at, a.state_name())));
    }
    Ok(names)
}

/// The incremental recursive CTE (see the module).
#[derive(Debug)]
pub struct StreamDeltaLoop {
    spec: StreamDeltaLoopSpec,
    /// The first table of each join in [`Task::tables`].
    first: Vec<usize>,
}

/// Why an epoch's evaluation ended early. The state is as it was.
enum Stop {
    /// The pool refused these bytes.
    Memory(usize),
    Error(KrishivError),
}

impl From<KrishivError> for Stop {
    fn from(e: KrishivError) -> Self {
        Self::Error(e)
    }
}

type Step<T> = std::result::Result<T, Stop>;

/// Charges `bytes` to `memory`.
fn charge(memory: &mut Reservation, bytes: usize) -> Step<()> {
    memory.try_grow(bytes).map_err(|_| Stop::Memory(bytes))
}

/// Makes `memory` hold `bytes`.
fn hold_bytes(memory: &mut Reservation, bytes: usize) -> Step<()> {
    resize(memory, bytes).map_or(Ok(()), |missing| Err(Stop::Memory(missing)))
}

/// One task's state.
struct Task {
    /// The operator's state, for every table.
    handle: Box<dyn StateHandle>,
    released: ReleasedThrough,
    groups: Range<u32>,
    memory: Reservation,
    exec: Arc<TaskContext>,
    /// The epoch under way, and its time in microseconds.
    epoch: Option<(EpochId, i64)>,
    /// The levels, then the sides of each join in order.
    tables: Vec<Table>,
    /// The epoch's batches, per input.
    pending: Vec<Vec<Batch>>,
    pending_bytes: usize,
    late_dropped: u64,
}

impl Task {
    fn held_bytes(&self) -> usize {
        let writes: usize = self.tables.iter().map(|t| t.overlay.held_bytes()).sum();
        self.pending_bytes + writes
    }

    fn settle_memory(&mut self) {
        let held = self.held_bytes();
        self.memory.shrink(self.memory.size().saturating_sub(held));
    }

    fn apply(&mut self, writes: Vec<Writes>, late_dropped: u64) {
        for (table, writes) in self.tables.iter_mut().zip(writes) {
            for (key, weight) in writes {
                table.set_weight(key, weight);
            }
        }
        self.late_dropped += late_dropped;
        self.pending.iter_mut().for_each(Vec::clear);
        self.pending_bytes = 0;
        self.settle_memory();
    }
}

/// The epoch's changes of a join side that does not read the loop, the same at every level.
struct Base {
    changes: Changes,
    /// The join keys, encoded.
    keys: BTreeSet<Vec<u8>>,
}

/// An epoch being evaluated.
struct Running {
    raw: u16,
    group: KeyGroup,
    /// Per join and side; `None` for a side that reads the loop.
    bases: Vec<Vec<Option<Base>>>,
    /// Where each table's entries are.
    places: Vec<StatePlace>,
    /// The new weights of each table.
    writes: Vec<Writes>,
    /// What `writes` take.
    write_bytes: usize,
    /// The state of each chain's operators.
    locals: Vec<Vec<LocalState>>,
    late_dropped: u64,
}

fn no_table(table: usize) -> KrishivError {
    internal(format!("a stream delta loop has no table {table}"))
}

impl Running {
    /// Where the entries of `table` are.
    fn place(&self, table: usize) -> Result<StatePlace> {
        (self.places.get(table).copied()).ok_or_else(|| no_table(table))
    }

    fn write(&mut self, table: usize, new: Writes) -> Result<usize> {
        let (Some(writes), Some(&place)) = (self.writes.get_mut(table), self.places.get(table))
        else {
            return Err(no_table(table));
        };
        let bytes = write_bytes(place, &new);
        writes.extend(new);
        self.write_bytes += bytes;
        Ok(bytes)
    }
}

/// The level a term reads, and its change.
struct Level {
    at: u32,
    delta: Option<Batch>,
}

/// What a change takes, and what it takes as columns.
fn delta_bytes(delta: &LoopDelta) -> usize {
    delta.rows().map(|(row, _)| row.len() + ROW_BYTES).sum()
}

fn array_bytes(batches: &[Batch]) -> usize {
    (batches.iter())
        .map(|b| b.data().get_array_memory_size() + b.data().num_rows() * 8)
        .sum()
}

impl StreamDeltaLoop {
    /// The operator for `spec`.
    ///
    /// # Errors
    /// An internal error when there is no anchor, when the anchor has another number of columns than the loop, or when
    /// a state has no slot.
    pub fn new(spec: StreamDeltaLoopSpec) -> Result<Self> {
        let anchor = (spec.inputs.first())
            .ok_or_else(|| internal("a stream delta loop has no anchor"))?
            .fields();
        if anchor.len() != spec.schema.fields().len() {
            return Err(internal(format!(
                "the anchor of a stream delta loop has {} columns, the loop has {}",
                anchor.len(),
                spec.schema.fields().len()
            )));
        }
        let mut first = Vec::with_capacity(spec.joins.len());
        let mut next = 1;
        for join in &spec.joins {
            if join.sides.len() != join.join.spec.inputs.len() {
                return Err(internal("a join of a stream delta loop misses a side"));
            }
            first.push(next);
            next += join.sides.len();
        }
        let op = Self { spec, first };
        // A key type without an encoding, or a state without a slot, fails here and not in the first epoch.
        op.tables()?;
        Ok(op)
    }

    /// The tables of the levels and of each join's sides, empty.
    fn tables(&self) -> Result<Vec<Table>> {
        let names = state_names(&self.spec.joins)?;
        (names.iter())
            .map(|name| Table::new(self.spec.operator, &self.spec.layout, name))
            .collect()
    }

    async fn start(&self, ctx: &StreamTaskContext) -> Result<Task> {
        let tables = self.tables()?;
        let handle = open_state(
            self.spec.backend.as_ref(),
            ctx,
            self.spec.operator,
            &self.spec.layout,
            self.spec.restore.as_ref(),
        )
        .await?;
        Ok(Task {
            handle,
            released: ctx.released.clone(),
            groups: ctx.key_groups.clone(),
            memory: ctx.exec.consumer().reservation(),
            exec: Arc::clone(&ctx.exec),
            epoch: None,
            tables,
            pending: vec![Vec::new(); self.spec.inputs.len()],
            pending_bytes: 0,
            late_dropped: 0,
        })
    }

    /// Holds `batch` until the barrier.
    fn hold(&self, input: u32, batch: &Batch, task: &mut Task) -> Result<OperatorOutput> {
        if task.epoch.is_none() {
            return Err(internal(
                "a batch reached a stream delta loop before its epoch started",
            ));
        }
        let (Some(schema), Some(pending)) = (
            self.spec.inputs.get(input as usize),
            task.pending.get_mut(input as usize),
        ) else {
            return Err(internal(format!(
                "a stream delta loop has no input {input}"
            )));
        };
        if batch.data().num_columns() != schema.fields().len() {
            return Err(internal(format!(
                "input {input} of a stream delta loop sent {} columns, not {}",
                batch.data().num_columns(),
                schema.fields().len()
            )));
        }
        if batch.data().num_rows() == 0 {
            return Ok(OperatorOutput::NeedMoreInput(None));
        }
        let bytes = array_bytes(std::slice::from_ref(batch));
        if task.memory.try_grow(bytes).is_err() {
            return Ok(OperatorOutput::NeedMemory { bytes });
        }
        pending.push(batch.clone());
        task.pending_bytes += bytes;
        Ok(OperatorOutput::NeedMoreInput(None))
    }

    /// The loop's change for the held batches, which it adds to the state; `None` when no row changed.
    async fn evaluate(&self, task: &mut Task) -> Result<Evaluated> {
        match self.run(task).await {
            Ok(output) => Ok(Evaluated::Done(output)),
            Err(Stop::Memory(missing)) => {
                let held = task.held_bytes();
                Ok(refused(&mut task.memory, held, missing))
            }
            Err(Stop::Error(e)) => Err(e),
        }
    }

    async fn run(&self, task: &mut Task) -> Step<Option<Batch>> {
        let rows = task.pending.iter().flatten().map(Batch::num_rows).sum();
        let scratch = epoch_scratch(task.pending_bytes, rows);
        charge(&mut task.memory, scratch)?;
        let mut running = self.running(task)?;
        let mut state = self.load_levels(task, running.group).await?;
        self.load_bases(task, &mut running).await?;

        let before = state.levels().to_vec();
        let changed = (running.bases.iter().flatten().flatten()).any(|base| !base.keys.is_empty());
        let mut epoch = state.begin(changed, self.spec.bounds);
        let anchor = task.pending.first().map_or(&[][..], Vec::as_slice);
        let anchor = self.delta_of(anchor)?;
        let out_bytes = self.levels(task, &mut running, &mut epoch, anchor).await?;
        let out = epoch.finish()?;

        let levels = level_writes(running.place(0)?, running.group, &before, state.levels())?;
        let level_bytes = running.write(0, levels)?;
        // The change as columns, once more beside its encoding.
        charge(&mut task.memory, level_bytes + 2 * out_bytes)?;
        let output = self.batch_of(&out)?;
        task.apply(running.writes, running.late_dropped);
        Ok(output)
    }

    /// An epoch's evaluation before its first level.
    fn running(&self, task: &Task) -> Result<Running> {
        let (_, micros) = (task.epoch)
            .ok_or_else(|| internal("a stream delta loop was evaluated before its epoch"))?;
        // The group of rows without a key: every input is routed there.
        let raw = NormKeyEncoder::new(&[])?.key_groups(&[], 1)?;
        let raw = (raw.first().copied())
            .ok_or_else(|| internal("a row without a key has no key group"))?;
        let ctx = TaskContext::for_stream(
            Arc::clone(task.exec.query()),
            Arc::clone(task.exec.executor()),
            krishiv_exec::OperatorId(self.spec.operator.0),
            "StreamDeltaLoop",
        )
        .with_epoch_time(micros);
        let locals = (self.spec.chains.iter())
            .map(|chain| chain.iter().map(|op| op.local_state(&ctx)).collect())
            .collect::<Result<_>>()?;
        Ok(Running {
            raw,
            group: own_group(raw, &task.groups)?,
            bases: Vec::with_capacity(self.spec.joins.len()),
            places: task.tables.iter().map(|table| table.place).collect(),
            writes: vec![Vec::new(); task.tables.len()],
            write_bytes: 0,
            locals,
            late_dropped: 0,
        })
    }

    /// The number of rows each level had after the last epoch.
    async fn load_levels(&self, task: &mut Task, group: KeyGroup) -> Step<LoopState> {
        let mut stored = Vec::new();
        let table = (task.tables.first())
            .ok_or_else(|| internal("a stream delta loop has no table of its levels"))?;
        let missing = table
            .load_entries(
                task.handle.as_ref(),
                &[],
                group,
                &mut task.memory,
                |key, rows| stored.push((key, rows)),
            )
            .await?;
        if let Some(missing) = missing {
            return Err(Stop::Memory(missing));
        }
        let mut levels = Vec::with_capacity(stored.len());
        for (at, (key, rows)) in (0_u32..).zip(stored) {
            // A level without rows has none above it, so the stored levels have no gap.
            if key != at.to_be_bytes() {
                let reason = format!("the rows of level {at} are missing");
                return Err(table
                    .corrupt(&encode_key(group, table.place.slot, &[]), reason)
                    .into());
            }
            levels.push(
                u64::try_from(rows).map_err(|_| internal("a level with fewer than no rows"))?,
            );
        }
        Ok(LoopState::from_levels(self.spec.operator.0, levels))
    }

    /// Takes the epoch's changes of every join side that does not read the loop, and their writes.
    async fn load_bases(&self, task: &mut Task, running: &mut Running) -> Step<()> {
        let none = Level { at: 0, delta: None };
        for (TermJoin { join, sides }, &first) in self.spec.joins.iter().zip(&self.first) {
            let mut bases = Vec::with_capacity(sides.len());
            let arrangements = join.arrangements()?;
            for (at, (side, mut arrangement)) in sides.iter().zip(arrangements).enumerate() {
                if side.looped {
                    bases.push(None);
                    continue;
                }
                let batches = self.eval(&side.term, &none, task, running).await?;
                let changes = join.changes(at, &batches)?;
                let keys = encoded_keys(&arrangement, &changes)?;
                let held = task.memory.size();
                load(
                    task,
                    first + at,
                    running.group,
                    &[],
                    &keys,
                    &mut arrangement,
                )
                .await?;
                let delta = prepare(&arrangement, &changes, join.spec.late)?;
                running.late_dropped += delta.late_retractions_dropped();
                arrangement.integrate(&delta)?;
                let place = running.place(first + at)?;
                let new = writes(&delta, place, running.group, |key| arrangement.weight(key));
                let bytes = running.write(first + at, new)?;
                hold_bytes(&mut task.memory, held + bytes)?;
                bases.push(Some(Base { changes, keys }));
            }
            running.bases.push(bases);
        }
        Ok(())
    }

    /// Follows the levels up from the change `delta` of the first one. Returns what the loop's change takes.
    async fn levels(
        &self,
        task: &mut Task,
        running: &mut Running,
        epoch: &mut LoopEpoch<'_>,
        mut delta: LoopDelta,
    ) -> Step<usize> {
        let start = task.memory.size();
        let written = running.write_bytes;
        let mut out_bytes = 0;
        loop {
            let bytes = delta_bytes(&delta);
            out_bytes += bytes;
            // The change, the same as columns, the sum so far and the writes stay; the rest is given back.
            let kept = start + (running.write_bytes - written) + 3 * bytes + out_bytes;
            hold_bytes(&mut task.memory, kept)?;
            let Some(at) = epoch.enter(&delta)? else {
                return Ok(out_bytes);
            };
            let level = Level {
                at,
                delta: self.batch_of(&delta)?,
            };
            let batches = self.eval(&self.spec.term, &level, task, running).await?;
            charge(&mut task.memory, array_bytes(&batches))?;
            delta = self.delta_of(&batches)?;
            // A long recursion takes a while: the other tasks run and a cancelled refresh stops here.
            yield_once().await;
        }
    }

    /// The rows of `batches` as a change of the loop.
    fn delta_of(&self, batches: &[Batch]) -> Result<LoopDelta> {
        if batches.is_empty() {
            return Ok(LoopDelta::default());
        }
        let (columns, weights) = concat(batches, self.spec.schema.fields().len())?;
        LoopDelta::from_columns(self.spec.operator.0, &columns, &weights)
    }

    /// The rows of `delta`; `None` when it has none.
    fn batch_of(&self, delta: &LoopDelta) -> Result<Option<Batch>> {
        if delta.is_empty() {
            return Ok(None);
        }
        let (columns, weights) = delta.to_columns(self.spec.schema.fields())?;
        let data = counted_batch(&self.spec.schema, columns, weights.len())?;
        let weights = Weights::Column(Int64Array::from(weights));
        Ok(Some(Batch::with_weights(data, weights)?))
    }

    /// The change of `term` at `level`. What its rows take is charged for, and given back by the caller.
    fn eval<'a>(
        &'a self,
        term: &'a Term,
        level: &'a Level,
        task: &'a mut Task,
        running: &'a mut Running,
    ) -> BoxFuture<'a, Step<Vec<Batch>>> {
        Box::pin(async move {
            match term {
                Term::Input(0) => Ok(level.delta.iter().cloned().collect()),
                Term::Input(input) => Ok((task.pending.get(*input).cloned()).ok_or_else(|| {
                    internal(format!("a stream delta loop has no input {input}"))
                })?),
                Term::Chain(chain, below) => {
                    let batches = self.eval(below, level, task, running).await?;
                    self.chain(*chain, batches, task, running)
                }
                Term::Union(branches) => {
                    let mut all = Vec::new();
                    for branch in branches {
                        all.extend(self.eval(branch, level, task, running).await?);
                    }
                    Ok(all)
                }
                Term::Join(at) => self.join(*at, level, task, running).await,
            }
        })
    }

    /// Runs `batches` through the stateless operators of chain `at`.
    fn chain(
        &self,
        at: usize,
        mut batches: Vec<Batch>,
        task: &mut Task,
        running: &mut Running,
    ) -> Step<Vec<Batch>> {
        let (Some(chain), Some(locals)) = (self.spec.chains.get(at), running.locals.get_mut(at))
        else {
            return Err(internal(format!("a stream delta loop has no chain {at}")).into());
        };
        for (operator, local) in chain.iter().zip(locals) {
            let mut next = Vec::with_capacity(batches.len());
            for batch in &batches {
                loop {
                    let (output, more) = match operator.execute(batch, local)? {
                        OperatorOutput::NeedMoreInput(output) => (output, false),
                        OperatorOutput::HaveMoreOutput(output) => (Some(output), true),
                        OperatorOutput::NeedMemory { bytes } => return Err(Stop::Memory(bytes)),
                        OperatorOutput::Finished(_) => {
                            return Err(internal("an operator of a recursive term ended").into());
                        }
                    };
                    if let Some(output) = output.filter(|output| output.num_rows() > 0) {
                        charge(&mut task.memory, array_bytes(std::slice::from_ref(&output)))?;
                        next.push(output);
                    }
                    if !more {
                        break;
                    }
                }
            }
            batches = next;
        }
        Ok(batches)
    }

    /// The change of the term's join `at` at `level`, whose writes it adds to `running`.
    async fn join(
        &self,
        at: usize,
        level: &Level,
        task: &mut Task,
        running: &mut Running,
    ) -> Step<Vec<Batch>> {
        let missing = || internal(format!("a stream delta loop has no join {at}"));
        let TermJoin { join, sides } = self.spec.joins.get(at).ok_or_else(missing)?;
        let first = *self.first.get(at).ok_or_else(missing)?;
        let mut arrangements = join.arrangements()?;
        // The sides that read the loop: their changes at this level.
        let mut looped = Vec::with_capacity(sides.len());
        let mut keys = BTreeSet::new();
        for (input, (side, arrangement)) in sides.iter().zip(&arrangements).enumerate() {
            if !side.looped {
                looped.push(None);
                continue;
            }
            let batches = self.eval(&side.term, level, task, running).await?;
            let rows = batches.iter().map(Batch::num_rows).sum();
            charge(&mut task.memory, epoch_scratch(array_bytes(&batches), rows))?;
            let changes = join.changes(input, &batches)?;
            keys.extend(encoded_keys(arrangement, &changes)?);
            looped.push(Some(changes));
        }
        let bases = running.bases.get(at).ok_or_else(missing)?;
        for base in bases.iter().flatten() {
            keys.extend(base.keys.iter().cloned());
        }
        if keys.is_empty() {
            return Ok(Vec::new());
        }

        let held = task.memory.size();
        let prefix = level.at.to_be_bytes();
        for (input, (side, arrangement)) in sides.iter().zip(&mut arrangements).enumerate() {
            let prefix = if side.looped { &prefix[..] } else { &[] };
            load(
                task,
                first + input,
                running.group,
                prefix,
                &keys,
                arrangement,
            )
            .await?;
        }
        let mut deltas = Vec::with_capacity(sides.len());
        for ((arrangement, looped), base) in arrangements.iter().zip(&looped).zip(bases) {
            deltas.push(match (looped, base) {
                // A level never takes back a row it does not have: its rows follow from what the loop had.
                (Some(changes), _) => prepare(arrangement, changes, LateRetraction::Error)?,
                (None, Some(base)) => prepare(arrangement, &base.changes, join.spec.late)?,
                (None, None) => return Err(internal("a side of a loop's join has no rows").into()),
            });
        }
        let (output, output_bytes) = join_change(
            join,
            &mut arrangements,
            &deltas,
            running.raw,
            &mut task.memory,
        )
        .await?;

        let mut kept = held + output_bytes;
        let changed = sides.iter().zip(&arrangements).zip(&deltas);
        for (input, ((side, arrangement), delta)) in changed.enumerate() {
            if side.looped {
                let place = running.place(first + input)?;
                let new = looped_writes(place, running.group, prefix, arrangement, delta)?;
                kept += running.write(first + input, new)?;
            }
        }
        hold_bytes(&mut task.memory, kept)?;
        Ok(output.into_iter().collect())
    }

    async fn barrier(&self, frame: BarrierFrame, task: &mut Task) -> Result<EmitStep> {
        if task.epoch.map(|(epoch, _)| epoch) != Some(frame.epoch) {
            return Err(internal(format!(
                "a barrier of epoch {} reached a stream delta loop in {:?}",
                frame.epoch.0, task.epoch
            )));
        }
        if task.pending.iter().any(|pending| !pending.is_empty()) {
            match self.evaluate(task).await? {
                Evaluated::Done(Some(output)) => return Ok(EmitStep::Batch(output)),
                Evaluated::Done(None) => {}
                Evaluated::NeedMemory(bytes) => return Ok(EmitStep::NeedMemory { bytes }),
            }
        }
        if frame.kind == BarrierKind::EpochOnly {
            return Ok(EmitStep::Done(None));
        }
        let handle = task.handle.as_mut();
        for table in &mut task.tables {
            table.stage(handle);
        }
        let snapshot = task.released.commit(handle, frame.epoch).await?;
        task.settle_memory();
        Ok(EmitStep::Done(Some(vec![snapshot])))
    }
}

/// The change of `join` for `deltas`, which it adds to `arrangements`, and what the change takes.
async fn join_change(
    join: &StreamDeltaJoin,
    arrangements: &mut [Arrangement],
    deltas: &[PreparedDelta],
    raw: u16,
    memory: &mut Reservation,
) -> Step<(Option<Batch>, usize)> {
    let mut joined = Joined::default();
    let output = if join.spec.null_safe.is_empty() {
        let mut kept = 0;
        let missing = join
            .pairs(memory, arrangements, deltas, raw, &mut joined, &mut kept)
            .await?;
        if let Some(missing) = missing {
            return Err(Stop::Memory(missing));
        }
        for (arrangement, delta) in arrangements.iter_mut().zip(deltas) {
            arrangement.integrate(delta)?;
        }
        charge(memory, joined.output_bytes())?;
        join.rows(joined)?
    } else {
        let (rows, bytes) = joined_size(arrangements, deltas);
        let width = join.spec.schema.fields().len();
        charge(memory, build_bytes(rows, bytes, width))?;
        join.join(arrangements, deltas, raw, &mut joined)?;
        charge(memory, joined.output_bytes())?;
        join.output(joined)?
    };
    let bytes = output
        .as_ref()
        .map_or(0, |b| array_bytes(std::slice::from_ref(b)));
    Ok((output, bytes))
}

fn prepare(
    arrangement: &Arrangement,
    changes: &Changes,
    late: LateRetraction,
) -> Result<PreparedDelta> {
    arrangement.prepare(&changes.keys, &changes.rows, &changes.weights, late)
}

fn encoded_keys(arrangement: &Arrangement, changes: &Changes) -> Result<BTreeSet<Vec<u8>>> {
    let rows = changes.weights.len();
    if rows == 0 {
        return Ok(BTreeSet::new());
    }
    let keys = arrangement.encoder().encode(&changes.keys, rows)?;
    Ok(keys.into_iter().collect())
}

/// Loads the rows of `keys` from `table`, whose state keys start with `prefix`, into `arrangement`.
async fn load(
    task: &mut Task,
    table: usize,
    group: KeyGroup,
    prefix: &[u8],
    keys: &BTreeSet<Vec<u8>>,
    arrangement: &mut Arrangement,
) -> Step<()> {
    let table = (task.tables.get(table)).ok_or_else(|| no_table(table))?;
    for key in keys {
        let missing = table
            .load_entries(
                task.handle.as_ref(),
                &[prefix, key].concat(),
                group,
                &mut task.memory,
                |mut row, weight| {
                    row.drain(..prefix.len());
                    arrangement.load_row(row, weight);
                },
            )
            .await?;
        if let Some(missing) = missing {
            return Err(Stop::Memory(missing));
        }
    }
    Ok(())
}

/// The state entries `delta` changes at the level `prefix`, with their weights in `arrangement`.
fn looped_writes(
    place: StatePlace,
    group: KeyGroup,
    prefix: [u8; 4],
    arrangement: &Arrangement,
    delta: &PreparedDelta,
) -> Result<Writes> {
    delta
        .rows()
        .map(|(key, row, _)| {
            let weight = arrangement.weight(&[key, row].concat());
            let state_key = [&prefix[..], key, row].concat();
            let operator = arrangement.operator_id();
            check_state_key_len(state_key.len(), operator, arrangement.state_name())?;
            Ok((encode_key(group, place.slot, &state_key), weight))
        })
        .collect()
}

/// The entries of the levels whose number of rows changed.
fn level_writes(
    place: StatePlace,
    group: KeyGroup,
    before: &[u64],
    after: &[u64],
) -> Result<Writes> {
    let mut writes = Vec::new();
    for at in 0..before.len().max(after.len()) {
        let rows = |of: &[u64]| of.get(at).copied().unwrap_or(0);
        if rows(before) == rows(after) {
            continue;
        }
        let level = u32::try_from(at).map_err(|e| internal(e.to_string()))?;
        let rows = i64::try_from(rows(after)).map_err(|e| internal(e.to_string()))?;
        let key = encode_key(group, place.slot, &level.to_be_bytes());
        writes.push((key, rows));
    }
    Ok(writes)
}

fn task_of(local: &mut LocalState) -> Result<&mut Task> {
    local
        .downcast_mut::<Task>()
        .ok_or_else(|| internal("a stream delta loop was given another operator's state"))
}

impl StreamStateOp for StreamDeltaLoop {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.spec.schema)
    }

    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async move { Ok(Box::new(self.start(ctx).await?) as LocalState) })
    }

    fn prefetch<'a>(
        &'a self,
        _input: u32,
        _batch: &'a Batch,
        _budget: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        Box::pin(async { Ok(PrefetchStep::Ready) })
    }

    fn process(&self, input: u32, batch: &Batch, local: &mut LocalState) -> Result<OperatorOutput> {
        self.hold(input, batch, task_of(local)?)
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
                    task.epoch = Some((epoch.epoch, epoch.batch_timestamp_us));
                }
                EmitTrigger::Barrier(frame) => return self.barrier(*frame, task).await,
                EmitTrigger::Watermark(_) | EmitTrigger::ProcessingTime { .. } => {}
            }
            Ok(EmitStep::Done(None))
        })
    }

    /// Nothing: the held changes and the writes since the last checkpoint must stay readable.
    fn spill<'a>(
        &'a self,
        _ctx: &'a StreamTaskContext,
        _target: usize,
        _local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async { Ok(0) })
    }

    fn take_late(&self, local: &mut LocalState) -> Vec<LateRows> {
        task_of(local).map_or_else(
            |_| Vec::new(),
            |task| take_dropped(self.spec.operator, &mut task.late_dropped),
        )
    }
}
