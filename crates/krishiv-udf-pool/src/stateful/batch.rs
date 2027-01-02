// SPDX-License-Identifier: Apache-2.0
//! `transformWithState` of a batch query (Spark's `TransformWithStateInPySparkExec` without a stream): each partition
//! runs the streaming operator for one epoch over a state in memory, which is dropped with the partition.
//!
//! The engine calls it as a grouped map, or as a cogroup with the initial state as side 0 (`krishiv_exec`,
//! `python_relation`): a [`BatchTask`] takes the frames on the driver and has no thread of its own besides the caller's.
//!
//! **Clocks.** The batch time is the time at which the query was prepared, and there is no watermark: the code reads
//! -1, as in Spark. So the timers up to now fire once, after the rows, and later ones never.
//!
//! **Memory.** The rows of a partition and its state are charged to the query, on a consumer of the task's own; the
//! query fails with `UNABLE_TO_ACQUIRE_MEMORY` when they do not fit. Frames of less than [`JOINED_ROWS`] rows wait to
//! be copied into one batch, as the operator would charge each its whole input buffers. They are charged their rows'
//! bytes, and that before anything of them is copied, until the operator takes the joined rows and charges those. At
//! [`JOINED_BYTES`], or when there is no room for the next frame, they wait no longer.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::{RecordBatch, RecordBatchOptions};
use arrow_schema::{Field, Schema, SchemaRef};
use futures::channel::oneshot;
use futures::future::BoxFuture;
use futures::lock::Mutex as AsyncMutex;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::carrier::recarried_array;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::python_relation::{
    Frame, PreparedRelationUdf, RelationCallSpec, RelationSlot, RelationSlots, StatefulCall,
    UdfTask, frame_bytes, joined_frames,
};
use krishiv_exec::{LocalState, OperatorOutput, TaskContext};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_memory::{MemoryPool, Reservation};
use krishiv_plan::StatefulKind;
use krishiv_plan::analyzer::OutputMode;
use krishiv_state::{MemoryBackend, StateOperatorId};
use krishiv_stream::context::StreamTaskContext;
use krishiv_stream::operator::{EmitStep, EmitTrigger, StreamStateOp};
use krishiv_stream::state_layout::OperatorLayout;
use krishiv_stream::stateful::{
    ProcessorCaller, ProcessorKind, ProcessorSpec, StatefulOperator, StatefulOperatorSpec, TimeMode,
};
use krishiv_types::arrow::client_arrow_type;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, EpochId, QueryId, TaskId, WatermarkView};
use krishiv_types::{DataType, StructField, StructType};

use super::caller::{CallerFactory, StatefulCallSpec};
use super::protocol::SchemaParser;
use crate::calls::TaskSlot;
use crate::relation::{PoolSlots, task_slot};

/// The input port of the initial state in a [`StatefulOperator`]; its data comes on port 0.
const INITIAL_STATE: u32 = 1;

type Result<T, E = KrishivError> = std::result::Result<T, E>;

/// Frames are joined up to this many rows before the operator takes them.
const JOINED_ROWS: usize = 8_192;
/// And up to this many bytes.
const JOINED_BYTES: usize = 16 << 20;
/// A call of the user's code ends with the key that brings it to so many rows.
const MAX_ROWS_PER_CALL: usize = 10_000;
/// The only epoch of a task.
const EPOCH: EpochId = EpochId(0);

fn internal(message: impl Into<String>) -> KrishivError {
    InternalError {
        message: message.into(),
    }
    .into()
}

/// The names and types of the key columns, which lead every side.
fn keys(spec: &RelationCallSpec) -> impl Iterator<Item = (&String, &DataType)> {
    let names = spec.input_names.first().into_iter().flatten();
    let types = spec.input_types.first().into_iter().flatten();
    names.zip(types).take(spec.key_count)
}

/// The call of `spec` as the pool's stateful callers take it.
///
/// `watermark_present` is whether the query defines a watermark, which a batch query never does.
pub(crate) fn call_spec(
    spec: &RelationCallSpec,
    watermark_present: bool,
    parse: SchemaParser,
) -> Result<StatefulCallSpec> {
    let key: Vec<StructField> = keys(spec)
        .map(|(name, t)| StructField::new(name.clone(), t.clone(), true))
        .collect();
    if key.len() != spec.key_count {
        return Err(internal("a stateful Python call without its key columns"));
    }
    let state = match spec.stateful.as_ref().map(|call| &call.kind) {
        Some(StatefulKind::GroupState { state, .. }) => match state {
            DataType::Struct(state) => Some(state.clone()),
            _ => {
                return Err(internal(
                    "applyInPandasWithState with a state that is no struct",
                ));
            }
        },
        _ => None,
    };
    Ok(StatefulCallSpec {
        name: spec.name.clone(),
        version: spec.version,
        eval_type: spec.eval_type.code(),
        key: StructType::new(key),
        leading_keys: spec.key_count,
        state,
        watermark_present,
        conf: spec.conf.clone(),
        parse,
    })
}

/// The call site `spec`, whose stateful part is `call`.
pub(crate) fn prepare(
    factory: CallerFactory,
    slots: Arc<PoolSlots>,
    spec: &RelationCallSpec,
    call: &StatefulCall,
) -> Result<Arc<dyn PreparedRelationUdf>> {
    let StatefulKind::TransformWithState(mode) = &call.kind else {
        return Err(internal("applyInPandasWithState in a batch query"));
    };
    let mode = match mode {
        krishiv_plan::TimeMode::None => TimeMode::None,
        krishiv_plan::TimeMode::ProcessingTime => TimeMode::ProcessingTime,
        krishiv_plan::TimeMode::EventTime => TimeMode::EventTime,
    };
    let mut sides = spec
        .input_names
        .iter()
        .zip(&spec.input_types)
        .map(|(names, types)| operator_schema(names, types, spec.key_count));
    let (input_schema, initial_state_schema) = match (sides.next(), sides.next(), sides.next()) {
        (Some(input), None, None) => (input, None),
        (Some(initial), Some(input), None) => (input, Some(initial)),
        _ => return Err(internal("a stateful Python call has one or two inputs")),
    };
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_micros()).ok())
        .ok_or_else(|| internal("the system clock is out of range"))?;
    Ok(Arc::new(BatchCall {
        factory: Arc::new(factory),
        slots,
        processor: ProcessorSpec {
            kind: ProcessorKind::TransformWithState(mode),
            event_time_ttl: call.event_time_ttl,
            // A batch query keeps no state, so nothing compares it.
            output_mode: OutputMode::Append,
            key_fields: keys(spec)
                .map(|(name, t)| Field::new(name, t.to_arrow(), true))
                .collect(),
            input_schema,
            output_schema: Arc::clone(&spec.output_arrow),
            initial_state_schema,
        },
        key_types: keys(spec).map(|(_, t)| t.clone()).collect(),
        now,
    }))
}

/// A side's schema as the operator takes it: the keys as the engine stores them, for the state, and the other columns
/// as the user's code reads them.
fn operator_schema(names: &[String], types: &[DataType], keys: usize) -> SchemaRef {
    let fields: Vec<Field> = names
        .iter()
        .zip(types)
        .enumerate()
        .map(|(i, (name, t))| {
            let arrow = t.to_arrow();
            let arrow = if i < keys {
                arrow
            } else {
                client_arrow_type(&arrow)
            };
            Field::new(name, arrow, true)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

/// A prepared `transformWithState` of a batch query.
struct BatchCall {
    factory: Arc<CallerFactory>,
    slots: Arc<PoolSlots>,
    processor: ProcessorSpec,
    key_types: Vec<DataType>,
    /// When the query was prepared, in microseconds: the batch time of every task.
    now: i64,
}

impl PreparedRelationUdf for BatchCall {
    fn open(&self, _slot: Option<RelationSlot>) -> Result<Box<dyn UdfTask>> {
        Err(internal(
            "a stateful Python task was opened without a context",
        ))
    }

    fn open_in(
        &self,
        pool: &Arc<dyn MemoryPool>,
        slot: Option<RelationSlot>,
        context: Option<&dyn Fn() -> Arc<TaskContext>>,
    ) -> Result<Box<dyn UdfTask>> {
        let context =
            context.ok_or_else(|| internal("a stateful Python task was opened outside a query"))?;
        let slot = task_slot(&self.factory.pool, &self.factory.owner, slot)?;
        let (ended, end) = oneshot::channel();
        let exec = context();
        Ok(Box::new(BatchTask {
            two_sided: self.processor.initial_state_schema.is_some(),
            ended: Mutex::new(Some(ended)),
            end: AsyncMutex::new(Some(end)),
            epoch: AsyncMutex::new(Epoch {
                operator: self.operator(slot, pool)?,
                input: Arc::clone(&self.processor.input_schema),
                initial: self.processor.initial_state_schema.clone(),
                keys: self.key_types.len(),
                now: self.now,
                held: exec.consumer().reservation(),
                exec,
                local: None,
                waiting: [Waiting::default(), Waiting::default()],
            }),
        }))
    }

    fn capacity(&self) -> Option<Arc<dyn RelationSlots>> {
        Some(Arc::clone(&self.slots) as Arc<dyn RelationSlots>)
    }
}

impl BatchCall {
    /// The operator of one task, whose caller holds `slot` and charges its worker to `pool`.
    fn operator(&self, slot: TaskSlot, pool: &Arc<dyn MemoryPool>) -> Result<StatefulOperator> {
        let memory = Arc::clone(pool);
        let factory = Arc::clone(&self.factory);
        let slot = Mutex::new(Some(slot));
        let keys = self.key_types.len();
        let callers = move || -> Result<Box<dyn ProcessorCaller>> {
            let slot = slot
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .ok_or_else(|| internal("a stateful Python task asked for a second caller"))?;
            Ok(Box::new(factory.caller_in(
                slot,
                true,
                Some(Arc::clone(&memory)),
            )?))
        };
        let ordinals: Vec<usize> = (0..keys).collect();
        // The state lives for this query only, so its slot is the first one.
        let state = StatefulOperator::state_name(&self.key_types)?;
        let layout = OperatorLayout::assign([state.as_str()], &BTreeMap::new(), &mut 0)?;
        StatefulOperator::new(StatefulOperatorSpec {
            operator: StateOperatorId(0),
            layout,
            processor: self.processor.clone(),
            initial_state_key_ordinals: match self.processor.initial_state_schema {
                Some(_) => ordinals.clone(),
                None => Vec::new(),
            },
            key_ordinals: ordinals,
            key_types: self.key_types.clone(),
            event_time: None,
            backend: Arc::new(MemoryBackend::new()),
            restore: None,
            callers: Arc::new(callers),
            max_rows_per_call: MAX_ROWS_PER_CALL,
        })
    }
}

/// One partition's task.
struct BatchTask {
    /// Side 0 is the initial state and side 1 the input; else side 0 is the input.
    two_sided: bool,
    /// Told when the last frame was taken.
    ended: Mutex<Option<oneshot::Sender<()>>>,
    /// Waited for by the first call of `next`.
    end: AsyncMutex<Option<oneshot::Receiver<()>>>,
    epoch: AsyncMutex<Epoch>,
}

/// Frames that wait to be joined.
#[derive(Default)]
struct Waiting {
    frames: Vec<RecordBatch>,
    rows: usize,
    /// Their part of [`Epoch::held`].
    bytes: usize,
}

/// The operator and its one epoch.
struct Epoch {
    operator: StatefulOperator,
    input: SchemaRef,
    initial: Option<SchemaRef>,
    keys: usize,
    now: i64,
    exec: Arc<TaskContext>,
    /// From the first frame until the end of the output.
    local: Option<LocalState>,
    /// By the operator's input: the rows, then the initial state.
    waiting: [Waiting; 2],
    /// The bytes of the waiting frames.
    held: Reservation,
}

impl Epoch {
    /// Opens the user's code and starts the epoch.
    async fn open(&mut self) -> Result<()> {
        let context = StreamTaskContext {
            query: QueryId(0),
            task: TaskId {
                fragment: 0,
                partition: 0,
            },
            generation: 0,
            writer: krishiv_stream::WriterId::random(),
            conf: Arc::new(BTreeMap::new()),
            key_groups: 0..KEY_GROUPS,
            released: krishiv_stream::ReleasedThrough::default(),
            exec: Arc::clone(&self.exec),
        };
        let mut local = self.operator.local_state(&context).await?;
        let start = EmitTrigger::EpochStart(Arc::new(EpochContext {
            epoch: EPOCH,
            batch_timestamp_us: self.now,
            watermark: WatermarkView {
                for_late_events_us: i64::MIN,
                for_eviction_us: i64::MIN,
            },
        }));
        self.operator.emit(&start, &mut local).await?;
        self.local = Some(local);
        Ok(())
    }

    /// Takes a frame of the operator's input `port`.
    async fn take(&mut self, port: u32, frame: RecordBatch) -> Result<()> {
        if self.local.is_none() {
            self.open().await?;
        }
        let rows = frame.num_rows();
        if rows == 0 {
            return Ok(());
        }
        // A frame is a slice of its input batch, whose whole buffers it keeps: one much smaller than those is copied.
        let (kept, own) = (frame.get_array_memory_size(), frame_bytes(&frame));
        let (frame, bytes) = if kept / 2 <= own {
            self.reserve(kept)?;
            (frame, kept)
        } else {
            // The rows are taken by an index, then their strings are copied once more.
            let peak = own
                .saturating_mul(2)
                .saturating_add(rows.saturating_mul(size_of::<u32>()));
            self.reserve(peak)?;
            let copy = joined_frames(std::slice::from_ref(&frame))?;
            drop(frame);
            let bytes = copy.get_array_memory_size();
            if let Some(more) = bytes.checked_sub(peak) {
                self.reserve(more)?;
            } else {
                self.held.shrink(peak - bytes);
            }
            (copy, bytes)
        };
        let waiting = self.waiting(port);
        waiting.rows += rows;
        waiting.bytes += bytes;
        waiting.frames.push(frame);
        if waiting.rows >= JOINED_ROWS || waiting.bytes >= JOINED_BYTES {
            self.flush(port)?;
        }
        Ok(())
    }

    /// Charges `bytes` more to the query; without room for them, the frames that wait go to the operator first.
    fn reserve(&mut self, bytes: usize) -> Result<()> {
        if self.held.try_grow(bytes).is_err() {
            self.flush(INITIAL_STATE)?;
            self.flush(0)?;
            self.held.try_grow(bytes)?;
        }
        Ok(())
    }

    fn waiting(&mut self, port: u32) -> &mut Waiting {
        let [input, initial] = &mut self.waiting;
        if port == INITIAL_STATE {
            initial
        } else {
            input
        }
    }

    /// Gives the operator the waiting frames of `port`, joined. The join is a copy that is not charged until the
    /// operator takes it; it is never larger than `JOINED_BYTES` and one frame.
    fn flush(&mut self, port: u32) -> Result<()> {
        let waiting = std::mem::take(self.waiting(port));
        if waiting.frames.is_empty() {
            return Ok(());
        }
        let schema = match (&self.initial, port) {
            (Some(initial), INITIAL_STATE) => initial,
            _ => &self.input,
        };
        let rows = joined_frames(&waiting.frames)?;
        let batch = Batch::new(stored(&rows, schema, self.keys)?);
        // The operator charges the copy.
        self.held.shrink(waiting.bytes);
        drop(waiting);
        let local = self
            .local
            .as_mut()
            .ok_or_else(|| internal("a stateful Python task got rows before it was opened"))?;
        while let OperatorOutput::NeedMemory { bytes } =
            self.operator.process(port, &batch, local)?
        {
            make_room(&self.exec, bytes)?;
        }
        Ok(())
    }

    /// The next rows of the output; `None` at its end, when the worker is back in the pool.
    async fn output(&mut self) -> Result<Option<RecordBatch>> {
        let Some(local) = &mut self.local else {
            return Ok(None);
        };
        let barrier = EmitTrigger::Barrier(BarrierFrame {
            epoch: EPOCH,
            kind: BarrierKind::EpochOnly,
        });
        loop {
            match self.operator.emit(&barrier, local).await? {
                EmitStep::Batch(batch) if batch.data().num_rows() > 0 => {
                    return Ok(Some(batch.data().clone()));
                }
                EmitStep::Batch(_) | EmitStep::Continue => {}
                EmitStep::NeedMemory { bytes } => make_room(&self.exec, bytes)?,
                EmitStep::Done(_) => {
                    self.local = None;
                    return Ok(None);
                }
            }
        }
    }
}

/// `rows` with their first `keys` columns as the engine stores them.
fn stored(rows: &RecordBatch, schema: &SchemaRef, keys: usize) -> Result<RecordBatch> {
    let columns = rows
        .columns()
        .iter()
        .zip(schema.fields())
        .enumerate()
        .map(|(i, (column, field))| {
            if i < keys {
                recarried_array(column, field.data_type())
            } else {
                Ok(Arc::clone(column))
            }
        })
        .collect::<Result<Vec<_>>>()?;
    // Rows without a column still count.
    let options = RecordBatchOptions::new().with_row_count(Some(rows.num_rows()));
    RecordBatch::try_new_with_options(Arc::clone(schema), columns, &options).map_err(|e| {
        internal(format!(
            "the rows of a stateful Python call differ from its schema: {e}"
        ))
    })
}

/// Fails unless the query has `bytes` more now, which the operator then asks for again.
fn make_room(exec: &TaskContext, bytes: usize) -> Result<()> {
    let mut room = exec.consumer().reservation();
    Ok(room.try_grow(bytes)?)
}

impl UdfTask for BatchTask {
    fn send(&self, frame: Frame) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            match frame {
                Frame::Batch { side, batch } => {
                    let port = if self.two_sided && side == 0 {
                        INITIAL_STATE
                    } else {
                        0
                    };
                    self.epoch.lock().await.take(port, batch).await
                }
                Frame::EndGroup => Ok(()),
                Frame::End => {
                    let mut epoch = self.epoch.lock().await;
                    epoch.flush(INITIAL_STATE)?;
                    epoch.flush(0)?;
                    drop(epoch);
                    let ended = self
                        .ended
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .take();
                    if let Some(ended) = ended {
                        // Nobody waits when the results are not read any more.
                        let _ = ended.send(());
                    }
                    Ok(())
                }
            }
        })
    }

    fn next(&self) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        Box::pin(async move {
            let mut end = self.end.lock().await;
            if let Some(wait) = end.as_mut() {
                wait.await
                    .map_err(|_| internal("a stateful Python task lost its end"))?;
                *end = None;
            }
            drop(end);
            self.epoch.lock().await.output().await
        })
    }
}

#[cfg(test)]
#[path = "batch_tests.rs"]
mod tests;
