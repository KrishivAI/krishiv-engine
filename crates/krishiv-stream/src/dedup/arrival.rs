// SPDX-License-Identifier: Apache-2.0
//! The deduplication by key in a window of arrival time, for a file source with `krishiv.fileSource.dedupKeys` and
//! `krishiv.fileSource.dedupWindow` (`crate::sources::arrival`).
//!
//! [`ArrivalDedup`] runs a [`StreamDedup`] whose event time is the arrival time that the source wrote into the last
//! column of the rows. A key is remembered from its first row for the length of the window; later rows do not extend
//! it, and a row that arrives exactly at the end of the window is a new first row. A row with a null in any key column
//! has no key and always passes.
//!
//! The arrival time takes the place of the watermark. The watermark of the query lags an epoch behind and does not
//! move while the source is idle, so with it a row that comes back long after its window could still be dropped.
//! Here the arrival time of a batch evicts before the rows of the batch are looked up. The query's own watermark has
//! no effect. While nothing arrives nothing is evicted: the entries of an idle source stay until its next row.
//!
//! The state and its snapshots are those of [`StreamDedup`], with its rules for restoring.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{Array, BooleanArray, RecordBatch};
use arrow_schema::{DataType as ArrowType, SchemaRef, TimeUnit};
use arrow_select::concat::concat_batches;
use arrow_select::filter::filter_record_batch;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::exchange::stream::{BarrierFrame, BarrierKind};
use krishiv_exec::{LocalState, OperatorOutput, Result};
use krishiv_state::{StateBackend, StateOperatorId};
use krishiv_types::DataType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochContext, EpochId, WatermarkView};

use super::{
    DedupCounters, DedupKeyPart, DedupKind, DedupTime, StreamDedup, StreamDedupSpec, internal,
};
use crate::columns::key_column;
use crate::context::StreamTaskContext;
use crate::operator::{EmitStep, EmitTrigger, PrefetchStep, StreamStateOp};
use crate::state_layout::{OperatorLayout, RestoreFrom};
use crate::ttl::TtlStart;

/// No row is late and nothing is evicted.
const NO_WATERMARK: WatermarkView = WatermarkView {
    for_late_events_us: i64::MIN,
    for_eviction_us: i64::MIN,
};

/// What an [`ArrivalDedup`] is made from.
#[derive(Debug)]
pub struct ArrivalDedupSpec {
    /// The operator's identity in the checkpoint.
    pub operator: StateOperatorId,
    /// The input's schema. Its last column is the arrival time, which the output lacks.
    pub schema: SchemaRef,
    /// The key columns; not empty.
    pub keys: Vec<DedupKeyPart>,
    /// How long a key is remembered, in microseconds; above zero.
    pub window_us: i64,
    /// Where the state is kept.
    pub backend: Arc<dyn StateBackend>,
    /// Where its states are ([`ArrivalDedup::state_names`]).
    pub layout: OperatorLayout,
    /// The checkpoint to start from; `None` for new state.
    pub restore: Option<RestoreFrom>,
}

/// The first row of every key in a window of arrival time.
#[derive(Debug)]
pub struct ArrivalDedup {
    inner: StreamDedup,
    keys: Vec<DedupKeyPart>,
    /// The ordinal of the arrival time.
    arrival: usize,
    schema: SchemaRef,
}

/// One task.
struct Task {
    inner: LocalState,
    epoch: Option<EpochId>,
    /// The newest arrival time seen, up to which the inner operator has evicted.
    arrived_us: Option<i64>,
    /// The batch between its prefetch and the end of its processing.
    open: Option<Split>,
}

/// A batch, its rows with a key apart from those without.
struct Split {
    /// `None` when no row has a key.
    keyed: Option<Batch>,
    keyless: Option<RecordBatch>,
}

/// How the inner operator deduplicates.
fn kind(window_us: i64) -> DedupKind {
    DedupKind::WithinWatermark {
        delay_us: window_us,
    }
}

impl ArrivalDedup {
    /// The operator.
    ///
    /// # Errors
    /// An internal error when the last column is not a timestamp in microseconds, the window is not above zero, or a
    /// key is missing or not a column of the data.
    pub fn new(spec: ArrivalDedupSpec) -> Result<Self> {
        let fields = spec.schema.fields();
        let Some(arrival) = fields.len().checked_sub(1).filter(|&last| {
            matches!(
                fields[last].data_type(),
                ArrowType::Timestamp(TimeUnit::Microsecond, _)
            )
        }) else {
            return Err(internal(
                "the input of an arrival deduplication has no arrival time",
            ));
        };
        if spec.window_us <= 0 {
            return Err(internal("the window of an arrival deduplication is empty"));
        }
        if spec.keys.iter().any(|key| key.ordinal >= arrival) {
            return Err(internal(
                "a key of an arrival deduplication is no column of the data",
            ));
        }
        let ordinals: Vec<usize> = (0..arrival).collect();
        let schema = spec.schema.project(&ordinals);
        Ok(Self {
            schema: Arc::new(schema.map_err(|e| arrow_error(&e))?),
            arrival,
            keys: spec.keys.clone(),
            inner: StreamDedup::new(StreamDedupSpec {
                operator: spec.operator,
                schema: spec.schema,
                keys: spec.keys,
                time: Some(DedupTime {
                    ordinal: arrival,
                    window: false,
                }),
                kind: kind(spec.window_us),
                backend: spec.backend,
                layout: spec.layout,
                restore: spec.restore,
                // The arrival window bounds the state.
                ttl: TtlStart::default(),
            })?,
        })
    }

    /// The names of the states of a deduplication on `keys` in a window of `window_us`, which its layout must place.
    ///
    /// # Errors
    /// A key type that has no key encoding.
    pub fn state_names(keys: &[DedupKeyPart], window_us: i64) -> Result<Vec<String>> {
        let types: Vec<DataType> = keys.iter().map(|key| key.data_type.clone()).collect();
        StreamDedup::state_names(&types, kind(window_us))
    }

    /// The rows dropped and stored so far; rows without a key are in neither count.
    ///
    /// # Errors
    /// An internal error when `local` is not a state of this operator.
    pub fn counters(&self, local: &mut LocalState) -> Result<DedupCounters> {
        self.inner.counters(&mut task_of(local)?.inner)
    }

    /// The one arrival time of a batch; `None` without rows.
    fn arrival_of(&self, data: &RecordBatch) -> Result<Option<i64>> {
        let times = data
            .columns()
            .get(self.arrival)
            .and_then(|c| c.as_primitive_opt::<TimestampMicrosecondType>())
            .ok_or_else(|| internal("a batch of a file source has no arrival time"))?;
        let Some(&first) = times.values().first() else {
            return Ok(None);
        };
        if times.null_count() > 0 || times.values().iter().any(|&t| t != first) {
            return Err(internal(
                "the rows of a file source's batch have not one arrival time",
            ));
        }
        Ok(Some(first))
    }

    fn split(&self, batch: &Batch) -> Result<Split> {
        let data = batch.data();
        let mut nulls = Vec::with_capacity(self.keys.len());
        for key in &self.keys {
            let column = key_column(data, key.ordinal, key.field)?;
            nulls.extend(column.logical_nulls().filter(|n| n.null_count() > 0));
        }
        if nulls.is_empty() {
            return Ok(Split {
                keyed: Some(batch.clone()),
                keyless: None,
            });
        }
        let has_key: Vec<bool> = (0..data.num_rows())
            .map(|row| nulls.iter().all(|n| n.is_valid(row)))
            .collect();
        let some = has_key.contains(&true);
        let keyless: BooleanArray = has_key.iter().map(|has| Some(!has)).collect();
        let keyed = BooleanArray::from(has_key);
        let pick = |rows| filter_record_batch(data, rows).map_err(|e| arrow_error(&e));
        Ok(Split {
            keyed: some.then(|| pick(&keyed)).transpose()?.map(Batch::new),
            keyless: Some(pick(&keyless)?),
        })
    }

    /// Lets the inner operator forget what expired up to `arrival_us`, before it looks at rows that arrived then.
    async fn advance(&self, arrival_us: i64, task: &mut Task) -> Result<()> {
        match task.arrived_us {
            Some(last) if last == arrival_us => return Ok(()),
            Some(last) if last > arrival_us => {
                return Err(internal("the arrival time of a file source went back"));
            }
            _ => {}
        }
        let Some(epoch) = task.epoch else {
            return Err(internal(
                "rows reached an arrival deduplication outside an epoch",
            ));
        };
        let evict = EmitTrigger::Watermark(WatermarkView {
            for_eviction_us: arrival_us,
            ..NO_WATERMARK
        });
        let end = EmitTrigger::Barrier(BarrierFrame {
            epoch,
            kind: BarrierKind::EpochOnly,
        });
        for trigger in [evict, end] {
            match self.inner.emit(&trigger, &mut task.inner).await? {
                EmitStep::Done(None) => {}
                _ => return Err(internal("a deduplication emitted something as it evicted")),
            }
        }
        task.arrived_us = Some(arrival_us);
        Ok(())
    }

    /// The rows of the output, without their arrival time.
    fn output(&self, parts: &[RecordBatch]) -> Result<Option<Batch>> {
        let ordinals: Vec<usize> = (0..self.arrival).collect();
        let all;
        let rows = match parts {
            [] => return Ok(None),
            [one] => one,
            [first, ..] => {
                all = concat_batches(&first.schema(), parts).map_err(|e| arrow_error(&e))?;
                &all
            }
        };
        let rows = rows.project(&ordinals).map_err(|e| arrow_error(&e))?;
        Ok(Some(Batch::new(rows)))
    }
}

fn arrow_error(e: &arrow_schema::ArrowError) -> KrishivError {
    internal(format!("an arrival deduplication: {e}"))
}

fn task_of(local: &mut LocalState) -> Result<&mut Task> {
    local
        .downcast_mut::<Task>()
        .ok_or_else(|| internal("not the state of an arrival deduplication"))
}

impl StreamStateOp for ArrivalDedup {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn local_state<'a>(&'a self, ctx: &'a StreamTaskContext) -> BoxFuture<'a, Result<LocalState>> {
        Box::pin(async move {
            Ok(Box::new(Task {
                inner: self.inner.local_state(ctx).await?,
                epoch: None,
                arrived_us: None,
                open: None,
            }) as LocalState)
        })
    }

    fn prefetch<'a>(
        &'a self,
        input: u32,
        batch: &'a Batch,
        budget: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<PrefetchStep>> {
        Box::pin(async move {
            let task = task_of(local)?;
            if !batch.is_unweighted() {
                return Err(internal(
                    "rows with weights reached an arrival deduplication",
                ));
            }
            // Again for a batch that is open already: the inner operator looks its keys up once.
            if task.open.is_none() {
                if let Some(arrival_us) = self.arrival_of(batch.data())? {
                    self.advance(arrival_us, task).await?;
                }
                task.open = Some(self.split(batch)?);
            }
            match task.open.as_ref().and_then(|open| open.keyed.as_ref()) {
                Some(keyed) => {
                    let inner = &mut task.inner;
                    self.inner.prefetch(input, keyed, budget, inner).await
                }
                None => Ok(PrefetchStep::Ready),
            }
        })
    }

    /// The first rows of their keys, then the rows without a key.
    fn process(
        &self,
        input: u32,
        _batch: &Batch,
        local: &mut LocalState,
    ) -> Result<OperatorOutput> {
        let task = task_of(local)?;
        let Some(open) = &task.open else {
            return Err(internal(
                "an arrival deduplication got a batch it did not look up",
            ));
        };
        let mut parts = Vec::with_capacity(2);
        if let Some(keyed) = &open.keyed {
            match self.inner.process(input, keyed, &mut task.inner)? {
                OperatorOutput::NeedMoreInput(passed) => {
                    parts.extend(passed.map(|batch| batch.data().clone()));
                }
                // The batch stays open: the driver calls again with the same one.
                OperatorOutput::NeedMemory { bytes } => {
                    return Ok(OperatorOutput::NeedMemory { bytes });
                }
                _ => return Err(internal("a deduplication wants something unknown")),
            }
        }
        parts.extend(open.keyless.clone());
        task.open = None;
        Ok(OperatorOutput::NeedMoreInput(self.output(&parts)?))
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
                    let epoch = EpochContext {
                        watermark: NO_WATERMARK,
                        ..EpochContext::clone(epoch)
                    };
                    let start = EmitTrigger::EpochStart(Arc::new(epoch));
                    self.inner.emit(&start, &mut task.inner).await
                }
                EmitTrigger::Watermark(_) => Ok(EmitStep::Done(None)),
                EmitTrigger::Barrier(_) if task.open.is_some() => Err(internal(
                    "a barrier reached an arrival deduplication inside a batch",
                )),
                EmitTrigger::Barrier(_) | EmitTrigger::ProcessingTime { .. } => {
                    self.inner.emit(trigger, &mut task.inner).await
                }
            }
        })
    }

    fn spill<'a>(
        &'a self,
        ctx: &'a StreamTaskContext,
        target: usize,
        local: &'a mut LocalState,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let inner = &mut task_of(local)?.inner;
            self.inner.spill(ctx, target, inner).await
        })
    }
}

#[cfg(test)]
mod tests;
