// SPDX-License-Identifier: Apache-2.0
//! Repartition inside one task: rows with equal key columns go to one driver.
//!
//! A table write keeps one open file per partition value and driver, so without
//! this every driver writes its own file for every partition value. The operator
//! is a pipeline breaker, not a plan exchange: it hashes the key columns into
//! buckets, keeps them in memory or spills them, and hands each bucket to
//! exactly one driver.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::{Array, RecordBatch, UInt32Array};
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_memory::{Reservation, SpillFile, SpillReader, SpillScope, SpillSignal};
use krishiv_types::batch::Batch;

use crate::context::{QueryContext, TaskContext};
use crate::error::{Result, internal};
use crate::executor::{Executor, run_blocking};
use crate::operator::{GlobalState, LocalState, Sink, SinkStatus, Source};
use crate::operators::{global_ref, local_mut};
use crate::physical::HashScheme;
use crate::pipeline::{ExecNode, PipelineBuilder};
use crate::planner::WriteClustering;
use crate::sync::{Mutex, lock};

/// Buckets per driver: more than one, so a driver that finishes a small bucket
/// takes another while a hot key is still being written.
const BUCKETS_PER_DRIVER: usize = 4;

/// Sends the rows of `input` with equal values in the `keys` columns to one
/// driver of the parent pipeline.
pub(crate) struct Repartition {
    /// The rows to repartition; insert-only.
    pub(crate) input: Arc<dyn ExecNode>,
    /// Computes the key columns of a batch.
    pub(crate) keys: Arc<dyn WriteClustering>,
    /// The schema of `input`.
    pub(crate) schema: SchemaRef,
    /// Where buckets go under memory pressure; `None` disables spilling.
    pub(crate) spill: Option<SpillScope>,
}

impl fmt::Debug for Repartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Repartition")
            .field("input", &self.input)
            .field("keys", &self.keys)
            .finish_non_exhaustive()
    }
}

impl ExecNode for Repartition {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> Result<()> {
        // One driver already sees every row: nothing to do.
        let drivers = b.parallelism();
        if drivers == Some(1) {
            return Arc::clone(&self.input).build_pipelines(b);
        }
        let buckets = drivers.unwrap_or(16).max(1) * BUCKETS_PER_DRIVER;
        let buckets =
            u32::try_from(buckets).map_err(|_| internal("too many buckets".to_owned()))?;
        let shared = Arc::new(Split {
            keys: Arc::clone(&self.keys),
            schema: Arc::clone(&self.schema),
            spill: self.spill.clone(),
            buckets,
        });
        let sink = b.child_pipeline(
            Arc::clone(&shared) as Arc<dyn Sink>,
            Arc::clone(&self.input),
        )?;
        b.set_breaker_source(Arc::new(Buckets(shared)) as Arc<dyn Source>, sink)?;
        Ok(())
    }
}

/// The sink side.
struct Split {
    keys: Arc<dyn WriteClustering>,
    schema: SchemaRef,
    spill: Option<SpillScope>,
    buckets: u32,
}

/// One bucket's rows: what was spilled, then what is still in memory.
#[derive(Default)]
struct Bucket {
    files: Vec<Arc<SpillFile>>,
    batches: Vec<RecordBatch>,
}

/// A set of buckets and the memory their in-memory batches hold.
struct Held {
    buckets: Vec<Bucket>,
    reservation: Reservation,
}

struct SplitLocal {
    held: Held,
    signal: Arc<SpillSignal>,
    hashes: Vec<u32>,
}

/// What the drivers combined, then handed out one bucket at a time.
#[derive(Default)]
struct SplitGlobal {
    buckets: Mutex<Vec<Bucket>>,
    /// Reservations for the batches in `buckets`; dropped with the state.
    reservations: Mutex<Vec<Reservation>>,
    next: AtomicUsize,
}

fn empty_buckets(n: u32) -> Vec<Bucket> {
    (0..n).map(|_| Bucket::default()).collect()
}

/// Gives back `bytes` of the memory held for the in-memory batches, as one of
/// them leaves for the writer.
fn release(reservations: &Mutex<Vec<Reservation>>, mut bytes: usize) {
    for reservation in lock(reservations).iter_mut() {
        let part = bytes.min(reservation.size());
        reservation.shrink(part);
        bytes -= part;
        if bytes == 0 {
            break;
        }
    }
}

impl Split {
    /// Appends each row of `data` to the bucket of its key.
    fn route(&self, data: &RecordBatch, local: &mut SplitLocal) -> Result<()> {
        let keys = self.keys.keys(data)?;
        if keys.iter().any(|k| k.len() != data.num_rows()) {
            return Err(internal("repartition key of the wrong length".to_owned()));
        }
        let columns: Vec<_> = keys.iter().map(AsRef::as_ref).collect();
        local.hashes.clear();
        HashScheme::KeyGroupV1.partitions(&columns, self.buckets, &mut local.hashes)?;
        let Some(&first) = local.hashes.first() else {
            return Ok(());
        };
        let buckets = &mut local.held.buckets;
        if local.hashes.iter().all(|&h| h == first) {
            let bucket = buckets
                .get_mut(first as usize)
                .ok_or_else(|| internal("bucket out of range".to_owned()))?;
            bucket.batches.push(data.clone());
            return Ok(());
        }
        let mut rows = vec![Vec::new(); buckets.len()];
        for (row, &h) in (0u32..).zip(&local.hashes) {
            rows.get_mut(h as usize)
                .ok_or_else(|| internal("bucket out of range".to_owned()))?
                .push(row);
        }
        for (bucket, rows) in buckets.iter_mut().zip(rows) {
            if rows.is_empty() {
                continue;
            }
            let taken = arrow_select::take::take_record_batch(data, &UInt32Array::from(rows))
                .map_err(|e| internal(e.to_string()))?;
            bucket.batches.push(taken);
        }
        Ok(())
    }
}

impl Sink for Split {
    fn name(&self) -> &'static str {
        "Repartition"
    }

    fn global_state(&self, _ctx: &TaskContext) -> Result<GlobalState> {
        Ok(Arc::new(SplitGlobal::default()))
    }

    fn local_state(&self, ctx: &TaskContext, _global: &GlobalState) -> Result<LocalState> {
        let memory = ctx.consumer();
        Ok(Box::new(SplitLocal {
            held: Held {
                buckets: empty_buckets(self.buckets),
                reservation: memory.reservation(),
            },
            signal: Arc::clone(memory.signal()),
            hashes: Vec::new(),
        }))
    }

    fn sink(
        &self,
        input: Batch,
        local: &mut LocalState,
        _global: &GlobalState,
    ) -> Result<SinkStatus> {
        if !input.is_unweighted() {
            return Err(internal("repartition takes insert-only rows".to_owned()));
        }
        let local = local_mut::<SplitLocal>(local, "repartition")?;
        let (data, ..) = input.into_parts();
        let bytes = data.get_array_memory_size();
        if local.held.reservation.try_grow(bytes).is_err() {
            return Ok(SinkStatus::NeedMemory { bytes });
        }
        self.route(&data, local)?;
        if self.spill.is_some() {
            local
                .signal
                .set_spillable_bytes(local.held.reservation.size());
        }
        Ok(SinkStatus::NeedMoreInput)
    }

    fn spill<'a>(
        &'a self,
        local: &'a mut LocalState,
        _target: usize,
        ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let local = local_mut::<SplitLocal>(local, "repartition")?;
            let freed = local.held.reservation.size();
            let Some(scope) = self.spill.clone() else {
                return Ok(0);
            };
            if freed == 0 {
                return Ok(0);
            }
            ctx.query().check_cancelled()?;
            let taken: Vec<_> = local
                .held
                .buckets
                .iter_mut()
                .map(|b| std::mem::take(&mut b.batches))
                .collect();
            let consumer = Arc::clone(ctx.consumer().consumer());
            let mut scratch = consumer
                .reservation()
                .releasing_to_credit()
                .for_spill_scratch();
            let schema = Arc::clone(&self.schema);
            let in_flight = ctx.query().blocking_started();
            let written = run_blocking(&**ctx.executor(), move || {
                let mut files = Vec::with_capacity(taken.len());
                for batches in taken {
                    if batches.is_empty() {
                        files.push(None);
                        continue;
                    }
                    let mut writer = scope.writer(Arc::clone(&schema), scratch.split(0))?;
                    for data in batches {
                        writer.write(&Batch::new(data))?;
                    }
                    files.push(Some(writer.finish()?));
                }
                Ok((files, in_flight))
            })
            .await;
            consumer.release_credit();
            let (files, _in_flight) = written?;
            for (bucket, file) in local.held.buckets.iter_mut().zip(files) {
                bucket.files.extend(file.map(Arc::new));
            }
            local.held.reservation.shrink(freed);
            local.signal.set_spillable_bytes(0);
            Ok(freed)
        })
    }

    fn combine(&self, local: LocalState, global: &GlobalState) -> Result<()> {
        let local = local
            .downcast::<SplitLocal>()
            .map_err(|_| internal("repartition local state".to_owned()))?;
        let global = global_ref::<SplitGlobal>(global, "repartition")?;
        let SplitLocal { held, signal, .. } = *local;
        signal.set_spillable_bytes(0);
        let mut buckets = lock(&global.buckets);
        if buckets.is_empty() {
            *buckets = held.buckets;
        } else {
            for (into, from) in buckets.iter_mut().zip(held.buckets) {
                into.files.extend(from.files);
                into.batches.extend(from.batches);
            }
        }
        lock(&global.reservations).push(held.reservation);
        Ok(())
    }

    fn finalize<'a>(
        &'a self,
        _global: &'a GlobalState,
        _ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }
}

/// The source side: each driver takes a whole bucket at a time.
struct Buckets(Arc<Split>);

/// The bucket a driver is reading.
struct Reading {
    files: std::vec::IntoIter<Arc<SpillFile>>,
    reader: Option<SpillReader>,
    batches: std::vec::IntoIter<RecordBatch>,
}

struct ReadLocal {
    current: Option<Reading>,
    executor: Arc<dyn Executor>,
    query: Arc<QueryContext>,
    consumer: Arc<krishiv_memory::ConsumerHandle>,
}

impl Source for Buckets {
    fn name(&self) -> &'static str {
        "RepartitionRead"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.0.schema)
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        ctx.dependency()
            .map(Arc::clone)
            .ok_or_else(|| internal("repartition source without its sink".to_owned()))
    }

    fn max_parallelism(&self, _global: &GlobalState) -> usize {
        self.0.buckets as usize
    }

    fn local_state(&self, ctx: &TaskContext, _global: &GlobalState) -> Result<LocalState> {
        Ok(Box::new(ReadLocal {
            current: None,
            executor: Arc::clone(ctx.executor()),
            query: Arc::clone(ctx.query()),
            consumer: Arc::clone(ctx.consumer().consumer()),
        }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        Box::pin(async move {
            let global = global_ref::<SplitGlobal>(global, "repartition")?;
            let local = local_mut::<ReadLocal>(local, "repartition")?;
            loop {
                let Some(reading) = local.current.as_mut() else {
                    let index = global.next.fetch_add(1, Ordering::Relaxed);
                    let Some(bucket) = lock(&global.buckets).get_mut(index).map(std::mem::take)
                    else {
                        return Ok(None);
                    };
                    local.current = Some(Reading {
                        files: bucket.files.into_iter(),
                        reader: None,
                        batches: bucket.batches.into_iter(),
                    });
                    continue;
                };
                if reading.reader.is_none()
                    && let Some(file) = reading.files.next()
                {
                    let reservation = local.consumer.reservation();
                    // The query waits for the read: the closure holds a reservation.
                    let in_flight = local.query.blocking_started();
                    let (reader, _in_flight) = run_blocking(&*local.executor, move || {
                        let reader = file.reader(reservation).map_err(KrishivError::from)?;
                        Ok((reader, in_flight))
                    })
                    .await?;
                    reading.reader = Some(reader);
                }
                if let Some(mut reader) = reading.reader.take() {
                    let in_flight = local.query.blocking_started();
                    let (next, reader, _in_flight) = run_blocking(&*local.executor, move || {
                        let next = reader.next().transpose().map_err(KrishivError::from)?;
                        Ok((next, reader, in_flight))
                    })
                    .await?;
                    if let Some(batch) = next {
                        reading.reader = Some(reader);
                        return Ok(Some(batch));
                    }
                    continue;
                }
                if let Some(data) = reading.batches.next() {
                    release(&global.reservations, data.get_array_memory_size());
                    return Ok(Some(Batch::new(data)));
                }
                local.current = None;
            }
        })
    }
}

#[cfg(test)]
mod tests;
