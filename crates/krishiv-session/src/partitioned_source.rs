// SPDX-License-Identifier: Apache-2.0
//! Sources read partition by partition: what a Python data source's reader gives, and its scan.
//!
//! A partition is opened by the task that reads it and handed over batch by batch, so a source is never held whole
//! and has no size cap. Every step may run user code, so all steps of a partition run on one `krishiv-pysrc` thread of
//! its own ([`UserThread`]): a reader may hold a handle bound to its thread (a `sqlite3` connection) between rows. The
//! thread also drops the read, so a reader's clean-up holds no engine thread. A step holds one of the permits of
//! [`crate::python_source_call`]; a thread that waits for its next step holds none.

use std::any::Any;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::RecordBatch;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_common::error::KrishivError;
use krishiv_exec::{PartitionedRead, PartitionedScan};
use krishiv_types::batch::Batch;

use crate::memory_table::{BatchSource, SourceTable};
use crate::python_udfs::UserThread;

/// The batches of one partition, read as they are asked for.
pub type PartitionBatches = Box<dyn Iterator<Item = Result<RecordBatch, KrishivError>> + Send>;

/// A source read partition by partition.
pub trait PartitionedSource: Send + Sync {
    /// Plans one scan, listing its partitions; called once per registered source
    /// (a filtered read has its own plan), and again only after a failure. It may run user code and
    /// block.
    ///
    /// # Errors
    /// The source's own failure.
    fn plan(&self) -> Result<Arc<dyn PlannedPartitions>, KrishivError>;

    /// [`Self::plan`] as a future that waits without a thread and whose drop stops the user code, so a
    /// cancelled query does not wait for it. Its call may start when this returns. `None` (the
    /// default): only the blocking form, whose user code runs to its end after a cancel.
    fn plan_async(
        &self,
    ) -> Option<BoxFuture<'static, Result<Arc<dyn PlannedPartitions>, KrishivError>>> {
        None
    }

    /// The same source with its user code run by `host`, for a session copied from the one it was made
    /// in ([`Session::rebind_sources`](crate::Session::rebind_sources)). `None` (the default): it
    /// does not depend on a host, or does not know this one.
    fn for_host(&self, host: &dyn Any) -> Option<Arc<dyn PartitionedSource>> {
        let _ = host;
        None
    }
}

/// The partitions of one planned scan.
pub trait PlannedPartitions: Send + Sync {
    /// The number of partitions.
    fn count(&self) -> usize;

    /// Starts the read of one partition (`partition` is below [`Self::count`]). It may run user
    /// code and block, and partitions are opened from several threads at once. The batches are
    /// pulled and dropped on the thread that called this.
    ///
    /// # Errors
    /// The source's own failure.
    fn open(&self, partition: usize) -> Result<PartitionBatches, KrishivError>;

    /// [`Self::open`] for a read that can be stopped while its next batch is being waited for. The
    /// guard is dropped, from any thread, when the scan needs no more of the partition (a `LIMIT`,
    /// a cancelled query); the drop must make a blocked `next` return. `None`: the read stops only
    /// between batches.
    ///
    /// # Errors
    /// The source's own failure.
    fn open_stoppable(
        &self,
        partition: usize,
    ) -> Result<(PartitionBatches, Option<ReadStop>), KrishivError> {
        Ok((self.open(partition)?, None))
    }

    /// The same partitions read by `host`, as [`PartitionedSource::for_host`].
    fn for_host(&self, host: &dyn Any) -> Option<Arc<dyn PlannedPartitions>> {
        let _ = host;
        None
    }
}

/// Stops a partition's read when dropped ([`PlannedPartitions::open_stoppable`]).
pub type ReadStop = Box<dyn Send>;

/// Where a read's [`ReadStop`] waits for its stream to be dropped.
#[derive(Default)]
struct StopSlot(Mutex<Stop>);

#[derive(Default)]
struct Stop {
    /// The stream is gone: a guard that comes now is dropped at once.
    dropped: bool,
    guard: Option<ReadStop>,
}

impl StopSlot {
    fn hold(&self, guard: ReadStop) {
        let mut stop = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let refused = if stop.dropped {
            Some(guard)
        } else {
            stop.guard.replace(guard)
        };
        drop(stop);
        drop(refused);
    }
}

/// Held by a partition's stream.
struct StopOnDrop(Arc<StopSlot>);

impl Drop for StopOnDrop {
    fn drop(&mut self) {
        let mut stop = self.0.0.lock().unwrap_or_else(PoisonError::into_inner);
        stop.dropped = true;
        let guard = stop.guard.take();
        drop(stop);
        drop(guard);
    }
}

/// How a registered source is read.
#[derive(Clone)]
pub enum SourceRead {
    /// Every batch in one call, held in memory (capped).
    Whole(BatchSource),
    /// Partition by partition, in parallel, one batch per task in memory (no cap).
    Partitions(Arc<dyn PartitionedSource>),
}

impl SourceRead {
    /// Whether `other` is this very source.
    pub(crate) fn is(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Whole(a), Self::Whole(b)) => Arc::ptr_eq(a, b),
            (Self::Partitions(a), Self::Partitions(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }
}

impl std::fmt::Debug for SourceRead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Whole(_) => "SourceRead::Whole",
            Self::Partitions(_) => "SourceRead::Partitions",
        })
    }
}

impl From<BatchSource> for SourceRead {
    fn from(source: BatchSource) -> Self {
        Self::Whole(source)
    }
}

/// The scan of the partitions of `planned`, whose rows are `table`'s.
pub(crate) fn scan(table: SourceTable, planned: Arc<dyn PlannedPartitions>) -> PartitionedScan {
    let schema = Arc::clone(table.schema());
    PartitionedScan::new(
        schema,
        Arc::new(SourcePartitions { table, planned }),
        "PythonSourceScan",
    )
}

/// The partitions of one scan.
struct SourcePartitions {
    table: SourceTable,
    planned: Arc<dyn PlannedPartitions>,
}

impl PartitionedRead for SourcePartitions {
    fn partitions(&self) -> usize {
        self.planned.count()
    }

    fn open(
        &self,
        partition: usize,
    ) -> krishiv_exec::Result<BoxStream<'static, krishiv_exec::Result<Batch>>> {
        let slot = Arc::new(StopSlot::default());
        let stop = StopOnDrop(Arc::clone(&slot));
        let mut cursor = PartitionCursor {
            table: self.table.clone(),
            planned: Arc::clone(&self.planned),
            partition,
            batches: None,
            stop: slot,
        };
        // Started by the first step, so a partition that is never read has no thread.
        let start = move || UserThread::start(move || cursor.next());
        Ok(Box::pin(futures::stream::try_unfold(
            (Err(start), stop),
            |(thread, stop): (Result<UserThread<Option<Batch>>, _>, StopOnDrop)| async move {
                let thread = match thread {
                    Ok(thread) => thread,
                    Err(start) => start()?,
                };
                Ok(thread
                    .step()
                    .await?
                    .map(|batch| (batch, (Ok(thread), stop))))
            },
        )))
    }
}

/// Where the read of one partition is.
struct PartitionCursor {
    table: SourceTable,
    planned: Arc<dyn PlannedPartitions>,
    partition: usize,
    /// `None` until the first step, which opens the partition.
    batches: Option<PartitionBatches>,
    stop: Arc<StopSlot>,
}

impl PartitionCursor {
    fn next(&mut self) -> Result<Option<Batch>, KrishivError> {
        let batches = match &mut self.batches {
            Some(batches) => batches,
            none => {
                let (batches, stop) = self.planned.open_stoppable(self.partition)?;
                if let Some(stop) = stop {
                    self.stop.hold(stop);
                }
                none.insert(batches)
            }
        };
        batches
            .next()
            .transpose()?
            .map(|batch| self.table.carried(&batch))
            .transpose()
    }
}
