// SPDX-License-Identifier: Apache-2.0
//! A scan of a source that hands out its rows partition by partition, as they are read (a Python data source).
//!
//! Each partition is one morsel. A task that claims one opens its stream and pulls a batch at a time, so the scan
//! holds one batch per task whatever the size of the source, and several partitions are read at once.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_schema::SchemaRef;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_io::{ColumnPath, MetadataCols, ReadBudget, ScanFilter};
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;

use super::expr::Predicate;
use super::scan::{FilterPushdown, PushedFilter, ScanPushdown, ScanPushdowns};
use super::{RuntimeFilters, ScanRows, global_ref, local_mut};
use crate::context::TaskContext;
use crate::error::{Result, internal};
use crate::morsel::{Lane, MorselCursor};
use crate::operator::{GlobalState, LocalState, Source};

/// The rows of a source, one stream per partition.
pub trait PartitionedRead: Send + Sync {
    /// How many partitions the source has. The same number on every call.
    fn partitions(&self) -> usize;

    /// Starts reading partition `partition` (below [`Self::partitions`]).
    ///
    /// The scan drops the stream when it needs no more of its rows (a `LIMIT`, a cancelled query), which must stop
    /// the read. The stream must not block the thread that polls it.
    ///
    /// # Errors
    /// The partition cannot be opened.
    fn open(&self, partition: usize) -> Result<BoxStream<'static, Result<Batch>>>;
}

/// Scans a [`PartitionedRead`] (see the module docs).
#[derive(Clone)]
pub struct PartitionedScan {
    table: SchemaRef,
    read: Arc<dyn PartitionedRead>,
    partitions: usize,
    projection: Option<Vec<ColumnPath>>,
    filters: Vec<Arc<dyn Predicate>>,
    limit: Option<u64>,
    output: SchemaRef,
    runtime: RuntimeFilters,
    name: &'static str,
}

impl fmt::Debug for PartitionedScan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PartitionedScan")
            .field("name", &self.name)
            .field("partitions", &self.partitions)
            .field("projection", &self.projection)
            .field("filters", &self.filters)
            .field("limit", &self.limit)
            .finish_non_exhaustive()
    }
}

struct PartitionedGlobal {
    cursor: MorselCursor,
    batch_rows: usize,
    /// Rows returned (for a pushed limit).
    returned: AtomicU64,
    /// Runtime filters on the table's columns.
    runtime: Vec<ScanFilter>,
}

struct PartitionedLocal {
    /// The claimed partition's stream; `None` before a claim and after its end.
    stream: Option<BoxStream<'static, Result<Batch>>>,
    /// Rows of the last batch read not handed on yet.
    held: Option<Batch>,
    /// The memory of the batch `held` is cut from.
    reservation: Reservation,
    budget: Option<Arc<ReadBudget>>,
    rows: ScanRows,
    claimed: u64,
    position: Option<u64>,
    partition: u32,
    lane: Option<Lane>,
    taken: usize,
    /// The first partition id of the scan's group member.
    base: u32,
}

impl PartitionedScan {
    /// A scan of every column of `read`, whose batches have schema `table`. `name` is the operator's name in
    /// `EXPLAIN ANALYZE`.
    #[must_use]
    pub fn new(table: SchemaRef, read: Arc<dyn PartitionedRead>, name: &'static str) -> Self {
        Self {
            output: Arc::clone(&table),
            table,
            partitions: read.partitions(),
            read,
            projection: None,
            filters: Vec::new(),
            limit: None,
            runtime: RuntimeFilters::default(),
            name,
        }
    }

    fn output_for(&self, pushdowns: &ScanPushdowns) -> Result<SchemaRef> {
        if pushdowns.selection.is_some() {
            return Err(internal(
                "a partitioned scan cannot honour a row selection".to_owned(),
            ));
        }
        if pushdowns.metadata != MetadataCols::default() {
            return Err(internal(
                "a partitioned scan has no _metadata columns".to_owned(),
            ));
        }
        match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&self.table, paths),
            None => Ok(Arc::clone(&self.table)),
        }
    }

    /// Filters, runtime filters and projection over one piece read.
    fn shape(&self, mut piece: Batch, local: &mut PartitionedLocal) -> Result<Batch> {
        for filter in &self.filters {
            if piece.num_rows() == 0 {
                break;
            }
            // Spark's partition index: a `UNION ALL` branch numbers its own.
            let mask =
                filter.evaluate_in(piece.data(), local.partition.wrapping_sub(local.base))?;
            piece = piece.filter(&mask)?;
        }
        if piece.num_rows() > 0
            && let Some(mask) = local.rows.mask(piece.data())?
        {
            piece = piece.filter(&mask)?;
        }
        let piece = match &self.projection {
            Some(paths) => {
                let (data, weights) = piece.into_parts();
                Batch::with_weights(krishiv_io::project_batch(&data, paths)?, weights)?
            }
            None => piece,
        };
        Ok(piece.with_split(Some(local.partition)))
    }

    /// The next piece of at most `batch_rows` rows as read, or `None` when no partition is left to claim.
    async fn next_piece(
        &self,
        local: &mut PartitionedLocal,
        g: &PartitionedGlobal,
    ) -> Result<Option<Batch>> {
        loop {
            if let Some(held) = local.held.take() {
                let rows = held.num_rows();
                if rows <= g.batch_rows {
                    return Ok(Some(held));
                }
                local.held = Some(held.slice(g.batch_rows, rows - g.batch_rows)?);
                return Ok(Some(held.slice(0, g.batch_rows)?));
            }
            // The last batch read was handed on whole.
            local.reservation.shrink(local.reservation.size());
            let Some(stream) = &mut local.stream else {
                let Some((ordinal, m)) = g.cursor.claim_for(local.lane, &mut local.taken) else {
                    return Ok(None);
                };
                local.position = Some(ordinal);
                local.claimed += 1;
                local.partition = local
                    .base
                    .saturating_add(u32::try_from(m).unwrap_or(u32::MAX));
                local.rows.start_partition();
                local.stream = Some(self.read.open(m)?);
                continue;
            };
            let Some(batch) = stream.next().await.transpose()? else {
                local.stream = None;
                continue;
            };
            if batch.schema().fields() != self.table.fields() {
                return Err(internal(format!(
                    "scan batch has fields {:?}, expected {:?}",
                    batch.schema().fields(),
                    self.table.fields()
                )));
            }
            let bytes = batch.data().get_array_memory_size();
            if let Some(budget) = &local.budget {
                budget.charge(bytes as u64);
            }
            local.reservation.grow(bytes).await?;
            local.held = Some(batch);
        }
    }
}

impl ScanPushdown for PartitionedScan {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.table)
    }

    fn filter_pushdown(&self, _filter: &PushedFilter) -> FilterPushdown {
        FilterPushdown::Exact
    }

    fn build(&self, pushdowns: ScanPushdowns) -> Result<Arc<dyn Source>> {
        let output = self.output_for(&pushdowns)?;
        let filters: Vec<Arc<dyn Predicate>> = pushdowns
            .filters
            .iter()
            .map(|f| Arc::clone(&f.predicate))
            .collect();
        Ok(Arc::new(Self {
            projection: pushdowns.projection,
            limit: pushdowns.limit.filter(|_| filters.is_empty()),
            filters,
            output,
            runtime: pushdowns.dynamic,
            ..self.clone()
        }))
    }

    fn output_schema(&self, pushdowns: &ScanPushdowns) -> Result<SchemaRef> {
        self.output_for(pushdowns)
    }
}

impl Source for PartitionedScan {
    fn name(&self) -> &'static str {
        self.name
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output)
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        let config = ctx.query().config();
        Ok(Arc::new(PartitionedGlobal {
            cursor: MorselCursor::new(self.partitions, config.seed),
            batch_rows: config.batch_size.max(1),
            returned: AtomicU64::new(0),
            runtime: self.runtime.scan_filters(&self.table),
        }))
    }

    fn max_parallelism(&self, _global: &GlobalState) -> usize {
        // Under a limit Spark reads partition 0 first and another only for the rows still missing.
        if self.limit.is_some() {
            1
        } else {
            self.partitions.max(1)
        }
    }

    fn local_state(&self, ctx: &TaskContext, global: &GlobalState) -> Result<LocalState> {
        let g = global_ref::<PartitionedGlobal>(global, "PartitionedScan")?;
        Ok(Box::new(PartitionedLocal {
            stream: None,
            held: None,
            reservation: ctx.consumer().consumer().reservation(),
            budget: ctx.query().read_budget().cloned(),
            rows: self
                .runtime
                .scan_stage(&g.runtime, &self.table, ctx.partition()),
            claimed: 0,
            position: None,
            partition: ctx.partition(),
            lane: ctx.lane(),
            taken: 0,
            base: ctx.partition_base(),
        }))
    }

    fn deterministic_split(&self, _global: &GlobalState) -> Option<usize> {
        // A pushed-down LIMIT leaves partitions unread.
        self.limit.is_none().then(|| self.partitions.max(1))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        Box::pin(async move {
            let g = global_ref::<PartitionedGlobal>(global, "PartitionedScan")?;
            let local = local_mut::<PartitionedLocal>(local, "PartitionedScan")?;
            if self
                .limit
                .is_some_and(|l| g.returned.load(Ordering::Relaxed) >= l)
            {
                // Ends the read now, not when the query's state is dropped.
                local.stream = None;
                local.held = None;
                return Ok(None);
            }
            let Some(piece) = self.next_piece(local, g).await? else {
                return Ok(None);
            };
            // One piece per call, even one a filter emptied: the driver must reach a batch boundary.
            let piece = self.shape(piece, local)?;
            g.returned
                .fetch_add(piece.num_rows() as u64, Ordering::Relaxed);
            Ok(Some(piece))
        })
    }

    fn morsels_claimed(&self, local: &LocalState) -> u64 {
        local
            .downcast_ref::<PartitionedLocal>()
            .map_or(0, |l| l.claimed)
    }

    fn reports_positions(&self) -> bool {
        true
    }

    fn position(&self, local: &LocalState) -> Option<u64> {
        local
            .downcast_ref::<PartitionedLocal>()
            .and_then(|l| l.position)
    }

    fn extra_metrics(&self) -> crate::metrics::ExtraMetrics {
        self.runtime.extra_metrics()
    }
}
