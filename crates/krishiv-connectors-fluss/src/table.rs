// SPDX-License-Identifier: Apache-2.0
//! [`FlussTable`], a log table between two positions as a table the executor scans.
//!
//! The start and the end of every bucket are fixed when the table is opened, before planning, so two scans of it read
//! the same rows. Each bucket is one piece of work for a driver. Rows of one bucket keep their order; there is no order
//! between buckets. Rows that the servers delete between the opening and the scan are reported as lost data.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::FutureExt;
use futures::future::{BoxFuture, try_join_all};
use krishiv_common::error::KrishivError;
use krishiv_exec::planner::TableProvider;
use krishiv_exec::{
    FilterPushdown, GlobalState, Lane, LocalState, MorselCursor, PushedFilter, QueryContext,
    Result, RuntimeFilters, ScanPushdown, ScanPushdowns, Source, SourceRows, TaskContext,
};
use krishiv_io::{ColumnPath, MetadataCols};
use krishiv_memory::Reservation;
use krishiv_store::egress::EgressScope;
use krishiv_stream::source::{ReadUnit, SplitEvent, SplitReader};
use krishiv_types::batch::Batch;
use krishiv_types::stream::SplitId;

use crate::offset::unit;
use crate::options::{FlussOptions, Start, Starting, internal};
use crate::reader::BucketReader;
use crate::source::{PARALLEL, Shared};

/// A Fluss log table between two positions.
#[derive(Debug, Clone)]
pub struct FlussTable {
    shared: Arc<Shared>,
    units: Arc<[ReadUnit]>,
}

impl FlussTable {
    /// Opens the table that `options` name and fixes what is read of each bucket.
    ///
    /// # Errors
    /// An option that is unknown, wrong or for a streaming read only; a table that cannot be read.
    pub async fn open(options: &BTreeMap<String, String>, scope: EgressScope) -> Result<Self> {
        let (options, ending) = FlussOptions::parse_batch(options)?;
        let shared = Arc::new(Shared::open(options, scope).await?);
        let splits = shared.list().await?;
        let mut units = Vec::with_capacity(splits.len());
        for some in splits.chunks(PARALLEL) {
            let found = some
                .iter()
                .map(|split| bounds(&shared, split, &ending).boxed());
            let found: Vec<_> = found.collect();
            units.extend(try_join_all(found).await?.into_iter().flatten());
        }
        Ok(Self {
            shared,
            units: units.into(),
        })
    }

    /// Whether a read went on past rows that the table no longer had (`failOnDataLoss` = `false`).
    #[must_use]
    pub fn data_lost(&self) -> bool {
        self.shared.data_lost()
    }
}

/// What to read of `split`, if there is anything.
async fn bounds(shared: &Shared, split: &str, ending: &Starting) -> Result<Option<ReadUnit>> {
    let start = shared.named("startingOffsets", &shared.options.starting, split)?;
    let end = shared.named("endingOffsets", ending, split)?;
    let from = shared.resolve("startingOffsets", split, &start).await?;
    let to = match end {
        Start::Earliest => return Err(internal("a Fluss read cannot end at `earliest`")),
        end => shared.resolve("endingOffsets", split, &end).await?,
    };
    unit(SplitId::new(split), &from.encode(), Some(&to.encode()))
}

impl TableProvider for FlussTable {
    fn scan(&self) -> Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(FlussScan(self.clone())))
    }
}

/// The scan factory of a [`FlussTable`].
struct FlussScan(FlussTable);

impl ScanPushdown for FlussScan {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.0.shared.schema)
    }

    fn filter_pushdown(&self, _filter: &PushedFilter) -> FilterPushdown {
        FilterPushdown::Unsupported
    }

    fn build(&self, pushdowns: ScanPushdowns) -> Result<Arc<dyn Source>> {
        if pushdowns.selection.is_some()
            || pushdowns.row_id
            || pushdowns.metadata != MetadataCols::default()
        {
            return Err(internal(
                "a Fluss scan has no filter, row id or metadata columns",
            ));
        }
        let output = match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&self.0.shared.schema, paths)?,
            None => Arc::clone(&self.0.shared.schema),
        };
        Ok(Arc::new(FlussScanSource {
            table: self.0.clone(),
            projection: pushdowns.projection,
            output,
            runtime: pushdowns.dynamic,
        }))
    }
}

struct FlussScanSource {
    table: FlussTable,
    projection: Option<Vec<ColumnPath>>,
    output: SchemaRef,
    runtime: RuntimeFilters,
}

struct Local {
    query: Arc<QueryContext>,
    lane: Option<Lane>,
    taken: usize,
    reader: Option<BucketReader>,
    memory: Reservation,
    rows: SourceRows,
}

impl Source for FlussScanSource {
    fn name(&self) -> &'static str {
        "FlussScan"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output)
    }

    fn global_state(&self, ctx: &TaskContext) -> Result<GlobalState> {
        let seed = ctx.query().config().seed;
        Ok(Arc::new(MorselCursor::new(self.table.units.len(), seed)))
    }

    fn max_parallelism(&self, _global: &GlobalState) -> usize {
        self.table.units.len().max(1)
    }

    fn local_state(&self, ctx: &TaskContext, _global: &GlobalState) -> Result<LocalState> {
        Ok(Box::new(Local {
            query: Arc::clone(ctx.query()),
            lane: ctx.lane(),
            taken: 0,
            reader: None,
            memory: ctx.consumer().reservation(),
            rows: self.runtime.source_rows(&self.output, ctx.partition()),
        }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> BoxFuture<'a, Result<Option<Batch>>> {
        async move {
            let cursor = (global.as_ref() as &dyn Any)
                .downcast_ref::<MorselCursor>()
                .ok_or_else(|| internal("the global state is not a Fluss scan's"))?;
            let local = local
                .downcast_mut::<Local>()
                .ok_or_else(|| internal("the local state is not a Fluss scan's"))?;
            local.memory.shrink(local.memory.size());
            loop {
                local.query.check_cancelled()?;
                let Some(reader) = &mut local.reader else {
                    let Some((_, index)) = cursor.claim_for(local.lane, &mut local.taken) else {
                        return Ok(None);
                    };
                    let unit = self.table.units.get(index);
                    let unit = unit.ok_or_else(|| internal("a Fluss scan has no such bucket"))?;
                    let shared = Arc::clone(&self.table.shared);
                    local.reader = Some(BucketReader::open(shared, unit)?);
                    local.rows.start_partition();
                    continue;
                };
                let batch = match reader.next().await? {
                    SplitEvent::Data(batch) => batch.into_parts().0,
                    SplitEvent::Idle | SplitEvent::Watermark(_) => continue,
                    SplitEvent::End | SplitEvent::SplitEnd => {
                        local.reader = None;
                        continue;
                    }
                };
                local.memory.try_grow(batch.get_array_memory_size())?;
                let batch = match &self.projection {
                    Some(paths) => krishiv_io::project_batch(&batch, paths)?,
                    None => batch,
                };
                return Ok::<_, KrishivError>(Some(Batch::new(local.rows.apply(batch)?)));
            }
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests;
