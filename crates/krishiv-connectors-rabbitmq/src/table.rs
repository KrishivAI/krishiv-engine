// SPDX-License-Identifier: Apache-2.0
//! [`RabbitmqTable`], streams between two positions as a table the executor scans.
//!
//! The start and the end of every stream are fixed when the table is opened, before planning, so two scans of it read
//! the same messages. Each stream is one piece of work for a driver. Rows of one stream keep their order; there is no
//! order between streams. Nothing holds the messages in the broker: those that it deletes between the opening and the
//! scan are reported as lost data.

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

use crate::broker::Broker;
use crate::offset::{Position, unit};
use crate::options::{Start, Starting, StreamOptions, client_error, internal};
use crate::reader::StreamReader;
use crate::source::{PARALLEL, Shared, schema};

/// RabbitMQ streams between two positions, as a table.
#[derive(Debug, Clone)]
pub struct RabbitmqTable {
    shared: Arc<Shared>,
    schema: SchemaRef,
    units: Arc<[ReadUnit]>,
}

impl RabbitmqTable {
    /// Opens the streams that `options` name and fixes what is read of each.
    ///
    /// # Errors
    /// An option that is unknown, wrong or for a streaming read only; a stream that cannot be read; messages that
    /// a stream no longer has, unless `failOnDataLoss` is `false`.
    pub async fn open(options: &BTreeMap<String, String>, scope: EgressScope) -> Result<Self> {
        let (options, ending) = StreamOptions::parse_batch(options)?;
        let broker = Broker::try_new(options.connection.clone(), scope)
            .map_err(|e| client_error("read the certificates", &e))?;
        let schema = schema(options.include_headers);
        let shared = Arc::new(Shared::new(broker, options));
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
            schema,
            units: units.into(),
        })
    }

    /// Whether a read went on past messages that a stream no longer had (`failOnDataLoss` = `false`).
    #[must_use]
    pub fn data_lost(&self) -> bool {
        self.shared.data_lost()
    }
}

/// What to read of `split`, if there is anything.
async fn bounds(shared: &Shared, split: &str, ending: &Starting) -> Result<Option<ReadUnit>> {
    let start = shared.named("startingOffsets", &shared.options.start, split)?;
    let end = shared.named("endingOffsets", ending, split)?;
    // The times are the broker's, so this machine's clock says nothing about them.
    if let (Start::Time(from), Start::Time(to)) = (start, end)
        && to <= from
    {
        return Ok(None);
    }
    if matches!(end, Start::Earliest) {
        return Err(internal("a RabbitMQ read cannot end at `earliest`"));
    }
    let (from, to) = if let Start::Time(ms) = start {
        // The end first: a message written while the time is looked up, older than it, is then past the end. A
        // replica that does not reach the end cannot say where the time is.
        let to = shared.resolve("endingOffsets", split, end).await?;
        (Position(shared.at_time(split, ms, to.0).await?), to)
    } else {
        // The start first: messages removed between the two lookups stay in the range, so the reader reports them.
        let from = shared.resolve("startingOffsets", split, start).await?;
        (from, shared.resolve("endingOffsets", split, end).await?)
    };
    unit(SplitId::new(split), &from.encode(), Some(&to.encode()))
}

impl TableProvider for RabbitmqTable {
    fn scan(&self) -> Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(RabbitmqScan(self.clone())))
    }
}

/// The scan factory of a [`RabbitmqTable`].
struct RabbitmqScan(RabbitmqTable);

impl ScanPushdown for RabbitmqScan {
    fn table_schema(&self) -> SchemaRef {
        Arc::clone(&self.0.schema)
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
                "a RabbitMQ scan has no filter, row id or metadata columns",
            ));
        }
        let output = match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&self.0.schema, paths)?,
            None => Arc::clone(&self.0.schema),
        };
        Ok(Arc::new(RabbitmqScanSource {
            table: self.0.clone(),
            projection: pushdowns.projection,
            output,
            runtime: pushdowns.dynamic,
        }))
    }
}

struct RabbitmqScanSource {
    table: RabbitmqTable,
    projection: Option<Vec<ColumnPath>>,
    output: SchemaRef,
    runtime: RuntimeFilters,
}

struct Local {
    query: Arc<QueryContext>,
    lane: Option<Lane>,
    taken: usize,
    reader: Option<StreamReader>,
    memory: Reservation,
    rows: SourceRows,
}

impl Source for RabbitmqScanSource {
    fn name(&self) -> &'static str {
        "RabbitmqScan"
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
                .ok_or_else(|| internal("the global state is not a RabbitMQ scan's"))?;
            let local = local
                .downcast_mut::<Local>()
                .ok_or_else(|| internal("the local state is not a RabbitMQ scan's"))?;
            local.memory.shrink(local.memory.size());
            loop {
                local.query.check_cancelled()?;
                let Some(reader) = &mut local.reader else {
                    let Some((_, index)) = cursor.claim_for(local.lane, &mut local.taken) else {
                        return Ok(None);
                    };
                    let unit = self.table.units.get(index);
                    let unit =
                        unit.ok_or_else(|| internal("a RabbitMQ scan has no such partition"))?;
                    let shared = Arc::clone(&self.table.shared);
                    let schema = Arc::clone(&self.table.schema);
                    local.reader = Some(StreamReader::open(shared, schema, unit)?);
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
