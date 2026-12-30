// SPDX-License-Identifier: Apache-2.0
//! [`KinesisTable`], a stream between two positions as a table the executor scans.
//!
//! The start and the end of every shard are fixed when the table is opened, before planning, so two scans of it read
//! the same records. Each shard is one piece of work for a driver. Rows of one shard keep their order; there is no
//! order between shards, a parent and its children included.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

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
use krishiv_store::PolicyConnector;
use krishiv_stream::source::{ReadUnit, SplitEvent, SplitReader};
use krishiv_types::batch::Batch;
use krishiv_types::stream::SplitId;

use crate::client::{CredentialsProvider, KinesisClient};
use crate::offset::{Offset, unit};
use crate::options::{KinesisOptions, Start, Starting, internal};
use crate::reader::ShardReader;
use crate::sequence::Position;
use crate::shards::Shard;
use crate::source::{PACE, PARALLEL_SHARDS, Shared, now_ms, schema};

/// A Kinesis stream between two positions, as a table.
#[derive(Debug, Clone)]
pub struct KinesisTable {
    shared: Arc<Shared>,
    units: Arc<[ReadUnit]>,
}

impl KinesisTable {
    /// Opens the stream that `options` name and fixes what is read of each shard. Without `credentials` the options
    /// must have them.
    ///
    /// # Errors
    /// An option that is unknown, wrong or for a streaming read only; a stream that cannot be read; data that the
    /// stream no longer has, unless `failOnDataLoss` is `false`.
    pub async fn open(
        options: &BTreeMap<String, String>,
        connector: &PolicyConnector,
        credentials: Option<Arc<dyn CredentialsProvider>>,
    ) -> Result<Self> {
        let (options, ending) = KinesisOptions::parse_batch(options)?;
        let client = options.connection.open(connector, credentials)?;
        Self::with_client(client, options, &ending, PACE).await
    }

    pub(crate) async fn with_client(
        client: KinesisClient,
        options: KinesisOptions,
        ending: &Starting,
        pace: Duration,
    ) -> Result<Self> {
        let shared = Arc::new(Shared::new(client, options, pace));
        let shards = shared.list_shards().await?;
        let mut units = Vec::with_capacity(shards.len());
        for some in shards.chunks(PARALLEL_SHARDS) {
            let mut found = Vec::with_capacity(some.len());
            for shard in some {
                found.push(bounds(&shared, shard, ending).boxed());
            }
            units.extend(try_join_all(found).await?.into_iter().flatten());
        }
        Ok(Self {
            shared,
            units: units.into(),
        })
    }

    /// Whether a read went on past data that the stream no longer had (`failOnDataLoss` = `false`).
    #[must_use]
    pub fn data_lost(&self) -> bool {
        self.shared.lost.load(Ordering::Relaxed)
    }
}

/// What to read of `shard`, if there is anything.
async fn bounds(shared: &Shared, shard: &Shard, ending: &Starting) -> Result<Option<ReadUnit>> {
    let starting = &shared.options.starting;
    let start = shared.named("startingOffsets", starting, &shard.id).await?;
    let end = shared.named("endingOffsets", ending, &shard.id).await?;
    if let Start::Time(from) = start {
        // A reader would wait for a time to come.
        if from > now_ms() || matches!(end, Start::Time(to) if to <= from) {
            return Ok(None);
        }
    }
    let from = shared.start_at(&start).await?;
    let to = match end {
        // A batch read ends at what the shard has now: a position past that would follow a busy stream on.
        Start::At(position) => match shared.tip(shard, &from).await? {
            Offset::After { number, arrival_ms } if position.sequence_number > number => {
                Offset::After { number, arrival_ms }
            }
            _ => Offset::At(position),
        },
        Start::Time(ms) => {
            // In this order, a record that arrives in between is not taken for one from before `ms`.
            let latest = shared.tip(shard, &from).await?;
            match shared.first_since(&shard.id, ms).await? {
                Some(sequence_number) => Offset::At(Position {
                    sequence_number,
                    sub_sequence_number: 0,
                }),
                None => latest,
            }
        }
        Start::Latest => shared.tip(shard, &from).await?,
        Start::Earliest => return Err(internal("a Kinesis read cannot end at `earliest`")),
    };
    unit(SplitId::new(&shard.id), &from.encode(), Some(&to.encode()))
}

impl TableProvider for KinesisTable {
    fn scan(&self) -> Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(KinesisScan(self.clone())))
    }
}

/// The scan factory of a [`KinesisTable`].
struct KinesisScan(KinesisTable);

impl ScanPushdown for KinesisScan {
    fn table_schema(&self) -> SchemaRef {
        schema()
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
                "a Kinesis scan has no filter, row id or metadata columns",
            ));
        }
        let output = match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&schema(), paths)?,
            None => schema(),
        };
        Ok(Arc::new(KinesisScanSource {
            table: self.0.clone(),
            projection: pushdowns.projection,
            output,
            runtime: pushdowns.dynamic,
        }))
    }
}

struct KinesisScanSource {
    table: KinesisTable,
    projection: Option<Vec<ColumnPath>>,
    output: SchemaRef,
    runtime: RuntimeFilters,
}

struct Local {
    query: Arc<QueryContext>,
    lane: Option<Lane>,
    taken: usize,
    reader: Option<ShardReader>,
    memory: Reservation,
    rows: SourceRows,
}

impl Source for KinesisScanSource {
    fn name(&self) -> &'static str {
        "KinesisScan"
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
                .ok_or_else(|| internal("the global state is not a Kinesis scan's"))?;
            let local = local
                .downcast_mut::<Local>()
                .ok_or_else(|| internal("the local state is not a Kinesis scan's"))?;
            local.memory.shrink(local.memory.size());
            loop {
                local.query.check_cancelled()?;
                let Some(reader) = &mut local.reader else {
                    let Some((_, index)) = cursor.claim_for(local.lane, &mut local.taken) else {
                        return Ok(None);
                    };
                    let unit = self.table.units.get(index);
                    let unit = unit.ok_or_else(|| internal("a Kinesis scan has no such shard"))?;
                    let shared = Arc::clone(&self.table.shared);
                    local.reader = Some(ShardReader::open(shared, schema(), unit).await?);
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
