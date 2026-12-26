// SPDX-License-Identifier: Apache-2.0
//! [`RedisTable`], a stream between two positions as a table the executor scans.
//!
//! The start and the end are fixed when the table is opened, before planning, so two scans of it read the same entries.
//! A stream is one piece of work: Redis has no parts of a key to read side by side. Rows keep the stream's order.

use std::any::Any;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_schema::SchemaRef;
use futures::FutureExt;
use futures::future::BoxFuture;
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

use crate::client::RedisClient;
use crate::offset::{Position, unit};
use crate::options::{RedisOptions, Start, internal};
use crate::reader::RedisReader;
use crate::source::{Shared, schema};

/// A Redis stream between two positions, as a table.
#[derive(Debug, Clone)]
pub struct RedisTable {
    shared: Arc<Shared>,
    units: Arc<[ReadUnit]>,
}

impl RedisTable {
    /// Opens the stream that `options` name (names ignore case) and fixes what is read of it. Only servers that `scope`
    /// allows are connected to.
    ///
    /// # Errors
    /// An option that is unknown, wrong or for a streaming read only; a stream that cannot be read.
    pub async fn open(options: &BTreeMap<String, String>, scope: EgressScope) -> Result<Self> {
        let (options, ending) = RedisOptions::parse_batch(options)?;
        let client = RedisClient::new(options.connection.client.clone(), scope);
        Self::with_client(client, options, ending).await
    }

    pub(crate) async fn with_client(
        client: RedisClient,
        options: RedisOptions,
        ending: Start,
    ) -> Result<Self> {
        if ending == Start::Earliest {
            return Err(internal("a Redis read cannot end at `earliest`"));
        }
        let shared = Arc::new(Shared::new(client, options));
        let info = shared.info().await?;
        let from = shared.options.starting.position(&info);
        let mut to = ending.position(&info);
        // An end past the newest entry would let the read take entries added after it was planned.
        let latest = Position::latest(&info);
        if to.id > latest.id {
            to = latest;
        }
        // An end before the start is an empty read here, and not a key that was made again.
        let found = if to.id > from.id {
            let split = SplitId::new(&shared.options.connection.stream);
            unit(split, &from.encode(), Some(&to.encode()))?
        } else {
            None
        };
        Ok(Self {
            shared,
            units: found.into_iter().collect(),
        })
    }

    /// Whether a read went on past data that the stream no longer had (`failOnDataLoss` = `false`).
    #[must_use]
    pub fn data_lost(&self) -> bool {
        self.shared.lost.load(Ordering::Relaxed)
    }
}

impl TableProvider for RedisTable {
    fn scan(&self) -> Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(RedisScan(self.clone())))
    }
}

/// The scan factory of a [`RedisTable`].
struct RedisScan(RedisTable);

impl ScanPushdown for RedisScan {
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
                "a Redis scan has no filter, row id or metadata columns",
            ));
        }
        let output = match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&schema(), paths)?,
            None => schema(),
        };
        Ok(Arc::new(RedisScanSource {
            table: self.0.clone(),
            projection: pushdowns.projection,
            output,
            runtime: pushdowns.dynamic,
        }))
    }
}

struct RedisScanSource {
    table: RedisTable,
    projection: Option<Vec<ColumnPath>>,
    output: SchemaRef,
    runtime: RuntimeFilters,
}

struct Local {
    query: Arc<QueryContext>,
    lane: Option<Lane>,
    taken: usize,
    reader: Option<RedisReader>,
    memory: Reservation,
    rows: SourceRows,
}

impl Source for RedisScanSource {
    fn name(&self) -> &'static str {
        "RedisScan"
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
                .ok_or_else(|| internal("the global state is not a Redis scan's"))?;
            let local = local
                .downcast_mut::<Local>()
                .ok_or_else(|| internal("the local state is not a Redis scan's"))?;
            local.memory.shrink(local.memory.size());
            loop {
                local.query.check_cancelled()?;
                let Some(reader) = &mut local.reader else {
                    let Some((_, index)) = cursor.claim_for(local.lane, &mut local.taken) else {
                        return Ok(None);
                    };
                    let unit = self.table.units.get(index);
                    let unit = unit.ok_or_else(|| internal("a Redis scan has no such part"))?;
                    let shared = Arc::clone(&self.table.shared);
                    local.reader = Some(RedisReader::open(shared, schema(), unit)?);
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
