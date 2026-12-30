// SPDX-License-Identifier: Apache-2.0
//! [`NatsTable`], a stream between two positions as a table the executor scans.
//!
//! The start and the end are fixed when the table is opened, before planning, so two scans of it read the same messages.
//! A stream is one piece of work: a consumer reads it in order. Rows keep the stream's order.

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

use crate::client::NatsClient;
use crate::offset::unit;
use crate::options::{NatsOptions, Start, internal};
use crate::reader::NatsReader;
use crate::source::{Shared, schema};

/// A NATS stream between two positions, as a table.
#[derive(Debug, Clone)]
pub struct NatsTable {
    shared: Arc<Shared>,
    units: Arc<[ReadUnit]>,
}

impl NatsTable {
    /// Opens the stream that `options` name (names ignore case) and fixes what is read of it. Only servers that `scope`
    /// allows are connected to.
    ///
    /// # Errors
    /// An option that is unknown, wrong or for a streaming read only; a stream that cannot be read.
    pub async fn open(options: &BTreeMap<String, String>, scope: EgressScope) -> Result<Self> {
        let (options, ending) = NatsOptions::parse_batch(options)?;
        let client = NatsClient::new(options.client.clone(), scope);
        Self::with_client(client, options, ending).await
    }

    pub(crate) async fn with_client(
        client: NatsClient,
        options: NatsOptions,
        ending: Start,
    ) -> Result<Self> {
        if ending == Start::Earliest {
            return Err(internal("a NATS read cannot end at `earliest`"));
        }
        let shared = Arc::new(Shared::new(client, options));
        let info = shared.info().await?;
        let from = shared.position(shared.options.starting, &info).await?;
        let mut to = shared.position(ending, &info).await?;
        // What is published from now on is not part of the read, also when the options name a later end.
        to.next = to.next.min(info.end());
        // An end before the start is an empty read.
        let found = if to.next > from.next {
            let split = SplitId::new(&shared.options.stream);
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

    fn schema(&self) -> SchemaRef {
        schema(self.shared.options.include_headers)
    }
}

impl TableProvider for NatsTable {
    fn scan(&self) -> Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(NatsScan(self.clone())))
    }
}

/// The scan factory of a [`NatsTable`].
struct NatsScan(NatsTable);

impl ScanPushdown for NatsScan {
    fn table_schema(&self) -> SchemaRef {
        self.0.schema()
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
                "a NATS scan has no filter, row id or metadata columns",
            ));
        }
        let output = match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&self.0.schema(), paths)?,
            None => self.0.schema(),
        };
        Ok(Arc::new(NatsScanSource {
            table: self.0.clone(),
            projection: pushdowns.projection,
            output,
            runtime: pushdowns.dynamic,
        }))
    }
}

struct NatsScanSource {
    table: NatsTable,
    projection: Option<Vec<ColumnPath>>,
    output: SchemaRef,
    runtime: RuntimeFilters,
}

struct Local {
    query: Arc<QueryContext>,
    lane: Option<Lane>,
    taken: usize,
    reader: Option<NatsReader>,
    memory: Reservation,
    rows: SourceRows,
}

impl Source for NatsScanSource {
    fn name(&self) -> &'static str {
        "NatsScan"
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
                .ok_or_else(|| internal("the global state is not a NATS scan's"))?;
            let local = local
                .downcast_mut::<Local>()
                .ok_or_else(|| internal("the local state is not a NATS scan's"))?;
            local.memory.shrink(local.memory.size());
            loop {
                local.query.check_cancelled()?;
                let Some(reader) = &mut local.reader else {
                    let Some((_, index)) = cursor.claim_for(local.lane, &mut local.taken) else {
                        return Ok(None);
                    };
                    let unit = self.table.units.get(index);
                    let unit = unit.ok_or_else(|| internal("a NATS scan has no such part"))?;
                    let shared = Arc::clone(&self.table.shared);
                    local.reader = Some(NatsReader::open(shared, self.table.schema(), unit)?);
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
