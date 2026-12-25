// SPDX-License-Identifier: Apache-2.0
//! [`ChangeFeedTable`], a [`ChangeFeed`] as a table the executor scans: a
//! `readChangeFeed` read or a `table_changes` call, opened before planning.
//!
//! The scan is one driver pulling the kernel's change batches in order (the kernel reads a
//! commit's files one after another); projections are pushed (nested paths too), filters stay
//! above it, and join build sides' runtime filters are applied to each batch. Each batch is
//! charged to the driver's reservation from the pull until the next one, so a query under its
//! memory limit fails rather than overshoots on a wide commit.

use std::any::Any;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::planner::{TableIdentity, TableProvider};
use krishiv_exec::{
    FilterPushdown, GlobalState, LocalState, PushedFilter, RuntimeFilters, ScanPushdown,
    ScanPushdowns, Source, SourceRows, TaskContext,
};
use krishiv_io::{ColumnPath, MetadataCols};
use krishiv_memory::Reservation;
use krishiv_types::batch::Batch;

use super::read::{ChangeBatches, ChangeFeed};

/// A change data feed over one checked range, as a table.
#[derive(Debug, Clone)]
pub struct ChangeFeedTable {
    feed: ChangeFeed,
}

impl ChangeFeedTable {
    /// The table reading `feed`'s rows.
    #[must_use]
    pub fn new(feed: ChangeFeed) -> Self {
        Self { feed }
    }

    /// The feed read.
    #[must_use]
    pub fn feed(&self) -> &ChangeFeed {
        &self.feed
    }
}

impl TableProvider for ChangeFeedTable {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(ChangeScan {
            feed: self.feed.clone(),
        }))
    }

    /// The table at the last version the feed reads.
    fn identity(&self) -> Option<TableIdentity> {
        Some(self.feed.identity())
    }
}

/// The scan factory of a [`ChangeFeedTable`].
struct ChangeScan {
    feed: ChangeFeed,
}

impl ScanPushdown for ChangeScan {
    fn table_schema(&self) -> SchemaRef {
        self.feed.schema()
    }

    fn filter_pushdown(&self, _filter: &PushedFilter) -> FilterPushdown {
        FilterPushdown::Unsupported
    }

    fn build(&self, pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        if pushdowns.selection.is_some()
            || pushdowns.row_id
            || pushdowns.metadata != MetadataCols::default()
        {
            return Err(internal(
                "a change feed scan with a row selection, row ids or _metadata columns",
            ));
        }
        let table = self.feed.schema();
        let output = match &pushdowns.projection {
            Some(paths) => krishiv_io::project_schema(&table, paths)?,
            None => table,
        };
        Ok(Arc::new(ChangeSource {
            feed: self.feed.clone(),
            projection: pushdowns.projection,
            output,
            runtime: pushdowns.dynamic,
        }))
    }
}

/// The one-driver source of a change feed scan.
struct ChangeSource {
    feed: ChangeFeed,
    projection: Option<Vec<ColumnPath>>,
    output: SchemaRef,
    /// Join build sides' runtime filters, applied last to each batch (a consumer may take the
    /// row stage over: the driver builds it whatever happens).
    runtime: RuntimeFilters,
}

/// Where the scan's one reader is.
enum Reading {
    NotStarted(ChangeFeed),
    Started(ChangeBatches),
    Done,
}

struct Global {
    reading: tokio::sync::Mutex<Reading>,
}

struct Local {
    /// The last batch returned, held until the next pull.
    memory: Reservation,
    rows: SourceRows,
}

impl Source for ChangeSource {
    fn name(&self) -> &'static str {
        "DeltaChangeFeedScan"
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.output)
    }

    fn global_state(&self, ctx: &TaskContext) -> krishiv_exec::Result<GlobalState> {
        // The scan's kernel calls end with the running query, not the planning token.
        Ok(Arc::new(Global {
            reading: tokio::sync::Mutex::new(Reading::NotStarted(self.feed.for_query(ctx.query()))),
        }))
    }

    fn max_parallelism(&self, _global: &GlobalState) -> usize {
        1
    }

    fn local_state(
        &self,
        ctx: &TaskContext,
        _global: &GlobalState,
    ) -> krishiv_exec::Result<LocalState> {
        let mut rows = self.runtime.source_rows(&self.output, ctx.partition());
        rows.start_partition();
        Ok(Box::new(Local {
            memory: ctx.consumer().reservation(),
            rows,
        }))
    }

    fn get_data<'a>(
        &'a self,
        local: &'a mut LocalState,
        global: &'a GlobalState,
    ) -> futures::future::BoxFuture<'a, krishiv_exec::Result<Option<Batch>>> {
        Box::pin(async move {
            let global = (global.as_ref() as &dyn Any)
                .downcast_ref::<Global>()
                .ok_or_else(|| internal("a change feed scan's global state"))?;
            let local = local
                .downcast_mut::<Local>()
                .ok_or_else(|| internal("a change feed scan's driver state"))?;
            local.memory.shrink(local.memory.size());
            let mut reading = global.reading.lock().await;
            if let Reading::NotStarted(feed) = &*reading {
                let batches = feed.batches().await?;
                *reading = Reading::Started(batches);
            }
            let Reading::Started(batches) = &mut *reading else {
                return Ok(None);
            };
            let Some(batch) = batches.next().await? else {
                *reading = Reading::Done;
                return Ok(None);
            };
            local.memory.try_grow(batch.get_array_memory_size())?;
            let batch = match &self.projection {
                Some(paths) => krishiv_io::project_batch(&batch, paths)?,
                None => batch,
            };
            // After every other filter, as Spark evaluates a runtime filter last.
            let batch = local.rows.apply(batch)?;
            Ok(Some(Batch::new(batch)))
        })
    }
}

fn internal(what: &str) -> KrishivError {
    InternalError {
        message: format!("{what} is not supported"),
    }
    .into()
}
