// SPDX-License-Identifier: Apache-2.0
//! The tables a streaming query is joined with, read again when they change (S13 part B).
//!
//! One follower serves every stream-static join of a query, so all of them join an epoch with one state of the tables.
//! It asks for the files once per epoch. When one changed, the query is planned again over the new files: a plan may
//! hold facts of the old ones. A static side that reads the clock or a random value is planned again in every epoch.
//!
//! The follower holds no reference to the session, whose last handle going away must stop the query.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{PhysNode, PhysicalPlan, StreamStaticJoinPlan, WorkerContext};
use krishiv_exec::planner::TableProviderResolver;
use krishiv_stream::lower::LoweredQuery;
use krishiv_stream::static_join::{StaticQuery, StaticRead, StaticSide, StaticStamp};
use krishiv_types::stream::{EpochContext, EpochId};

use crate::catalog::QueryCatalog;
use crate::session::{ReleaseFooters, StreamPlanner};

/// The follower of one query.
struct Statics {
    planner: StreamPlanner,
    worker: WorkerContext,
    /// Whether the static rows change with no change of a file.
    varies: bool,
    /// [`Tables::may_name`].
    may_name: bool,
    now: tokio::sync::Mutex<Now>,
}

/// The tables as the last epoch found them.
struct Now {
    catalog: Arc<QueryCatalog>,
    plan: Arc<PhysicalPlan>,
    /// Counts the plans: the stamp of what a join built from this one.
    version: u64,
    epoch: Option<EpochId>,
    /// The joins that were told of `epoch`.
    told: BTreeSet<usize>,
}

/// Every stream-static join of `plan`, parents first.
fn joins(plan: &PhysicalPlan) -> Vec<&StreamStaticJoinPlan> {
    let mut found = Vec::new();
    let mut stack = vec![plan.root()];
    while let Some(node) = stack.pop() {
        if let PhysNode::StreamStaticJoin(join) = node {
            found.push(join.as_ref());
        }
        stack.extend(node.children());
    }
    found
}

fn lost() -> KrishivError {
    crate::partitions::internal("a stream-static join is not in the plan of its query".into())
}

/// What the joins of a query read their tables with.
pub(super) struct Tables {
    pub(super) planner: StreamPlanner,
    pub(super) worker: WorkerContext,
    /// Opened the tables for the query's first plan.
    pub(super) catalog: Arc<QueryCatalog>,
    /// Whether the caller may be told which files the views of other owners read.
    pub(super) may_name: bool,
}

/// Makes the joins of `lowered`, which `plan` was lowered to, follow the files of their `tables`.
pub(super) fn follow(
    lowered: &mut LoweredQuery,
    tables: Tables,
    plan: &PhysicalPlan,
) -> Result<(), KrishivError> {
    if joins(plan).is_empty() {
        return Ok(());
    }
    let Tables {
        planner,
        worker,
        catalog,
        may_name,
    } = tables;
    let plan = Arc::new(plan.clone());
    let statics = Arc::new(Statics {
        varies: krishiv_plan::analyzer::static_rows_vary(planner.logical().root()),
        planner,
        worker,
        may_name,
        now: tokio::sync::Mutex::new(Now {
            catalog,
            plan: Arc::clone(&plan),
            version: 0,
            epoch: None,
            told: BTreeSet::new(),
        }),
    });
    lowered.follow_static(|_, join| {
        let at = (joins(&plan).iter())
            .position(|j| **j == **join)
            .ok_or_else(lost)?;
        let statics = Arc::clone(&statics);
        Ok(Arc::new(Followed { statics, at }) as Arc<dyn StaticSide>)
    })
}

impl Statics {
    /// Brings `now` up to the files as they are and to the time of `epoch`.
    async fn refresh(&self, now: &mut Now, epoch: &EpochContext) -> Result<(), KrishivError> {
        let reopened = now.catalog.reopened().await?.map(Arc::new);
        if reopened.is_none() && !self.varies {
            return Ok(());
        }
        let catalog = reopened.unwrap_or_else(|| Arc::clone(&now.catalog));
        let _release = ReleaseFooters(&catalog);
        let plan = self.planner.plan(&catalog, epoch.batch_timestamp_us)?;
        now.plan = Arc::new(plan);
        now.catalog = Arc::clone(&catalog);
        now.version += 1;
        Ok(())
    }

    async fn read(
        &self,
        at: usize,
        epoch: &EpochContext,
        kept: Option<&StaticStamp>,
    ) -> Result<StaticRead, KrishivError> {
        let mut now = self.now.lock().await;
        // A join that asks twice runs the epoch again, after a failure: the files may have changed since.
        if now.epoch != Some(epoch.epoch) || now.told.contains(&at) {
            now.epoch = None;
            self.refresh(&mut now, epoch).await.map_err(|e| {
                if self.may_name {
                    e
                } else {
                    super::start::withheld(&e)
                }
            })?;
            now.epoch = Some(epoch.epoch);
            now.told.clear();
        }
        now.told.insert(at);
        let stamp = StaticStamp(Arc::from(now.version.to_le_bytes().as_slice()));
        if kept == Some(&stamp) {
            return Ok(StaticRead::Unchanged);
        }
        let join = joins(&now.plan).get(at).map(|j| Arc::new((*j).clone()));
        let tables = Arc::clone(&now.catalog) as Arc<dyn TableProviderResolver>;
        Ok(StaticRead::Changed {
            stamp,
            query: Box::new(StaticQuery {
                plan: Arc::clone(&now.plan),
                join: join.ok_or_else(lost)?,
                worker: self.worker.clone().with_tables(tables),
            }),
        })
    }
}

/// One join's part of the follower.
struct Followed {
    statics: Arc<Statics>,
    /// The join's place among [`joins`].
    at: usize,
}

impl fmt::Debug for Followed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Followed")
            .field("at", &self.at)
            .finish_non_exhaustive()
    }
}

impl StaticSide for Followed {
    fn read<'a>(
        &'a self,
        epoch: &'a EpochContext,
        kept: Option<&'a StaticStamp>,
    ) -> BoxFuture<'a, Result<StaticRead, KrishivError>> {
        Box::pin(self.statics.read(self.at, epoch, kept))
    }
}
