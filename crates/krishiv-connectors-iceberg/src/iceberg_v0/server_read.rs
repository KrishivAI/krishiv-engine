// SPDX-License-Identifier: Apache-2.0
//! Reads of a table whose catalog plans its scans (`design/0.4-ice-rest-plan.md` §4): the catalog is asked
//! for the files just before the query runs, with the query's filter and the columns it reads.
//!
//! The provider knows the table's schema and the snapshot read, from the metadata alone. Its scan decides once
//! (`ScanPushdown::decides_once`, with or without a filter), which gives it every conjunct and the projection
//! at plan time; it claims none of them, so the whole filter stays above the scan and the catalog can only
//! leave files out. The bound scan asks the catalog ([`ServerReads`]) when an execution starts: never at open,
//! never for `EXPLAIN`, and again for each execution, since a plan and its credentials go stale.
//!
//! The same filters are given to the scan of the planned files, so Krishiv skips the files and row groups that
//! the catalog listed although they cannot match.
//!
//! There are no statistics before the plan exists. The snapshot's summary and its Puffin files are not used,
//! for no answer and no estimate: a catalog that plans its scans may show a reader fewer rows than they count.

use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::config::Config;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::physical::ScanDeal;
use krishiv_exec::planner::{TableIdentity, TableProvider};
use krishiv_exec::{
    BoundScan, FilterPushdown, OfferedConjunct, PushedFilter, ScanDecision, ScanPushdown,
    ScanPushdowns, Source,
};
use krishiv_io::split::FilePartition;
use krishiv_io::{ColumnPath, FileRef, PushdownExpr};

use super::provider::IcebergTableProvider;
use super::table::IcebergTable;
use crate::plan::{TableSnapshot, VersionSpec};
use crate::rest_plan::{PlanRequest, ServerPlan};

/// The catalog's side of a read it plans: the calls, the check of the file locations and the credentials.
pub trait ServerReads: Send + Sync {
    /// Asks the catalog for the files of `request` and opens the scan over them
    /// ([`IcebergTableProvider::open_planned`]). Called once per execution of a query.
    fn read(
        &self,
        request: PlanRequest,
    ) -> BoxFuture<'static, Result<Arc<dyn ScanPushdown>, KrishivError>>;
}

/// A table whose catalog plans its scans, at one version. It is not a write target.
pub struct ServerPlannedProvider {
    scan: Arc<ServerScan>,
    identity: Option<TableIdentity>,
}

impl std::fmt::Debug for ServerPlannedProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServerPlannedProvider")
            .field("identity", &self.identity)
            .finish_non_exhaustive()
    }
}

impl ServerPlannedProvider {
    /// The provider of `table` at `version`. Nothing is read and the catalog is not asked. `request` is what
    /// every scan asks for; each adds its filter and its columns.
    ///
    /// # Errors
    /// Those of [`IcebergTableProvider::open_planned`].
    pub fn open(
        table: &IcebergTable,
        version: &VersionSpec,
        request: PlanRequest,
        reads: Arc<dyn ServerReads>,
        config: &Config,
        worker_slots: u64,
    ) -> Result<Self, KrishivError> {
        let snapshot = table.snapshot(version)?;
        let empty = ServerPlan::without_files(&snapshot);
        let shape =
            IcebergTableProvider::open_planned(table, version, empty, config, worker_slots)?;
        Ok(Self {
            identity: shape.identity(),
            scan: Arc::new(ServerScan {
                shape: shape.scan()?,
                snapshot: Arc::new(snapshot),
                request,
                reads,
            }),
        })
    }
}

impl TableProvider for ServerPlannedProvider {
    fn scan(&self) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::clone(&self.scan) as Arc<dyn ScanPushdown>)
    }

    fn identity(&self) -> Option<TableIdentity> {
        self.identity.clone()
    }
}

/// The scan before the catalog's plan: it can be planned over, not read.
struct ServerScan {
    /// The scan of the same snapshot without any file: the schemas.
    shape: Arc<dyn ScanPushdown>,
    snapshot: Arc<TableSnapshot>,
    request: PlanRequest,
    reads: Arc<dyn ServerReads>,
}

impl ScanPushdown for ServerScan {
    fn table_schema(&self) -> SchemaRef {
        self.shape.table_schema()
    }

    fn is_partition_column(&self, column: &ColumnPath) -> bool {
        self.shape.is_partition_column(column)
    }

    fn filter_pushdown(&self, _filter: &PushedFilter) -> FilterPushdown {
        FilterPushdown::Unsupported
    }

    fn build(&self, _pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        Err(InternalError {
            message: "a table its catalog plans was read before the catalog was asked".to_owned(),
        }
        .into())
    }

    fn decides_once(&self) -> bool {
        true
    }

    fn decides_without_filter(&self) -> bool {
        true
    }

    fn decide(
        &self,
        conjuncts: &[OfferedConjunct],
        projection: &[ColumnPath],
    ) -> krishiv_exec::Result<ScanDecision> {
        // A split `LIKE` is offered three times with one filter.
        let mut filters: Vec<PushedFilter> = Vec::new();
        for c in conjuncts {
            if !filters
                .iter()
                .any(|f| Arc::ptr_eq(&f.predicate, &c.filter.predicate))
            {
                filters.push(c.filter.clone());
            }
        }
        let exprs: Vec<PushdownExpr> = filters.iter().filter_map(|f| f.expr.clone()).collect();
        // The filter stays above the scan, so the projection has its columns too.
        let request = self
            .request
            .clone()
            .with_filters(&self.snapshot, &exprs)
            .with_columns(projection);
        Ok(ScanDecision {
            pushed: vec![false; conjuncts.len()],
            bound: Arc::new(BoundServerScan {
                shape: Arc::clone(&self.shape),
                snapshot: self.snapshot.snapshot_id,
                request,
                filters,
                reads: Arc::clone(&self.reads),
            }),
        })
    }

    fn explain(&self, _pushdowns: &ScanPushdowns) -> Option<String> {
        Some(explain(self.snapshot.snapshot_id, None))
    }

    fn output_schema(&self, pushdowns: &ScanPushdowns) -> krishiv_exec::Result<SchemaRef> {
        self.shape.output_schema(pushdowns)
    }
}

/// `Snapshot: <id>, PlannedBy: catalog, CatalogFilter: <the filter sent>`: no file counts, which only the
/// catalog knows.
fn explain(snapshot: Option<i64>, filter: Option<String>) -> String {
    let snapshot = snapshot.map_or_else(|| "none".to_owned(), |id| id.to_string());
    let filter = filter.map_or_else(String::new, |f| format!(", CatalogFilter: {f}"));
    format!("Snapshot: {snapshot}, PlannedBy: catalog{filter}")
}

/// One scan of a query: what to ask the catalog, and the filters for the files it names.
struct BoundServerScan {
    shape: Arc<dyn ScanPushdown>,
    snapshot: Option<i64>,
    request: PlanRequest,
    filters: Vec<PushedFilter>,
    reads: Arc<dyn ServerReads>,
}

impl BoundScan for BoundServerScan {
    fn table_schema(&self) -> SchemaRef {
        self.shape.table_schema()
    }

    fn output_schema(&self, pushdowns: &ScanPushdowns) -> krishiv_exec::Result<SchemaRef> {
        self.shape.output_schema(pushdowns)
    }

    fn explain(&self, _pushdowns: &ScanPushdowns) -> Option<String> {
        Some(explain(self.snapshot, self.request.filter_text()))
    }

    fn read(&self) -> BoxFuture<'static, krishiv_exec::Result<Arc<dyn ScanPushdown>>> {
        let read = self.reads.read(self.request.clone());
        let filters = self.filters.clone();
        Box::pin(async move {
            Ok(Arc::new(FilteredScan {
                scan: read.await?,
                filters,
            }) as Arc<dyn ScanPushdown>)
        })
    }
}

/// The scan of the planned files, which skips files and row groups by the query's filters. They come before
/// those of a build, in the order the query has them: a conjunct that may raise keeps the later ones from
/// dropping rows (`PushedFilter::rows`).
struct FilteredScan {
    scan: Arc<dyn ScanPushdown>,
    filters: Vec<PushedFilter>,
}

impl FilteredScan {
    fn with_filters(&self, mut pushdowns: ScanPushdowns) -> ScanPushdowns {
        let own = std::mem::take(&mut pushdowns.filters);
        pushdowns.filters = self.filters.iter().cloned().chain(own).collect();
        pushdowns
    }
}

impl ScanPushdown for FilteredScan {
    fn table_schema(&self) -> SchemaRef {
        self.scan.table_schema()
    }

    fn is_partition_column(&self, column: &ColumnPath) -> bool {
        self.scan.is_partition_column(column)
    }

    fn supports_selection(&self) -> bool {
        self.scan.supports_selection()
    }

    fn filter_pushdown(&self, filter: &PushedFilter) -> FilterPushdown {
        self.scan.filter_pushdown(filter)
    }

    fn build(&self, pushdowns: ScanPushdowns) -> krishiv_exec::Result<Arc<dyn Source>> {
        self.scan.build(self.with_filters(pushdowns))
    }

    fn with_file_splits(
        &self,
        files: Vec<FileRef>,
        partitions: Vec<FilePartition>,
    ) -> krishiv_exec::Result<Arc<dyn ScanPushdown>> {
        Ok(Arc::new(Self {
            scan: self.scan.with_file_splits(files, partitions)?,
            filters: self.filters.clone(),
        }))
    }

    fn deal(&self) -> Option<ScanDeal> {
        self.scan.deal()
    }

    fn explain(&self, pushdowns: &ScanPushdowns) -> Option<String> {
        self.scan.explain(&self.with_filters(pushdowns.clone()))
    }

    fn output_schema(&self, pushdowns: &ScanPushdowns) -> krishiv_exec::Result<SchemaRef> {
        self.scan.output_schema(pushdowns)
    }
}
