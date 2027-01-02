// SPDX-License-Identifier: Apache-2.0
//! The rows a decided scan (a source that decided its filters once) read for one execution, and the plan
//! that is one scan alone.

use super::*;

impl WorkerContext {
    /// The same context keeping the rows a decided scan reads in `reads`, shared by the execution's tasks.
    #[must_use]
    pub fn with_execution_reads(mut self, reads: Arc<crate::operators::ExecutionReads>) -> Self {
        self.execution_reads = Some(reads);
        self
    }

    /// The same context whose scans skip row groups and pages by their filter, but drop no row of the pages
    /// they read.
    #[must_use]
    pub(crate) fn with_whole_pages(mut self) -> Self {
        self.whole_pages = true;
        self
    }

    /// Reads the decided scans of `plan` for this execution, each against the query's cancel
    /// ([`crate::operators::ExecutionReads::fill`]). A no-op for a context without execution reads.
    ///
    /// # Errors
    /// The read's error; `cancelled`'s when it completes first.
    pub async fn fill_reads(
        &self,
        plan: &PhysicalPlan,
        cancelled: impl std::future::Future<Output = krishiv_common::error::KrishivError>,
    ) -> Result<()> {
        match &self.execution_reads {
            Some(reads) => reads.fill(plan, &*self.tables, cancelled).await,
            None => Ok(()),
        }
    }

    /// Reads the decided scans of `plan` against the cancel of `query` (the class its cancellation carries),
    /// then awaits `next`; a failed read is the result and `next` never runs.
    ///
    /// # Errors
    /// The read's error, else `next`'s.
    pub async fn after_reads<T>(
        &self,
        plan: &PhysicalPlan,
        query: Arc<crate::context::QueryContext>,
        next: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        self.fill_reads(plan, async move {
            query.cancelled().await;
            query.cancellation()
        })
        .await?;
        next.await
    }
}

impl Instantiation<'_> {
    /// The factory a scan reads through: the execution's read of a decided scan, else the table's own.
    pub(super) fn scan_factory(
        &self,
        s: &ScanNode,
    ) -> Result<Arc<dyn crate::operators::ScanPushdown>> {
        // Dealt partitions carry the driver's decision, so the task binds the table itself: a decided
        // scan's id names a read in the driver's process.
        if matches!(
            self.task.scans.get(&s.id),
            Some(crate::physical::ScanSplits::Connector(_))
        ) {
            return self.worker.tables.provider(&s.scan)?.scan();
        }
        match &s.decided {
            Some(decided) if decided.is_undecided() => Err(internal(
                "a deciding scan planned without its decision".to_owned(),
            )),
            Some(decided) => {
                let Some(reads) = &self.worker.execution_reads else {
                    return Err(internal("a decided scan outside an execution".to_owned()));
                };
                reads.get(decided.id)
            }
            None => self.worker.tables.provider(&s.scan)?.scan(),
        }
    }
}

/// The scan `id` of `plan`.
fn scan_node(plan: &PhysicalPlan, id: ScanId) -> Result<&ScanNode> {
    let mut stack = vec![plan.root()];
    loop {
        match stack.pop() {
            Some(PhysNode::Scan(scan)) if scan.id == id => return Ok(scan),
            Some(node) => stack.extend(node.children()),
            None => return Err(internal(format!("the plan has no scan {}", id.0))),
        }
    }
}

/// The columns `scan` reads of `table`, without its filter.
fn columns_of(scan: &ScanNode, table: &dyn crate::operators::ScanPushdown) -> ScanPushdowns {
    ScanPushdowns {
        projection: crate::operators::named_projection(&table.table_schema(), &scan.projection),
        metadata: crate::operators::scan_metadata(&scan.scan),
        variant_requests: scan.scan.variant_requests.clone(),
        ..ScanPushdowns::default()
    }
}

/// The request the files of the scan `id` of `plan` are read with, without its filter; `None` when it
/// reads no files.
///
/// # Errors
/// The table provider's errors; `INTERNAL_ERROR` when `plan` has no such scan.
pub(crate) fn file_request(
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    id: ScanId,
) -> Result<Option<krishiv_io::ScanRequest>> {
    let scan = scan_node(plan, id)?;
    let table = worker.tables.provider(&scan.scan)?.scan()?;
    table.file_request(&columns_of(scan, table.as_ref()))
}

/// The plan that is the scan `id` of `plan` alone: every column it reads, with the filter pushed into it
/// and without runtime filters.
///
/// # Errors
/// The table provider's errors; `INTERNAL_ERROR` when `plan` has no such scan.
pub(crate) fn scan_alone(
    plan: &PhysicalPlan,
    worker: &WorkerContext,
    id: ScanId,
) -> Result<PhysicalPlan> {
    let scan = ScanNode {
        runtime_filters: Vec::new(),
        row_id: false,
        ..scan_node(plan, id)?.clone()
    };
    let table = worker.tables.provider(&scan.scan)?.scan()?;
    let schema = table.output_schema(&columns_of(&scan, table.as_ref()))?;
    let explain = crate::planner::ExplainNode::leaf("Scan", "");
    Ok(
        PhysicalPlan::new(PhysNode::Scan(scan), schema, explain, plan.env().clone())
            .with_guarded_of(plan),
    )
}
