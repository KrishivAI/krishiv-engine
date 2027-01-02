// SPDX-License-Identifier: Apache-2.0
//! The decide-once pushdown seam: a scan that sees every conjunct of the filter over it at once, once
//! per physical plan, answers per conjunct, and holds the read it planned for the plan's life.
//!
//! The plan stays data: a [`ScanNode`](crate::physical::ScanNode) records a [`DecidedScan`]
//! (the id of the bound scan and the pushed conjunct indices); the [`BoundScan`] itself lives in the
//! query's [`TableProviderResolver`](crate::planner::TableProviderResolver), and the rows of one
//! execution in its [`ExecutionReads`].

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use arrow_schema::SchemaRef;
use krishiv_io::{ColumnPath, ScalarValue};

use super::scan::{PushedFilter, ScanPushdown, ScanPushdowns};
use crate::error::{Result, internal};

/// Spark's `org.apache.spark.sql.sources.Filter` leaves, plus `Not` of one: what a Python data source
/// receives. Not a pruning tree: [`PushdownExpr`](krishiv_io::PushdownExpr) has no `EndsWith` or
/// `EqualNullSafe` and never holds a null value.
#[derive(Clone, Debug, PartialEq)]
pub enum SourceFilter {
    /// `column = value`.
    EqualTo(ColumnPath, ScalarValue),
    /// `column <=> value`.
    EqualNullSafe(ColumnPath, ScalarValue),
    /// `column > value`.
    GreaterThan(ColumnPath, ScalarValue),
    /// `column >= value`.
    GreaterThanOrEqual(ColumnPath, ScalarValue),
    /// `column < value`.
    LessThan(ColumnPath, ScalarValue),
    /// `column <= value`.
    LessThanOrEqual(ColumnPath, ScalarValue),
    /// `column IN (values)`.
    In(ColumnPath, Vec<ScalarValue>),
    /// `column IS NULL`.
    IsNull(ColumnPath),
    /// `column IS NOT NULL`.
    IsNotNull(ColumnPath),
    /// `column LIKE 'prefix%'`.
    StringStartsWith(ColumnPath, String),
    /// `column LIKE '%suffix'`.
    StringEndsWith(ColumnPath, String),
    /// `column LIKE '%part%'`.
    StringContains(ColumnPath, String),
    /// `NOT` of a leaf.
    Not(Box<SourceFilter>),
}

/// The three states of a conjunct in Spark's data source filter translation. Only `Serializable`
/// reaches Python; the residual groups by translated or not.
#[derive(Clone, Debug, PartialEq)]
pub enum SourceConjunct {
    /// A leaf (or `Not` of a leaf) of the 12 kinds, with a value the variant cast encodes.
    Serializable(SourceFilter),
    /// Translated by Spark's `translateFilterWithMapping` but dropped by the Python runner: `And`/`Or`/`Not`
    /// of a non-leaf, `AlwaysTrue`/`AlwaysFalse`, a collated filter, a value the variant cast cannot encode.
    Translated,
    /// No data source filter form.
    Untranslated,
}

/// A conjunct of the filter over a scan, offered to a scan that decides once.
#[derive(Clone, Debug)]
pub struct OfferedConjunct {
    /// The conjunct alone, over the table schema.
    pub filter: PushedFilter,
    /// Its state in Spark's data source filter translation.
    pub source: SourceConjunct,
    /// The conjunct as a typed tree keeping exactly the rows it keeps, or `None` when any part of it has no
    /// typed form. `filter.expr` is the pruning form (a superset: an untranslatable part of an `OR` widens it),
    /// which a scan that takes a conjunct `Exact`ly must never be shown, since the planner then drops the
    /// written conjunct.
    pub exact: Option<krishiv_io::PushdownExpr>,
}

/// What a scan decided: which conjuncts it honours, and the read bound to the decision.
#[derive(Clone, Debug)]
pub struct ScanDecision {
    /// Per offered conjunct: honoured by the scan. The planner leaves it out of the `Filter` above.
    pub pushed: Vec<bool>,
    /// The planned read; it holds no rows.
    pub bound: Arc<dyn BoundScan>,
}

/// A decided scan's planned read. Lives as long as the plan; reads once per execution.
pub trait BoundScan: Send + Sync {
    /// The table schema (as [`ScanPushdown::table_schema`]).
    fn table_schema(&self) -> SchemaRef;
    /// The schema of the batches a read built with `pushdowns` returns, from the schema alone, never a read.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a row selection or `_metadata` columns, which an in-memory scan refuses.
    fn output_schema(&self, pushdowns: &ScanPushdowns) -> Result<SchemaRef>;
    /// The `EXPLAIN` text added to the scan's line.
    fn explain(&self, pushdowns: &ScanPushdowns) -> Option<String>;
    /// Reads the rows for one execution and returns the scan over them, which owns their reservation.
    /// A future, so no engine thread blocks on user code: the session awaits it, against the query's
    /// cancellation, before it submits the plan ([`ExecutionReads`]).
    ///
    /// # Errors
    /// Whatever the read raises (for Python, `PYTHON_EXCEPTION`).
    fn read(&self) -> futures::future::BoxFuture<'static, Result<Arc<dyn ScanPushdown>>>;
}

impl std::fmt::Debug for dyn BoundScan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BoundScan")
    }
}

/// The number a [`TableProviderResolver`](crate::planner::TableProviderResolver) gave a bound scan.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BoundScanId(pub u32);

impl BoundScanId {
    /// The id of a deciding scan planned without its decision (a plan that is only looked at): it
    /// is never bound, and a plan that holds it does not run.
    pub const UNDECIDED: Self = Self(u32::MAX);
}

/// What a [`ScanNode`](crate::physical::ScanNode) records of a decision.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecidedScan {
    /// The bound scan, in the query's resolver.
    pub id: BoundScanId,
    /// Indices of the offered conjuncts the scan honoured, for `EXPLAIN` and tests.
    pub pushed: Vec<u32>,
}

impl DecidedScan {
    /// A deciding scan with a filter over it, planned with decisions off.
    #[must_use]
    pub fn undecided() -> Self {
        Self {
            id: BoundScanId::UNDECIDED,
            pushed: Vec::new(),
        }
    }

    /// Whether this scan was planned without its decision.
    #[must_use]
    pub fn is_undecided(&self) -> bool {
        self.id == BoundScanId::UNDECIDED
    }
}

/// The rows one execution read, by bound scan: shared by the execution's tasks, dropped with the job's
/// worker context (and the reservations with it). A plan run twice reads twice.
#[derive(Default)]
pub struct ExecutionReads(Mutex<HashMap<BoundScanId, Arc<dyn ScanPushdown>>>);

impl std::fmt::Debug for ExecutionReads {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ExecutionReads")
    }
}

impl ExecutionReads {
    /// Keeps the scan the execution read for `id`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a poisoned lock.
    pub fn insert(&self, id: BoundScanId, scan: Arc<dyn ScanPushdown>) -> Result<()> {
        self.0
            .lock()
            .map_err(|_| internal("a poisoned execution-reads map".to_owned()))?
            .insert(id, scan);
        Ok(())
    }

    /// The execution's scan of `id`, shared by its tasks.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a poisoned lock, or when the session did not read `id` before the plan ran.
    pub fn get(&self, id: BoundScanId) -> Result<Arc<dyn ScanPushdown>> {
        self.0
            .lock()
            .map_err(|_| internal("a poisoned execution-reads map".to_owned()))?
            .get(&id)
            .cloned()
            .ok_or_else(|| internal(format!("a decided scan {} was not read", id.0)))
    }

    /// Reads every decided scan of `plan` once, in plan order, then does what the tables of its other scans
    /// ask for before a read ([`TableProvider::prepare`](crate::planner::TableProvider::prepare)), each
    /// against `cancelled` (which ends the wait with its error and drops the read, abandoning the user
    /// code's call). Ran by the session before it submits the plan, on an async task: no engine thread
    /// waits on the read.
    ///
    /// # Errors
    /// The first read's error; `cancelled`'s when it completes first; `INTERNAL_ERROR` for an unknown scan.
    pub async fn fill(
        &self,
        plan: &crate::physical::PhysicalPlan,
        tables: &dyn crate::planner::TableProviderResolver,
        cancelled: impl std::future::Future<Output = krishiv_common::error::KrishivError>,
    ) -> Result<()> {
        fn collect<'p>(
            node: &'p crate::physical::PhysNode,
            ids: &mut Vec<BoundScanId>,
            others: &mut Vec<&'p crate::physical::ScanNode>,
        ) {
            if let crate::physical::PhysNode::Scan(s) = node {
                match &s.decided {
                    Some(d) if d.is_undecided() || ids.contains(&d.id) => {}
                    Some(d) => ids.push(d.id),
                    None => others.push(s),
                }
            }
            for child in node.children() {
                collect(child, ids, others);
            }
        }
        let (mut ids, mut others) = (Vec::new(), Vec::new());
        for root in plan.roots() {
            collect(root, &mut ids, &mut others);
        }
        let mut cancelled = std::pin::pin!(cancelled);
        for id in ids {
            if self.get(id).is_ok() {
                continue;
            }
            let read = tables.bound_scan(id)?.read();
            match futures::future::select(read, cancelled.as_mut()).await {
                futures::future::Either::Left((scan, _)) => self.insert(id, scan?)?,
                futures::future::Either::Right((error, _)) => return Err(error),
            }
        }
        for scan in others {
            // A table that does not open fails where the scan is built, with the error it has there.
            let Some(work) = tables.provider(&scan.scan).ok().and_then(|t| t.prepare()) else {
                continue;
            };
            match futures::future::select(work, cancelled.as_mut()).await {
                futures::future::Either::Left((Ok(()), _)) => {}
                // As the scan's own errors under a row filter or column mask.
                futures::future::Either::Left((Err(error), _))
                    if plan.guarded().contains(&scan.id) =>
                {
                    return Err(crate::planner::eval::withhold(&plan.env().user, error));
                }
                futures::future::Either::Left((Err(error), _))
                | futures::future::Either::Right((error, _)) => return Err(error),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operators::MemoryScan;

    fn scan() -> Arc<dyn ScanPushdown> {
        let schema = Arc::new(arrow_schema::Schema::empty());
        Arc::new(MemoryScan::try_new(schema, Vec::new()).expect("empty scan"))
    }

    #[test]
    fn an_unread_scan_is_an_internal_error_and_a_read_is_shared() {
        let reads = ExecutionReads::default();
        assert!(reads.get(BoundScanId(0)).is_err());
        reads.insert(BoundScanId(0), scan()).expect("insert");
        let a = reads.get(BoundScanId(0)).expect("read");
        let b = reads.get(BoundScanId(0)).expect("shared");
        assert!(Arc::ptr_eq(&a, &b));
    }
}
