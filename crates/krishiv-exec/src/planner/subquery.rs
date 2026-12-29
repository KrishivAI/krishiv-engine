// SPDX-License-Identifier: Apache-2.0
//! Uncorrelated scalar and `EXISTS` subqueries in expressions.
//!
//! Each subquery is planned as its own pipeline ending in a
//! [`SubquerySink`], a dependency of the pipeline that evaluates the
//! expression: its `finalize` publishes the value to the instantiation's
//! [`ValueService`], whose subscription the expression reads, so the value
//! is there before the first batch is evaluated (Spark computes such
//! subqueries before the main plan too).
//! Spark's semantics: a scalar subquery with no row is NULL, with more
//! than one row it fails with `SCALAR_SUBQUERY_TOO_MANY_ROWS`.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, new_null_array};
use arrow_schema::DataType as ArrowType;
use futures::future::BoxFuture;
use krishiv_common::error::{ErrorSite, KrishivError, ScalarSubqueryTooManyRows};
use krishiv_plan::{BoundColumn, Expr, ExprNode, LogicalPlan, ResolvedExpr, SubqueryKind};
use krishiv_types::batch::Batch;

use super::build::internal;
use super::eval::{PhysExpr, Value};
use crate::context::TaskContext;
use crate::error::Result;
use crate::operator::{GlobalState, LocalState, Sink, SinkStatus};
use crate::physical::{SubqueryId, SubqueryValueKind, ValueId, Version};
use crate::pipeline::{ExecNode, PipelineBuilder};
use crate::values::{self, Partial, Producer, Subscription, ValueService};

/// Scalar (the first column of at most one row) or `EXISTS`.
pub(crate) use crate::physical::SubqueryValueKind as Kind;

/// Collects a subquery's rows and publishes its value.
#[derive(Debug)]
pub(crate) struct SubquerySink {
    id: SubqueryId,
    kind: Kind,
    data_type: ArrowType,
    values: Arc<dyn ValueService>,
    producer: Producer,
    /// Where the subquery was written ([`SubqueryPlan::site`](crate::physical::SubqueryPlan::site)).
    site: Option<ErrorSite>,
}

impl SubquerySink {
    /// The sink of subquery `id`, publishing to `values` as `producer`.
    pub(crate) fn new(
        id: SubqueryId,
        kind: Kind,
        data_type: ArrowType,
        values: Arc<dyn ValueService>,
        producer: Producer,
        site: Option<ErrorSite>,
    ) -> Arc<Self> {
        Arc::new(Self {
            id,
            kind,
            data_type,
            values,
            producer,
            site,
        })
    }
}

type Rows = Mutex<Option<ArrayRef>>;

impl Sink for SubquerySink {
    fn name(&self) -> &'static str {
        "Subquery"
    }

    fn global_state(&self, _ctx: &TaskContext) -> Result<GlobalState> {
        Ok(Arc::new(Rows::default()))
    }

    fn local_state(&self, _ctx: &TaskContext, _global: &GlobalState) -> Result<LocalState> {
        Ok(Box::new(()))
    }

    fn sink(
        &self,
        input: Batch,
        _local: &mut LocalState,
        global: &GlobalState,
    ) -> Result<SinkStatus> {
        if input.num_rows() == 0 {
            return Ok(SinkStatus::NeedMoreInput);
        }
        let rows = global
            .downcast_ref::<Rows>()
            .ok_or_else(|| internal("subquery state"))?;
        let mut seen = rows.lock().unwrap_or_else(PoisonError::into_inner);
        if self.kind == Kind::Exists {
            *seen = Some(Arc::new(BooleanArray::from(vec![true])));
            return Ok(SinkStatus::Finished);
        }
        if seen.is_some() || input.num_rows() > 1 {
            let error = KrishivError::from(ScalarSubqueryTooManyRows {});
            return Err(match self.site {
                Some(site) => error.with_pending_site(site),
                None => error,
            });
        }
        let column = input
            .data()
            .columns()
            .first()
            .ok_or_else(|| internal("a scalar subquery without a column"))?;
        *seen = Some(Arc::clone(column));
        Ok(SinkStatus::NeedMoreInput)
    }

    fn combine(&self, _local: LocalState, _global: &GlobalState) -> Result<()> {
        Ok(())
    }

    fn finalize<'a>(
        &'a self,
        global: &'a GlobalState,
        _ctx: &'a TaskContext,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let rows = global
                .downcast_ref::<Rows>()
                .ok_or_else(|| internal("subquery state"))?;
            let value = rows
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
                .unwrap_or_else(|| match self.kind {
                    Kind::Exists => Arc::new(BooleanArray::from(vec![false])),
                    Kind::Scalar => new_null_array(&self.data_type, 1),
                });
            self.values
                .publish(Partial {
                    value: ValueId::Subquery(self.id),
                    version: Version::BATCH,
                    producer: self.producer,
                    payload: values::Value::Subquery(value),
                })
                .and_then(|p| match p {
                    values::Publication::Ignored => Err(internal("a subquery ran twice")),
                    values::Publication::Waiting | values::Publication::Complete => Ok(()),
                })
        })
    }
}

/// An expression node reading a subquery's value.
#[derive(Debug)]
pub(crate) struct SubqueryValue {
    pub(crate) kind: Kind,
    /// The subquery's value, from the instantiation's value service.
    pub(crate) value: Arc<dyn Subscription>,
    pub(crate) data_type: ArrowType,
}

impl PhysExpr for SubqueryValue {
    fn data_type(&self) -> &ArrowType {
        &self.data_type
    }

    fn nullable(&self) -> bool {
        // Spark: `EXISTS` is never null; a scalar subquery is NULL when it
        // returns no row or a NULL, whatever its type.
        self.kind == Kind::Scalar
    }

    fn eval(&self, _batch: &RecordBatch, _partition: u32) -> Result<Value> {
        let (_, v) = self
            .value
            .current()
            .ok_or_else(|| internal("a subquery read before it ran"))?;
        let values::Value::Subquery(v) = v.as_ref() else {
            return Err(internal("a subquery value of another kind"));
        };
        // A vector carrier (design P3-T075) the subquery's plan ended in is Spark's plain list to its reader.
        let v = if v.data_type() == &self.data_type {
            Arc::clone(v)
        } else if krishiv_types::arrow::is_vector_carrier(v.data_type()) {
            crate::carrier::recarried_array(v, &self.data_type)?
        } else {
            Arc::clone(v)
        };
        if v.data_type() != &self.data_type || v.len() != 1 {
            return Err(internal("a subquery value of another type or length"));
        }
        Ok(Value::Scalar(v))
    }
}

/// `node` evaluated after the subqueries' pipelines: each subquery plan
/// ends in its sink, a dependency of the pipeline `node` adds its operator
/// to.
pub(crate) struct WithSubqueries {
    pub(crate) subqueries: Vec<(Arc<dyn ExecNode>, Arc<SubquerySink>)>,
    /// The input of the operator that evaluates the expressions.
    pub(crate) input: Arc<dyn ExecNode>,
    pub(crate) op: Arc<dyn crate::operator::Operator>,
}

impl ExecNode for WithSubqueries {
    fn build_pipelines(self: Arc<Self>, b: &mut PipelineBuilder) -> Result<()> {
        Arc::clone(&self.input).build_pipelines(b)?;
        for (plan, sink) in &self.subqueries {
            b.child_pipeline(Arc::clone(sink) as Arc<dyn Sink>, Arc::clone(plan))?;
        }
        b.push_operator(Arc::clone(&self.op));
        Ok(())
    }
}

/// What one sink serves: the kind (scalar or not) and an address. One plan can
/// be read both as a scalar value and as an existence test, so the kind is
/// part of the key.
///
/// The address is the plan's when the plan calls no nondeterministic function:
/// equal subqueries share one relation after analysis, and one value serves
/// them all, over an unseeded `TABLESAMPLE` too (Spark 4.2.0 reuses it). It is
/// the subquery expression's own when the plan is not: each `rand()` written
/// in the query has a seed of its own, so two occurrences are two values,
/// while one occurrence the plan reaches twice (`BETWEEN`) stays one.
pub(super) type SinkKey = (bool, usize);

/// An uncorrelated subquery an expression reads.
pub(super) struct Found {
    /// The key of its sink. It holds while the expression read is alive.
    pub(super) key: SinkKey,
    pub(super) kind: SubqueryValueKind,
    pub(super) plan: Arc<LogicalPlan>,
    /// The span of SQL text the subquery expression was lowered from.
    pub(super) site: Option<ErrorSite>,
}

/// The uncorrelated subqueries `e` reads (not inside subquery plans), each
/// with the key of its sink. The keys hold while `e` is alive.
pub(super) fn subqueries(e: &Expr, out: &mut Vec<Found>) {
    if let ExprNode::Subquery { kind, plan } = &e.node {
        let value = match kind {
            SubqueryKind::Scalar => Some(SubqueryValueKind::Scalar),
            SubqueryKind::Exists => Some(SubqueryValueKind::Exists),
            // `IN (subquery)` is a semi join after analysis; one left here
            // fails when compiled.
            _ => None,
        };
        if let Some(value) = value {
            let address = if krishiv_optimizer::plan_is_deterministic(plan) {
                Arc::as_ptr(plan) as usize
            } else {
                std::ptr::from_ref(e) as usize
            };
            out.push(Found {
                key: (matches!(kind, SubqueryKind::Scalar), address),
                kind: value,
                plan: Arc::clone(plan),
                site: e.origin.sql.map(|(source, span)| ErrorSite {
                    source: source.0,
                    start: span.start,
                    end: span.end,
                }),
            });
        }
    }
    e.for_each_child(&mut |c| subqueries(c, out));
}

/// Prepared subquery columns by the key of their sink.
pub(super) type ByPlan = HashMap<SinkKey, BoundColumn>;

/// `e` with each subquery of `columns` replaced by the column of its value.
/// `e` is the expression [`subqueries`] read, not a copy.
pub(super) fn with_subquery_columns(e: Arc<Expr>, columns: &ByPlan) -> Result<Arc<Expr>> {
    e.transform_down(&mut |x: Arc<Expr>| {
        if let ExprNode::Subquery { kind, plan } = &x.node {
            let scalar = matches!(kind, SubqueryKind::Scalar);
            let column = columns
                .get(&(scalar, Arc::as_ptr(plan) as usize))
                .or_else(|| columns.get(&(scalar, Arc::as_ptr(&x) as usize)));
            if let Some(c) = column {
                return Ok::<_, KrishivError>(Arc::new(Expr::new(ExprNode::Resolved(
                    ResolvedExpr::Column(c.clone()),
                ))));
            }
        }
        Ok(x)
    })
}

/// Whether `e` reads an uncorrelated subquery.
pub(crate) fn has_subquery(e: &Expr) -> bool {
    let mut found = matches!(
        &e.node,
        ExprNode::Subquery {
            kind: SubqueryKind::Scalar | SubqueryKind::Exists,
            ..
        }
    );
    e.for_each_child(&mut |c| found = found || has_subquery(c));
    found
}
