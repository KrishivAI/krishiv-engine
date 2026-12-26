// SPDX-License-Identifier: Apache-2.0
//! The vector top-k offered to a scan (ADR 0047, design
//! `P3-T078-vector-index-pushdown.md`): an `ORDER BY` of a vector distance
//! to a constant with a `LIMIT` asks the table for candidate rows. The plan
//! above the scan is the exact one, whatever the table answers.
//!
//! Two steps, since each needs what the other cannot see: the ranking is
//! read from the logical plan, where names and functions are, and the scan
//! is changed in the physical plan, where it is known which filters the scan
//! applies itself.

use std::sync::Arc;

use krishiv_io::ColumnPath;
use krishiv_plan::{
    ApproxNearest, AttrId, BoundColumn, Expr, ExprNode, FunctionId, Literal, LogicalPlan,
    NullOrdering, PlanNode, ResolvedExpr, SortDirection, SortOrder, may_raise,
};
use krishiv_types::DataType;

use super::build::{Planned, Planner, has_subquery, source_name};
use super::explain::ExplainNode;
use crate::error::Result;
use crate::operators::{ApproxOptions, RankOrder, VectorMetric, VectorTopK, VectorTopKSupport};
use crate::physical::{PhysNode, ScanNode, SharedPlan, scan_filter};

impl Planner<'_> {
    /// The top-k `ORDER BY order LIMIT k` over `sorted` asks of a scan below
    /// it, when the scan's table may serve it.
    pub(super) fn vector_request(
        &self,
        sorted: &Arc<LogicalPlan>,
        order: &[SortOrder],
        k: u64,
        deterministic: bool,
    ) -> Result<Option<VectorTopK>> {
        if k == 0 || !deterministic {
            return Ok(None);
        }
        let Some((scan, mut request)) = ranking(sorted, order, self.env.ansi) else {
            return Ok(None);
        };
        request.k = k;
        request.profile = self.cx.spark_version;
        request.approximate = scan
            .approx_nearest
            .map(|hint: ApproxNearest| ApproxOptions {
                target_recall: hint.recall(),
            });
        let factory = self.cx.tables.provider(scan)?.scan()?;
        // Vectors of one fixed other length: every row fails the query, so
        // the plan must read them.
        if let Ok(field) = factory
            .table_schema()
            .field_with_name(&request.column.0.join("."))
            && let arrow_schema::DataType::FixedSizeList(_, n) = field.data_type()
            && usize::try_from(*n) != Ok(request.query.len())
        {
            return Ok(None);
        }
        let served = accepted(&factory.vector_top_k(&request, &[]), &request).is_some();
        Ok(served.then_some(request))
    }

    /// The plan of a top-N's input, its scan asked for candidates only when
    /// the ranking and the table allow it.
    pub(super) fn ranked_input(
        &mut self,
        sorted: &Arc<LogicalPlan>,
        order: &[SortOrder],
        k: u64,
        deterministic: bool,
    ) -> Result<Planned> {
        let request = self.vector_request(sorted, order, k, deterministic)?;
        let mut planned = self.plan(sorted)?;
        if let Some(request) = request {
            self.push_vector_top_k(&mut planned, request)?;
        }
        Ok(planned)
    }

    fn push_vector_top_k(&mut self, planned: &mut Planned, mut request: VectorTopK) -> Result<()> {
        // Under a barrier a scan's rows are read for more than this top-N.
        if self.barriers > 0 {
            return Ok(());
        }
        let Some(scan) = only_scan(&mut planned.node) else {
            return Ok(());
        };
        if !self.can_take(scan) {
            return Ok(());
        }
        let factory = self.cx.tables.provider(&scan.scan)?.scan()?;
        let filters = scan
            .filter
            .as_ref()
            .map(|f| {
                scan_filter(
                    &factory.table_schema(),
                    &f.layout,
                    &f.predicate,
                    &scan.scan,
                    &self.env,
                )
            })
            .transpose()?;
        let support = factory.vector_top_k(&request, filters.as_slice());
        let Some(served) = accepted(&support, &request) else {
            return Ok(());
        };
        // A superset needs no permission to miss rows: the plan then holds
        // the source to it when it runs.
        if matches!(support, VectorTopKSupport::Superset { .. }) {
            request.approximate = None;
        }
        if let VectorTopKSupport::Approximate { method, .. } = &support {
            let warning = format!(
                "APPROX_NEAREST: the nearest rows of {} are approximate ({method}), Spark's are exact",
                source_name(&scan.scan)
            );
            if !self.warnings.contains(&warning) {
                self.warnings.push(warning);
            }
        }
        let shown = format!(
            " [vector top-k: {}({}, q) k={}, {served}]",
            request.metric.name(),
            request.column.0.join("."),
            request.k
        );
        scan.vector_top_k = Some(Box::new(request));
        annotate(&mut planned.explain, &shown);
        // No filter from a join above may reach the scan: it would drop
        // candidates after the source chose them.
        planned.sites.clear();
        Ok(())
    }

    /// Whether `scan` returns only rows of its table that pass its filter.
    fn can_take(&self, scan: &ScanNode) -> bool {
        scan.filter
            .as_ref()
            .is_none_or(|f| f.exact && !has_subquery(&f.predicate))
            && scan.runtime_filters.is_empty()
            && scan.decided.is_none()
            && !scan.row_id
            && scan.scan.metadata_column().is_none()
            && scan.scan.variant_requests.is_empty()
            && !self.guarded.contains(&scan.id)
    }

    /// Warns for each table whose `APPROX_NEAREST` hint chose no index.
    pub(super) fn warn_unused_approx(&mut self, root: &PhysNode, shared: &[SharedPlan]) {
        let mut stack = vec![root];
        stack.extend(shared.iter().map(|s| &s.plan));
        while let Some(node) = stack.pop() {
            if let PhysNode::Scan(s) = node
                && s.scan.approx_nearest.is_some()
                && s.vector_top_k.is_none()
            {
                let warning = format!(
                    "APPROX_NEAREST has no effect: {} has no vector index this query can use",
                    source_name(&s.scan)
                );
                if !self.warnings.contains(&warning) {
                    self.warnings.push(warning);
                }
            }
            stack.extend(node.children());
        }
    }
}

/// How `EXPLAIN` words an answer the query can use; `None` for the others.
fn accepted(support: &VectorTopKSupport, request: &VectorTopK) -> Option<String> {
    match support {
        VectorTopKSupport::Superset { max_candidates } => {
            Some(format!("superset ≤ {max_candidates} rows"))
        }
        VectorTopKSupport::Approximate {
            max_candidates,
            method,
        } if request.approximate.is_some() => {
            Some(format!("approximate ({method}) ≤ {max_candidates} rows"))
        }
        _ => None,
    }
}

/// The scan below row-wise projections only.
fn only_scan(node: &mut PhysNode) -> Option<&mut ScanNode> {
    match node {
        PhysNode::Scan(s) => Some(s),
        PhysNode::Project {
            input, subqueries, ..
        } if subqueries.is_empty() => only_scan(input),
        _ => None,
    }
}

/// Adds `text` to the scan's line, the only leaf below `node`.
fn annotate(node: &mut ExplainNode, text: &str) {
    match node.children.first_mut() {
        Some(child) => annotate(child, text),
        None => node.detail.push_str(text),
    }
}

/// The scan below `sorted` and the vector ranking of its rows by the first
/// key of `order`. The request's `k`, `profile` and `approximate` are the
/// caller's.
fn ranking<'p>(
    sorted: &'p Arc<LogicalPlan>,
    order: &[SortOrder],
    ansi: bool,
) -> Option<(&'p krishiv_plan::Scan, VectorTopK)> {
    let (first, later) = order.split_first()?;
    // Rows that are not read raise no error, so nothing but the distance
    // (whose errors the source answers for) may raise one.
    if later
        .iter()
        .any(|o| may_raise(&o.expr, ansi) || has_subquery(&o.expr))
    {
        return None;
    }
    let mut key = Arc::clone(&first.expr);
    let mut plan = sorted;
    let scan = loop {
        match &plan.node {
            PlanNode::Scan(scan) => break scan,
            PlanNode::Filter { predicate, .. } if may_raise(predicate, ansi) => return None,
            PlanNode::SubqueryAlias { input, .. } | PlanNode::Filter { input, .. } => plan = input,
            PlanNode::Project { input, exprs } => {
                let id = column(&key).map(|c| c.id);
                let mut found = None;
                let mut others = Vec::new();
                for e in exprs {
                    if id.is_some_and(|id| output_id(e) == Some(id)) {
                        found = Some(e);
                    } else if may_raise(e, ansi) {
                        others.push(e);
                    }
                }
                match (id, found) {
                    (Some(_), Some(e)) => key = Arc::clone(e),
                    (Some(_), None) => return None,
                    // The key is a call over the projection's columns.
                    (None, _) => key = through(&key, exprs)?,
                }
                // The scan keeps the errors of the ranking distance only, so
                // nothing else here may raise: not even another distance.
                if others.iter().any(|e| !same_distance(e, &key)) {
                    return None;
                }
                plan = input;
            }
            _ => return None,
        }
    };
    let (metric, column, query) = distance(&key)?;
    let column = scan.output.iter().find(|c| c.id == column.id)?;
    let request = VectorTopK {
        column: ColumnPath::new(column.name.clone()),
        query,
        metric,
        order: match first.direction {
            SortDirection::Ascending => RankOrder::Smallest,
            SortDirection::Descending => RankOrder::Greatest,
        },
        k: 0,
        nulls_first: matches!(first.nulls, NullOrdering::NullsFirst),
        profile: krishiv_kernels::SparkVersion::default(),
        approximate: None,
    };
    Some((scan, request))
}

/// Whether `a` and `b` are the same distance: metric, column and query.
fn same_distance(a: &Expr, b: &Expr) -> bool {
    matches!(
        (distance(a), distance(b)),
        (Some((m, c, q)), Some((n, d, r))) if m == n && c.id == d.id && q == r
    )
}

/// `key`, a distance over a projection's output, over its input: the vector
/// column must be one the projection passes on.
fn through(key: &Arc<Expr>, exprs: &[Arc<Expr>]) -> Option<Arc<Expr>> {
    let (_, vector, _) = distance(key)?;
    let item = exprs.iter().find(|e| output_id(e) == Some(vector.id))?;
    let below = column(item)?.clone();
    let id = vector.id;
    let replaced: std::result::Result<_, std::convert::Infallible> =
        Arc::clone(key).transform_up(&mut |e: Arc<Expr>| {
            Ok(match &e.node {
                ExprNode::Resolved(ResolvedExpr::Column(c)) if c.id == id => Arc::new(
                    Expr::new(ExprNode::Resolved(ResolvedExpr::Column(below.clone())))
                        .with_origin(e.origin),
                ),
                _ => e,
            })
        });
    replaced.ok()
}

/// `e` below the wrappers that change no value.
fn bare(mut e: &Expr) -> &Expr {
    while let ExprNode::Resolved(
        ResolvedExpr::Alias { expr, .. } | ResolvedExpr::EvalMode { expr, .. },
    ) = &e.node
    {
        e = expr;
    }
    e
}

fn column(e: &Expr) -> Option<&BoundColumn> {
    match &bare(e).node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c),
        _ => None,
    }
}

/// The attribute a projection item produces.
fn output_id(e: &Expr) -> Option<AttrId> {
    match &e.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c.id),
        ExprNode::Resolved(ResolvedExpr::Alias { output, .. }) => Some(output.id),
        _ => None,
    }
}

/// `e` as a vector function of an `ARRAY<FLOAT>` column and a constant, in
/// either order (the three functions are symmetric).
fn distance(e: &Expr) -> Option<(VectorMetric, &BoundColumn, Vec<f32>)> {
    let ExprNode::Resolved(ResolvedExpr::Function(f)) = &bare(e).node else {
        return None;
    };
    if !matches!(f.id, FunctionId::Registry { .. }) || f.distinct || f.filter.is_some() {
        return None;
    }
    let metric = match f.id.name() {
        "vector_l2_distance" => VectorMetric::L2,
        "vector_cosine_similarity" => VectorMetric::Cosine,
        "vector_inner_product" => VectorMetric::InnerProduct,
        _ => return None,
    };
    let [a, b] = f.args.as_slice() else {
        return None;
    };
    let (vector, query) = match (column(a), column(b)) {
        (Some(c), None) => (c, constant(b)?),
        (None, Some(c)) => (c, constant(a)?),
        _ => return None,
    };
    let DataType::Array(array) = &vector.data_type else {
        return None;
    };
    matches!(array.element_type(), DataType::Float).then_some((metric, vector, query))
}

/// The elements of a constant vector: not empty, none NULL, all finite. The
/// optimizer has folded the constant expressions.
fn constant(e: &Expr) -> Option<Vec<f32>> {
    let ExprNode::Literal(Literal::Array { elements, .. }) = &bare(e).node else {
        return None;
    };
    let query = elements
        .iter()
        .map(|l| match l {
            Literal::Float(v) if v.is_finite() => Some(*v),
            _ => None,
        })
        .collect::<Option<Vec<_>>>()?;
    (!query.is_empty()).then_some(query)
}
