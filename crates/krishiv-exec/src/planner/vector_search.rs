// SPDX-License-Identifier: Apache-2.0
//! `vector_search` (design `ai-index-0.4-impl.md` §2 and §6): the input is planned as
//! any relation, policies and masks included, then every row it returns is scored and the best
//! `top_k` are kept. Rows without a score (a NULL vector or element, a zero vector under cosine, a
//! NaN score) are not returned. Ties go by file and position where the input is a table's scan,
//! under filters, projections and a security barrier; elsewhere their order is not defined, as in
//! any `ORDER BY`.
//!
//! With an index on the column, that same plan runs over chosen rows only: a
//! [`PhysNode::VectorSearchLoop`] above it gives its scan the rows to read, round by round
//! ([`crate::vector_search`]). Everything a policy does stays between the scan and the score.

use krishiv_plan::VectorSearchSpec;
use std::sync::Arc;

use krishiv_common::config::{AI_INDEX_NPROBE, ConfigValue};
use krishiv_functions::registry::{Lookup, builtins};
use krishiv_functions::signature::SparkProfile;
use krishiv_plan::{
    AttrId, BoundColumn, Builtin, CastMode, Expr, ExprNode, FunctionId, FunctionKind, Literal,
    LogicalPlan, PlanNode, QueryVector, ResolvedExpr, ResolvedFunction, Scan, SortOrder,
};
use krishiv_types::{ArrayType, DataType};

use super::build::{Planned, Planner, has_subquery, internal, select};
use super::explain::ExplainNode;
use super::python_udf::has_python_udf;
use crate::error::Result;
use crate::operators::VectorMetric;
use crate::physical::{PhysNode, ScanId, VectorSearchPlan};
use crate::vector_search::VectorIndex;

/// The columns a scan names each row by: its file, then its position there.
pub(super) type RowId = [BoundColumn; 2];

/// An index the search can use.
struct Found {
    index: Arc<dyn VectorIndex>,
    /// The scan and the column it was found by.
    table: Scan,
    column: String,
    /// Whether a policy guards the table.
    quiet: bool,
}

/// The scan and its column that `vector`, a column of `input`, is: under filters, barriers, aliases
/// and projections that pass the column on unchanged. The flag says whether a policy guards the
/// table. A session opens the index of the same column before planning.
#[must_use]
pub fn searched_column<'p>(
    input: &'p Arc<LogicalPlan>,
    vector: &Arc<Expr>,
) -> Option<(&'p Scan, &'p BoundColumn, bool)> {
    let mut id = column_id(vector)?;
    let mut guarded = false;
    let mut at = input;
    loop {
        at = match &at.node {
            PlanNode::Scan(scan) => {
                let column = scan.output.iter().find(|c| c.id == id)?;
                return Some((scan, column, guarded));
            }
            PlanNode::Filter { input, .. } | PlanNode::SubqueryAlias { input, .. } => input,
            PlanNode::SecurityBarrier { input, .. } => {
                guarded = true;
                input
            }
            PlanNode::Project { input, exprs } => {
                id = exprs.iter().find_map(|e| match &e.node {
                    ExprNode::Resolved(ResolvedExpr::Column(c)) if c.id == id => Some(c.id),
                    ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) if output.id == id => {
                        passed_on(expr)
                    }
                    _ => None,
                })?;
                input
            }
            _ => return None,
        };
    }
}

impl Planner<'_> {
    /// The visible rows of the search's input scored against its query, the best `top_k` first: all
    /// of them with `exact` or without an index on the column.
    pub(super) fn vector_search(&mut self, search: &LogicalPlan) -> Result<Planned> {
        let PlanNode::VectorSearch {
            input,
            search: spec,
        } = &search.node
        else {
            return Err(internal("a vector search planned from another node"));
        };
        let VectorSearchSpec {
            column: vector,
            query,
            top_k,
            exact,
            output,
        } = &**spec;
        let (top_k, exact) = (*top_k, *exact);
        // The metric is the index's also when the search is exact.
        let index = self.index_of(input, vector);
        let metric = index
            .as_ref()
            .map_or(VectorMetric::Cosine, |found| found.index.metric());
        let columns = input
            .resolved_output()
            .ok_or_else(|| internal("a vector search over an unresolved input"))?;
        let deterministic = krishiv_optimizer::plan_is_deterministic(input);
        let (planned, row_id) = match self.with_row_id(input)? {
            Some((planned, id)) => (planned, Some(id)),
            None => (self.plan(input)?, None),
        };

        let score = BoundColumn {
            nullable: true,
            ..output.clone()
        };
        let mut exprs: Vec<Arc<Expr>> = columns.iter().map(column).collect();
        exprs.push(Arc::new(Expr::new(ExprNode::Resolved(
            ResolvedExpr::Alias {
                expr: score_of(metric, vector, query)?,
                output: score.clone(),
            },
        ))));
        exprs.extend(row_id.iter().flatten().map(column));
        let scored = self.project(planned, &exprs)?;
        let keep = has_score(&score)?;
        let scored = self.filter(scored, &keep)?;

        let mut order = vec![match metric {
            VectorMetric::L2 => SortOrder::asc(column(&score)),
            VectorMetric::Cosine | VectorMetric::InnerProduct => SortOrder::desc(column(&score)),
        }];
        order.extend(row_id.iter().flatten().map(|c| SortOrder::asc(column(c))));
        let top = self.top_n(scored, &order, u64::from(top_k), deterministic)?;
        let top = match index {
            // An index without lists or files only gives the metric.
            Some(found)
                if !exact
                    && deterministic
                    && row_id.is_some()
                    && found.index.lists() > 0
                    && !found.index.files().is_empty() =>
            {
                self.through_index(top, found, query, top_k, columns.len())?
            }
            _ => top,
        };
        let mut returned = columns;
        returned.push(output.clone());
        select(top, &returned, "Project")
    }

    /// The index on the table column `vector` is.
    fn index_of(&self, input: &Arc<LogicalPlan>, vector: &Arc<Expr>) -> Option<Found> {
        let (scan, column, quiet) = searched_column(input, vector)?;
        let index = self.cx.tables.vector_index(scan, &column.name)?;
        Some(Found {
            index,
            table: scan.clone(),
            column: column.name.clone(),
            quiet,
        })
    }

    /// The exact search `top` run over the rows `found` proposes. `width` columns come before the
    /// score, the row's file and its position after it. A plan that reads anything but one scan
    /// stays exact.
    fn through_index(
        &mut self,
        top: Planned,
        found: Found,
        query: &QueryVector,
        top_k: u32,
        width: usize,
    ) -> Result<Planned> {
        let Some(scan) = only_scan(&top.node) else {
            return Ok(top);
        };
        let Some(layout) = top.layout.get(..=width).map(<[AttrId]>::to_vec) else {
            return Err(internal("a vector search without its score"));
        };
        let fields: Vec<_> = top
            .schema
            .fields()
            .iter()
            .take(width + 1)
            .enumerate()
            .map(|(i, f)| {
                if i == width {
                    Arc::new(f.as_ref().clone().with_nullable(false))
                } else {
                    Arc::clone(f)
                }
            })
            .collect();
        let index = found.index;
        let lists = u32::try_from(index.lists()).unwrap_or(u32::MAX);
        let asked = self.cx.config.get(&AI_INDEX_NPROBE);
        let probe = first_lists(lists, asked.and_then(ConfigValue::as_int));
        let detail = format!("index={}, approximate, top_k={top_k}", index.name());
        Ok(Planned {
            node: PhysNode::VectorSearchLoop(Box::new(VectorSearchPlan {
                id: u32::try_from(self.fresh_id().0).unwrap_or(u32::MAX),
                input: Box::new(top.node),
                scan,
                table: found.table,
                column: found.column,
                index: index.name().to_owned(),
                query: Arc::clone(&query.0),
                top_k,
                probe,
                score: width,
                quiet: found.quiet,
                layout: layout.clone(),
            })),
            schema: Arc::new(arrow_schema::Schema::new(fields)),
            layout,
            explain: ExplainNode::new("VectorSearch", detail, vec![top.explain]),
            sites: Vec::new(),
            placement: super::properties::Placement::Unknown,
            ordering: Vec::new(),
        })
    }

    /// `plan` with its rows' file and position after its columns, or `None`, with nothing planned,
    /// when it is not a table's scan under filters, projections and barriers.
    pub(super) fn with_row_id(
        &mut self,
        plan: &Arc<LogicalPlan>,
    ) -> Result<Option<(Planned, RowId)>> {
        if !self.names_rows(plan)? {
            return Ok(None);
        }
        self.plan_with_row_id(plan).map(Some)
    }

    /// Whether [`Self::plan_with_row_id`] can plan `plan`.
    fn names_rows(&self, plan: &Arc<LogicalPlan>) -> Result<bool> {
        let mut at = plan;
        loop {
            at = match &at.node {
                PlanNode::Scan(scan) => {
                    if scan.metadata_column().is_some() || !scan.variant_requests.is_empty() {
                        return Ok(false);
                    }
                    let factory = self.cx.tables.provider(scan)?.scan()?;
                    return Ok(factory.supports_row_id() && !factory.decides_once());
                }
                PlanNode::Filter { input, predicate }
                    if !has_python_udf(predicate) && !has_subquery(predicate) =>
                {
                    input
                }
                PlanNode::Project { input, exprs }
                    if !exprs.iter().any(|e| has_python_udf(e) || has_subquery(e)) =>
                {
                    input
                }
                PlanNode::SecurityBarrier { input, .. } => input,
                _ => return Ok(false),
            };
        }
    }

    fn plan_with_row_id(&mut self, plan: &Arc<LogicalPlan>) -> Result<(Planned, RowId)> {
        match &plan.node {
            PlanNode::Scan(scan) => {
                let planned = self.scan_reading(plan, scan, None, true, None)?;
                let id = row_id_of(&planned, scan.output.len())?;
                Ok((planned, id))
            }
            PlanNode::Filter { input, predicate } => {
                if let PlanNode::Scan(scan) = &input.node {
                    let planned = self.scan_reading(plan, scan, Some(predicate), true, None)?;
                    let id = row_id_of(&planned, scan.output.len())?;
                    return Ok((planned, id));
                }
                let (planned, id) = self.plan_with_row_id(input)?;
                Ok((self.filter(planned, predicate)?, id))
            }
            PlanNode::Project { input, exprs } => {
                let (planned, id) = self.plan_with_row_id(input)?;
                let mut exprs = exprs.clone();
                exprs.extend(id.iter().map(column));
                Ok((self.project(planned, &exprs)?, id))
            }
            PlanNode::SecurityBarrier { input, policy } => {
                let mut id = None;
                let planned = self.barrier_over(policy, |planner| {
                    let (planned, found) = planner.plan_with_row_id(input)?;
                    id = Some(found);
                    Ok(planned)
                })?;
                let id = id.ok_or_else(|| internal("a barrier without its row id"))?;
                Ok((planned, id))
            }
            _ => Err(internal("a row id of a plan that names no rows")),
        }
    }
}

/// The column `expr` is, when it is nothing more.
fn column_id(expr: &Arc<Expr>) -> Option<AttrId> {
    match &expr.node {
        ExprNode::Resolved(ResolvedExpr::Column(c)) => Some(c.id),
        _ => None,
    }
}

/// The column whose values `expr` gives unchanged: the column itself, or a cast of it to its own
/// type, as the read of a view casts every column to the type the view stored for it.
fn passed_on(expr: &Arc<Expr>) -> Option<AttrId> {
    match &expr.node {
        ExprNode::Cast { expr, to, .. } => match &expr.node {
            ExprNode::Resolved(ResolvedExpr::Column(c)) if c.data_type == *to => Some(c.id),
            _ => None,
        },
        _ => column_id(expr),
    }
}

/// The scan of `node`, when it has exactly one leaf and that is a scan.
pub(super) fn only_scan(node: &PhysNode) -> Option<ScanId> {
    let mut found = None;
    let mut open = vec![node];
    while let Some(at) = open.pop() {
        let children = at.children();
        match at {
            PhysNode::Scan(scan) if found.is_none() => found = Some(scan.id),
            _ if children.is_empty() => return None,
            _ => {}
        }
        open.extend(children);
    }
    found
}

/// The row id columns of a scan of `width` columns.
fn row_id_of(planned: &Planned, width: usize) -> Result<RowId> {
    let (Some(&file), Some(&row)) = (planned.layout.get(width), planned.layout.get(width + 1))
    else {
        return Err(internal("a scan without its row id"));
    };
    let bound = |id: AttrId, name: &str, data_type| BoundColumn {
        id,
        name: name.to_owned(),
        data_type,
        nullable: false,
    };
    Ok([
        bound(file, crate::operators::ROW_FILE_COLUMN, DataType::Binary),
        bound(row, crate::operators::ROW_POSITION_COLUMN, DataType::Long),
    ])
}

pub(super) fn column(c: &BoundColumn) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Column(
        c.clone(),
    ))))
}

pub(super) fn call(
    id: FunctionId,
    args: Vec<Arc<Expr>>,
    data_type: DataType,
    nullable: bool,
) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Function(
        ResolvedFunction {
            id,
            kind: FunctionKind::Scalar,
            args,
            distinct: false,
            filter: None,
            within_group: Vec::new(),
            data_type,
            nullable,
            deterministic: true,
        },
    ))))
}

/// A registry function, in the newest profile: the vector functions are Spark 4.2's, and
/// `vector_search` works under every version.
pub(super) fn registered(name: &str) -> Result<FunctionId> {
    let found = SparkProfile::ALL
        .into_iter()
        .max()
        .map(|profile| builtins().lookup(name, profile));
    match found {
        Some(Lookup::Found(def)) => Ok(FunctionId::Registry {
            name: def.name.to_owned(),
            id: def.id,
        }),
        _ => Err(internal(&format!("no function {name}"))),
    }
}

/// `vector` scored against `query`, a nullable DOUBLE.
fn score_of(metric: VectorMetric, vector: &Arc<Expr>, query: &QueryVector) -> Result<Arc<Expr>> {
    let name = match metric {
        VectorMetric::L2 => "vector_l2_distance",
        VectorMetric::Cosine => "vector_cosine_similarity",
        VectorMetric::InnerProduct => "vector_inner_product",
    };
    let query = Expr::literal(Literal::Array {
        data_type: Arc::new(ArrayType::new(DataType::Float, false)),
        elements: query.0.iter().map(|v| Literal::Float(*v)).collect(),
    });
    let score = call(
        registered(name)?,
        vec![Arc::clone(vector), Arc::new(query)],
        DataType::Float,
        true,
    );
    // Built after analysis, which is what pins a cast's mode; FLOAT to DOUBLE never fails.
    Ok(Arc::new(Expr::new(ExprNode::Cast {
        expr: score,
        to: DataType::Double,
        mode: CastMode::Ansi,
    })))
}

/// `score IS NOT NULL AND NOT isnan(score)`.
pub(super) fn has_score(score: &BoundColumn) -> Result<Arc<Expr>> {
    let boolean = |id, args| call(id, args, DataType::Boolean, false);
    let nan = boolean(registered("isnan")?, vec![column(score)]);
    Ok(boolean(
        FunctionId::Builtin(Builtin::And),
        vec![
            boolean(FunctionId::Builtin(Builtin::IsNotNull), vec![column(score)]),
            boolean(FunctionId::Builtin(Builtin::Not), vec![nan]),
        ],
    ))
}

/// The lists the first round reads: `asked`, or `ceil(sqrt(lists))`; at least one, at most `lists`.
fn first_lists(lists: u32, asked: Option<i64>) -> u32 {
    let lists = lists.max(1);
    match asked {
        Some(n) => u32::try_from(n.max(1)).unwrap_or(u32::MAX).min(lists),
        None => {
            let root = lists.isqrt();
            root.saturating_add(u32::from(root.saturating_mul(root) < lists))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::first_lists;

    #[test]
    fn the_first_round_reads_the_root_of_the_lists_or_what_the_key_says() {
        assert_eq!(first_lists(0, None), 1);
        assert_eq!(first_lists(1, None), 1);
        assert_eq!(first_lists(224, None), 15);
        assert_eq!(first_lists(225, None), 15);
        assert_eq!(first_lists(226, None), 16);
        assert_eq!(first_lists(u32::MAX, None), 65_536);
        assert_eq!(first_lists(100, Some(7)), 7);
        assert_eq!(first_lists(100, Some(1_000)), 100);
        assert_eq!(first_lists(100, Some(i64::MAX)), 100);
        assert_eq!(first_lists(0, Some(5)), 1);
    }
}
