// SPDX-License-Identifier: Apache-2.0
//! `vector_search(TABLE(t), 'c', <query vector> [, top_k => 10] [, exact => false])`, Krishiv's own table function: the rows of
//! `t` with the best scores against the query vector, best first, and their `score`.
//!
//! The table is an ordinary resolved relation, so access checks, views, row filters and masks are in place before the search.

use crate::VectorSearchSpec;
use std::sync::Arc;

use arrow_array::{Array as _, cast::AsArray as _};
use krishiv_types::{ArrayType, DataType};

use super::AnalysisError;
use super::resolve::{Attr, Env, Rel, Resolver};
use super::search_args::{SearchCall, TOP_K_DEFAULT, added_attr};
use crate::expr::ResolvedExpr;
use crate::{BoundColumn, Expr, ExprNode, LogicalPlan, PlanNode, QueryVector};

/// The first three parameters are required.
const CALL: SearchCall<5> = SearchCall {
    name: "vector_search",
    params: ["input", "column", "query", "top_k", "exact"],
    counts: "[3, 4, 5]",
};

/// The search column, a column of `input`, as the column at the same position of `out`: an input
/// used again as a fresh instance states other ids.
pub(super) fn column_over(column: &Arc<Expr>, input: &LogicalPlan, out: &[Attr]) -> Arc<Expr> {
    let ExprNode::Resolved(ResolvedExpr::Column(named)) = &column.node else {
        return Arc::clone(column);
    };
    let at = input
        .resolved_output()
        .and_then(|stated| stated.iter().position(|c| c.id == named.id));
    match at.and_then(|at| out.get(at)) {
        Some(now) if now.col.id != named.id => Arc::new(
            Expr::new(ExprNode::Resolved(ResolvedExpr::Column(now.col.clone())))
                .with_origin(column.origin),
        ),
        _ => Arc::clone(column),
    }
}

impl Resolver<'_> {
    /// Resolves the call `p`.
    pub(super) fn vector_search(
        &mut self,
        p: &Arc<LogicalPlan>,
        args: &[Arc<Expr>],
        env: &Arc<Env>,
    ) -> Result<Rel, AnalysisError> {
        let o = p.origin;
        let [table, column, query, top_k, exact] = self.search_args(&CALL, args, o)?;
        let (Some(table), Some(column), Some(query)) = (table, column, query) else {
            return Err(CALL.wrong_count(args.len(), o));
        };
        let rel = self.rel(CALL.table(&table)?, env)?;
        let column = self.vector_column(&column, &rel, env)?;
        let query = self.query_vector(&query, env)?;
        let top_k = match top_k {
            Some(e) => self.top_k(&CALL, 3, &e, env)?,
            None => TOP_K_DEFAULT,
        };
        let exact = self.search_flag(&CALL, 4, exact.as_ref(), env)?;
        let output = BoundColumn {
            id: self.fresh(),
            name: "score".to_owned(),
            data_type: DataType::Double,
            nullable: false,
        };
        let mut out = rel.out.to_vec();
        out.push(added_attr(&output));
        let node = PlanNode::VectorSearch {
            input: Arc::clone(&rel.plan),
            search: Box::new(VectorSearchSpec {
                column: Arc::new(
                    Expr::new(ExprNode::Resolved(ResolvedExpr::Column(column))).with_origin(o),
                ),
                query,
                top_k,
                exact,
                output,
            }),
        };
        Ok(self.make(o, node, out, &[&rel]))
    }

    /// The table's `ARRAY<FLOAT>` column the constant string `e` names.
    fn vector_column(
        &mut self,
        e: &Arc<Expr>,
        rel: &Rel,
        env: &Arc<Env>,
    ) -> Result<BoundColumn, AnalysisError> {
        let (name, _) = self.search_string(&CALL, 1, e, env)?;
        let column = self.searched_column(name, rel, e.origin)?;
        if !matches!(&column.data_type, DataType::Array(a) if *a.element_type() == DataType::Float)
        {
            return Err(CALL.column_type(1, "ARRAY<FLOAT>", &column, e.origin));
        }
        Ok(column)
    }

    /// The query vector: a constant array of numbers, read as `ARRAY<FLOAT>`.
    fn query_vector(
        &mut self,
        e: &Arc<Expr>,
        env: &Arc<Env>,
    ) -> Result<QueryVector, AnalysisError> {
        let floats = DataType::Array(Arc::new(ArrayType::new(DataType::Float, true)));
        let (value, shown) = self.search_constant(&CALL, e, 2, &floats, env, |t| {
            matches!(t, DataType::Array(a) if matches!(
                a.element_type(),
                DataType::Byte
                    | DataType::Short
                    | DataType::Integer
                    | DataType::Long
                    | DataType::Float
                    | DataType::Double
                    | DataType::Decimal(_)
            ))
        })?;
        let items = value
            .as_list_opt::<i32>()
            .map(|l| l.value(0))
            .ok_or_else(|| CALL.form("query vector", e.origin))?;
        let items = items
            .as_primitive_opt::<arrow_array::types::Float32Type>()
            .ok_or_else(|| CALL.form("query vector", e.origin))?;
        if items.null_count() > 0 {
            return Err(CALL.unexpected_null(2, shown, e.origin));
        }
        let values = items.values();
        if values.is_empty() || values.iter().any(|v| !v.is_finite()) {
            let current = if values.is_empty() {
                "an empty array"
            } else {
                "an array with NaN or infinity"
            };
            return Err(CALL.out_of_range(
                2,
                "at least one element, all finite as FLOAT",
                current.to_owned(),
                shown,
                e.origin,
            ));
        }
        Ok(QueryVector(Arc::from(&values[..])))
    }
}
