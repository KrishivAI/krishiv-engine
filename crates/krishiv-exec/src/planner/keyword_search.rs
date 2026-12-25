// SPDX-License-Identifier: Apache-2.0
//! `ai_search` with `mode => 'keyword'` (design `ai-index-v2-0.4-impl.md` §4): the input is planned
//! as any relation, policies and masks included, then the text of every row it returns is split
//! into words and scored with BM25, and the best `top_k` are kept. The statistics are a scalar
//! subquery over the same relation, so they count the rows the caller can select and no others.
//! A row that has none of the words, or a NULL text, has no score and is not returned. Ties go by
//! file and position, as in a vector search.

use std::sync::Arc;

use krishiv_kernels::bm25::Bm25Params;
use krishiv_plan::{BoundColumn, Expr, ExprNode, Literal, LogicalPlan, ResolvedExpr, SortOrder};
use krishiv_types::{ArrayType, DataType};

use super::build::{Planned, Planner, internal, select};
use super::vector_search::{call, column, has_score, registered};
use crate::error::Result;

impl Planner<'_> {
    /// Plans a [`krishiv_plan::PlanNode::KeywordSearch`] by reading every row of `input`.
    pub(super) fn keyword_search(
        &mut self,
        input: &Arc<LogicalPlan>,
        text: &Arc<Expr>,
        words: &[String],
        stats: &Arc<Expr>,
        top_k: u32,
        output: &BoundColumn,
    ) -> Result<Planned> {
        let columns = input
            .resolved_output()
            .ok_or_else(|| internal("a keyword search over an unresolved input"))?;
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
                expr: score_of(text, words, stats)?,
                output: score.clone(),
            },
        ))));
        exprs.extend(row_id.iter().flatten().map(column));
        let scored = self.project(planned, &exprs)?;
        let keep = has_score(&score)?;
        let scored = self.filter(scored, &keep)?;

        let mut order = vec![SortOrder::desc(column(&score))];
        order.extend(row_id.iter().flatten().map(|c| SortOrder::asc(column(c))));
        let top = self.top_n(scored, &order, u64::from(top_k), deterministic)?;

        let mut returned = columns;
        returned.push(output.clone());
        select(top, &returned, "Project")
    }
}

/// The BM25 score of `text` for `words`, a nullable DOUBLE.
fn score_of(text: &Arc<Expr>, words: &[String], stats: &Arc<Expr>) -> Result<Arc<Expr>> {
    let words = Expr::literal(Literal::Array {
        data_type: Arc::new(ArrayType::new(DataType::String, false)),
        elements: words.iter().cloned().map(Literal::String).collect(),
    });
    let counts = call(
        registered("__ai_search_counts")?,
        vec![Arc::clone(text), Arc::new(words)],
        DataType::Array(Arc::new(ArrayType::new(DataType::Long, false))),
        true,
    );
    let params = Bm25Params::default();
    let double = |v| Arc::new(Expr::literal(Literal::Double(v)));
    Ok(call(
        registered("__ai_search_score")?,
        vec![
            counts,
            Arc::clone(stats),
            double(params.k1()),
            double(params.b()),
        ],
        DataType::Double,
        true,
    ))
}
