// SPDX-License-Identifier: Apache-2.0
//! `ai_search` with `mode => 'keyword'` (design `ai-index-v2-0.4-impl.md` §4): the input is planned
//! as any relation, policies and masks included, then the text of every row it returns is split
//! into words and scored with BM25, and the best `top_k` are kept. The statistics are a scalar
//! subquery over the same relation, so they count the rows the caller can select and no others.
//! A row that has none of the words, or a NULL text, has no score and is not returned. Ties go by
//! file and position, as in a vector search.
//!
//! When the text column has an open keyword index, its parameters are used either way, and the rows
//! are found through it (`crate::keyword_search`) unless the caller asked for `exact`, a policy
//! guards the table or a filter narrows it: the index counted every row, and such a search has the
//! statistics of the rows it may see.

use krishiv_plan::KeywordSearchSpec;
use std::sync::Arc;

use krishiv_kernels::bm25::Bm25Params;
use krishiv_plan::{
    BoundColumn, Expr, ExprNode, Literal, LogicalPlan, PlanNode, ResolvedExpr, Scan, SortOrder,
};
use krishiv_types::{ArrayType, DataType};

use super::build::{Planned, Planner, internal, select};
use super::explain::ExplainNode;
use super::vector_search::{call, column, has_score, only_scan, registered, searched_column};
use crate::error::Result;
use crate::keyword_search::KeywordIndex;
use crate::physical::{KeywordSearchPlan, PhysNode, ScanId};

/// An open index over the text searched.
struct Found {
    index: Arc<dyn KeywordIndex>,
    table: Scan,
    column: String,
    /// Whether the index counted the rows of the input, no more and no fewer.
    whole: bool,
}

impl Planner<'_> {
    /// Plans a [`PlanNode::KeywordSearch`]: through an index, or by reading every row of `input`.
    pub(super) fn keyword_search(
        &mut self,
        input: &Arc<LogicalPlan>,
        search: &KeywordSearchSpec,
    ) -> Result<Planned> {
        let KeywordSearchSpec {
            column: text,
            words,
            stats,
            top_k,
            exact,
            output,
        } = search;
        let (top_k, exact) = (*top_k, *exact);
        let columns = input
            .resolved_output()
            .ok_or_else(|| internal("a keyword search over an unresolved input"))?;
        let deterministic = krishiv_optimizer::plan_is_deterministic(input);
        let (planned, row_id) = match self.with_row_id(input)? {
            Some((planned, id)) => (planned, Some(id)),
            None => (self.plan(input)?, None),
        };

        let found = self.keyword_index_of(input, text);
        let params = found
            .as_ref()
            .map_or_else(Bm25Params::default, |f| f.index.params());
        let usable = found.filter(|f| {
            f.whole && !exact && deterministic && row_id.is_some() && !f.index.files().is_empty()
        });
        if let Some(found) = usable
            && let Some(scan) = only_scan(&planned.node)
        {
            let counts = BoundColumn {
                id: self.fresh_id(),
                name: "counts".to_owned(),
                data_type: counts_type(),
                nullable: true,
            };
            let mut exprs: Vec<Arc<Expr>> = columns.iter().map(column).collect();
            exprs.push(alias(counts_of(text, words)?, counts));
            exprs.extend(row_id.iter().flatten().map(column));
            let counted = self.project(planned, &exprs)?;
            return self.through_keyword_index(
                counted,
                columns.len(),
                scan,
                found,
                words,
                top_k,
                output,
            );
        }

        let score = BoundColumn {
            nullable: true,
            ..output.clone()
        };
        let mut exprs: Vec<Arc<Expr>> = columns.iter().map(column).collect();
        exprs.push(alias(score_of(text, words, stats, params)?, score.clone()));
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

    fn keyword_index_of(&self, input: &Arc<LogicalPlan>, text: &Arc<Expr>) -> Option<Found> {
        let (scan, column, guarded) = searched_column(input, text)?;
        let index = self.cx.tables.keyword_index(scan, &column.name)?;
        Some(Found {
            index,
            table: scan.clone(),
            column: column.name.clone(),
            whole: !guarded && !filtered(input),
        })
    }

    /// The search of `input`, whose column `width` has the counts, through `found`.
    #[expect(clippy::too_many_arguments, reason = "the parts of one plan node")]
    fn through_keyword_index(
        &mut self,
        input: Planned,
        width: usize,
        scan: ScanId,
        found: Found,
        words: &[String],
        top_k: u32,
        output: &BoundColumn,
    ) -> Result<Planned> {
        let mut layout = input
            .layout
            .get(..width)
            .ok_or_else(|| internal("a keyword search without its columns"))?
            .to_vec();
        layout.push(output.id);
        let mut fields: Vec<_> = input.schema.fields().iter().take(width).cloned().collect();
        fields.push(Arc::new(arrow_schema::Field::new(
            output.name.as_str(),
            arrow_schema::DataType::Float64,
            false,
        )));
        let index = found.index.name().to_owned();
        let detail = format!("index={index}, top_k={top_k}");
        Ok(Planned {
            node: PhysNode::KeywordSearchLoop(Box::new(KeywordSearchPlan {
                id: u32::try_from(self.fresh_id().0).unwrap_or(u32::MAX),
                input: Box::new(input.node),
                scan,
                table: found.table,
                column: found.column,
                index,
                words: words.to_vec(),
                top_k,
                counts: width,
                output: output.name.clone(),
                layout: layout.clone(),
            })),
            schema: Arc::new(arrow_schema::Schema::new(fields)),
            layout,
            explain: ExplainNode::new("KeywordSearch", detail, vec![input.explain]),
            sites: Vec::new(),
            placement: super::properties::Placement::Unknown,
            ordering: Vec::new(),
        })
    }
}

/// Whether a filter takes rows of the table away.
fn filtered(plan: &Arc<LogicalPlan>) -> bool {
    if matches!(plan.node, PlanNode::Filter { .. }) {
        return true;
    }
    let mut found = false;
    plan.for_each_child(&mut |child| found |= filtered(child));
    found
}

fn alias(expr: Arc<Expr>, output: BoundColumn) -> Arc<Expr> {
    Arc::new(Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
        expr,
        output,
    })))
}

fn counts_type() -> DataType {
    DataType::Array(Arc::new(ArrayType::new(DataType::Long, false)))
}

/// The length of `text` and how often it has each of `words`, NULL for a NULL text.
fn counts_of(text: &Arc<Expr>, words: &[String]) -> Result<Arc<Expr>> {
    let words = Expr::literal(Literal::Array {
        data_type: Arc::new(ArrayType::new(DataType::String, false)),
        elements: words.iter().cloned().map(Literal::String).collect(),
    });
    Ok(call(
        registered("__ai_search_counts")?,
        vec![Arc::clone(text), Arc::new(words)],
        counts_type(),
        true,
    ))
}

/// The BM25 score of `text` for `words`, a nullable DOUBLE.
fn score_of(
    text: &Arc<Expr>,
    words: &[String],
    stats: &Arc<Expr>,
    params: Bm25Params,
) -> Result<Arc<Expr>> {
    let counts = counts_of(text, words)?;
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
