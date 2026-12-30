// SPDX-License-Identifier: Apache-2.0
//! `ai_search(TABLE(t), 'query' [, top_k => 10] [, mode => 'keyword'] [, columns => array('c')] [, exact => false])`, Krishiv's
//! own table function: the rows of `t` whose text best matches the query, best first, then their `score`, the
//! `matched_column` and the `matched_chunk`.
//!
//! The table is an ordinary resolved relation, so access checks, views, row filters and masks are in place before the search,
//! and the statistics of the scores are those of the rows the caller can read: a hidden row changes neither. They are a second
//! scan of the same table, resolved again. A column a policy masks is refused.

use crate::KeywordSearchSpec;
use std::sync::Arc;

use arrow_array::{Array as _, cast::AsArray as _};
use krishiv_kernels::words::words;
use krishiv_types::{ArrayType, DataType};

use super::AnalysisError;
use super::bind::unsupported;
use super::resolve::{Env, Rel, Resolver};
use super::search_args::{SearchCall, TOP_K_DEFAULT, added_attr};
use crate::expr::ResolvedExpr;
use crate::{
    AttrId, BoundColumn, Expr, ExprNode, Literal, LogicalPlan, Origin, PlanNode, SubqueryKind,
};

/// The first two parameters are required.
const CALL: SearchCall<6> = SearchCall {
    name: "ai_search",
    params: ["input", "query", "top_k", "mode", "columns", "exact"],
    counts: "[2, 3, 4, 5, 6]",
};
/// The most different words a query can have: each is a column of the statistics.
const WORDS_MAX: usize = 1_024;

impl Resolver<'_> {
    /// Resolves the call `p`.
    pub(super) fn ai_search(
        &mut self,
        p: &Arc<LogicalPlan>,
        args: &[Arc<Expr>],
        env: &Arc<Env>,
    ) -> Result<Rel, AnalysisError> {
        let o = p.origin;
        let [table, query, top_k, mode, columns, exact] = self.search_args(&CALL, args, o)?;
        let (Some(table), Some(query)) = (table, query) else {
            return Err(CALL.wrong_count(args.len(), o));
        };
        let plan = CALL.table(&table)?;
        let rel = self.rel(plan, env)?;
        let (query_text, query_shown) = self.search_string(&CALL, 1, &query, env)?;
        let top_k = match top_k {
            Some(e) => self.top_k(&CALL, 2, &e, env)?,
            None => TOP_K_DEFAULT,
        };
        self.keyword_mode(mode.as_ref(), env, o)?;
        let column = self.text_column(columns.as_ref(), &rel, env, o)?;
        if is_masked(&rel.plan, column.id) {
            return Err(unsupported(
                format!(
                    "`ai_search` over the column `{}`, which a policy masks",
                    column.name
                ),
                o,
            ));
        }
        let exact = self.search_flag(&CALL, 5, exact.as_ref(), env)?;
        let words = distinct_words(&query_text);
        if words.len() > WORDS_MAX {
            return Err(CALL.out_of_range(
                1,
                &format!("at most {WORDS_MAX} different words"),
                words.len().to_string(),
                query_shown,
                query.origin,
            ));
        }
        if !super::subquery::plan_is_deterministic(&rel.plan) {
            return Err(unsupported(
                "`ai_search` over a nondeterministic table, which it reads twice",
                o,
            ));
        }
        let stats = Arc::new(statistics(plan, &column.name, &words).with_origin(o));
        let stats = self.bind_search_argument(&stats, env)?.expr;

        let score = self.search_output("score", DataType::Double, false);
        let searched = Arc::new(
            LogicalPlan::new(PlanNode::KeywordSearch {
                input: Arc::clone(&rel.plan),
                search: Box::new(KeywordSearchSpec {
                    column: Arc::new(column_of(&column).with_origin(o)),
                    words: words.into(),
                    stats,
                    top_k,
                    exact,
                    output: score.clone(),
                }),
            })
            .with_origin(o),
        );
        let matched_column = self.search_output("matched_column", DataType::String, false);
        let matched_chunk = self.search_output("matched_chunk", DataType::String, false);
        let mut exprs: Vec<Arc<Expr>> = rel
            .out
            .iter()
            .map(|a| &a.col)
            .chain([&score])
            .map(|c| Arc::new(column_of(c).with_origin(o)))
            .collect();
        let name = Expr::new(ExprNode::Literal(Literal::String(column.name.clone())));
        for (expr, output) in [
            (name, &matched_column),
            (column_of(&column), &matched_chunk),
        ] {
            exprs.push(Arc::new(
                Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
                    expr: Arc::new(expr.with_origin(o)),
                    output: output.clone(),
                }))
                .with_origin(o),
            ));
        }
        let mut out = rel.out.to_vec();
        out.extend([&score, &matched_column, &matched_chunk].map(added_attr));
        let node = PlanNode::Project {
            input: searched,
            exprs,
        };
        Ok(self.make(o, node, out, &[&rel]))
    }

    fn search_output(&mut self, name: &str, data_type: DataType, nullable: bool) -> BoundColumn {
        BoundColumn {
            id: self.fresh(),
            name: name.to_owned(),
            data_type,
            nullable,
        }
    }

    /// Checks that `mode` asks for the keyword search, the only one there is.
    fn keyword_mode(
        &mut self,
        e: Option<&Arc<Expr>>,
        env: &Arc<Env>,
        o: Origin,
    ) -> Result<(), AnalysisError> {
        let Some(e) = e else {
            return Err(unsupported("`ai_search` without `mode => 'keyword'`", o));
        };
        let (mode, shown) = self.search_string(&CALL, 3, e, env)?;
        match mode.to_ascii_lowercase().as_str() {
            "keyword" => Ok(()),
            m @ ("vector" | "hybrid") => Err(unsupported(
                format!("`ai_search` with `mode => '{m}'`"),
                e.origin,
            )),
            _ => Err(CALL.out_of_range(
                3,
                "'keyword', 'vector' or 'hybrid'",
                format!("'{mode}'"),
                shown,
                e.origin,
            )),
        }
    }

    /// The STRING column `columns` names, or without it the table's only one.
    fn text_column(
        &mut self,
        e: Option<&Arc<Expr>>,
        rel: &Rel,
        env: &Arc<Env>,
        o: Origin,
    ) -> Result<BoundColumn, AnalysisError> {
        let Some(e) = e else {
            let mut texts = rel
                .out
                .iter()
                .map(|a| &a.col)
                .filter(|c| matches!(c.data_type, DataType::String));
            return match (texts.next(), texts.next()) {
                (Some(c), None) => Ok(c.clone()),
                (None, _) => Err(unsupported(
                    "`ai_search` over a table without a STRING column",
                    o,
                )),
                _ => Err(unsupported(
                    "`ai_search` without `columns` over a table with more than one STRING column",
                    o,
                )),
            };
        };
        let strings = DataType::Array(Arc::new(ArrayType::new(DataType::String, true)));
        let (value, shown) = self.search_constant(
            &CALL,
            e,
            4,
            &strings,
            env,
            |t| matches!(t, DataType::Array(a) if matches!(a.element_type(), DataType::String)),
        )?;
        let names = value
            .as_list_opt::<i32>()
            .map(|l| l.value(0))
            .ok_or_else(|| CALL.form("columns", e.origin))?;
        let names = names
            .as_string_opt::<i32>()
            .ok_or_else(|| CALL.form("columns", e.origin))?;
        if names.null_count() > 0 {
            return Err(CALL.unexpected_null(4, shown, e.origin));
        }
        let name = match names.len() {
            1 => names.value(0).to_owned(),
            0 => {
                return Err(CALL.out_of_range(
                    4,
                    "at least one column",
                    "an empty array".to_owned(),
                    shown,
                    e.origin,
                ));
            }
            _ => {
                return Err(unsupported(
                    "`ai_search` over more than one column",
                    e.origin,
                ));
            }
        };
        let column = self.searched_column(name, rel, e.origin)?;
        if !matches!(column.data_type, DataType::String) {
            return Err(CALL.column_type(4, "STRING", &column, e.origin));
        }
        Ok(column)
    }
}

fn column_of(c: &BoundColumn) -> Expr {
    Expr::new(ExprNode::Resolved(ResolvedExpr::Column(c.clone())))
}

/// The words of `text`, each once, in their first order.
fn distinct_words(text: &str) -> Vec<String> {
    let mut seen = std::collections::HashSet::new();
    words(text).filter(|w| seen.insert(w.clone())).collect()
}

/// `(SELECT array(count(c), coalesce(sum(get(c, 0)), 0), coalesce(sum(least(coalesce(get(c, 1), 0), 1)), 0), ..) FROM (SELECT
/// __ai_search_counts(column, words) AS c FROM table))`: the texts of `table`, their words, then for each of `words` the texts
/// that have it.
fn statistics(table: &Arc<LogicalPlan>, column: &str, words: &[String]) -> Expr {
    const COUNTS: &str = "c";
    let long = |v: i64| Expr::new(ExprNode::Literal(Literal::Long(v)));
    let int = |v: i32| Expr::new(ExprNode::Literal(Literal::Integer(v)));
    let strings = DataType::Array(Arc::new(ArrayType::new(DataType::String, true)));
    let list = words
        .iter()
        .map(|w| Expr::new(ExprNode::Literal(Literal::String(w.clone()))))
        .collect();
    let counts = Expr::function(
        "__ai_search_counts",
        vec![
            Expr::column([column]),
            Expr::function("array", list).cast(strings),
        ],
    );
    let counted = LogicalPlan::new(PlanNode::Project {
        input: Arc::clone(table),
        exprs: vec![Arc::new(counts.alias(COUNTS))],
    });
    let item = |i: i32| Expr::function("get", vec![Expr::column([COUNTS]), int(i)]);
    let total = |e: Expr| Expr::function("coalesce", vec![Expr::function("sum", vec![e]), long(0)]);
    let mut stats = vec![
        Expr::function("count", vec![Expr::column([COUNTS])]),
        total(item(0)),
    ];
    stats.extend((1..).zip(words).map(|(i, _)| {
        // `least` skips NULLs, so a NULL text would count as one with the word.
        let count = Expr::function("coalesce", vec![item(i), long(0)]);
        total(Expr::function("least", vec![count, long(1)]))
    }));
    let stats = LogicalPlan::new(PlanNode::Project {
        input: Arc::new(counted),
        exprs: vec![Arc::new(Expr::function("array", stats))],
    });
    Expr::subquery(SubqueryKind::Scalar, stats)
}

/// Whether a policy masks the column `id` of `plan`: below a policy's barrier the column is computed, not read.
fn is_masked(plan: &Arc<LogicalPlan>, id: AttrId) -> bool {
    let (mut plan, mut id, mut guarded) = (plan, id, false);
    loop {
        match &plan.node {
            PlanNode::SecurityBarrier { .. } => guarded = true,
            PlanNode::Shift { offset, .. } => match id.0.checked_sub(*offset) {
                Some(inner) => id = AttrId(inner),
                None => return false,
            },
            PlanNode::Project { exprs, .. } => {
                let computed = exprs.iter().find_map(|e| match &e.node {
                    ExprNode::Resolved(ResolvedExpr::Alias { expr, output }) if output.id == id => {
                        Some(expr)
                    }
                    _ => None,
                });
                match computed.map(|e| &e.node) {
                    None => {}
                    Some(ExprNode::Resolved(ResolvedExpr::Column(c))) => id = c.id,
                    Some(_) => return guarded,
                }
            }
            _ => {}
        }
        let (mut only, mut inputs) = (None, 0_usize);
        plan.for_each_child(&mut |c| {
            only = Some(c);
            inputs += 1;
        });
        match only {
            Some(child) if inputs == 1 => plan = child,
            _ => return false,
        }
    }
}
