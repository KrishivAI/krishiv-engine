// SPDX-License-Identifier: Apache-2.0
//! lance-spark's table function `VECTOR_SEARCH(table, query_vector, vector_column, num_results, ...)`,
//! answered exactly: every row is compared, no vector index is read. A call is rewritten before
//! Bind into an ordinary read of the table with a top-k over it, so the read is bound and
//! authorized as any other:
//!
//! ```text
//! Filter(filter)                       -- only with a `filter` argument
//!   Project(*, <distance> AS _distance)
//!     Limit(num_results)
//!       Sort(<distance> ASC NULLS LAST)
//!         Filter(vector_column IS NOT NULL)
//!           Read(table)
//! ```
//!
//! As in lance-spark 0.9.0 (recorded in `tests/fixtures/lance-spark-0.9.0/VECTOR.json`), a filter (the
//! argument, or a `WHERE` around the call) runs after the nearest rows are picked, so fewer than
//! `num_results` rows may be left; `_distance` is a `FLOAT`: the squared Euclidean distance for `l2`,
//! `1 - cosine similarity` for `cosine` and `1 - inner product` for `dot`.
//!
//! Where it differs: an argument lance-spark ignores (`metric => 'cosine'`) is refused by name,
//! because the call would silently answer another question; so are the options that steer an index
//! search. A variable-length `ARRAY<FLOAT>` column can be searched too.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::{
    Builtin, Expr, ExprNode, Literal, LogicalPlan, NullOrdering, PlanNode, ReadSource,
    SortDirection, SortOrder, SourceId, SqlArgs, Star, SubqueryKind,
};
use krishiv_sql::ParserOptions;
use krishiv_types::{ArrayType, DataType};

use super::search_args::{Routine, unsupported};
use super::{match_predicate, text_search};

/// The function and its parameters.
const VECTOR_SEARCH: Routine = Routine {
    name: "VECTOR_SEARCH",
    positional: &["table", "query_vector", "vector_column"],
    positional_count: "[2, 3]",
    named: &[
        "num_results",
        "distance_type",
        "filter",
        "bypass_vector_index",
    ],
    index_options: &["nprobes", "refine_factor", "ef", "prefilter", "fast_search"],
};

/// The column the distance is returned in.
pub(super) const DISTANCE: &str = "_distance";

/// lance-spark's default `num_results`.
pub(super) const DEFAULT_RESULTS: i32 = 10;

/// lance-spark's default `vector_column`.
pub(super) const DEFAULT_COLUMN: &str = "vector";

/// How two vectors are compared.
#[derive(Clone, Copy)]
enum Metric {
    L2,
    Cosine,
    Dot,
}

/// `plan` with its search calls (`VECTOR_SEARCH`, `SEARCH`, `HYBRID_SEARCH`, and the predicates of
/// [`match_predicate`] in one of the declared `catalogs`) replaced by the plans they stand for.
pub(crate) fn rewrite_calls(
    plan: &Arc<LogicalPlan>,
    parser: &ParserOptions,
    catalogs: &[String],
) -> Result<Arc<LogicalPlan>, KrishivError> {
    if !has_call(plan, catalogs) {
        return Ok(Arc::clone(plan));
    }
    rewrite_in(Arc::clone(plan), parser, catalogs)
}

/// Lowers each `SQL` relation (Spark Connect's `spark.sql(..)`) whose text calls one of the
/// functions, so [`rewrite_calls`] sees the call: the analyzer lowers such a relation only later.
/// Text that does not parse or calls none stays, for the analyzer to report and lower.
pub(crate) fn lower_sql_calls(
    plan: &Arc<LogicalPlan>,
    parser: &ParserOptions,
    catalogs: &[String],
    next_source: &dyn Fn() -> SourceId,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    Arc::clone(plan).transform_down(&mut |p: Arc<LogicalPlan>| {
        if let PlanNode::Sql {
            query,
            args: SqlArgs::None,
        } = &p.node
            && let Ok(krishiv_sql::ast::Statement::Query(parsed)) =
                krishiv_sql::parse_statement(query, parser)
            && let Ok(lowered) =
                krishiv_sql::lower_with(&parsed, next_source(), parser.case_sensitive)
            && has_call(lowered.root(), catalogs)
        {
            let root = lowered.root();
            return Ok(match p.origin.plan_id {
                Some(id) => Arc::new(
                    LogicalPlan::new(root.node.clone()).with_origin(root.origin.with_plan_id(id)),
                ),
                None => Arc::clone(root),
            });
        }
        Ok(p)
    })
}

/// Whether `plan`, or a subquery in it, calls one of the functions.
fn has_call(plan: &Arc<LogicalPlan>, catalogs: &[String]) -> bool {
    if matches!(&plan.node, PlanNode::TableFunction { name, args } if is_call(name, args)) {
        return true;
    }
    let found = Cell::new(false);
    plan.for_each_expr(&mut |e| {
        if !found.get() && calls_in_expr(e, catalogs) {
            found.set(true);
        }
    });
    plan.for_each_child(&mut |c| {
        if !found.get() && has_call(c, catalogs) {
            found.set(true);
        }
    });
    found.get()
}

fn calls_in_expr(e: &Arc<Expr>, catalogs: &[String]) -> bool {
    if match_predicate::is_call(e, catalogs) {
        return true;
    }
    if let ExprNode::Subquery { plan, .. } = &e.node
        && has_call(plan, catalogs)
    {
        return true;
    }
    let found = Cell::new(false);
    e.for_each_child(&mut |c| {
        if !found.get() && calls_in_expr(c, catalogs) {
            found.set(true);
        }
    });
    found.get()
}

/// Only the bare names: the functions are an extension's, not Spark built-ins, so `builtin.` does
/// not reach them.
fn is_call(name: &str, args: &[Arc<Expr>]) -> bool {
    is_vector_search(name, args) || text_search::is_call(name)
}

/// Whether the call is lance-spark's `VECTOR_SEARCH`, which names its table in a string. Krishiv's own
/// `vector_search` takes `TABLE(t)` and is resolved by the analyzer.
fn is_vector_search(name: &str, args: &[Arc<Expr>]) -> bool {
    name.eq_ignore_ascii_case(VECTOR_SEARCH.name) && !args.iter().any(|a| is_table_argument(a))
}

fn is_table_argument(e: &Expr) -> bool {
    match &e.node {
        ExprNode::Alias { expr, .. } => is_table_argument(expr),
        ExprNode::Subquery { kind, .. } => matches!(kind, SubqueryKind::Table(_)),
        _ => false,
    }
}

fn rewrite_in(
    plan: Arc<LogicalPlan>,
    parser: &ParserOptions,
    catalogs: &[String],
) -> Result<Arc<LogicalPlan>, KrishivError> {
    plan.transform_down(&mut |p: Arc<LogicalPlan>| {
        let p = match &p.node {
            PlanNode::TableFunction { name, args } if is_vector_search(name, args) => {
                Search::from_args(args, parser)?.plan(&p)
            }
            PlanNode::TableFunction { name, args } if text_search::is_call(name) => {
                text_search::rewrite_call(name, args, &p, parser)?
            }
            _ => match_predicate::rewrite_block(p, catalogs)?,
        };
        p.map_expressions(|e| in_expr(e, parser, catalogs))
    })
}

fn in_expr(
    e: Arc<Expr>,
    parser: &ParserOptions,
    catalogs: &[String],
) -> Result<Arc<Expr>, KrishivError> {
    if match_predicate::is_call(&e, catalogs) {
        return Err(match_predicate::misplaced(&e));
    }
    let e = e.map_children(|c| in_expr(c, parser, catalogs))?;
    if let ExprNode::Subquery { kind, plan } = &e.node {
        let replaced = rewrite_in(Arc::clone(plan), parser, catalogs)?;
        if !Arc::ptr_eq(&replaced, plan) {
            return Ok(Arc::new(Expr {
                node: ExprNode::Subquery {
                    kind: kind.clone(),
                    plan: replaced,
                },
                origin: e.origin,
            }));
        }
    }
    Ok(e)
}

/// One call, read.
struct Search {
    table: Vec<String>,
    query: Vec<f32>,
    column: Vec<String>,
    results: i32,
    metric: Metric,
    filter: Option<Arc<Expr>>,
}

impl Search {
    fn from_args(args: &[Arc<Expr>], parser: &ParserOptions) -> Result<Self, KrishivError> {
        let args = VECTOR_SEARCH.by_name(args)?;
        let table = VECTOR_SEARCH.required(&args, "table", 0)?;
        let table = VECTOR_SEARCH.identifier("table", table, parser)?;
        let query =
            VECTOR_SEARCH.query_vector(VECTOR_SEARCH.required(&args, "query_vector", 1)?)?;
        let column = match args.get("vector_column") {
            Some(e) => VECTOR_SEARCH.identifier("vector_column", e, parser)?,
            None => vec![DEFAULT_COLUMN.to_owned()],
        };
        let results = args
            .get("num_results")
            .map_or(Ok(DEFAULT_RESULTS), |e| VECTOR_SEARCH.num_results(e))?;
        let metric = args
            .get("distance_type")
            .map_or(Ok(Metric::L2), |e| metric(e))?;
        // Either value is answered by the exact search.
        if let Some(e) = args.get("bypass_vector_index") {
            VECTOR_SEARCH.boolean("bypass_vector_index", e)?;
        }
        let filter = match args.get("filter") {
            Some(e) => Some(
                krishiv_sql::parse_and_lower_named_expression(
                    &VECTOR_SEARCH.string("filter", e)?,
                    parser,
                    crate::run_site::DF_SOURCE,
                )
                .map_err(|e| e.error)?,
            ),
            None => None,
        };
        Ok(Self {
            table,
            query,
            column,
            results,
            metric,
            filter,
        })
    }

    /// The plan the call `call` stands for.
    fn plan(self, call: &LogicalPlan) -> Arc<LogicalPlan> {
        let node = |node| Arc::new(LogicalPlan::new(node).with_origin(call.origin));
        let column = || Expr::column(self.column.clone());
        let read = node(PlanNode::Read(ReadSource::Table {
            name: self.table.clone(),
            options: BTreeMap::new(),
            time_travel: None,
        }));
        let present = node(PlanNode::Filter {
            input: read,
            predicate: Arc::new(Expr::builtin(Builtin::IsNotNull, vec![column()])),
        });
        let vector = || floats(&self.column);
        let query = || query_literal(&self.query);
        let one_minus = |function: &str| {
            Expr::builtin(
                Builtin::Subtract,
                vec![
                    Expr::literal(Literal::Float(1.0)),
                    Expr::function(function, vec![vector(), query()]),
                ],
            )
        };
        let (key, distance) = match self.metric {
            // The key gives the order and checks the dimensions.
            Metric::L2 => l2(&self.column, &self.query),
            Metric::Cosine => (
                one_minus("vector_cosine_similarity"),
                one_minus("vector_cosine_similarity"),
            ),
            Metric::Dot => (
                one_minus("vector_inner_product"),
                one_minus("vector_inner_product"),
            ),
        };
        let sorted = node(PlanNode::Sort {
            input: present,
            order: vec![SortOrder {
                expr: Arc::new(key),
                direction: SortDirection::Ascending,
                nulls: NullOrdering::NullsLast,
            }],
            global: true,
        });
        let nearest = node(PlanNode::Limit {
            input: sorted,
            limit: Arc::new(Expr::literal(Literal::Integer(self.results))),
        });
        let found = node(PlanNode::Project {
            input: nearest,
            exprs: vec![Arc::new(star(&[])), Arc::new(distance.alias(DISTANCE))],
        });
        match self.filter {
            Some(predicate) => node(PlanNode::Filter {
                input: found,
                predicate,
            }),
            None => found,
        }
    }
}

/// The vector column as floats: doubles are searched as floats, as the index and the query vector
/// are.
fn floats(column: &[String]) -> Expr {
    Expr::column(column.iter().cloned()).cast(DataType::Array(Arc::new(ArrayType::new(
        DataType::Float,
        true,
    ))))
}

fn query_literal(query: &[f32]) -> Expr {
    let elements = query.iter().map(|v| Expr::literal(Literal::Float(*v)));
    Expr::function("array", elements.collect())
}

/// The Euclidean distance, which checks the dimensions, and its square. The square is worked out
/// from the differences, since squaring the rounded root would lose its last digits.
pub(super) fn l2(column: &[String], query: &[f32]) -> (Expr, Expr) {
    let differences = || {
        let body = Expr::builtin(
            Builtin::Subtract,
            vec![Expr::column(["x"]), Expr::column(["y"])],
        );
        Expr::function(
            "zip_with",
            vec![
                floats(column),
                query_literal(query),
                Expr::lambda(vec!["x".to_owned(), "y".to_owned()], body),
            ],
        )
    };
    (
        Expr::function(
            "vector_l2_distance",
            vec![floats(column), query_literal(query)],
        ),
        Expr::function("vector_inner_product", vec![differences(), differences()]),
    )
}

/// `*` without the columns `except`.
pub(super) fn star(except: &[&str]) -> Expr {
    Expr::new(ExprNode::Star(Star {
        qualifier: Vec::new(),
        except: except.iter().map(|c| vec![(*c).to_owned()]).collect(),
        replace: Vec::new(),
        position: None,
        regex: None,
        plan_id: None,
    }))
}

fn metric(e: &Expr) -> Result<Metric, KrishivError> {
    let name = VECTOR_SEARCH.string("distance_type", e)?;
    match name.to_ascii_lowercase().as_str() {
        "l2" => Ok(Metric::L2),
        "cosine" => Ok(Metric::Cosine),
        "dot" => Ok(Metric::Dot),
        _ => Err(unsupported(format!(
            "the VECTOR_SEARCH distance_type '{name}' (use 'l2', 'cosine' or 'dot')"
        ))),
    }
}
