// SPDX-License-Identifier: Apache-2.0
//! `vector_search(TABLE(t), 'c', <query vector> [, top_k => 10] [, exact => false])`, Krishiv's own table function: the rows of
//! `t` with the best scores against the query vector, best first, and their `score`.
//!
//! The table is an ordinary resolved relation, so access checks, views, row filters and masks are in place before the search.

use std::sync::Arc;

use arrow_array::{Array as _, ArrayRef, cast::AsArray as _};
use krishiv_common::error::{
    AmbiguousReference, DatatypeMismatchUnexpectedNull, DatatypeMismatchValueOutOfRange,
    NonFoldableArgument, UnexpectedInputType, UnrecognizedParameterName,
    WrongNumArgsWithoutSuggestion,
};
use krishiv_types::{ArrayType, DataType};

use super::AnalysisError;
use super::bind::{same, unsupported};
use super::catalog::quoted;
use super::coerce::{ordinal, quoted_type};
use super::exprs::{Bound, WindowUse, check_argument_order, pretty, unresolved};
use super::resolve::{Attr, Env, Rel, Resolver};
use crate::expr::ResolvedExpr;
use crate::{
    BoundColumn, Expr, ExprNode, LogicalPlan, Origin, PlanNode, QueryVector, SubqueryKind,
};

const NAME: &str = "vector_search";
const SHOWN: &str = "`vector_search`";
const SPARK_DOC_ROOT: &str = "https://spark.apache.org/docs/latest";
/// The parameters in order; the first three are required.
const PARAMS: [&str; 5] = ["input", "column", "query", "top_k", "exact"];
const TOP_K_DEFAULT: u32 = 10;
/// The largest `top_k`.
const TOP_K_MAX: u32 = 10_000;

/// The attribute of the `score` column.
pub(super) fn score_attr(output: &BoundColumn) -> Attr {
    Attr {
        col: output.clone(),
        qual: Arc::from(Vec::new()),
        source: None,
        duplicate: false,
    }
}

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
        let [table, column, query, top_k, exact] = self.vector_search_args(args, o)?;
        let (Some(table), Some(column), Some(query)) = (table, column, query) else {
            return Err(AnalysisError::new(
                WrongNumArgsWithoutSuggestion {
                    function_name: SHOWN.to_owned(),
                    expected_num: "[3, 4, 5]".to_owned(),
                    actual_num: args.len().to_string(),
                    docroot: SPARK_DOC_ROOT.to_owned(),
                },
                o,
            ));
        };
        let ExprNode::Subquery {
            kind: SubqueryKind::Table(spec),
            plan,
        } = &table.node
        else {
            return Err(unsupported(
                "`vector_search` with a first argument that is not `TABLE(t)`",
                table.origin,
            ));
        };
        if !spec.partition_by.is_empty() || !spec.order_by.is_empty() || spec.single_partition {
            return Err(unsupported(
                "`vector_search` with a partitioning or an order on its table",
                table.origin,
            ));
        }
        let rel = self.rel(plan, env)?;
        let column = self.vector_column(&column, &rel, env)?;
        let query = self.query_vector(&query, env)?;
        let top_k = match top_k {
            Some(e) => self.top_k(&e, env)?,
            None => TOP_K_DEFAULT,
        };
        let exact = match exact {
            Some(e) => {
                let (value, _) = self.search_constant(&e, 4, &DataType::Boolean, env, |t| {
                    matches!(t, DataType::Boolean)
                })?;
                value.as_boolean_opt().is_some_and(|v| v.value(0))
            }
            None => false,
        };
        let output = BoundColumn {
            id: self.fresh(),
            name: "score".to_owned(),
            data_type: DataType::Double,
            nullable: false,
        };
        let mut out = rel.out.to_vec();
        out.push(score_attr(&output));
        let node = PlanNode::VectorSearch {
            input: Arc::clone(&rel.plan),
            column: Arc::new(
                Expr::new(ExprNode::Resolved(ResolvedExpr::Column(column))).with_origin(o),
            ),
            query,
            top_k,
            exact,
            output,
        };
        Ok(self.make(o, node, out, &[&rel]))
    }

    /// The arguments by parameter, positional ones first.
    fn vector_search_args(
        &self,
        args: &[Arc<Expr>],
        o: Origin,
    ) -> Result<[Option<Arc<Expr>>; 5], AnalysisError> {
        let case_sensitive = self.ctx.conf.case_sensitive;
        let routine = [NAME.to_owned()];
        let given: Vec<(Option<String>, Arc<Expr>)> = args
            .iter()
            .map(|a| match &a.node {
                ExprNode::Alias { expr, name } => (Some(name.clone()), Arc::clone(expr)),
                _ => (None, Arc::clone(a)),
            })
            .collect();
        let names: Vec<Option<String>> = given.iter().map(|(n, _)| n.clone()).collect();
        check_argument_order(&routine, &names, case_sensitive, o)?;
        let mut found: [Option<Arc<Expr>>; 5] = [const { None }; 5];
        for (i, (name, value)) in given.into_iter().enumerate() {
            let at = match &name {
                None => i,
                Some(name) => PARAMS
                    .iter()
                    .position(|p| same(p, name, case_sensitive))
                    .ok_or_else(|| {
                        AnalysisError::new(
                            UnrecognizedParameterName {
                                routine_name: quoted(&routine),
                                argument_name: quoted(std::slice::from_ref(name)),
                                proposal: PARAMS.map(|p| format!("`{p}`")).join(" "),
                            },
                            o,
                        )
                    })?,
            };
            let Some(slot) = found.get_mut(at) else {
                return Err(AnalysisError::new(
                    WrongNumArgsWithoutSuggestion {
                        function_name: SHOWN.to_owned(),
                        expected_num: "[3, 4, 5]".to_owned(),
                        actual_num: args.len().to_string(),
                        docroot: SPARK_DOC_ROOT.to_owned(),
                    },
                    o,
                ));
            };
            if slot.is_some() {
                // A name for a parameter a positional argument already gave.
                return Err(AnalysisError::new(
                    krishiv_common::error::DuplicateRoutineParameterAssignmentBothPositionalAndNamed {
                        routine_name: quoted(&routine),
                        parameter_name: quoted(&name.into_iter().collect::<Vec<_>>()),
                    },
                    o,
                ));
            }
            *slot = Some(value);
        }
        Ok(found)
    }

    /// The table's `ARRAY<FLOAT>` column the constant string `e` names.
    fn vector_column(
        &mut self,
        e: &Arc<Expr>,
        rel: &Rel,
        env: &Arc<Env>,
    ) -> Result<BoundColumn, AnalysisError> {
        let (value, _) = self.search_constant(e, 1, &DataType::String, env, |t| {
            matches!(t, DataType::String)
        })?;
        let name = value
            .as_string_opt::<i32>()
            .map(|v| v.value(0).to_owned())
            .ok_or_else(|| unsupported("a `vector_search` column name of this form", e.origin))?;
        let mut hits = rel
            .out
            .iter()
            .filter(|a| same(&a.col.name, &name, self.ctx.conf.case_sensitive));
        let Some(first) = hits.next() else {
            return Err(unresolved(&[name], &rel.out, e.origin));
        };
        if hits.next().is_some() {
            let shown = quoted(&[name]);
            return Err(AnalysisError::new(
                AmbiguousReference {
                    reference_names: format!("[{shown}, {shown}]"),
                    name: shown,
                },
                e.origin,
            ));
        }
        let ty = &first.col.data_type;
        if !matches!(ty, DataType::Array(a) if *a.element_type() == DataType::Float) {
            return Err(AnalysisError::new(
                UnexpectedInputType {
                    param_index: ordinal(1),
                    function_name: SHOWN.to_owned(),
                    required_type: "\"ARRAY<FLOAT>\"".to_owned(),
                    input_sql: format!("\"{}\"", first.col.name),
                    input_type: quoted_type(Some(ty)),
                },
                e.origin,
            ));
        }
        Ok(first.col.clone())
    }

    /// The query vector: a constant array of numbers, read as `ARRAY<FLOAT>`.
    fn query_vector(
        &mut self,
        e: &Arc<Expr>,
        env: &Arc<Env>,
    ) -> Result<QueryVector, AnalysisError> {
        let floats = DataType::Array(Arc::new(ArrayType::new(DataType::Float, true)));
        let (value, shown) = self.search_constant(e, 2, &floats, env, |t| {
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
            .ok_or_else(|| unsupported("a `vector_search` query vector of this form", e.origin))?;
        let items = items
            .as_primitive_opt::<arrow_array::types::Float32Type>()
            .ok_or_else(|| unsupported("a `vector_search` query vector of this form", e.origin))?;
        if items.null_count() > 0 {
            return Err(unexpected_null(2, shown, e.origin));
        }
        let values = items.values();
        if values.is_empty() || values.iter().any(|v| !v.is_finite()) {
            let current = if values.is_empty() {
                "an empty array"
            } else {
                "an array with NaN or infinity"
            };
            return Err(out_of_range(
                2,
                "at least one element, all finite as FLOAT",
                current.to_owned(),
                shown,
                e.origin,
            ));
        }
        Ok(QueryVector(Arc::from(&values[..])))
    }

    /// `top_k`, 1 to [`TOP_K_MAX`].
    fn top_k(&mut self, e: &Arc<Expr>, env: &Arc<Env>) -> Result<u32, AnalysisError> {
        let (value, shown) = self.search_constant(e, 3, &DataType::Long, env, |t| {
            matches!(
                t,
                DataType::Byte | DataType::Short | DataType::Integer | DataType::Long
            )
        })?;
        let k = value
            .as_primitive_opt::<arrow_array::types::Int64Type>()
            .map(|v| v.value(0))
            .ok_or_else(|| unsupported("a `vector_search` top_k of this form", e.origin))?;
        u32::try_from(k)
            .ok()
            .filter(|k| (1..=TOP_K_MAX).contains(k))
            .ok_or_else(|| {
                out_of_range(
                    3,
                    &format!("[1, {TOP_K_MAX}]"),
                    k.to_string(),
                    shown,
                    e.origin,
                )
            })
    }

    /// The constant argument `param` as a one-row array of `to` that is not null, and its SQL text. The argument's own type is
    /// checked first, then that it is constant.
    fn search_constant(
        &mut self,
        e: &Arc<Expr>,
        param: usize,
        to: &DataType,
        env: &Arc<Env>,
        accepts: impl Fn(&DataType) -> bool,
    ) -> Result<(ArrayRef, String), AnalysisError> {
        let given = self.bind_search_argument(e, env)?;
        let shown = format!("\"{}\"", pretty(&given.shown(), self.ctx.conf.session_zone));
        let non_foldable = || {
            AnalysisError::new(
                NonFoldableArgument {
                    func_name: SHOWN.to_owned(),
                    param_name: param_name(param),
                    param_type: format!("\"{}\"", to.sql()),
                },
                e.origin,
            )
        };
        if given.win.is_some() {
            return Err(non_foldable());
        }
        match &given.ty.data_type {
            None => return Err(unexpected_null(param, shown, e.origin)),
            Some(ty) if accepts(ty) => {}
            Some(ty) => {
                return Err(AnalysisError::new(
                    UnexpectedInputType {
                        param_index: ordinal(param),
                        function_name: SHOWN.to_owned(),
                        required_type: format!("\"{}\"", to.sql()),
                        input_sql: shown,
                        input_type: quoted_type(Some(ty)),
                    },
                    e.origin,
                ));
            }
        }
        let cast = Arc::new((**e).clone().cast(to.clone()).with_origin(e.origin));
        let cast = self.bind_search_argument(&cast, env)?;
        let value = self
            .fold_with_arrays(&cast.expr)
            .ok_or_else(non_foldable)?
            .map_err(|err| AnalysisError::new(err, e.origin))?;
        if value.is_empty() || value.is_null(0) {
            return Err(unexpected_null(param, shown, e.origin));
        }
        Ok((value, shown))
    }

    /// Binds an argument with no columns of its own in scope; a column of an outer query binds, and is refused as not constant.
    fn bind_search_argument(
        &mut self,
        e: &Arc<Expr>,
        env: &Arc<Env>,
    ) -> Result<Bound, AnalysisError> {
        let mut cx = Self::cx(&[], &[], env, "VectorSearch");
        cx.windows = WindowUse::Allowed;
        cx.outer = !env.outer.is_empty();
        self.bind(e, &cx)
    }
}

fn param_name(param: usize) -> String {
    format!("`{}`", PARAMS.get(param).copied().unwrap_or_default())
}

fn unexpected_null(param: usize, shown: String, o: Origin) -> AnalysisError {
    AnalysisError::new(
        DatatypeMismatchUnexpectedNull {
            sql_expr: shown,
            expr_name: param_name(param),
        },
        o,
    )
}

fn out_of_range(
    param: usize,
    range: &str,
    current: String,
    shown: String,
    o: Origin,
) -> AnalysisError {
    AnalysisError::new(
        DatatypeMismatchValueOutOfRange {
            expr_name: param_name(param),
            value_range: range.to_owned(),
            current_value: current,
            sql_expr: shown,
        },
        o,
    )
}
