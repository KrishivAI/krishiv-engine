// SPDX-License-Identifier: Apache-2.0
//! What the search table functions `vector_search` and `ai_search` share: their arguments by position and name, their table,
//! their constants and the errors about them.

use std::sync::Arc;

use arrow_array::{Array as _, ArrayRef, cast::AsArray as _};
use krishiv_common::error::{
    AmbiguousReference, DatatypeMismatchUnexpectedNull, DatatypeMismatchValueOutOfRange,
    NonFoldableArgument, UnexpectedInputType, UnrecognizedParameterName,
    WrongNumArgsWithoutSuggestion,
};
use krishiv_types::DataType;

use super::AnalysisError;
use super::bind::{same, unsupported};
use super::catalog::quoted;
use super::coerce::{ordinal, quoted_type};
use super::exprs::{Bound, WindowUse, check_argument_order, pretty, unresolved};
use super::resolve::{Attr, Env, Rel, Resolver};
use crate::{BoundColumn, Expr, ExprNode, LogicalPlan, Origin, SubqueryKind};

const SPARK_DOC_ROOT: &str = "https://spark.apache.org/docs/latest";
/// The rows a search returns when `top_k` is not given.
pub(super) const TOP_K_DEFAULT: u32 = 10;
/// The largest `top_k`.
const TOP_K_MAX: u32 = 10_000;

/// A search function of `N` parameters.
pub(super) struct SearchCall<const N: usize> {
    pub(super) name: &'static str,
    /// The parameters in order.
    pub(super) params: [&'static str; N],
    /// How many arguments it takes, as an error shows it.
    pub(super) counts: &'static str,
}

impl<const N: usize> SearchCall<N> {
    fn shown(&self) -> String {
        format!("`{}`", self.name)
    }

    fn param_name(&self, param: usize) -> String {
        format!("`{}`", self.params.get(param).copied().unwrap_or_default())
    }

    /// The error of a call with too few or too many arguments.
    pub(super) fn wrong_count(&self, actual: usize, o: Origin) -> AnalysisError {
        AnalysisError::new(
            WrongNumArgsWithoutSuggestion {
                function_name: self.shown(),
                expected_num: self.counts.to_owned(),
                actual_num: actual.to_string(),
                docroot: SPARK_DOC_ROOT.to_owned(),
            },
            o,
        )
    }

    /// The error of a constant whose value has an unexpected layout.
    pub(super) fn form(&self, what: &str, o: Origin) -> AnalysisError {
        unsupported(&format!("a `{}` {what} of this form", self.name), o)
    }

    pub(super) fn unexpected_null(&self, param: usize, shown: String, o: Origin) -> AnalysisError {
        AnalysisError::new(
            DatatypeMismatchUnexpectedNull {
                sql_expr: shown,
                expr_name: self.param_name(param),
            },
            o,
        )
    }

    pub(super) fn out_of_range(
        &self,
        param: usize,
        range: &str,
        current: String,
        shown: String,
        o: Origin,
    ) -> AnalysisError {
        AnalysisError::new(
            DatatypeMismatchValueOutOfRange {
                expr_name: self.param_name(param),
                value_range: range.to_owned(),
                current_value: current,
                sql_expr: shown,
            },
            o,
        )
    }

    /// The error of a table column of the wrong type.
    pub(super) fn column_type(
        &self,
        param: usize,
        required: &str,
        column: &BoundColumn,
        o: Origin,
    ) -> AnalysisError {
        AnalysisError::new(
            UnexpectedInputType {
                param_index: ordinal(param),
                function_name: self.shown(),
                required_type: format!("\"{required}\""),
                input_sql: format!("\"{}\"", column.name),
                input_type: quoted_type(Some(&column.data_type)),
            },
            o,
        )
    }

    /// The plan of the argument `TABLE(t)`.
    pub(super) fn table<'e>(&self, table: &'e Expr) -> Result<&'e Arc<LogicalPlan>, AnalysisError> {
        let ExprNode::Subquery {
            kind: SubqueryKind::Table(spec),
            plan,
        } = &table.node
        else {
            return Err(unsupported(
                &format!(
                    "`{}` with a first argument that is not `TABLE(t)`",
                    self.name
                ),
                table.origin,
            ));
        };
        if !spec.partition_by.is_empty() || !spec.order_by.is_empty() || spec.single_partition {
            return Err(unsupported(
                &format!(
                    "`{}` with a partitioning or an order on its table",
                    self.name
                ),
                table.origin,
            ));
        }
        Ok(plan)
    }
}

/// The attribute of a column a search adds.
pub(super) fn added_attr(output: &BoundColumn) -> Attr {
    Attr {
        col: output.clone(),
        qual: Arc::from(Vec::new()),
        source: None,
        duplicate: false,
    }
}

impl Resolver<'_> {
    /// The arguments by parameter, positional ones first.
    pub(super) fn search_args<const N: usize>(
        &self,
        call: &SearchCall<N>,
        args: &[Arc<Expr>],
        o: Origin,
    ) -> Result<[Option<Arc<Expr>>; N], AnalysisError> {
        let case_sensitive = self.ctx.conf.case_sensitive;
        let routine = [call.name.to_owned()];
        let given: Vec<(Option<String>, Arc<Expr>)> = args
            .iter()
            .map(|a| match &a.node {
                ExprNode::Alias { expr, name } => (Some(name.clone()), Arc::clone(expr)),
                _ => (None, Arc::clone(a)),
            })
            .collect();
        let names: Vec<Option<String>> = given.iter().map(|(n, _)| n.clone()).collect();
        check_argument_order(&routine, &names, case_sensitive, o)?;
        let mut found: [Option<Arc<Expr>>; N] = [const { None }; N];
        for (i, (name, value)) in given.into_iter().enumerate() {
            let at = match &name {
                None => i,
                Some(name) => call
                    .params
                    .iter()
                    .position(|p| same(p, name, case_sensitive))
                    .ok_or_else(|| {
                        AnalysisError::new(
                            UnrecognizedParameterName {
                                routine_name: quoted(&routine),
                                argument_name: quoted(std::slice::from_ref(name)),
                                proposal: call.params.map(|p| format!("`{p}`")).join(" "),
                            },
                            o,
                        )
                    })?,
            };
            let Some(slot) = found.get_mut(at) else {
                return Err(call.wrong_count(args.len(), o));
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

    /// The column of the searched table called `name`.
    pub(super) fn searched_column(
        &self,
        name: String,
        rel: &Rel,
        o: Origin,
    ) -> Result<BoundColumn, AnalysisError> {
        let mut hits = rel
            .out
            .iter()
            .filter(|a| same(&a.col.name, &name, self.ctx.conf.case_sensitive));
        let Some(first) = hits.next() else {
            return Err(unresolved(&[name], &rel.out, o));
        };
        if hits.next().is_some() {
            let shown = quoted(&[name]);
            return Err(AnalysisError::new(
                AmbiguousReference {
                    reference_names: format!("[{shown}, {shown}]"),
                    name: shown,
                },
                o,
            ));
        }
        Ok(first.col.clone())
    }

    /// The constant boolean argument `param`, false when it is not given.
    pub(super) fn search_flag<const N: usize>(
        &mut self,
        call: &SearchCall<N>,
        param: usize,
        e: Option<&Arc<Expr>>,
        env: &Arc<Env>,
    ) -> Result<bool, AnalysisError> {
        let Some(e) = e else { return Ok(false) };
        let (value, _) = self.search_constant(call, e, param, &DataType::Boolean, env, |t| {
            matches!(t, DataType::Boolean)
        })?;
        Ok(value.as_boolean_opt().is_some_and(|v| v.value(0)))
    }

    /// The constant string argument `param` and its SQL text.
    pub(super) fn search_string<const N: usize>(
        &mut self,
        call: &SearchCall<N>,
        param: usize,
        e: &Arc<Expr>,
        env: &Arc<Env>,
    ) -> Result<(String, String), AnalysisError> {
        let (value, shown) = self.search_constant(call, e, param, &DataType::String, env, |t| {
            matches!(t, DataType::String)
        })?;
        let value = value
            .as_string_opt::<i32>()
            .map(|v| v.value(0).to_owned())
            .ok_or_else(|| {
                call.form(
                    call.params.get(param).copied().unwrap_or_default(),
                    e.origin,
                )
            })?;
        Ok((value, shown))
    }

    /// `top_k`, 1 to [`TOP_K_MAX`].
    pub(super) fn top_k<const N: usize>(
        &mut self,
        call: &SearchCall<N>,
        param: usize,
        e: &Arc<Expr>,
        env: &Arc<Env>,
    ) -> Result<u32, AnalysisError> {
        let (value, shown) = self.search_constant(call, e, param, &DataType::Long, env, |t| {
            matches!(
                t,
                DataType::Byte | DataType::Short | DataType::Integer | DataType::Long
            )
        })?;
        let k = value
            .as_primitive_opt::<arrow_array::types::Int64Type>()
            .map(|v| v.value(0))
            .ok_or_else(|| call.form("top_k", e.origin))?;
        u32::try_from(k)
            .ok()
            .filter(|k| (1..=TOP_K_MAX).contains(k))
            .ok_or_else(|| {
                call.out_of_range(
                    param,
                    &format!("[1, {TOP_K_MAX}]"),
                    k.to_string(),
                    shown,
                    e.origin,
                )
            })
    }

    /// The constant argument `param` as a one-row array of `to` that is not null, and its SQL text. The argument's own type is
    /// checked first, then that it is constant.
    pub(super) fn search_constant<const N: usize>(
        &mut self,
        call: &SearchCall<N>,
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
                    func_name: call.shown(),
                    param_name: call.param_name(param),
                    param_type: format!("\"{}\"", to.sql()),
                },
                e.origin,
            )
        };
        if given.win.is_some() {
            return Err(non_foldable());
        }
        match &given.ty.data_type {
            None => return Err(call.unexpected_null(param, shown, e.origin)),
            Some(ty) if accepts(ty) => {}
            Some(ty) => {
                return Err(AnalysisError::new(
                    UnexpectedInputType {
                        param_index: ordinal(param),
                        function_name: call.shown(),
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
            return Err(call.unexpected_null(param, shown, e.origin));
        }
        Ok((value, shown))
    }

    /// Binds an argument with no columns of its own in scope; a column of an outer query binds, and is refused as not constant.
    pub(super) fn bind_search_argument(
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
