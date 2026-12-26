// SPDX-License-Identifier: Apache-2.0
//! Generators (`explode`, `posexplode`, `inline` and their `_outer` forms)
//! as [`PlanNode::Generate`] relations: Spark's `Generate` with the
//! argument checks of its `ExplodeBase` and `Inline` expressions.
//!
//! Lowering builds the unresolved node: the generator's kind, its argument
//! and the names written after `AS`. Here the argument is bound over the
//! input, its type picks the generated columns, and the node outputs the
//! input's attributes followed by them.

use std::collections::HashSet;
use std::convert::Infallible;
use std::sync::Arc;

use krishiv_common::error::{
    DatatypeMismatchNonFoldableInput, DatatypeMismatchStackColumnDiffTypes,
    DatatypeMismatchUnexpectedInputType, DatatypeMismatchValueOutOfRange, ErrorClass,
    InternalError, UdtfAliasNumberMismatch, UnresolvedColumnWithoutSuggestion,
    UnsupportedGeneratorMultiGenerator, UnsupportedGeneratorNestedInExpressions,
};
use krishiv_types::DataType;

use super::AnalysisError;
use super::bind::{is_builtin_qualifier, unsupported};
use super::catalog::quoted;
use super::coerce::quoted_type;
use super::exprs::{Bound, Cx, pretty};
use super::ops::col_expr;
use super::resolve::{Attr, Env, Rel, Resolver, Widen};
use crate::{
    BoundColumn, Expr, ExprNode, GeneratorKind, Literal, LogicalPlan, Origin, PlanNode,
    ResolvedExpr,
};

/// The most rows `stack` generates: its rows become expressions.
const STACK_MAX_ROWS: usize = 4096;

/// The error of a generator argument of a type the generator does not take.
fn generator_input_error(
    kind: GeneratorKind,
    outer: bool,
    shown: &str,
    ty: Option<&DataType>,
    origin: Origin,
) -> AnalysisError {
    let function = format!("{}{}", kind.name(), if outer { "_outer" } else { "" });
    let required = match kind {
        GeneratorKind::Inline => "\"ARRAY<STRUCT>\"",
        GeneratorKind::VariantExplode => "\"VARIANT\"",
        _ => "(\"ARRAY\" or \"MAP\")",
    };
    AnalysisError::new(
        DatatypeMismatchUnexpectedInputType {
            sql_expr: format!("\"{function}({shown})\""),
            param_index: "first".to_owned(),
            required_type: required.to_owned(),
            input_sql: format!("\"{shown}\""),
            input_type: quoted_type(ty),
        },
        origin,
    )
}

/// The generated columns' names and types for an argument of type `ty`, or
/// `None` when the generator does not take the type.
fn generated(kind: GeneratorKind, ty: &DataType) -> Option<Vec<(String, DataType, bool)>> {
    match (kind, ty) {
        (GeneratorKind::Explode | GeneratorKind::PosExplode, DataType::Array(a)) => {
            let mut cols = Vec::new();
            if kind == GeneratorKind::PosExplode {
                cols.push(("pos".to_owned(), DataType::Integer, false));
            }
            cols.push((
                "col".to_owned(),
                a.element_type().clone(),
                a.contains_null(),
            ));
            Some(cols)
        }
        (GeneratorKind::Explode | GeneratorKind::PosExplode, DataType::Map(m)) => {
            let mut cols = Vec::new();
            if kind == GeneratorKind::PosExplode {
                cols.push(("pos".to_owned(), DataType::Integer, false));
            }
            cols.push(("key".to_owned(), m.key_type().clone(), false));
            cols.push((
                "value".to_owned(),
                m.value_type().clone(),
                m.value_contains_null(),
            ));
            Some(cols)
        }
        // Spark's `VariantExplode.elementSchema`.
        (GeneratorKind::VariantExplode, DataType::Variant) => Some(vec![
            ("pos".to_owned(), DataType::Integer, false),
            ("key".to_owned(), DataType::String, true),
            ("value".to_owned(), DataType::Variant, false),
        ]),
        (GeneratorKind::Inline, DataType::Array(a)) => match a.element_type() {
            DataType::Struct(s) => Some(
                s.fields()
                    .iter()
                    // A NULL element of the array gives NULL fields.
                    .map(|f| {
                        (
                            f.name().to_owned(),
                            f.data_type().clone(),
                            f.nullable() || a.contains_null(),
                        )
                    })
                    .collect(),
            ),
            _ => None,
        },
        _ => None,
    }
}

/// `json_tuple(..)` as the array of its one struct (`array(json_tuple(..))`), the
/// rows `inline` generates a `LATERAL VIEW`'s one row from; any other
/// argument gives `None`.
fn json_tuple_rows(arg: &Arc<Expr>) -> Option<Arc<Expr>> {
    let ExprNode::Function(f) = &arg.node else {
        return None;
    };
    if !f
        .unqualified()
        .is_some_and(|n| n.eq_ignore_ascii_case("json_tuple"))
    {
        return None;
    }
    Some(Arc::new(
        Expr::function("array", vec![(**arg).clone()]).with_origin(arg.origin),
    ))
}

impl Resolver<'_> {
    /// `e`, raised resolving the generators under a select list, as Spark
    /// raises it: a generator argument naming an alias written earlier in
    /// the same list leaves a `lateralAliasReference` in the resolved
    /// plan, which Spark 4.2 reports as `INTERNAL_ERROR`. Select-list
    /// generators run below the projection here, so the argument found
    /// no column of that name.
    pub(super) fn generator_over_lateral_alias(
        &self,
        exprs: &[Arc<Expr>],
        e: AnalysisError,
    ) -> AnalysisError {
        let unresolved = matches!(
            e.error.error_class(),
            ErrorClass::UnresolvedColumnWithoutSuggestion
        );
        if !unresolved || !self.ctx.conf.lateral_column_alias {
            return e;
        }
        let cs = self.ctx.conf.case_sensitive;
        let named = |name: &str| quoted(&[name.to_owned()]);
        // Only aliases written before the first generator are lateral
        // references for it; later ones, and none at all, stay UNRESOLVED_COLUMN.
        let first_gen = exprs.iter().position(is_generator_slot).unwrap_or(0);
        let is_alias = exprs[..first_gen].iter().any(|x| match &x.node {
            ExprNode::Alias { name, .. } => {
                let shown = named(name);
                let text = e.error.to_string();
                text.contains(&shown)
                    || (!cs && text.to_lowercase().contains(&shown.to_lowercase()))
            }
            _ => false,
        });
        if !is_alias {
            return e;
        }
        AnalysisError::new(
            InternalError {
                message: "Resolved plan should not contain any LateralColumnAliasReference."
                    .to_owned(),
            },
            e.origin,
        )
    }

    /// A generator over `input`: unresolved (`output` empty: the argument
    /// is bound and the columns derived) or resolved and read again (the
    /// argument bound again, the columns as they were).
    #[inline(never)]
    #[expect(
        clippy::too_many_arguments,
        reason = "the node's fields, as every resolution of a relation takes them"
    )]
    pub(super) fn generate_node(
        &mut self,
        origin: Origin,
        input: &Arc<LogicalPlan>,
        kind: GeneratorKind,
        outer: bool,
        arg: &Arc<Expr>,
        output: &[BoundColumn],
        names: &[String],
        qualifier: Option<&String>,
        env: &Arc<Env>,
    ) -> Result<Rel, AnalysisError> {
        let c = self.child(input, env)?;
        let rels = [&c];
        // The argument reads an input column before another select-list generator's column of
        // its name (Spark resolves generators over the lateral aliases only after the input).
        let generated = |a: &Attr| {
            a.qual
                .iter()
                .any(|q| q.starts_with(crate::GENERATE_QUALIFIER_PREFIX))
        };
        let cs = self.ctx.conf.case_sensitive;
        let scope: Vec<Attr> =
            c.out
                .iter()
                .filter(|a| {
                    !generated(a)
                        || !c.out.iter().any(|i| {
                            !generated(i) && super::bind::same(&i.col.name, &a.col.name, cs)
                        })
                })
                .cloned()
                .collect();
        // `explode(collection => TABLE(v))`: a generator takes no table
        // argument; Spark types it as the table's row and refuses that.
        if let ExprNode::Subquery {
            kind: crate::SubqueryKind::Table(spec),
            plan,
        } = &arg.node
        {
            let table = self.table_argument(plan, spec, env)?;
            return Err(generator_input_error(
                kind,
                outer,
                "functiontablesubqueryargumentexpression()",
                Some(&super::python_udtf::row_type(&table.rel.out)),
                origin,
            ));
        }
        let cx = Self::cx(&scope, &rels, env, "Generate");
        let arg = &self.stack_rows(arg, &cx)?;
        let arg = &self.unnest_rows(arg, &cx)?;
        let json_tuple = json_tuple_rows(arg);
        let arg = json_tuple.as_ref().unwrap_or(arg);
        let mut b = self.bind(arg, &cx)?;
        // A column a `USING` join merged away (`t1.c1`) is read from the join's output.
        let c = self.reveal(&c, std::slice::from_ref(&b))?;
        if json_tuple.is_some() {
            // The call is an ordinary scalar call of the kernel here (as in a select list,
            // `Resolver::generator_project`): the node leaves no generator call in the plan.
            // Only the call the wrapper introduced (the outermost generator) is demoted: a
            // generator nested in its argument stays one, for the nested-generator check below.
            let mut demoted = false;
            b.expr = b.expr.transform_down(&mut |e| match &e.node {
                ExprNode::Resolved(ResolvedExpr::Function(f))
                    if f.kind == crate::FunctionKind::Generator && !demoted =>
                {
                    demoted = true;
                    let call = crate::ResolvedFunction {
                        kind: crate::FunctionKind::Scalar,
                        ..f.clone()
                    };
                    Ok::<_, AnalysisError>(Arc::new(
                        Expr::new(ExprNode::Resolved(ResolvedExpr::Function(call)))
                            .with_origin(e.origin),
                    ))
                }
                _ => Ok(e),
            })?;
        }
        // `variant_explode` expects a VARIANT: an untyped NULL is cast to one
        // (and gives no rows), as `ExpectsInputTypes` casts it.
        if kind == GeneratorKind::VariantExplode
            && matches!(b.ty.data_type, None | Some(DataType::Null))
        {
            let cast = Expr::new(ExprNode::Cast {
                expr: Arc::clone(&b.expr),
                to: DataType::Variant,
                mode: crate::CastMode::Legacy,
            })
            .with_origin(b.expr.origin);
            b = Bound {
                ty: super::exprs::arg_type(DataType::Variant, true),
                expr: Arc::new(cast),
                ..b
            };
        }
        if super::ops::has_generator(&b.expr) {
            // A wrapped `json_tuple` is the call itself in Spark: the `array(..)` the wrapper
            // added (and the kind name) are an engine detail that never reaches the message.
            let wrapped = json_tuple.as_ref().and_then(|_| match &b.expr.node {
                ExprNode::Resolved(ResolvedExpr::Function(f)) => f.args.first(),
                _ => None,
            });
            let expression = match wrapped {
                Some(call) => format!("\"{}\"", pretty(call, self.ctx.conf.session_zone)),
                None => format!(
                    "\"{}{}({})\"",
                    kind.name(),
                    if outer { "_outer" } else { "" },
                    pretty(&b.expr, self.ctx.conf.session_zone)
                ),
            };
            return Err(AnalysisError::new(
                UnsupportedGeneratorNestedInExpressions {
                    // Spark names the whole generator call, the nested one inside it.
                    expression,
                },
                b.expr.origin,
            ));
        }
        let resolved = !output.is_empty();
        let columns = if resolved {
            output.to_vec()
        } else {
            self.generated_columns(origin, kind, outer, &b, names)?
        };
        // The argument is a column of its own, which the node reads but
        // does not carry: an exploded array is not copied once per element.
        // A resolved node read again already has it as a column.
        let (below, arg_col) = match crate::generator_arg(&b.expr) {
            Some(_) if resolved => (c, Arc::clone(&b.expr)),
            _ => {
                let col = self.attr("_generate_arg", &b.ty);
                let mut items: Vec<Arc<Expr>> = c
                    .out
                    .iter()
                    .map(|a| col_expr(&a.col, Origin::UNKNOWN))
                    .collect();
                items.push(Arc::new(Expr::new(ExprNode::Resolved(
                    ResolvedExpr::Alias {
                        expr: Arc::clone(&b.expr),
                        output: col.clone(),
                    },
                ))));
                let mut out = c.out.to_vec();
                out.push(Attr {
                    col: col.clone(),
                    qual: super::ops::no_qual(),
                    source: None,
                    duplicate: false,
                });
                let below = self.projection(origin, &c, items, out);
                (below, col_expr(&col, Origin::UNKNOWN))
            }
        };
        let carried: Vec<Attr> = below
            .out
            .iter()
            .filter(|a| crate::generator_arg(&arg_col) != Some(a.col.id))
            .cloned()
            .collect();
        let qual: Arc<[String]> = Arc::from(qualifier.cloned().into_iter().collect::<Vec<_>>());
        let mut out = carried;
        out.extend(columns.iter().map(|col| Attr {
            col: col.clone(),
            qual: Arc::clone(&qual),
            source: None,
            duplicate: false,
        }));
        let node = PlanNode::Generate {
            input: Arc::clone(&below.plan),
            kind,
            outer,
            arg: arg_col,
            output: columns,
            names: Vec::new(),
            qualifier: None,
        };
        Ok(self.make(origin, node, out, &[&below]))
    }

    /// `items` with each `stack(..)` select item (aliased or not) replaced
    /// by `inline` over the array of structs [`Self::stack_rows`] builds, so
    /// the item takes the path of the explode family.
    pub(super) fn stack_items(
        &mut self,
        c: &Rel,
        items: &[Arc<Expr>],
        env: &Arc<Env>,
    ) -> Result<Vec<Arc<Expr>>, AnalysisError> {
        let rels = [c];
        let cx = Self::cx(&c.out, &rels, env, "Aggregate");
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let (inner, alias, names) = match &item.node {
                ExprNode::Alias { expr, name } => (expr, Some(name), None),
                ExprNode::MultiAlias { expr, names } => (expr, None, Some(names)),
                _ => (item, None, None),
            };
            let is_stack = matches!(&inner.node, ExprNode::Function(f)
                if f.unqualified().is_some_and(|n| n.eq_ignore_ascii_case("stack")) && f.args.len() >= 2);
            if !is_stack {
                out.push(Arc::clone(item));
                continue;
            }
            let array = self.stack_rows(inner, &cx)?;
            let call = Arc::new(
                Expr::function("inline", vec![(*array).clone()]).with_origin(inner.origin),
            );
            out.push(match (alias, names) {
                (_, Some(names)) => Arc::new(
                    Expr::new(ExprNode::MultiAlias {
                        expr: call,
                        names: names.clone(),
                    })
                    .with_origin(item.origin),
                ),
                (Some(name), None) => Arc::new(
                    Expr::new(ExprNode::Alias {
                        expr: call,
                        name: name.clone(),
                    })
                    .with_origin(item.origin),
                ),
                (None, None) => call,
            });
        }
        Ok(out)
    }

    /// `stack(n, e1, ..., ek)` as the array of `n` structs (`col0`, `col1`,
    /// ... the fields; a short last row is padded with NULL) `inline`
    /// generates its rows from, after Spark's `Stack` checks: the count is
    /// an INT literal and every column holds one type (NULLs aside). Any
    /// other argument is returned as it is.
    fn stack_rows(&mut self, arg: &Arc<Expr>, cx: &Cx<'_>) -> Result<Arc<Expr>, AnalysisError> {
        let ExprNode::Function(f) = &arg.node else {
            return Ok(Arc::clone(arg));
        };
        if !f
            .unqualified()
            .is_some_and(|n| n.eq_ignore_ascii_case("stack"))
            || f.args.len() < 2
        {
            return Ok(Arc::clone(arg));
        }
        let origin = arg.origin;
        let bound = f
            .args
            .iter()
            .map(|a| self.bind(a, cx))
            .collect::<Result<Vec<_>, _>>()?;
        let shown = format!(
            "\"stack({})\"",
            bound
                .iter()
                .map(|b| pretty(&b.expr, self.ctx.conf.session_zone))
                .collect::<Vec<_>>()
                .join(", ")
        );
        let count = &bound[0];
        if count.ty.data_type != Some(DataType::Integer) {
            let input = pretty(&count.expr, self.ctx.conf.session_zone);
            return Err(AnalysisError::new(
                DatatypeMismatchUnexpectedInputType {
                    sql_expr: shown,
                    param_index: "first".to_owned(),
                    required_type: "\"INT\"".to_owned(),
                    input_sql: format!("\"{input}\""),
                    input_type: quoted_type(count.ty.data_type.as_ref()),
                },
                origin,
            ));
        }
        // The count is any constant INT (`cast(2 as int)` folds).
        let count_value = match &f.args[0].node {
            ExprNode::Literal(Literal::Integer(n)) => Some(i64::from(*n)),
            _ => match self.fold(&count.expr, self.ctx.conf.ansi) {
                Some(super::Constant::Integral(n)) => Some(n),
                // A NULL count reads as 0, which Spark's range check refuses.
                Some(super::Constant::Null) => Some(0),
                // A count that fails to fold raises that error at the argument.
                Some(super::Constant::Error(e)) => {
                    return Err(AnalysisError::new(e, count.expr.origin));
                }
                _ => None,
            },
        };
        if let Some(n) = count_value
            && n <= 0
        {
            return Err(AnalysisError::new(
                DatatypeMismatchValueOutOfRange {
                    expr_name: "`n`".to_owned(),
                    value_range: "(0, 2147483647]".to_owned(),
                    current_value: n.to_string(),
                    sql_expr: shown,
                },
                origin,
            ));
        }
        if count_value.is_none() {
            // A count that is not a constant (a column of the outer query) is
            // Spark's non-foldable input.
            return Err(AnalysisError::new(
                DatatypeMismatchNonFoldableInput {
                    sql_expr: shown,
                    input_name: "`n`".to_owned(),
                    input_type: "\"INT\"".to_owned(),
                    input_expr: format!("\"{}\"", pretty(&count.expr, self.ctx.conf.session_zone)),
                },
                origin,
            ));
        }
        let rows = count_value
            .and_then(|n| usize::try_from(n).ok())
            .filter(|n| (1..=STACK_MAX_ROWS).contains(n));
        let Some(rows) = rows else {
            return Err(unsupported(
                "stack with a row count that is no INT literal from 1 to 4096",
                origin,
            ));
        };
        let values = &bound[1..];
        let width = values.len().div_ceil(rows);
        // Spark compares row by row, each value with the type of its column: that of the first
        // value that is not a literal NULL. An untyped NULL that is no literal (a column, a cast)
        // has the type VOID, which meets no other.
        let mut base: Vec<Option<&DataType>> = vec![None; width];
        for (i, b) in values.iter().enumerate() {
            let col = i % width;
            if matches!(b.expr.node, ExprNode::Literal(Literal::Null(None))) {
                continue;
            }
            let ty = b.ty.data_type.as_ref().unwrap_or(&DataType::Null);
            let Some(left_ty) = base[col] else {
                base[col] = Some(ty);
                continue;
            };
            if left_ty != ty {
                return Err(AnalysisError::new(
                    DatatypeMismatchStackColumnDiffTypes {
                        sql_expr: shown,
                        column_index: col.to_string(),
                        left_type: quoted_type(Some(left_ty)),
                        left_param_index: (col + 1).to_string(),
                        right_type: quoted_type(Some(ty)),
                        right_param_index: (i + 1).to_string(),
                    },
                    origin,
                ));
            }
        }
        let structs = (0..rows)
            .map(|row| {
                let fields = (0..width).flat_map(|col| {
                    let value = match f.args.get(1 + row * width + col) {
                        Some(v) => (**v).clone(),
                        None => Expr::literal(Literal::Null(None)),
                    };
                    [Expr::literal(Literal::String(format!("col{col}"))), value]
                });
                Expr::function("named_struct", fields.collect()).with_origin(origin)
            })
            .collect();
        Ok(Arc::new(
            Expr::function("array", structs).with_origin(origin),
        ))
    }

    /// `UNNEST(a, b, ..) [WITH ORDINALITY]` (lowered as the call [`crate::UNNEST_FUNCTION`]) as the
    /// array of structs `inline` generates its rows from, after Spark's `Unnest` check that every
    /// argument is an array. A NULL array counts as empty, the arrays are zipped to the longest
    /// (the shorter padded with NULL), the fields are `col` (one array) or `col0`, `col1`, ..., and
    /// `ordinality` is the 1-based BIGINT position. Any other argument is returned as it is.
    fn unnest_rows(&mut self, arg: &Arc<Expr>, cx: &Cx<'_>) -> Result<Arc<Expr>, AnalysisError> {
        let ExprNode::Function(f) = &arg.node else {
            return Ok(Arc::clone(arg));
        };
        let ordinality = if f.name == crate::UNNEST_ORDINALITY_FUNCTION {
            true
        } else if f.name == crate::UNNEST_FUNCTION {
            false
        } else {
            return Ok(Arc::clone(arg));
        };
        let origin = arg.origin;
        // `UNNEST` in `FROM` is Spark 4.3 grammar: before it the name is an unknown table function.
        if self.ctx.profile < super::SparkProfile::V4_3 {
            return Err(AnalysisError::new(
                krishiv_common::error::UnresolvableTableValuedFunction {
                    name: "`unnest`".to_owned(),
                },
                origin,
            ));
        }
        let bound = f
            .args
            .iter()
            .map(|a| self.bind(a, cx))
            .collect::<Result<Vec<_>, _>>()?;
        let zone = self.ctx.conf.session_zone;
        for (i, b) in bound.iter().enumerate() {
            if !matches!(b.ty.data_type, Some(DataType::Array(_))) {
                let shown = bound
                    .iter()
                    .map(|b| pretty(&b.expr, zone))
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(AnalysisError::new(
                    DatatypeMismatchUnexpectedInputType {
                        sql_expr: format!("\"unnest({shown})\""),
                        param_index: super::coerce::ordinal(i),
                        required_type: "\"ARRAY\"".to_owned(),
                        input_sql: format!("\"{}\"", pretty(&b.expr, zone)),
                        input_type: quoted_type(b.ty.data_type.as_ref()),
                    },
                    origin,
                ));
            }
        }
        let width = f.args.len();
        let name_of = |i: usize| {
            if width == 1 {
                "col".to_owned()
            } else {
                format!("col{i}")
            }
        };
        // Each array with NULL read as empty.
        let arrays: Vec<Expr> = f
            .args
            .iter()
            .zip(&bound)
            .map(|(a, b)| {
                let ty = b.ty.data_type.clone().unwrap_or(DataType::Null);
                let empty = Expr::new(ExprNode::Cast {
                    expr: Arc::new(Expr::function("array", Vec::new()).with_origin(origin)),
                    to: ty,
                    mode: crate::CastMode::Legacy,
                })
                .with_origin(origin);
                Expr::function("coalesce", vec![(**a).clone(), empty]).with_origin(origin)
            })
            .collect();
        let text = |t: String| Expr::literal(Literal::String(t)).with_origin(origin);
        let field = |var: &str, name: String| {
            Expr::function("__subscript", vec![Expr::column([var]), text(name)]).with_origin(origin)
        };
        // The 1-based BIGINT position `i` of a lambda's index variable.
        let position = || {
            let big = Expr::new(ExprNode::Cast {
                expr: Arc::new(Expr::column(["i"])),
                to: DataType::Long,
                mode: crate::CastMode::Legacy,
            })
            .with_origin(origin);
            Expr::function(
                "+",
                vec![big, Expr::literal(Literal::Long(1)).with_origin(origin)],
            )
            .with_origin(origin)
        };
        let lambda = |params: &[&str], body: Expr| {
            Expr::lambda(params.iter().map(|p| (*p).to_owned()).collect(), body).with_origin(origin)
        };
        // Every array is read once, so a nondeterministic argument gives one value, and `col` keeps the
        // array's own element nullability (Spark's `Unnest.elementSchema`; `ordinality` is not nullable).
        let rows = if let [only] = arrays.as_slice() {
            let mut fields = vec![
                text("col".to_owned()),
                Expr::column(["x"]).with_origin(origin),
            ];
            if ordinality {
                fields.extend([text("ordinality".to_owned()), position()]);
            }
            let body = Expr::function("named_struct", fields).with_origin(origin);
            let params: &[&str] = if ordinality { &["x", "i"] } else { &["x"] };
            Expr::function("transform", vec![only.clone(), lambda(params, body)])
                .with_origin(origin)
        } else {
            let zipped: Vec<Expr> = arrays
                .iter()
                .enumerate()
                .map(|(i, a)| a.clone().alias(name_of(i)).with_origin(origin))
                .collect();
            let zip = Expr::function("arrays_zip", zipped).with_origin(origin);
            if ordinality {
                let mut fields = Vec::new();
                for i in 0..width {
                    fields.extend([text(name_of(i)), field("s", name_of(i))]);
                }
                fields.extend([text("ordinality".to_owned()), position()]);
                let body = Expr::function("named_struct", fields).with_origin(origin);
                Expr::function("transform", vec![zip, lambda(&["s", "i"], body)])
                    .with_origin(origin)
            } else {
                zip
            }
        };
        Ok(Arc::new(rows))
    }

    fn generated_columns(
        &mut self,
        origin: Origin,
        kind: GeneratorKind,
        outer: bool,
        b: &Bound,
        names: &[String],
    ) -> Result<Vec<BoundColumn>, AnalysisError> {
        let Some(cols) = b.ty.data_type.as_ref().and_then(|ty| generated(kind, ty)) else {
            return Err(generator_input_error(
                kind,
                outer,
                &pretty(&b.expr, None),
                b.ty.data_type.as_ref(),
                origin,
            ));
        };
        let renamed = !names.is_empty() && names.len() == cols.len();
        if !names.is_empty() && !renamed {
            return Err(AnalysisError::new(
                UdtfAliasNumberMismatch {
                    aliases_size: cols.len().to_string(),
                    aliases_names: names.join(","),
                },
                origin,
            ));
        }
        Ok(cols
            .into_iter()
            .enumerate()
            .map(|(i, (name, data_type, nullable))| BoundColumn {
                id: self.fresh(),
                name: if renamed { names[i].clone() } else { name },
                data_type,
                // The first generated column of an outer generator is
                // null for an empty input; a position is never.
                nullable: nullable || outer,
            })
            .collect())
    }
}

/// The generator of an aggregate's select list, taken out as Spark's
/// `ExtractGenerator` does: the select item stands for the generator's
/// argument (named `_gen_input_N`) while the aggregate is built, and a
/// [`PlanNode::Generate`] over the aggregate's output generates the
/// columns in the item's place.
#[derive(Clone)]
pub(super) struct ExtractedGenerator {
    /// The select item the generator stood at.
    index: usize,
    kind: GeneratorKind,
    outer: bool,
    /// The column holding the argument in the aggregate's output.
    input: BoundColumn,
    /// The item's alias, when it had one.
    name: Vec<String>,
}

/// An aggregate and the generator that runs over it.
pub(super) struct GeneratedFrom {
    pub(super) agg: Rel,
    pub(super) generator: ExtractedGenerator,
}

/// Whether `name` (as written) is one of the explode-family generators.
pub(super) fn is_generator_name(name: &str) -> bool {
    generator_kind(&name.to_ascii_lowercase()).is_some()
}

impl ExtractedGenerator {
    /// The select item the generator stood at.
    pub(super) const fn index(&self) -> usize {
        self.index
    }

    /// The id of the column holding the argument.
    pub(super) const fn input_id(&self) -> crate::AttrId {
        self.input.id
    }
}

/// Whether an unresolved builtin generator call (unqualified, `builtin.` or
/// `system.builtin.`) sits anywhere below `e` (not `e` itself). A temporary
/// function of the same name does not shadow the built-in (Spark 4.2.0).
fn holds_generator_call(e: &Arc<Expr>, profile: super::SparkProfile) -> bool {
    let mut seen: crate::walk::PtrSet<*const ()> = crate::walk::PtrSet::default();
    let mut stack = Vec::new();
    e.for_each_child(&mut |c| stack.push(Arc::clone(c)));
    while let Some(x) = stack.pop() {
        if !seen.insert(Arc::as_ptr(&x).cast::<()>()) {
            continue;
        }
        if let ExprNode::Function(f) = &x.node
            && (f.qualifier.is_empty() || is_builtin_qualifier(&f.qualifier, profile))
            && (is_generator_name(&f.name)
                || f.name.eq_ignore_ascii_case("json_tuple")
                || f.name.eq_ignore_ascii_case("stack"))
        {
            return true;
        }
        x.for_each_child(&mut |c| stack.push(Arc::clone(c)));
    }
    false
}

/// `e` with `builtin.` and `system.builtin.` dropped from its calls: Spark
/// prints a built-in by its bare name.
fn unqualify_builtins(e: &Arc<Expr>, profile: super::SparkProfile) -> Arc<Expr> {
    let Ok(out) = Arc::clone(e).transform_up::<Infallible>(&mut |mut x| {
        if matches!(&x.node, ExprNode::Function(f) if is_builtin_qualifier(&f.qualifier, profile))
            && let ExprNode::Function(f) = &mut Arc::make_mut(&mut x).node
        {
            f.qualifier.clear();
        }
        Ok(x)
    });
    out
}

fn generator_kind(name: &str) -> Option<(GeneratorKind, bool)> {
    GeneratorKind::of_name(name)
}

impl Resolver<'_> {
    /// Spark's `ExtractGenerator` runs before type checking: a select item
    /// with a generator inside another expression reports the nesting, not
    /// the type error the enclosing expression raised while binding.
    pub(super) fn nesting_before_typing(
        &self,
        item: &Arc<Expr>,
        err: AnalysisError,
    ) -> AnalysisError {
        // Consecutive aliases (`.alias("x").alias("y")`) wrap one expression.
        let mut inner = item;
        while let ExprNode::Alias { expr, .. } | ExprNode::MultiAlias { expr, .. } = &inner.node {
            inner = expr;
        }
        if !err
            .error
            .error_class()
            .name()
            .starts_with("DATATYPE_MISMATCH")
            || !holds_generator_call(inner, self.ctx.profile)
        {
            return err;
        }
        let zone = self.ctx.conf.session_zone;
        AnalysisError::new(
            UnsupportedGeneratorNestedInExpressions {
                expression: format!(
                    "\"{}\"",
                    pretty(&unqualify_builtins(inner, self.ctx.profile), zone)
                ),
            },
            inner.origin,
        )
    }

    /// Replaces the one top-level generator of `items` by its argument. A
    /// generator inside another expression is
    /// `UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS`; the generators other
    /// than the explode family, and several generators, are unsupported.
    pub(super) fn extract_generator(
        &mut self,
        origin: Origin,
        items: Vec<Bound>,
        alias: Vec<String>,
    ) -> Result<(Vec<Bound>, Option<ExtractedGenerator>), AnalysisError> {
        let zone = self.ctx.conf.session_zone;
        let mut found = None;
        for (i, b) in items.iter().enumerate() {
            let inner = match &b.expr.node {
                ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => expr,
                _ => &b.expr,
            };
            if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &inner.node
                && f.kind == crate::FunctionKind::Generator
            {
                if let Some(first) = found {
                    let shown = |i: usize| {
                        let e = match &items[i].expr.node {
                            ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => expr,
                            _ => &items[i].expr,
                        };
                        format!("\"{}\"", pretty(e, zone))
                    };
                    return Err(AnalysisError::new(
                        UnsupportedGeneratorMultiGenerator {
                            num: "2".to_owned(),
                            generators: format!("{}, {}", shown(first), shown(i)),
                        },
                        b.expr.origin,
                    ));
                }
                if let ExprNode::Resolved(ResolvedExpr::Function(g)) = &inner.node
                    && g.args.iter().any(super::ops::has_generator)
                {
                    return Err(AnalysisError::new(
                        UnsupportedGeneratorNestedInExpressions {
                            expression: format!("\"{}\"", pretty(inner, zone)),
                        },
                        b.expr.origin,
                    ));
                }
                found = Some(i);
            } else if super::ops::has_generator(inner) {
                return Err(AnalysisError::new(
                    UnsupportedGeneratorNestedInExpressions {
                        expression: format!("\"{}\"", pretty(inner, zone)),
                    },
                    b.expr.origin,
                ));
            }
        }
        let Some(index) = found else {
            return Ok((items, None));
        };
        // The generated columns are no lateral alias: another item reading
        // the generator's alias is unresolved, as in Spark.
        if let ExprNode::Resolved(ResolvedExpr::Alias { output, .. }) = &items[index].expr.node
            && let Some(user) = items
                .iter()
                .enumerate()
                .find(|(i, b)| *i != index && b.lateral.contains(&output.id))
                .map(|(_, b)| b)
        {
            return Err(AnalysisError::new(
                UnresolvedColumnWithoutSuggestion {
                    object_name: super::catalog::quoted(std::slice::from_ref(&output.name)),
                },
                user.expr.origin,
            ));
        }
        // The item's name is the generated one unless the user wrote an
        // alias (`select_items` names every item): only a written alias
        // renames the generated columns.
        let inner = match &items[index].expr.node {
            ExprNode::Resolved(ResolvedExpr::Alias { expr, .. }) => Arc::clone(expr),
            _ => Arc::clone(&items[index].expr),
        };
        let name = alias;
        let ExprNode::Resolved(ResolvedExpr::Function(call)) = &inner.node else {
            return Err(super::bind::unsupported("a generator", origin));
        };
        let (Some((kind, outer)), [arg]) = (generator_kind(call.id.name()), &call.args[..]) else {
            return Err(super::bind::unsupported(
                format!(
                    "the generator {} in an aggregate SELECT list",
                    call.id.name()
                ),
                items[index].expr.origin,
            ));
        };
        let (data_type, nullable) = super::subquery::typed(arg);
        let ty = super::exprs::arg_type(data_type.unwrap_or(DataType::Null), nullable);
        // Spark names the hidden column after the generator's child index:
        // the one argument of the explode family is child 0.
        let input = self.attr("_gen_input_0", &ty);
        let mut items = items;
        let replaced = Arc::new(
            Expr::new(ExprNode::Resolved(ResolvedExpr::Alias {
                expr: Arc::clone(arg),
                output: input.clone(),
            }))
            .with_origin(items[index].expr.origin),
        );
        items[index] = Bound {
            expr: replaced,
            ty,
            ..items[index].clone()
        };
        let extracted = ExtractedGenerator {
            index,
            kind,
            outer,
            input,
            name,
        };
        Ok((items, Some(extracted)))
    }

    /// The generator over the aggregate `agg`, and a projection restoring
    /// the select list's order with the generated columns where the
    /// generator stood.
    pub(super) fn generate_over_aggregate(
        &mut self,
        origin: Origin,
        agg: &Rel,
        g: &ExtractedGenerator,
    ) -> Result<Rel, AnalysisError> {
        let arg_expr = col_expr(&g.input, origin);
        let arg = Bound {
            ty: super::exprs::arg_type(g.input.data_type.clone(), g.input.nullable),
            expr: arg_expr,
            agg: None,
            win: None,
            outer: None,
            lateral: Vec::new(),
            shown: None,
        };
        let names = g.name.clone();
        let columns = self.generated_columns(origin, g.kind, g.outer, &arg, &names)?;
        let qual: Arc<[String]> = Arc::from(Vec::<String>::new());
        let carried: Vec<Attr> = agg
            .out
            .iter()
            .filter(|a| a.col.id != g.input.id)
            .cloned()
            .collect();
        let generated: Vec<Attr> = columns
            .iter()
            .map(|col| Attr {
                col: col.clone(),
                qual: Arc::clone(&qual),
                source: None,
                duplicate: false,
            })
            .collect();
        let mut out = carried;
        out.extend(generated.iter().cloned());
        let node = PlanNode::Generate {
            input: Arc::clone(&agg.plan),
            kind: g.kind,
            outer: g.outer,
            arg: col_expr(&g.input, origin),
            output: columns,
            names: Vec::new(),
            qualifier: None,
        };
        let mut generate = self.make(origin, node, out, &[agg]);
        // A grouping column the select list leaves out (`ORDER BY k`) comes
        // back through the aggregate below.
        generate.widen = Some(Arc::new(Widen::Through { child: agg.clone() }));
        // Select-list order: the aggregate's outputs, the generated
        // columns in the place of the argument.
        let mut exprs = Vec::new();
        let mut order = Vec::new();
        for (i, a) in agg.out.iter().enumerate() {
            if i == g.index {
                for a in &generated {
                    exprs.push(col_expr(&a.col, origin));
                    order.push(a.clone());
                }
            } else {
                exprs.push(col_expr(&a.col, origin));
                order.push(a.clone());
            }
        }
        let mut out = self.projection(origin, &generate, exprs, order);
        out.generated_from = Some(Arc::new(GeneratedFrom {
            agg: agg.clone(),
            generator: g.clone(),
        }));
        Ok(out)
    }
}

impl Resolver<'_> {
    /// Whether a `Generate` node sits between `plan` and the aggregate it
    /// sorts: the search stops at the first aggregate, so a generator in
    /// that aggregate's input does not count.
    pub(super) fn holds_generator(plan: &Arc<LogicalPlan>) -> bool {
        let mut seen = HashSet::new();
        let mut stack = vec![Arc::clone(plan)];
        while let Some(p) = stack.pop() {
            if !seen.insert(Arc::as_ptr(&p) as usize) {
                continue;
            }
            if matches!(p.node, PlanNode::Generate { .. }) {
                return true;
            }
            if matches!(p.node, PlanNode::Aggregate { .. }) {
                continue;
            }
            p.for_each_child(&mut |c| stack.push(Arc::clone(c)));
        }
        false
    }

    /// A `HAVING` over an aggregate with a generator in the select list and
    /// windows: the generator runs above the windows, and the `HAVING`
    /// still filters below them (Spark 4.3; 4.2 filtered the generated rows
    /// after the windows). `None` when `c` is not such a relation.
    pub(super) fn having_below_generated(
        &mut self,
        p: &crate::LogicalPlan,
        c: &Rel,
        predicate: &Arc<Expr>,
        env: &Arc<super::resolve::Env>,
    ) -> Result<Option<Rel>, AnalysisError> {
        if p.origin.sql.is_some()
            && let Some(from) = c.generated_from.clone()
            && let Some(info) = from.agg.agg.clone()
            && info.has_windows()
            && info.having.is_none()
        {
            let below = self.having_below_windows(p, &info, predicate, env)?;
            return self
                .generate_over_aggregate(p.origin, &below, &from.generator)
                .map(Some);
        }
        Ok(None)
    }
}

/// Whether `e` is the star lowering leaves where a select-list generator stood.
fn is_generator_slot(e: &Arc<Expr>) -> bool {
    matches!(&e.node, ExprNode::Star(st)
        if st.qualifier.first().is_some_and(|q| q.starts_with("__krishiv_generate_")))
}
