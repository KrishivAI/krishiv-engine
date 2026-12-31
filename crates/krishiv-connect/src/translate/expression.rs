// SPDX-License-Identifier: Apache-2.0
//! Connect expressions to IR expressions, after Spark's
//! `SparkConnectPlanner.transformExpression`.
//!
//! Supported: literals, attributes (with their `plan_id`), functions and
//! operators (canonical names), `Alias`, `Cast`, `*`, field, element and key
//! access (`UnresolvedExtractValue`), and sort orders in `Sort`. SQL strings (`selectExpr`, `where("...")`, `expr()`) need the
//! lowering of the SQL parser's syntax tree into the IR, which comes with the
//! analyzer (P2-T071a): until then they fail with
//! `KRISHIV_UNSUPPORTED_FEATURE`.

use std::sync::Arc;

use crate::extension::{Extension, Slot, resolve};
use krishiv_common::error::KrishivError;
use krishiv_plan::{
    Builtin, CastMode, ColumnRef, Expr, ExprNode, FrameBound, FrameUnits, FunctionCall, Literal,
    NullOrdering, PlanId, SortDirection, SortOrder, Star, WindowExpr, WindowSpec, WindowSpecRef,
};
use krishiv_types::DataType;

use super::errors::{
    expression_not_set, field_empty, invalid_enum, not_set, unsupported_field, unsupported_variant,
};
use super::literal::literal;
use super::names::{parse_attribute_name, parse_multipart_identifier};
use super::types::data_type;
use super::{Result, Translator};
use crate::proto::v4_3::Expression;
use crate::proto::v4_3::expression::{
    self, ExprType, cast::CastToType, cast::EvalMode, sort_order::NullOrdering as ProtoNulls,
    sort_order::SortDirection as ProtoDirection,
};

impl Translator<'_> {
    /// Translates an expression.
    pub(crate) fn expression(&mut self, e: &Expression) -> Result<Arc<Expr>> {
        self.count()?;
        // A leaf has nothing below it to recurse into, so it needs no thread
        // past the inline depth; it still is a level of the IR.
        if matches!(
            e.expr_type,
            None | Some(
                ExprType::Literal(_)
                    | ExprType::UnresolvedAttribute(_)
                    | ExprType::UnresolvedStar(_)
            )
        ) {
            if self.depth >= krishiv_plan::MAX_DEPTH {
                return Err(krishiv_common::error::FailedToParseTooComplex {}.into());
            }
            return self.expression_inner(e);
        }
        self.nested(|t| t.expression_inner(e))
    }

    /// Translates a required (`Option`al in the proto) expression.
    pub(crate) fn required_expression(&mut self, e: Option<&Expression>) -> Result<Arc<Expr>> {
        self.expression(e.ok_or_else(expression_not_set)?)
    }

    fn expression_inner(&mut self, e: &Expression) -> Result<Arc<Expr>> {
        let Some(kind) = &e.expr_type else {
            return Err(expression_not_set());
        };
        let node = match kind {
            ExprType::Literal(l) => ExprNode::Literal(literal(l)?),
            ExprType::UnresolvedAttribute(a) => {
                let name = parse_attribute_name(&a.unparsed_identifier)?;
                // The analyzer binds a lambda body's names without a plan id to the lambda's
                // parameters first (a one-part name, or the first part of `x.field`), so a
                // captured column of that name would read the parameter instead: refused rather
                // than answered wrongly (Spark resolves it against the plan).
                if a.plan_id.is_none() && names_lambda_param(&self.lambda_params, &name) {
                    return Err(lambda_capture());
                }
                ExprNode::Column(ColumnRef {
                    name,
                    plan_id: a.plan_id.map(PlanId),
                    by_identifier: false,
                    metadata: a.is_metadata_column == Some(true),
                })
            }
            ExprType::UnresolvedFunction(f) => self.function(f)?,
            ExprType::LambdaFunction(l) => {
                // `F.transform(col, lambda x: ...)`: the client names the variables and the body
                // reads them as `UnresolvedNamedLambdaVariable`, which are plain names to the
                // analyzer's lambda binding, as the SQL front end's lambdas are.
                if !(1..=3).contains(&l.arguments.len()) {
                    return Err(
                        krishiv_common::error::ConnectInvalidPlanLambdaFunctionArgumentCountInvalid {
                            got: l.arguments.len().to_string(),
                        }
                        .into(),
                    );
                }
                let mut params = Vec::with_capacity(l.arguments.len());
                for a in &l.arguments {
                    let [name] = a.name_parts.as_slice() else {
                        return Err(if a.name_parts.is_empty() {
                            krishiv_common::error::ConnectInvalidPlanUnresolvedNamedLambdaVariableRequiresNamePart {}
                                .into()
                        } else {
                            super::errors::unsupported("a lambda parameter with a qualified name")
                        });
                    };
                    params.push(name.clone());
                }
                let outer = self.lambda_params.len();
                self.lambda_params.extend(params.iter().cloned());
                let body = self.required_expression(l.function.as_deref());
                self.lambda_params.truncate(outer);
                let body = body?;
                return Ok(Arc::new(Expr::lambda(params, (*body).clone())));
            }
            ExprType::UnresolvedNamedLambdaVariable(v) => {
                if v.name_parts.is_empty() {
                    return Err(
                        krishiv_common::error::ConnectInvalidPlanUnresolvedNamedLambdaVariableRequiresNamePart {}
                            .into(),
                    );
                }
                ExprNode::Column(ColumnRef {
                    name: v.name_parts.clone(),
                    plan_id: None,
                    by_identifier: false,
                    metadata: false,
                })
            }
            ExprType::CallFunction(c) => self.call_function(c)?,
            ExprType::Window(w) => self.window(w)?,
            ExprType::CommonInlineUserDefinedFunction(f) => self.inline_udf(f)?,
            ExprType::NamedArgumentExpression(_) => {
                // Only as an argument of a function call (`call_args`); Spark's analyzer
                // refuses it anywhere else.
                return Err(unsupported_field(
                    "Expression.NamedArgumentExpression",
                    "key",
                    "named arguments outside a function call's arguments",
                ));
            }
            ExprType::UnresolvedStar(s) => ExprNode::Star(star(s)?),
            ExprType::ExpressionString(x) => {
                // `expr()` and `selectExpr`: the SQL expression parser and lowering the session's
                // own `select_expr` uses, with the session's parser options, eagerly (Spark's
                // `parser.parseExpression` at translation). Spans index no registered source, as
                // for the DataFrame API.
                let parsed = krishiv_sql::parse_and_lower_named_expression(
                    &self.conf.variables.apply(&x.expression)?,
                    &self.conf.parser,
                    krishiv_plan::SourceId(u32::MAX),
                )
                .map_err(|e| e.error)?;
                if !self.lambda_params.is_empty()
                    && captures_lambda_param(&self.lambda_params, &parsed)
                {
                    return Err(lambda_capture());
                }
                return Ok(parsed);
            }
            ExprType::Alias(a) => {
                let expr = self.required_expression(a.expr.as_deref())?;
                match a.name.as_slice() {
                    [] => return Err(field_empty("name", "spark.connect.Expression.Alias")),
                    [name] => ExprNode::Alias {
                        expr: with_metadata(expr, a.metadata.as_deref())?,
                        name: name.clone(),
                    },
                    // Spark refuses the field when it is set, also with empty text.
                    _ if a.metadata.is_some() => {
                        return Err(krishiv_common::error::ConnectInvalidPlanAliasWithMultipleIdentifiersAndMetadata {}.into());
                    }
                    names => ExprNode::MultiAlias {
                        expr,
                        names: names.to_vec(),
                    },
                }
            }
            ExprType::Cast(c) => {
                let to = match &c.cast_to_type {
                    Some(CastToType::Type(t)) => data_type(t)?.refuse_collations()?,
                    Some(CastToType::TypeStr(s)) => {
                        super::schema::parse_user_type(s, &self.conf.parser)?.refuse_collations()?
                    }
                    None => {
                        return Err(not_set(
                            "spark.connect.Expression.Cast",
                            "CAST_TO_TYPE_NOT_SET",
                        ));
                    }
                };
                let mode = match EvalMode::try_from(c.eval_mode) {
                    Ok(EvalMode::Legacy) => CastMode::Legacy,
                    Ok(EvalMode::Ansi) => CastMode::Ansi,
                    Ok(EvalMode::Try) => CastMode::Try,
                    Ok(EvalMode::Unspecified) | Err(_) => CastMode::Default,
                };
                ExprNode::Cast {
                    expr: self.required_expression(c.expr.as_deref())?,
                    to,
                    mode,
                }
            }
            // `col["k"]`, `getItem`, `getField`: the call SQL lowering writes for `base[index]`,
            // so the analyzer picks a struct field, array element or map value by the child's type.
            ExprType::UnresolvedExtractValue(x) => ExprNode::Function(FunctionCall {
                sql_operator: Some("unresolvedextractvalue".to_owned()),
                name: "__subscript".to_owned(),
                qualifier: Vec::new(),
                arg_names: Vec::new(),
                args: vec![
                    self.required_expression(x.child.as_deref())?,
                    self.required_expression(x.extraction.as_deref())?,
                ],
                distinct: false,
                filter: None,
                within_group: Vec::new(),
            }),
            // `withField` (with a value) and `dropFields` (without), one field per message.
            ExprType::UpdateFields(u) => {
                let base = self.required_expression(u.struct_expression.as_deref())?;
                let base = (*base).clone();
                // Spark's `UpdateFields.nameParts`: an empty name is a field named "".
                let parts = if u.field_name.is_empty() {
                    vec![String::new()]
                } else {
                    parse_multipart_identifier(&u.field_name)?
                };
                return Ok(Arc::new(match u.value_expression.as_deref() {
                    Some(value) => base.with_field(&parts, (*self.expression(value)?).clone()),
                    None => base.drop_field(&parts),
                }));
            }
            ExprType::Extension(any) => match resolve(any, Slot::Expression)? {
                Extension::Echo(echo) => ExprNode::Literal(Literal::String(echo.message)),
                // Registered for the command slot only: `resolve` has refused it here.
                Extension::PersistPythonFunction(_) => {
                    return Err(super::errors::unsupported(
                        "the PersistPythonFunction extension in an expression",
                    ));
                }
            },
            other => {
                return Err(unsupported_variant(
                    "spark.connect.Expression",
                    other.variant(),
                ));
            }
        };
        Ok(Arc::new(Expr::new(node)))
    }

    /// A function call. Operators take their canonical name (see
    /// [`krishiv_plan::function`]): `=` is `==`, and `!=` and `<>` are
    /// `not(==(..))`; any other function keeps the name it was sent under.
    fn function(&mut self, f: &expression::UnresolvedFunction) -> Result<ExprNode> {
        if f.is_user_defined_function {
            return Err(unsupported_field(
                "Expression.UnresolvedFunction",
                "is_user_defined_function",
                "calls of functions by qualified name",
            ));
        }
        if f.is_internal == Some(true) {
            return Err(unsupported_field(
                "Expression.UnresolvedFunction",
                "is_internal",
                "calls of internal functions",
            ));
        }
        let (mut args, arg_names) = self.call_args(&f.arguments)?;
        // Spark's auxiliary constructors, as the SQL lowering writes them: `lag(x)` is
        // `lag(x, 1, NULL)` and `lag(x, n)` is `lag(x, n, NULL)` (PySpark leaves out a `None`
        // default), so names and the analyzer see all three arguments.
        if matches!(
            f.function_name.to_ascii_lowercase().as_str(),
            "lag" | "lead"
        ) && arg_names.is_empty()
            && matches!(args.len(), 1 | 2)
        {
            let fill = [Literal::Integer(1), Literal::Null(None)];
            for v in fill.into_iter().skip(args.len() - 1) {
                args.push(Arc::new(Expr::new(ExprNode::Literal(v))));
            }
        }
        // Spark 3.5's planner reads a JSON schema for `from_json` from a client, which its SQL
        // does not (`SparkConnectPlanner` v3.5.9); later releases read it in SQL too.
        if self.conf.parser.spark_3_5_grammar
            && f.function_name.eq_ignore_ascii_case("from_json")
            && let Some(schema) = args.get_mut(1)
            && let ExprNode::Literal(Literal::String(text)) = &schema.node
            && let Ok(parsed) = DataType::from_json(text)
        {
            *schema = Arc::new(Expr::new(ExprNode::Literal(Literal::String(parsed.sql()))));
        }
        let call = |name: &str, args: Vec<Arc<Expr>>, distinct: bool| FunctionCall {
            sql_operator: None,
            name: name.to_owned(),
            qualifier: Vec::new(),
            arg_names: arg_names.clone(),
            args,
            distinct,
            filter: None,
            within_group: Vec::new(),
        };
        let name = f.function_name.as_str();
        Ok(match name {
            "=" | "==" => ExprNode::Function(call(Builtin::Eq.name(), args, f.is_distinct)),
            "!=" | "<>" => {
                let equal = Expr::new(ExprNode::Function(call(Builtin::Eq.name(), args, false)));
                // `not` has one argument, so it carries none of the call's argument names.
                let mut not = call(Builtin::Not.name(), vec![Arc::new(equal)], f.is_distinct);
                not.arg_names = Vec::new();
                ExprNode::Function(not)
            }
            // `F.collate(col, "name")` / `Column.collate`: the function form of `expr COLLATE name`.
            // Named arguments keep the call ordinary, so the analyzer can reject them.
            _ if arg_names.is_empty()
                && let Some(collate) = collate_call(name, f.is_distinct, &args)? =>
            {
                collate
            }
            _ => {
                // `F.product` and `agg({"x": "product"})`: SQL has no such function, so the DataFrame call
                // takes the internal registry name (printed as `product`).
                let canonical = if name.eq_ignore_ascii_case("product") && args.len() == 1 {
                    "__product".to_owned()
                } else {
                    Builtin::from_name(name)
                        .map_or_else(|| name.to_owned(), |b| b.name().to_owned())
                };
                ExprNode::Function(call(&canonical, args, f.is_distinct))
            }
        })
    }

    /// `CallFunction`: Spark's `UnresolvedFunction(parseMultipartIdentifier(name), args, false)`.
    /// The last part of the name is the function, the parts before it its qualifier.
    fn call_function(&mut self, c: &crate::proto::v4_3::CallFunction) -> Result<ExprNode> {
        let mut parts = parse_multipart_identifier(&c.function_name)?;
        let name = parts.pop().unwrap_or_default();
        let (args, arg_names) = self.call_args(&c.arguments)?;
        if parts.is_empty() && arg_names.is_empty() {
            // An unqualified call of an operator or `collate` lowers as the unresolved-function form does.
            let plain = |name: &str, args: Vec<Arc<Expr>>| FunctionCall {
                sql_operator: None,
                name: name.to_owned(),
                qualifier: Vec::new(),
                arg_names: Vec::new(),
                args,
                distinct: false,
                filter: None,
                within_group: Vec::new(),
            };
            match name.as_str() {
                "=" | "==" => return Ok(ExprNode::Function(plain(Builtin::Eq.name(), args))),
                "!=" | "<>" => {
                    let equal = Expr::new(ExprNode::Function(plain(Builtin::Eq.name(), args)));
                    return Ok(ExprNode::Function(plain(
                        Builtin::Not.name(),
                        vec![Arc::new(equal)],
                    )));
                }
                _ => {
                    if let Some(collate) = collate_call(&name, false, &args)? {
                        return Ok(collate);
                    }
                }
            }
        }
        Ok(ExprNode::Function(FunctionCall {
            sql_operator: None,
            name,
            qualifier: parts,
            arg_names,
            args,
            distinct: false,
            filter: None,
            within_group: Vec::new(),
        }))
    }

    /// `CommonInlineUserDefinedFunction`: Spark's `transformPythonFuncExpression`. The Python UDF's call
    /// is the function the host names for it, over the translated arguments (`udf`).
    fn inline_udf(
        &mut self,
        f: &crate::proto::v4_3::CommonInlineUserDefinedFunction,
    ) -> Result<ExprNode> {
        let udf = super::python_udf(f, &self.conf.parser)?;
        let (args, arg_names) = self.call_args(&f.arguments)?;
        let name = self.inline_python_udf(&udf)?;
        Ok(ExprNode::Function(FunctionCall {
            sql_operator: None,
            name: name.name,
            qualifier: name.qualifier,
            arg_names,
            args,
            distinct: false,
            filter: None,
            within_group: Vec::new(),
        }))
    }

    /// The arguments of a call and their parameter names: a `NamedArgumentExpression` is
    /// `name => value`. The names are empty when every argument is positional.
    fn call_args(&mut self, arguments: &[Expression]) -> Result<CallArgs> {
        let mut args = Vec::with_capacity(arguments.len());
        let mut names = Vec::with_capacity(arguments.len());
        for a in arguments {
            if let Some(ExprType::NamedArgumentExpression(n)) = &a.expr_type {
                args.push(self.required_expression(n.value.as_deref())?);
                names.push(Some(n.key.clone()));
            } else {
                args.push(self.expression(a)?);
                names.push(None);
            }
        }
        if names.iter().all(Option::is_none) {
            names.clear();
        }
        Ok((args, names))
    }

    /// `function OVER (PARTITION BY .. ORDER BY .. frame)`, after Spark's `transformWindowExpression`. An absent
    /// frame is Spark's unspecified one (the analyzer gives the function's own or the default); a bound
    /// that is `unbounded` is `UNBOUNDED PRECEDING` below and `UNBOUNDED FOLLOWING` above.
    fn window(&mut self, w: &expression::Window) -> Result<ExprNode> {
        use expression::window::{
            WindowFrame, window_frame::FrameType, window_frame::frame_boundary::Boundary,
        };
        let function = self.required_expression(w.window_function.as_deref())?;
        let mut partition_by = Vec::with_capacity(w.partition_spec.len());
        for e in &w.partition_spec {
            partition_by.push(self.expression(e)?);
        }
        let mut order_by = Vec::with_capacity(w.order_spec.len());
        for o in &w.order_spec {
            order_by.push(self.sort_order(o)?);
        }
        let frame = match w.frame_spec.as_deref() {
            None => None,
            Some(WindowFrame {
                frame_type,
                lower,
                upper,
            }) => {
                let units = match FrameType::try_from(*frame_type) {
                    Ok(FrameType::Row) => FrameUnits::Rows,
                    Ok(FrameType::Range) => FrameUnits::Range,
                    _ => {
                        return Err(invalid_enum(
                            "spark.connect.Expression.Window.WindowFrame.FrameType",
                            "FRAME_TYPE_UNDEFINED",
                            *frame_type,
                        ));
                    }
                };
                let mut bound = |b: Option<&expression::window::window_frame::FrameBoundary>,
                                 side: &str,
                                 unbounded: FrameBound|
                 -> Result<FrameBound> {
                    match b.and_then(|b| b.boundary.as_ref()) {
                        Some(Boundary::CurrentRow(true)) => Ok(FrameBound::CurrentRow),
                        Some(Boundary::Unbounded(true)) => Ok(unbounded),
                        Some(Boundary::Value(e)) => Ok(FrameBound::Offset(self.expression(e)?)),
                        _ => Err(not_set(
                            "spark.connect.Expression.Window.WindowFrame.FrameBoundary",
                            &format!("{side}_BOUNDARY_NOT_SET"),
                        )),
                    }
                };
                Some(krishiv_plan::WindowFrame {
                    units,
                    lower: bound(lower.as_deref(), "LOWER", FrameBound::UnboundedPreceding)?,
                    upper: bound(upper.as_deref(), "UPPER", FrameBound::UnboundedFollowing)?,
                })
            }
        };
        Ok(ExprNode::Window(WindowExpr {
            function,
            window: WindowSpecRef::Spec(WindowSpec {
                partition_by,
                order_by,
                frame,
            }),
        }))
    }

    /// A sort key. As in Spark, anything but `SORT_DIRECTION_ASCENDING` is
    /// descending and anything but `SORT_NULLS_FIRST` is nulls last, so a
    /// key that leaves them unspecified sorts `DESC NULLS LAST`.
    pub(crate) fn sort_order(&mut self, o: &expression::SortOrder) -> Result<SortOrder> {
        let direction = match ProtoDirection::try_from(o.direction) {
            Ok(ProtoDirection::Ascending) => SortDirection::Ascending,
            _ => SortDirection::Descending,
        };
        let nulls = match ProtoNulls::try_from(o.null_ordering) {
            Ok(ProtoNulls::SortNullsFirst) => NullOrdering::NullsFirst,
            _ => NullOrdering::NullsLast,
        };
        Ok(SortOrder {
            expr: self.required_expression(o.child.as_deref())?,
            direction,
            nulls,
        })
    }
}

/// The arguments of a call and the parameter name of each (empty when all are positional).
type CallArgs = (Vec<Arc<Expr>>, Vec<Option<String>>);

/// `value` with an alias's `metadata` (a JSON object). Unset or empty JSON text adds none, so the
/// column keeps what it inherits.
pub(super) fn with_metadata(value: Arc<Expr>, metadata: Option<&str>) -> Result<Arc<Expr>> {
    let Some(json) = metadata.filter(|m| !m.is_empty()) else {
        return Ok(value);
    };
    let origin = value.origin;
    let metadata = krishiv_types::parse_metadata(json)?;
    let node = ExprNode::WithMetadata {
        expr: value,
        metadata,
    };
    Ok(Arc::new(Expr::new(node).with_origin(origin)))
}

/// `*`, `t.*` (the target ends in `.*`) or the star of one DataFrame
/// (`plan_id`); not both, as in Spark.
fn star(s: &expression::UnresolvedStar) -> Result<Star> {
    match (&s.unparsed_target, s.plan_id) {
        (None, plan_id) => Ok(Star {
            regex: None,
            replace: Vec::new(),
            position: None,
            qualifier: Vec::new(),
            except: Vec::new(),
            plan_id: plan_id.map(PlanId),
        }),
        (Some(target), None) => {
            let Some(path) = target.strip_suffix(".*") else {
                return Err(KrishivError::from(
                    krishiv_common::error::ConnectInvalidPlanUnresolvedStarTargetInvalid {
                        target: target.clone(),
                    },
                ));
            };
            Ok(Star {
                regex: None,
                replace: Vec::new(),
                position: None,
                qualifier: parse_attribute_name(path)?,
                except: Vec::new(),
                plan_id: None,
            })
        }
        (Some(_), Some(_)) => Err(KrishivError::from(
            krishiv_common::error::ConnectInvalidPlanUnresolvedStarWithBothTargetAndPlanId {},
        )),
    }
}

#[cfg(test)]
mod tests;

/// `collate(value, 'name')` as the `expr COLLATE name` node, for an unqualified call of two arguments
/// whose second is a string literal (`F.collate`, `Column.collate`, `call_function("collate", ...)`).
fn collate_call(name: &str, distinct: bool, args: &[Arc<Expr>]) -> Result<Option<ExprNode>> {
    if !name.eq_ignore_ascii_case("collate") || distinct {
        return Ok(None);
    }
    let [value, collation] = args else {
        return Ok(None);
    };
    let ExprNode::Literal(Literal::String(text)) = &collation.node else {
        return Ok(None);
    };
    Ok(Some(ExprNode::Collate {
        expr: Arc::clone(value),
        collation: krishiv_types::Collation::parse(text)?,
        name: text.clone(),
    }))
}

/// Whether a column reference `name` (without a plan id) would be bound to one of the lambda parameters
/// `params`: the analyzer matches the name, or the first part of a longer one, ignoring case unless the
/// session is case sensitive (an extra refusal there is safe).
fn names_lambda_param(params: &[String], name: &[String]) -> bool {
    name.first()
        .is_some_and(|first| params.iter().any(|p| p.eq_ignore_ascii_case(first)))
}

/// Whether `e` holds a column reference without a plan id that [`names_lambda_param`] says the analyzer
/// would bind to a lambda parameter.
fn captures_lambda_param(params: &[String], e: &Arc<Expr>) -> bool {
    if let ExprNode::Column(c) = &e.node
        && c.plan_id.is_none()
        && names_lambda_param(params, &c.name)
    {
        return true;
    }
    // A nested lambda's own parameters shadow outer names of the same spelling (exact match: a
    // case-insensitive one could hide a real capture in a case-sensitive session).
    if let ExprNode::Lambda { params: inner, .. } = &e.node {
        let outer: Vec<String> = params
            .iter()
            .filter(|p| !inner.iter().any(|i| i.name == **p))
            .cloned()
            .collect();
        let mut found = false;
        e.for_each_child(&mut |child| found = found || captures_lambda_param(&outer, child));
        return found;
    }
    let mut found = false;
    e.for_each_child(&mut |child| found = found || captures_lambda_param(params, child));
    found
}

/// The refusal of a captured column named as a lambda parameter.
fn lambda_capture() -> KrishivError {
    super::errors::unsupported("a column in a lambda body named as a lambda parameter")
}
