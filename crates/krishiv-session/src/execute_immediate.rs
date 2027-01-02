// SPDX-License-Identifier: Apache-2.0
//! `EXECUTE IMMEDIATE query [INTO v, ...] [USING arg [AS name], ...]`.
//!
//! The statement text and every argument are evaluated first, in the
//! session, as a variable default is. The arguments are literals or
//! variables (a subquery is refused); each parameter marker in the text is
//! replaced by the literal bound to it, and the result runs through the
//! ordinary pipeline, so it is parsed, authorized and executed exactly like
//! the same statement typed by the user.

use std::collections::{BTreeSet, HashMap};

use arrow_array::RecordBatch;
use krishiv_common::error::{
    AllParametersMustBeNamed, AssignmentArityMismatch, DuplicateAssignments, ErrorQueryContext,
    ExecImmediateDuplicateArgumentAliases, InvalidExprTypeForQueryExecuteImmediate,
    InvalidQueryMixedQueryParameters, InvalidSqlArg, InvalidStatementForExecuteInto, KrishivError,
    KrishivUnsupportedFeature, NestedExecuteImmediate, NullQueryStringExecuteImmediate,
    RowSubqueryTooManyRows, UnboundSqlParameter, UnsupportedExprForParameter,
};
use krishiv_common::redact::RedactedSql;
use krishiv_plan::analyzer::{AnalysisError, SqlFrontend, VariableValue};
use krishiv_plan::{Expr as IrExpr, ExprNode, Literal, Plan, SourceId, SqlArgs, TypedLiteralKind};
use krishiv_sql::ast::{
    BinaryOp, ExecuteImmediate, Expr, ExprKind, Literal as AstLiteral, ObjectName, SetQuantifier,
    Statement, UnaryOp,
};
use krishiv_sql::{Frontend, ParserOptions};
use krishiv_types::DataType;

#[cfg(feature = "unstable-ir")]
use crate::column::Column;
use crate::command::{arrow_field_value, padded_select};
use crate::dataframe::DataFrame;
use crate::session::{Session, sql_context};
use crate::variables::{StoredVariable, quote_normalized, variable_key};
use krishiv_plan::analyzer::SparkProfile;

/// How many `EXECUTE IMMEDIATE` statements may run inside one another: the
/// text of a statement may itself be an `EXECUTE IMMEDIATE`, once.
const MAX_NESTING: usize = 1;

/// The most bytes of SQL text one argument, or a statement with its arguments bound, may take.
/// A constructor may share a child, so its text can be exponentially larger than its plan.
const MAX_BOUND_BYTES: usize = 64 << 20;

fn too_large() -> KrishivError {
    KrishivUnsupportedFeature {
        feature: format!("parameter values taking more than {MAX_BOUND_BYTES} bytes of SQL text"),
    }
    .into()
}

/// One evaluated `USING` argument.
struct Argument {
    /// The name it binds: its alias, or the variable it reads.
    name: Option<String>,
    /// Whether `name` is an alias written with `AS`.
    explicit: bool,
    /// Its value as SQL text.
    sql: String,
    /// How an error names it.
    shown: String,
}

impl Session {
    /// Runs `EXECUTE IMMEDIATE`; `depth` counts the enclosing ones.
    pub(crate) async fn exec_execute_immediate(
        &self,
        e: &ExecuteImmediate,
        original: &str,
        text: &RedactedSql,
        depth: usize,
    ) -> Result<DataFrame, KrishivError> {
        let frame = self.immediate_frame(e, original, text, depth).await?;
        if e.into.is_empty() {
            return Ok(frame);
        }
        self.assign_into(e, &frame, text).await
    }

    /// Everything of `EXECUTE IMMEDIATE` but the `INTO` assignment: the statement, bound and run;
    /// its frame.
    pub(crate) async fn immediate_frame(
        &self,
        e: &ExecuteImmediate,
        original: &str,
        text: &RedactedSql,
        depth: usize,
    ) -> Result<DataFrame, KrishivError> {
        let slice = |x: &Expr| original.get(x.span.start..x.span.end).unwrap_or_default();
        let env0 = self.query_env();
        let case_sensitive = env0.analysis.conf.case_sensitive;
        let escaped = env0.parser.escaped_string_literals;

        let spark_4_0 = self.state.profile < SparkProfile::V4_1;
        if spark_4_0 {
            // Spark 4.0 resolves the arguments first, as session variables only.
            for a in &e.using {
                self.spark_4_0_argument(&a.value, original, text)?;
            }
        }
        refuse_subquery(&e.query)?;
        let query_sql = padded_select("SELECT ", slice(&e.query), e.query.span.start, "");
        let (data_type, value) = self
            .eval_variable_value(&query_sql, text, e.span, e.query.span)
            .await?;
        let statement_text = match value {
            Literal::String(s) => s,
            Literal::Null(_) if matches!(data_type, DataType::String | DataType::Null) => {
                let written = slice(&e.query).trim();
                return Err(NullQueryStringExecuteImmediate {
                    var_name: if written.starts_with('`') {
                        written.to_owned()
                    } else {
                        format!("`{written}`")
                    },
                }
                .into());
            }
            _ => {
                return Err(InvalidExprTypeForQueryExecuteImmediate {
                    expr_type: format!("\"{}\"", data_type.sql()),
                }
                .into());
            }
        };

        let mut args = Vec::with_capacity(e.using.len());
        for a in &e.using {
            refuse_subquery(&a.value)?;
            let sql = padded_select("SELECT ", slice(&a.value), a.value.span.start, "");
            let (_, value) = self.eval_variable(&sql, text, e.span, a.value.span).await?;
            let name = match (&a.alias, &a.value.kind) {
                (Some(alias), _) => Some(alias.value.clone()),
                (None, ExprKind::Column(parts)) if parts.len() == 1 => {
                    parts.first().map(|p| p.value.clone())
                }
                (None, _) => None,
            };
            args.push(Argument {
                explicit: a.alias.is_some(),
                name,
                sql: render_value(&value, escaped)?,
                shown: shown_expression(slice(&a.value)),
            });
        }
        duplicate_aliases(&args, case_sensitive)?;

        let bound = bind(
            &statement_text,
            &args,
            case_sensitive,
            env0.parser.double_quoted_identifiers,
        )?;
        // The text of a dynamic statement does not see a running script's locals.
        let substituted = self
            .with_locals(Vec::new())
            .substitute_identifier_clauses(&bound, &env0.parser)
            .await?;
        let (identifier_spans, identifier_written) = (substituted.spans, substituted.written);
        let bound = substituted.text.into_owned();
        let inner_text = krishiv_sql::redact_sql(&bound);
        let env = self.query_env();
        let statement = krishiv_sql::parse_statement(&bound, &env.parser)
            .map_err(|err| sql_context(err.error, &inner_text, err.span.start, err.span.end))?;
        if matches!(statement, Statement::Script(_)) {
            let shown = krishiv_sql::redact_sql(&statement_text);
            return Err(krishiv_common::error::SqlScriptInExecuteImmediate {
                sql_string: shown.fragment(0..statement_text.len()).to_owned(),
            }
            .into());
        }
        if !e.into.is_empty() && !matches!(statement, Statement::Query(_)) {
            // Spark shows the statement as the user wrote it; text reaches errors redacted.
            let shown = krishiv_sql::redact_sql(&statement_text);
            return Err(InvalidStatementForExecuteInto {
                sql_string: shown.fragment(0..statement_text.len()).to_owned(),
            }
            .into());
        }
        let frame = match statement {
            Statement::ExecuteImmediate(inner) => {
                if spark_4_0 || depth >= MAX_NESTING {
                    let shown = krishiv_sql::redact_sql(&statement_text);
                    let shown = shown.fragment(0..statement_text.len());
                    // Spark 4.0 allows no nesting and shows the statement as `toSQLStmt` does.
                    return Err(NestedExecuteImmediate {
                        sql_string: if spark_4_0 {
                            shown.to_uppercase()
                        } else {
                            shown.to_owned()
                        },
                    }
                    .into());
                }
                // Its text and its arguments are the dynamic statement's: no running script's locals.
                let plain = self.with_locals(Vec::new());
                Box::pin(plain.exec_execute_immediate(&inner, &bound, &inner_text, depth + 1))
                    .await?
            }
            statement => {
                let class = self.statement_class(&statement, &env);
                // The text of the statement does not see a running script's locals (Spark's
                // `EXECUTE IMMEDIATE` runs it apart from the script); its arguments did.
                let plain = self.with_locals(Vec::new());
                let fixed = plain.fixed_for(&statement);
                let session = fixed.as_ref().unwrap_or(&plain);
                let mut env = session.query_env();
                env.identifier_spans = identifier_spans.into();
                env.identifier_written = identifier_written.into();
                // `system.queries` records the statement under its text and class (P3-T063 N3).
                env.statement_class = Some(class.name());
                session.authorize_statement(&statement, class, &env).await?;
                let frame = session
                    .run_statement(statement, env, &bound, &inner_text)
                    .await?;
                if fixed.is_some() {
                    plain.hand_back(frame)
                } else {
                    frame
                }
            }
        };
        Ok(frame)
    }

    /// Spark 4.0's check of one `USING` argument (`SubstituteExecuteImmediate.resolveArguments`):
    /// a name is a session variable or `UNRESOLVED_VARIABLE`; any other expression that does not
    /// resolve alone (it reads a name or a subquery) is `UNSUPPORTED_EXPR_FOR_PARAMETER`.
    fn spark_4_0_argument(
        &self,
        value: &Expr,
        original: &str,
        text: &RedactedSql,
    ) -> Result<(), KrishivError> {
        if let ExprKind::Column(parts) = &value.kind {
            let name = ObjectName {
                parts: parts.clone(),
                span: value.span,
            };
            let known = variable_key(&name).is_some_and(|k| self.state.variables.get(&k).is_some());
            if known {
                return Ok(());
            }
            return Err(crate::command::unresolved_variable(
                &name,
                "`system`.`session`",
                text,
            ));
        }
        if !unresolved_alone(value) {
            return Ok(());
        }
        let shown = if contains_subquery(value) {
            "scalarsubquery()".to_owned()
        } else {
            spark_4_0_sql(value, original)
        };
        Err(KrishivError::from(UnsupportedExprForParameter {
            invalid_expr_sql: format!("\"{shown}\""),
        })
        .with_query_context(ErrorQueryContext::sql(
            text.fragment(value.span.start..value.span.end),
            value.span.start,
            value.span.end.saturating_sub(1),
        )))
    }

    /// The one row of `frame` as raw values, or `None` for no row. `width` is the number of targets:
    /// a different number of columns is `ASSIGNMENT_ARITY_MISMATCH`, a second row
    /// `ROW_SUBQUERY_TOO_MANY_ROWS`. Two rows decide the outcome, so no more are read.
    pub(crate) async fn immediate_row(
        &self,
        frame: &DataFrame,
        width: usize,
    ) -> Result<Option<Vec<Literal>>, KrishivError> {
        let columns = frame.schema().await?.fields().len();
        if columns != width {
            return Err(AssignmentArityMismatch {
                num_target: width.to_string(),
                num_expr: columns.to_string(),
            }
            .into());
        }
        let batches = frame.limit(2).collect().await?;
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        if rows > 1 {
            return Err(RowSubqueryTooManyRows {}.into());
        }
        let Some(batch) = batches.iter().find(|b| b.num_rows() > 0) else {
            return Ok(None);
        };
        (0..width)
            .map(|i| arrow_field_value(batch, i, 0).map(|(_, v)| v))
            .collect::<Result<Vec<_>, _>>()
            .map(Some)
    }

    /// `raw` cast to `to` by store assignment, as an assigned value is.
    pub(crate) async fn cast_immediate(
        &self,
        raw: &Literal,
        to: &DataType,
        text: &RedactedSql,
        span: krishiv_sql::ast::Span,
    ) -> Result<Literal, KrishivError> {
        let sql = format!(
            "SELECT CAST({} AS {})",
            render_literal(raw, self.query_env().parser.escaped_string_literals)?,
            to.simple_string()
        );
        Ok(self.eval_variable_value(&sql, text, span, span).await?.1)
    }

    /// `INTO v, ...`: the one row of `frame` goes to the variables, cast to
    /// their types; no row sets them to NULL.
    async fn assign_into(
        &self,
        e: &ExecuteImmediate,
        frame: &DataFrame,
        text: &RedactedSql,
    ) -> Result<DataFrame, KrishivError> {
        let mut keys = Vec::with_capacity(e.into.len());
        for name in &e.into {
            let Some(key) = variable_key(name) else {
                return Err(crate::command::unresolved_variable(
                    name,
                    &self.search_path(),
                    text,
                ));
            };
            keys.push(key);
        }
        let mut seen = BTreeSet::new();
        if let Some(dup) = keys.iter().find(|k| !seen.insert(k.as_str())) {
            return Err(DuplicateAssignments {
                name_list: format!("`{}`", dup.replace('`', "``")),
            }
            .into());
        }
        let mut stored = Vec::with_capacity(keys.len());
        for key in &keys {
            let Some(var) = self.state.variables.get(key) else {
                return Err(krishiv_common::error::VariableNotFound {
                    variable_name: quote_normalized(key),
                }
                .into());
            };
            stored.push(var);
        }
        let row = self.immediate_row(frame, keys.len()).await?;
        let mut pending = Vec::with_capacity(keys.len());
        for (i, (key, var)) in keys.iter().zip(&stored).enumerate() {
            let value = match &row {
                None => Literal::Null(Some(var.data_type.clone())),
                Some(values) => match values.get(i) {
                    Some(raw) => {
                        self.cast_immediate(raw, &var.data_type, text, e.span)
                            .await?
                    }
                    None => Literal::Null(Some(var.data_type.clone())),
                },
            };
            pending.push((key.clone(), var.clone(), value));
        }
        for (key, var, value) in pending {
            self.state.variables.put(
                key,
                StoredVariable {
                    data_type: var.data_type,
                    value: value.into(),
                    default_query: var.default_query,
                },
            );
        }
        self.empty_frame().await
    }
}

/// A subquery is not a literal or a variable.
fn refuse_subquery(expr: &Expr) -> Result<(), KrishivError> {
    if contains_subquery(expr) {
        return Err(UnsupportedExprForParameter {
            invalid_expr_sql: "\"scalarsubquery()\"".to_owned(),
        }
        .into());
    }
    Ok(())
}

fn contains_subquery(expr: &Expr) -> bool {
    if matches!(
        expr.kind,
        ExprKind::Subquery(_) | ExprKind::Exists(_) | ExprKind::InSubquery { .. }
    ) {
        return true;
    }
    let mut found = false;
    expr.for_each_child(&mut |c| found = found || contains_subquery(c));
    found
}

/// Whether `expr` reads a name or a subquery, so Spark 4.0 cannot resolve it outside a query.
fn unresolved_alone(expr: &Expr) -> bool {
    if matches!(expr.kind, ExprKind::Column(_)) || contains_subquery(expr) {
        return true;
    }
    let mut found = false;
    expr.for_each_child(&mut |c| found = found || unresolved_alone(c));
    found
}

/// An unresolved argument as Spark 4.0's `toSQLExpr` (`usePrettyExpression(e).sql`) shows it: a name and a
/// string literal bare, a number without its suffix, a function by the name as written, operators in their
/// `sql` form (`(a + 1)`, `(a << 1)`, `(- a)`, `(NOT (a = 1))` for `<>`, `concat(a, b)` for `||`); a form
/// not listed as written. Every form is from a Spark 4.0.1 run.
fn spark_4_0_sql(expr: &Expr, original: &str) -> String {
    let go = |e: &Expr| spark_4_0_sql(e, original);
    let written = || {
        original
            .get(expr.span.start..expr.span.end)
            .unwrap_or_default()
            .trim()
            .to_owned()
    };
    match &expr.kind {
        ExprKind::Column(parts) => parts
            .iter()
            .map(|p| p.value.as_str())
            .collect::<Vec<_>>()
            .join("."),
        ExprKind::Literal(AstLiteral::String(s)) => s.clone(),
        ExprKind::Literal(AstLiteral::Number { text, .. }) => text.clone(),
        ExprKind::Nested(inner) => go(inner),
        ExprKind::Unary(op, x) => match op {
            UnaryOp::Minus => format!("(- {})", go(x)),
            UnaryOp::Plus => format!("(+ {})", go(x)),
            UnaryOp::BitNot => format!("~{}", go(x)),
            _ => written(),
        },
        ExprKind::Not(x) => format!("(NOT {})", go(x)),
        ExprKind::Binary(l, op, r) => {
            let symbol = match op {
                BinaryOp::NotEq => return format!("(NOT ({} = {}))", go(l), go(r)),
                BinaryOp::Concat => return format!("concat({}, {})", go(l), go(r)),
                BinaryOp::Or => "OR",
                BinaryOp::And => "AND",
                BinaryOp::Eq => "=",
                BinaryOp::Lt => "<",
                BinaryOp::LtEq => "<=",
                BinaryOp::Gt => ">",
                BinaryOp::GtEq => ">=",
                BinaryOp::NullSafeEq => "<=>",
                BinaryOp::Plus => "+",
                BinaryOp::Minus => "-",
                BinaryOp::Multiply => "*",
                BinaryOp::Divide => "/",
                BinaryOp::Modulo => "%",
                BinaryOp::IntegerDivide => "div",
                BinaryOp::BitAnd => "&",
                BinaryOp::BitOr => "|",
                BinaryOp::BitXor => "^",
                BinaryOp::ShiftLeft => "<<",
                BinaryOp::ShiftRight => ">>",
                BinaryOp::ShiftRightUnsigned => ">>>",
                _ => return written(),
            };
            format!("({} {symbol} {})", go(l), go(r))
        }
        ExprKind::IsNull {
            expr: x,
            negated: false,
        } => format!("({} IS NULL)", go(x)),
        ExprKind::InList {
            expr: x,
            list,
            negated: false,
            ..
        } => format!(
            "({} IN ({}))",
            go(x),
            list.iter().map(go).collect::<Vec<_>>().join(", ")
        ),
        ExprKind::Like {
            expr: x,
            pattern,
            escape: None,
            negated: false,
            case_insensitive: false,
        } => format!("{} LIKE {}", go(x), go(pattern)),
        ExprKind::Between {
            expr: x,
            low,
            high,
            negated: false,
            ..
        } => format!("between({}, {}, {})", go(x), go(low), go(high)),
        ExprKind::Case {
            operand: None,
            branches,
            else_result,
        } => {
            let mut out = "CASE".to_owned();
            for b in branches {
                out.push_str(&format!(
                    " WHEN {} THEN {}",
                    go(&b.condition),
                    go(&b.result)
                ));
            }
            if let Some(e) = else_result {
                out.push_str(&format!(" ELSE {}", go(e)));
            }
            out.push_str(" END");
            out
        }
        ExprKind::Function(f) if f.filter.is_none() && f.over.is_none() => {
            let name = f
                .name
                .parts
                .iter()
                .map(|p| p.value.as_str())
                .collect::<Vec<_>>()
                .join(".");
            let distinct = if matches!(f.quantifier, Some(SetQuantifier::Distinct)) {
                "DISTINCT "
            } else {
                ""
            };
            let args = f
                .args
                .iter()
                .map(|a| go(&a.expr))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{name}({distinct}{args})")
        }
        _ => written(),
    }
}

/// How an unnamed argument is shown in `ALL_PARAMETERS_MUST_BE_NAMED`: its
/// text in double quotes, a string literal without its single quotes.
fn shown_expression(source: &str) -> String {
    let trimmed = source.trim();
    let inner = trimmed
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        .unwrap_or(trimmed);
    format!("\"{inner}\"")
}

/// `EXEC_IMMEDIATE_DUPLICATE_ARGUMENT_ALIASES` for repeated names.
fn duplicate_aliases(args: &[Argument], case_sensitive: bool) -> Result<(), KrishivError> {
    let mut seen = BTreeSet::new();
    let mut duplicates = Vec::new();
    for name in args
        .iter()
        .filter(|a| a.explicit)
        .filter_map(|a| a.name.as_deref())
    {
        let key = if case_sensitive {
            name.to_owned()
        } else {
            name.to_lowercase()
        };
        if !seen.insert(key) && !duplicates.contains(&name) {
            duplicates.push(name);
        }
    }
    if duplicates.is_empty() {
        return Ok(());
    }
    Err(ExecImmediateDuplicateArgumentAliases {
        aliases: duplicates
            .iter()
            .map(|d| format!("`{d}`"))
            .collect::<Vec<_>>()
            .join(", "),
    }
    .into())
}

impl Session {
    /// `sql` with its parameter markers bound to `args`, as a `spark.sql(.., args=..)` relation
    /// binds them (Spark Connect's parameterised `SqlCommand`).
    ///
    /// # Errors
    /// `UNBOUND_SQL_PARAMETER` for a marker without a value,
    /// `INVALID_QUERY_MIXED_QUERY_PARAMETERS`, `INVALID_SQL_ARG` for a value that is no literal
    /// and no constructor of literals, `KRISHIV_UNSUPPORTED_FEATURE` for a value no literal text
    /// carries exactly.
    #[cfg(feature = "unstable-ir")]
    pub fn bind_sql_args(&self, sql: &str, args: &SqlArgs) -> Result<String, KrishivError> {
        // Spark substitutes `${..}` in the statement before it binds: a marker the substitution
        // writes is bound, and `render_literal` keeps a value from being substituted.
        bind_arguments(&self.substituted(sql)?, args, self.query_env().parser)
    }

    /// [`Self::bind_sql_args`] over DataFrame columns, as the embedded
    /// `spark.sql(.., args=..)` passes them: the named values when there are any, else the
    /// positional ones.
    ///
    /// # Errors
    /// As [`Self::bind_sql_args`].
    #[cfg(feature = "unstable-ir")]
    pub fn bind_sql_columns(
        &self,
        sql: &str,
        positional: Vec<Column>,
        named: Vec<(String, Column)>,
    ) -> Result<String, KrishivError> {
        let args = if named.is_empty() {
            SqlArgs::Positional(positional.into_iter().map(Column::into_ir).collect())
        } else {
            let named = named.into_iter();
            SqlArgs::Named(named.map(|(k, v)| (k, v.into_ir())).collect())
        };
        self.bind_sql_args(sql, &args)
    }

    /// `sql` with its positional parameter markers (`?`) bound, in order, to the values of row
    /// `row` of `batch`, one column per marker, each written as a literal exactly as an
    /// `EXECUTE IMMEDIATE ... USING` argument is (Arrow Flight SQL prepared statements, P3-T101
    /// note §4.4). Nothing is parsed beyond the markers and nothing runs.
    ///
    /// # Errors
    /// `UNBOUND_SQL_PARAMETER` for a marker without a column, `ALL_PARAMETERS_MUST_BE_NAMED`
    /// for named markers (`:name`), `KRISHIV_UNSUPPORTED_FEATURE` for a value no literal
    /// carries exactly (arrays, maps, structs).
    #[cfg(feature = "unstable-ir")]
    pub fn bind_parameters(
        &self,
        sql: &str,
        batch: &RecordBatch,
        row: usize,
    ) -> Result<String, KrishivError> {
        self.bind_parameters_spanned(sql, batch, row)
            .map(|(text, _)| text)
    }

    /// [`Self::bind_parameters`], with the byte range of each marker's value in the bound text,
    /// in marker order (what [`crate::parameter_types::marker_types`] matches the analyzed plan's
    /// literals against).
    ///
    /// # Errors
    /// As [`Self::bind_parameters`].
    #[cfg(feature = "unstable-ir")]
    pub fn bind_parameters_spanned(
        &self,
        sql: &str,
        batch: &RecordBatch,
        row: usize,
    ) -> Result<(String, Vec<std::ops::Range<usize>>), KrishivError> {
        let env = self.query_env();
        let escaped = env.parser.escaped_string_literals;
        let mut args = Vec::with_capacity(batch.num_columns());
        for column in 0..batch.num_columns() {
            let (_, value) = arrow_field_value(batch, column, row)?;
            args.push(Argument {
                name: None,
                explicit: false,
                sql: render_literal(&value, escaped)?,
                shown: batch.schema().field(column).name().clone(),
            });
        }
        bind_spanned(
            sql,
            &args,
            env.analysis.conf.case_sensitive,
            env.parser.double_quoted_identifiers,
        )
    }
}

/// The session's SQL front end: the parser's, and the binding of the parameters of a
/// `spark.sql(.., args=..)` relation, which writes each value as a literal exactly as an
/// `EXECUTE IMMEDIATE ... USING` argument is.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BindingFrontend(pub(crate) Frontend);

impl SqlFrontend for BindingFrontend {
    fn lower(&self, query: &str, source: SourceId) -> Result<Plan, AnalysisError> {
        self.0.lower(query, source)
    }

    fn bind(&self, query: &str, args: &SqlArgs) -> Result<String, KrishivError> {
        bind_arguments(query, args, self.0.options)
    }

    fn redact(&self, query: &str) -> RedactedSql {
        self.0.redact(query)
    }

    fn fingerprint(&self) -> u64 {
        self.0.fingerprint()
    }

    fn keywords(&self) -> Vec<(String, bool)> {
        self.0.keywords()
    }
}

/// `sql` with its parameter markers bound to `args`. Named values bind `:name` markers by their
/// exact name, positional ones `?` markers in order; a value no marker reads is ignored, as Spark
/// ignores it.
pub(crate) fn bind_arguments(
    sql: &str,
    args: &SqlArgs,
    options: ParserOptions,
) -> Result<String, KrishivError> {
    let escaped = options.escaped_string_literals;
    let double_quoted = options.double_quoted_identifiers;
    let markers = krishiv_sql::parameter_markers(sql, double_quoted);
    let argument = |name: Option<&str>, shown: String, value: &IrExpr| {
        Ok::<_, KrishivError>(Argument {
            name: name.map(str::to_owned),
            explicit: false,
            sql: argument_text(value, &shown, escaped)?,
            shown,
        })
    };
    let args = match args {
        SqlArgs::Named(values) => {
            // A `?` marker has no named value, unless it is mixed with `:name` (refused by `bind`).
            if !markers.is_empty() && markers.iter().all(|m| m.name.is_none()) {
                return bind(sql, &[], true, double_quoted);
            }
            values
                .iter()
                .map(|(name, value)| argument(Some(name), name.clone(), value))
                .collect::<Result<Vec<_>, _>>()?
        }
        SqlArgs::Positional(values) => {
            // A `:name` marker has no positional value.
            if !markers.is_empty() && markers.iter().all(|m| m.name.is_some()) {
                return bind(sql, &[], true, double_quoted);
            }
            values
                .iter()
                .enumerate()
                .map(|(i, value)| argument(None, format!("_{i}"), value))
                .collect::<Result<Vec<_>, _>>()?
        }
        _ => return Ok(sql.to_owned()),
    };
    bind(sql, &args, true, double_quoted)
}

/// A parameter value as SQL text: a literal, or an `array`, `map` or `struct` constructor over
/// such values; anything else is Spark's `INVALID_SQL_ARG`.
fn argument_text(value: &IrExpr, name: &str, escaped: bool) -> Result<String, KrishivError> {
    let mut out = String::new();
    write_argument(&mut out, value, name, escaped)?;
    Ok(out)
}

/// Appends [`argument_text`] of `value` to `out`, stopping once it passes [`MAX_BOUND_BYTES`].
/// Each constructor writes its name before its arguments, so the walk is bounded by the text.
fn write_argument(
    out: &mut String,
    value: &IrExpr,
    name: &str,
    escaped: bool,
) -> Result<(), KrishivError> {
    const CONSTRUCTORS: [&str; 5] = ["array", "map", "map_from_arrays", "named_struct", "struct"];
    match &value.node {
        ExprNode::Literal(l) => out.push_str(&render_literal(l, escaped)?),
        // `DATE '..'` and the `TIMESTAMP` forms, as an `F.expr` argument holds them.
        ExprNode::TypedLiteral { kind, value } => {
            let keyword = match kind {
                TypedLiteralKind::Date => "DATE",
                TypedLiteralKind::Timestamp => "TIMESTAMP",
                TypedLiteralKind::TimestampNtz => "TIMESTAMP_NTZ",
                TypedLiteralKind::TimestampLtz => "TIMESTAMP_LTZ",
                TypedLiteralKind::Time => "TIME",
                _ => {
                    return Err(InvalidSqlArg {
                        name: name.to_owned(),
                    }
                    .into());
                }
            };
            let text = render_literal(&Literal::String(value.clone()), escaped)?;
            out.push_str(keyword);
            out.push(' ');
            out.push_str(&text);
        }
        ExprNode::Function(call)
            if call.qualifier.is_empty()
                && !call.distinct
                && call.filter.is_none()
                && call.arg_names.is_empty()
                && CONSTRUCTORS.contains(&call.name.to_ascii_lowercase().as_str()) =>
        {
            out.push_str(&call.name.to_ascii_lowercase());
            out.push('(');
            for (i, a) in call.args.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_argument(out, a, name, escaped)?;
            }
            out.push(')');
        }
        _ => {
            return Err(InvalidSqlArg {
                name: name.to_owned(),
            }
            .into());
        }
    }
    if out.len() > MAX_BOUND_BYTES {
        return Err(too_large());
    }
    Ok(())
}

/// `sql` with each parameter marker replaced by its argument.
///
/// Positional markers take the arguments in order (names are ignored);
/// named markers take the argument of that name, and then every argument
/// must be named. Mixing the two is an error, as is a marker without an
/// argument.
fn bind(
    sql: &str,
    args: &[Argument],
    case_sensitive: bool,
    double_quoted_identifiers: bool,
) -> Result<String, KrishivError> {
    bind_spanned(sql, args, case_sensitive, double_quoted_identifiers).map(|(text, _)| text)
}

/// [`bind`], with the byte range of each marker's value in the result, in marker order.
fn bind_spanned(
    sql: &str,
    args: &[Argument],
    case_sensitive: bool,
    double_quoted_identifiers: bool,
) -> Result<(String, Vec<std::ops::Range<usize>>), KrishivError> {
    let markers = krishiv_sql::parameter_markers(sql, double_quoted_identifiers);
    let named = markers.iter().filter(|m| m.name.is_some()).count();
    if named > 0 && named < markers.len() {
        return Err(InvalidQueryMixedQueryParameters {}.into());
    }
    let key = |s: &str| {
        if case_sensitive {
            s.to_owned()
        } else {
            s.to_lowercase()
        }
    };
    let by_name: HashMap<String, &Argument> = args
        .iter()
        .filter_map(|a| a.name.as_deref().map(|n| (key(n), a)))
        .collect();
    if named > 0 {
        let unnamed: Vec<&str> = args
            .iter()
            .filter(|a| a.name.is_none())
            .map(|a| a.shown.as_str())
            .collect();
        if !unnamed.is_empty() {
            return Err(AllParametersMustBeNamed {
                exprs: unnamed.join(", "),
            }
            .into());
        }
    }
    let mut out = String::with_capacity(sql.len());
    let mut spans = Vec::with_capacity(markers.len());
    let mut at = 0;
    for (ordinal, m) in markers.iter().enumerate() {
        out.push_str(sql.get(at..m.start).unwrap_or_default());
        let arg = match &m.name {
            Some(name) => by_name.get(&key(name)).copied(),
            None => args.get(ordinal),
        };
        let Some(arg) = arg else {
            return Err(UnboundSqlParameter {
                name: m.name.clone().unwrap_or_else(|| {
                    format!("_{}", sql.get(..m.start).map_or(0, |p| p.chars().count()))
                }),
            }
            .into());
        };
        // A marker may repeat a name, so the text grows with markers times argument.
        if out.len().saturating_add(arg.sql.len()) > MAX_BOUND_BYTES {
            return Err(too_large());
        }
        spans.push(pad_value(
            &mut out,
            &arg.sql,
            sql.get(m.end..).unwrap_or_default(),
        ));
        // The padding and the text still to come count too; a marker still to come is at least
        // nothing, so its own bytes do not.
        let markers_after: usize = markers
            .get(ordinal + 1..)
            .unwrap_or_default()
            .iter()
            .map(|n| n.end.saturating_sub(n.start))
            .sum();
        let to_come = sql
            .len()
            .saturating_sub(m.end)
            .saturating_sub(markers_after);
        if out.len().saturating_add(to_come) > MAX_BOUND_BYTES {
            return Err(too_large());
        }
        at = m.end;
    }
    out.push_str(sql.get(at..).unwrap_or_default());
    Ok((out, spans))
}

/// Appends `value` to `out` so that it stays a token of its own: a space where the text around it
/// would otherwise join it (`5-?` with `-3`, `?FROM`); returns where `value` went.
fn pad_value(out: &mut String, value: &str, rest: &str) -> std::ops::Range<usize> {
    let word = |c: char| c.is_alphanumeric() || matches!(c, '_' | '.' | '$' | '\'' | '"' | '`');
    if out
        .chars()
        .next_back()
        .is_some_and(|c| word(c) || matches!(c, '-' | '+' | '/' | '*'))
    {
        out.push(' ');
    }
    let start = out.len();
    out.push_str(value);
    let span = start..out.len();
    if rest.chars().next().is_some_and(|c| word(c) || c == '-') {
        out.push(' ');
    }
    span
}

/// A variable's value as SQL text: a scalar through [`render_literal`]; an `ARRAY`, `STRUCT` or
/// `MAP` as its constructor (`array(..)`, `named_struct(..)`, `map(..)`) under the `CAST` to its
/// type, so it reads back as the same value and type.
fn render_value(value: &VariableValue, escaped_strings: bool) -> Result<String, KrishivError> {
    fn go(e: &IrExpr, escaped: bool) -> Result<String, KrishivError> {
        match &e.node {
            ExprNode::Literal(l) => render_literal(l, escaped),
            ExprNode::Cast { expr, to, .. } => {
                Ok(format!("CAST({} AS {})", go(expr, escaped)?, to.sql()))
            }
            ExprNode::Function(f) => {
                let args = f
                    .args
                    .iter()
                    .map(|a| go(a, escaped))
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(format!("{}({})", f.name, args.join(", ")))
            }
            _ => Err(KrishivUnsupportedFeature {
                feature: "a parameter value of a nested type".to_owned(),
            }
            .into()),
        }
    }
    match value {
        VariableValue::Scalar(l) => render_literal(l, escaped_strings),
        VariableValue::Nested(e) => go(e, escaped_strings),
    }
}

/// `value` as SQL text that reads back as the same value and type, or an unsupported-feature
/// error for a type the text cannot carry exactly.
fn render_literal(value: &Literal, escaped_strings: bool) -> Result<String, KrishivError> {
    let unsupported = |what: &str| -> KrishivError {
        KrishivUnsupportedFeature {
            feature: format!("a parameter value of {what}"),
        }
        .into()
    };
    match value {
        Literal::Null(None) => Ok("NULL".to_owned()),
        Literal::Null(Some(t)) => Ok(format!("CAST(NULL AS {})", t.sql())),
        Literal::String(s) => {
            if escaped_strings && s.contains(['\\', '\'']) {
                return Err(unsupported(
                    "a string holding a quote or backslash under spark.sql.parser.escapedStringLiterals",
                ));
            }
            if escaped_strings && s.contains("${") {
                return Err(unsupported(
                    "a string holding `${` under spark.sql.parser.escapedStringLiterals",
                ));
            }
            // `\u0024` is `$`: the bound text is read again, where `${..}` would be substituted.
            Ok(format!(
                "'{}'",
                s.replace('\\', "\\\\")
                    .replace('\'', "\\'")
                    .replace("${", "\\u0024{")
            ))
        }
        Literal::Binary(b) => Ok(format!(
            "X'{}'",
            b.iter().map(|x| format!("{x:02X}")).collect::<String>()
        )),
        Literal::Decimal {
            unscaled,
            data_type,
        } => {
            let scale = usize::from(data_type.scale());
            let digits = unscaled.unsigned_abs().to_string();
            let padded = format!("{digits:0>width$}", width = scale + 1);
            let (whole, frac) = padded.split_at(padded.len() - scale);
            let sign = if *unscaled < 0 { "-" } else { "" };
            let number = if scale == 0 {
                format!("{sign}{whole}")
            } else {
                format!("{sign}{whole}.{frac}")
            };
            Ok(format!(
                "CAST({number} AS DECIMAL({},{}))",
                data_type.precision(),
                data_type.scale()
            ))
        }
        Literal::Timestamp(micros) => Ok(format!("TIMESTAMP '{}+00:00'", civil(*micros))),
        Literal::TimestampNtz(micros) => Ok(format!("TIMESTAMP_NTZ '{}'", civil(*micros))),
        Literal::Boolean(_)
        | Literal::Byte(_)
        | Literal::Short(_)
        | Literal::Integer(_)
        | Literal::Long(_)
        | Literal::Float(_)
        | Literal::Double(_)
        | Literal::Date(_)
        // `INTERVAL '3' DAY`: the literal's own SQL keeps the interval's fields.
        | Literal::YearMonthInterval { .. }
        | Literal::DayTimeInterval { .. } => Ok(value.to_string()),
        Literal::Array {
            data_type,
            elements,
        } => {
            let items = elements
                .iter()
                .map(|e| render_literal(e, escaped_strings))
                .collect::<Result<Vec<_>, _>>()?;
            let text = format!("ARRAY({})", items.join(", "));
            if elements.is_empty() {
                let t = DataType::Array(std::sync::Arc::clone(data_type));
                Ok(format!("CAST({text} AS {})", t.simple_string()))
            } else {
                Ok(text)
            }
        }
        Literal::KeyValueMap { data_type, entries } => {
            let mut parts = Vec::with_capacity(entries.len() * 2);
            for (k, v) in entries {
                parts.push(render_literal(k, escaped_strings)?);
                parts.push(render_literal(v, escaped_strings)?);
            }
            let text = format!("MAP({})", parts.join(", "));
            if entries.is_empty() {
                let t = DataType::Map(std::sync::Arc::clone(data_type));
                Ok(format!("CAST({text} AS {})", t.simple_string()))
            } else {
                Ok(text)
            }
        }
        Literal::Struct { .. } => Err(unsupported("a struct type")),
        _ => Err(unsupported("this type")),
    }
}

/// `micros` since the epoch as `yyyy-MM-dd HH:mm:ss.ffffff`.
fn civil(micros: i64) -> String {
    let days = micros.div_euclid(86_400_000_000);
    let of_day = micros.rem_euclid(86_400_000_000);
    // Days since 1970-01-01 to a proleptic Gregorian date (Hinnant's civil_from_days).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let (secs, frac) = (of_day / 1_000_000, of_day % 1_000_000);
    format!(
        "{year:04}-{month:02}-{day:02} {:02}:{:02}:{:02}.{frac:06}",
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    )
}

/// A statement that reached analysis with parameter markers still in it (no arguments bound) fails as
/// Spark's does: `INVALID_QUERY_MIXED_QUERY_PARAMETERS` when it writes both `?` and `:name`, else
/// `UNBOUND_SQL_PARAMETER` for the first marker (`_` and the 0-based character offset of a `?`, the
/// name of a `:name`). Any other error is returned as it is.
pub(crate) fn unbound_markers(
    error: KrishivError,
    sql: &str,
    double_quoted_identifiers: bool,
) -> KrishivError {
    if error.error_class() != krishiv_common::error::ErrorClass::UnboundSqlParameter {
        return error;
    }
    let markers = krishiv_sql::parameter_markers(sql, double_quoted_identifiers);
    let named = markers.iter().filter(|m| m.name.is_some()).count();
    if named > 0 && named < markers.len() {
        return InvalidQueryMixedQueryParameters {}.into();
    }
    match markers.first() {
        Some(m) => UnboundSqlParameter {
            name: m.name.clone().unwrap_or_else(|| {
                format!("_{}", sql.get(..m.start).map_or(0, |p| p.chars().count()))
            }),
        }
        .into(),
        None => error,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn arg(name: Option<&str>, sql: &str, shown: &str) -> Argument {
        Argument {
            explicit: name.is_some(),
            name: name.map(str::to_owned),
            sql: sql.to_owned(),
            shown: shown.to_owned(),
        }
    }

    fn class(r: Result<String, KrishivError>) -> String {
        r.unwrap_err().error_class().name().to_owned()
    }

    #[test]
    fn a_shared_constructor_argument_is_refused_before_its_text_expands() {
        // 2^40 leaves in 40 nodes: each level holds the one below it twice.
        let mut value = IrExpr::literal(Literal::Boolean(true));
        for _ in 0..40 {
            let mut call = IrExpr::function("array", vec![value]);
            if let ExprNode::Function(f) = &mut call.node {
                let child = std::sync::Arc::clone(&f.args[0]);
                f.args.push(child);
            }
            value = call;
        }
        assert_eq!(
            class(argument_text(&value, "a", false)),
            "KRISHIV_UNSUPPORTED_FEATURE"
        );
    }

    #[test]
    fn a_marker_repeated_past_the_text_limit_is_refused() {
        let value = "x".repeat(MAX_BOUND_BYTES / 4);
        let args = [arg(Some("a"), &value, "a")];
        assert_eq!(
            class(bind("SELECT :a, :a, :a, :a, :a", &args, true, false)),
            "KRISHIV_UNSUPPORTED_FEATURE"
        );
    }

    #[test]
    fn the_text_limit_counts_the_text_after_the_last_marker_and_is_exact() {
        let head = "SELECT ".len();
        // Exactly at the limit stays valid.
        let fits = "x".repeat(MAX_BOUND_BYTES - head);
        assert!(bind("SELECT :a", &[arg(Some("a"), &fits, "a")], true, false).is_ok());
        // The text after the marker (and the space that keeps the value a token) tips it over.
        assert_eq!(
            class(bind(
                "SELECT :a FROM t",
                &[arg(Some("a"), &fits, "a")],
                true,
                false
            )),
            "KRISHIV_UNSUPPORTED_FEATURE"
        );
    }

    #[test]
    fn markers_still_to_come_do_not_count_as_final_text() {
        // `SELECT <a>, 1` is exactly at the limit; the unresolved `:b` is 2 bytes, its value 1.
        let a = "x".repeat(MAX_BOUND_BYTES - "SELECT ".len() - ", 1".len());
        let args = [arg(Some("a"), &a, "a"), arg(Some("b"), "1", "b")];
        assert!(bind("SELECT :a, :b", &args, true, false).is_ok());
    }

    #[cfg(feature = "unstable-ir")]
    #[test]
    fn bind_parameters_writes_each_column_as_a_literal() {
        use std::sync::Arc;

        use arrow_array::{Int64Array, StringArray};
        use arrow_schema::{DataType as ArrowType, Field, Schema};

        let session = Session::new().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", ArrowType::Int64, true),
            Field::new("b", ArrowType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![Some(7), None])),
                Arc::new(StringArray::from(vec![Some("it's"), Some("x")])),
            ],
        )
        .unwrap();
        assert_eq!(
            session
                .bind_parameters("SELECT ?, '?' , ? FROM t", &batch, 0)
                .unwrap(),
            "SELECT 7L, '?' , 'it\\'s' FROM t"
        );
        assert_eq!(
            session.bind_parameters("SELECT ?+1", &batch, 1).unwrap(),
            "SELECT CAST(NULL AS BIGINT)+1"
        );
        assert_eq!(
            class(session.bind_parameters("SELECT ?, ?, ?", &batch, 0)),
            "UNBOUND_SQL_PARAMETER"
        );
        assert_eq!(
            class(session.bind_parameters("SELECT :a", &batch, 0)),
            "ALL_PARAMETERS_MUST_BE_NAMED"
        );
    }

    #[test]
    fn markers_bind_by_position_or_name() {
        let args = [arg(Some("b"), "2", "\"2\""), arg(Some("a"), "'x'", "\"x\"")];
        assert_eq!(
            bind("SELECT ?, ? FROM t", &args, false, false).unwrap(),
            "SELECT 2, 'x' FROM t"
        );
        assert_eq!(
            bind("SELECT :A, :b, ':a'", &args, false, false).unwrap(),
            "SELECT 'x', 2, ':a'"
        );
        assert_eq!(
            class(bind("SELECT :A", &args, true, false)),
            "UNBOUND_SQL_PARAMETER"
        );
    }

    #[test]
    fn binding_errors_follow_spark() {
        let named = [arg(Some("a"), "1", "\"1\"")];
        let unnamed = [arg(None, "1", "\"1\"")];
        assert_eq!(
            class(bind("SELECT ? + :a", &named, false, false)),
            "INVALID_QUERY_MIXED_QUERY_PARAMETERS"
        );
        assert_eq!(
            class(bind("SELECT :a", &unnamed, false, false)),
            "ALL_PARAMETERS_MUST_BE_NAMED"
        );
        let missing = bind("SELECT ?", &[], false, false).unwrap_err();
        assert_eq!(missing.error_class().name(), "UNBOUND_SQL_PARAMETER");
        assert!(missing.to_string().contains("_7"), "{missing}");
        // Extra arguments are ignored.
        assert_eq!(bind("SELECT 1", &named, false, false).unwrap(), "SELECT 1");
    }

    #[test]
    fn duplicate_aliases_ignore_case_unless_asked() {
        let args = [arg(Some("a"), "1", ""), arg(Some("A"), "2", "")];
        assert!(duplicate_aliases(&args, false).is_err());
        assert!(duplicate_aliases(&args, true).is_ok());
    }

    #[test]
    fn literals_render_as_sql_that_reads_back() {
        use krishiv_types::DecimalType;
        let r = |l| render_literal(&l, false).unwrap();
        assert_eq!(r(Literal::String("it's \\ ok".into())), "'it\\'s \\\\ ok'");
        assert_eq!(r(Literal::Binary(vec![1, 255])), "X'01FF'");
        assert_eq!(r(Literal::Null(None)), "NULL");
        assert_eq!(r(Literal::Integer(-3)), "-3");
        let dec = |unscaled, precision, scale| Literal::Decimal {
            unscaled,
            data_type: DecimalType::try_new(precision, scale).unwrap(),
        };
        assert_eq!(r(dec(12345, 10, 2)), "CAST(123.45 AS DECIMAL(10,2))");
        assert_eq!(r(dec(-5, 10, 2)), "CAST(-0.05 AS DECIMAL(10,2))");
        assert_eq!(r(dec(7, 3, 0)), "CAST(7 AS DECIMAL(3,0))");
        assert_eq!(
            r(Literal::Timestamp(1_703_500_245_123_456)),
            "TIMESTAMP '2023-12-25 10:30:45.123456+00:00'"
        );
        assert_eq!(
            r(Literal::TimestampNtz(-1)),
            "TIMESTAMP_NTZ '1969-12-31 23:59:59.999999'"
        );
        // ANSI intervals keep their fields.
        let interval = Literal::YearMonthInterval {
            months: 14,
            start: krishiv_plan::YearMonthField::Year,
            end: krishiv_plan::YearMonthField::Month,
        };
        assert_eq!(r(interval), "INTERVAL '1-2' YEAR TO MONTH");
        let day = Literal::DayTimeInterval {
            micros: 3 * 86_400_000_000,
            start: krishiv_plan::DayTimeField::Day,
            end: krishiv_plan::DayTimeField::Day,
        };
        assert_eq!(r(day), "INTERVAL '3' DAY");
        // Types the text cannot carry exactly are refused, never guessed.
        let calendar = Literal::CalendarInterval {
            months: 1,
            days: 2,
            micros: 3,
        };
        assert!(render_literal(&calendar, false).is_err());
        // With escapedStringLiterals a quote or backslash cannot be written back.
        assert!(render_literal(&Literal::String("a'b".into()), true).is_err());
        assert!(render_literal(&Literal::String("plain".into()), true).is_ok());
    }

    #[test]
    fn bound_values_are_where_their_spans_say() {
        let arg = |sql: &str| Argument {
            name: None,
            explicit: false,
            sql: sql.to_owned(),
            shown: String::new(),
        };
        let sql = "SELECT 5-?, ?FROM t WHERE d <= ?";
        let (text, spans) =
            bind_spanned(sql, &[arg("-3"), arg("NULL"), arg("'x'")], false, false).unwrap();
        assert_eq!(text, "SELECT 5- -3, NULL FROM t WHERE d <= 'x'");
        let values: Vec<&str> = spans.iter().map(|r| &text[r.clone()]).collect();
        assert_eq!(values, ["-3", "NULL", "'x'"]);
    }

    #[test]
    fn values_stay_tokens_of_their_own() {
        let pad = |before: &str, value: &str, after: &str| {
            let mut out = before.to_owned();
            pad_value(&mut out, value, after);
            format!("{out}{after}")
        };
        assert_eq!(pad("SELECT 5-", "-3", ", 1"), "SELECT 5- -3, 1");
        assert_eq!(pad("SELECT ", "5", "FROM t"), "SELECT 5 FROM t");
        assert_eq!(pad("SELECT f(", "'x'", ")"), "SELECT f('x')");
        assert_eq!(pad("SELECT ", "1", ""), "SELECT 1");
        assert_eq!(pad("a-", "1", "-b"), "a- 1 -b");
    }

    #[test]
    fn unnamed_arguments_are_shown_in_double_quotes() {
        assert_eq!(shown_expression("'p'"), "\"p\"");
        assert_eq!(shown_expression(" 2 "), "\"2\"");
        assert_eq!(shown_expression("a + 1"), "\"a + 1\"");
    }

    #[test]
    fn relation_parameters_are_written_as_literals() {
        use std::collections::BTreeMap;
        use std::sync::Arc;

        let options = ParserOptions::default();
        let lit = |v: i32| IrExpr::literal(Literal::Integer(v));
        let named = |values: Vec<(&str, IrExpr)>| {
            SqlArgs::Named(
                values
                    .into_iter()
                    .map(|(k, v)| (k.to_owned(), Arc::new(v)))
                    .collect::<BTreeMap<_, _>>(),
            )
        };
        let array = IrExpr::function(
            "Array",
            vec![lit(1), IrExpr::function("array", vec![lit(2)])],
        );
        assert_eq!(
            bind_arguments("SELECT :a, ':a'", &named(vec![("a", array)]), options).unwrap(),
            "SELECT array(1, array(2)), ':a'"
        );
        let positional = SqlArgs::Positional(vec![Arc::new(lit(3))]);
        assert_eq!(
            bind_arguments("SELECT ?", &positional, options).unwrap(),
            "SELECT 3"
        );
        assert_eq!(
            bind_arguments("SELECT 1", &SqlArgs::None, options).unwrap(),
            "SELECT 1"
        );
        let other = IrExpr::function("rand", Vec::new());
        assert_eq!(
            class(bind_arguments(
                "SELECT :a",
                &named(vec![("a", other)]),
                options
            )),
            "INVALID_SQL_ARG"
        );
        for (sql, args) in [
            ("SELECT ?", named(vec![("a", lit(1))])),
            ("SELECT :a", positional),
        ] {
            assert_eq!(
                class(bind_arguments(sql, &args, options)),
                "UNBOUND_SQL_PARAMETER"
            );
        }
    }
}
