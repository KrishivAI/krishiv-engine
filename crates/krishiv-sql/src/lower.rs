// SPDX-License-Identifier: Apache-2.0
//! Lowering: the syntax tree of a query into the logical-plan IR.
//!
//! Purely syntactic, as Spark's `AstBuilder`: no catalog, no types beyond
//! literals. Every node's origin is its span in the SQL text. Comma joins
//! fold left into inner joins without a condition; `<>` is `not(==)`; a
//! `SELECT` with aggregates but no `GROUP BY` stays a `Project` (the
//! analyzer turns it into an aggregate); `HAVING` is a `Filter` over the
//! `Aggregate`. An inline `VALUES` table lowers to the unresolved
//! [`PlanNode::InlineTable`] (row aliases stripped, columns `col1`, ...
//! unless the table alias renames them; the alias itself stays a
//! `SubqueryAlias`, as other table factors do). Constructs the IR lacks
//! (windows, generators, ...) fail with `KRISHIV_UNSUPPORTED_FEATURE`
//! naming the construct. Join lists and dotted names are lowered with
//! loops; recursion follows the tree's nesting, which the parser bounds,
//! and moves to a fresh stack every `STEP` levels. The plan is checked
//! against `MAX_DEPTH` at the end.

use std::collections::BTreeMap;
use std::sync::Arc;

use krishiv_common::error::{
    FailedToParseTooComplex, InvalidRecursiveCte, KrishivError, KrishivUnsupportedFeature,
    MissingWindowSpecification, NamedParametersNotSupported, UnboundSqlParameter,
    UnionNotSupportedInRecursiveCte, UnrecognizedParameterName, WrongNumArgsWithoutSuggestion,
};
use krishiv_common::secret::OptionValue;
use krishiv_common::stack::{STEP, on_big_stack};
use krishiv_plan::{
    Builtin, CastMode, ColumnRef, Cte, Expr as IrExpr, ExprNode, FrameBound as IrFrameBound,
    FrameUnits as IrFrameUnits, FunctionCall, Grouping, JoinCondition, JoinKind as IrJoin,
    Literal as IrLiteral, LogicalPlan, Origin, PipeClause, PivotValue, Plan, PlanNode, ReadSource,
    SortOrder, SourceId, Star, SubqueryKind, TypedLiteralKind as IrTypedKind, UnpivotColumnSet,
    WindowExpr, WindowFrame as IrWindowFrame, WindowSpec as IrWindowSpec, WindowSpecRef,
};
use krishiv_types::DecimalType;

use crate::ast::{
    Alias, AsOfCriteria, AsOfFilter, BinaryOp, Expr, ExprKind, FrameBound, FrameBoundKind,
    FrameUnits, FromClause, FromStatement, GroupBy, GroupItem, GroupItemKind, GroupWith,
    GroupingSet, Hint, Ident, Join, JoinConstraint, JoinKind, LateralView, Limit, Literal,
    NamedWindow, NullTreatment, NumKind, Pipe, PipeAggregate, PipeOp, PipeOpKind, Pivot, Query,
    Relation, RelationExt, SampleMethodKind, SampleType, Select, SelectItem, SetExpr, SetExprKind,
    SetOperator, SetQuantifier, SortItem, Span, TableAlias, TableFactor, TableFactorKind,
    TableSample, Truth, UnaryOp, Unpivot, WindowRef, WindowSpec,
};
use crate::validate::literal::{self, Number, TypedKind};
use crate::{ParseError, ParserOptions, parse_named_expression, parse_query};
mod generator_order;
mod identified;
mod pipe;
mod unit_call;
mod variant;

pub use identified::{lower_definition, lower_definition_streams, lower_identified};
type R<T> = Result<T, ParseError>;

/// The most grouping sets one `GROUP BY` expands to.
const MAX_GROUPING_SETS: usize = 1 << 16;

/// Parses and lowers one query; spans index `source`.
///
/// Typed datetime literals (`TIMESTAMP '...'`, `TIMESTAMP_LTZ '...'`,
/// `TIMESTAMP_NTZ '...'`, `DATE '...'`) lower to an unresolved
/// [`ExprNode::TypedLiteral`] (the type keyword and the raw string): the
/// analyzer resolves them with the session's time zone and timestamp type.
///
/// # Errors
/// A [`ParseError`]: the parser's, or a lowering error with its span.
pub fn parse_and_lower(sql: &str, options: &ParserOptions, source: SourceId) -> R<Plan> {
    lower_with(&parse_query(sql, options)?, source, options.case_sensitive)
        .map_err(|e| e.redacted_in(sql))
}

/// Lowers `query` into an unresolved plan whose spans index `source`.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for constructs the IR lacks, Spark's
/// literal errors (`INVALID_NUMERIC_LITERAL_RANGE`, `INVALID_TYPED_LITERAL`,
/// decimal bounds, unsupported cast types) and `FAILED_TO_PARSE_TOO_COMPLEX`
/// for plans deeper than `MAX_DEPTH`.
pub fn lower(query: &Query, source: SourceId) -> R<Plan> {
    lower_with(query, source, false)
}

/// [`lower`] with `spark.sql.caseSensitive`: CTE names match exactly.
///
/// # Errors
/// As for [`lower`].
pub fn lower_with(query: &Query, source: SourceId, case_sensitive: bool) -> R<Plan> {
    lower_identified(query, source, case_sensitive, &[])
}

/// Lowers one parsed expression into the IR `Session::sql` builds for
/// `SELECT` items, so it resolves against a DataFrame's columns in the
/// analyzer. Origins index `source`; too deep a tree fails with
/// `FAILED_TO_PARSE_TOO_COMPLEX` at the expression's span.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for constructs the IR lacks and Spark's
/// literal errors, as for [`lower`].
pub fn lower_expression(expr: &Expr, source: SourceId) -> R<IrExpr> {
    let mut l = Lowerer::new(source, expr.span, false, Vec::new());
    l.expr(expr)
}

/// Lowers one parsed select item (`expr [[AS] alias]`), as [`lower`]
/// lowers the items of a `SELECT` list.
///
/// # Errors
/// As for [`lower_expression`].
pub fn lower_select_item(item: &SelectItem, source: SourceId) -> R<Arc<IrExpr>> {
    let mut l = Lowerer::new(source, item.span, false, Vec::new());
    l.select_item(item)
}

/// Parses and lowers one named-expression string (`F.expr`,
/// `selectExpr` once per argument string, `filter`/`where` strings); spans
/// index `source`.
///
/// # Errors
/// A [`ParseError`]: the parser's, or a lowering error with its span.
pub fn parse_and_lower_named_expression(
    sql: &str,
    options: &ParserOptions,
    source: SourceId,
) -> R<Arc<IrExpr>> {
    lower_select_item(&parse_named_expression(sql, options)?, source)
        .map_err(|e| e.redacted_in(sql))
}

mod identifier;
use identifier::multipart_identifier;

fn err(e: impl Into<KrishivError>, span: Span) -> ParseError {
    ParseError {
        error: e.into(),
        span,
    }
}

/// The clauses `ORDER BY`, `CLUSTER BY`, `DISTRIBUTE BY`, `SORT BY`,
/// `OFFSET` and `LIMIT` of a query or of a pipe operator.
struct Organization<'a> {
    order_by: &'a [SortItem],
    cluster_by: &'a [Expr],
    distribute_by: &'a [Expr],
    sort_by: &'a [SortItem],
    order_span: Option<Span>,
    offset: Option<&'a Expr>,
    limit: Option<&'a Limit>,
    span: Span,
}

fn unsupported(feature: &str, span: Span) -> ParseError {
    err(
        KrishivUnsupportedFeature {
            feature: feature.to_owned(),
        },
        span,
    )
}

/// Whether `plan` (subquery plans included) reads the table `name`, the
/// way an unresolved CTE reference is spelled.
fn reads_table(plan: &LogicalPlan, name: &str, exact: bool) -> bool {
    let same = |a: &str| {
        if exact {
            a == name
        } else {
            a.eq_ignore_ascii_case(name)
        }
    };
    enum Step<'a> {
        Plan(&'a LogicalPlan),
        Expr(&'a IrExpr),
    }
    let mut seen = std::collections::HashSet::new();
    let mut stack = vec![Step::Plan(plan)];
    while let Some(step) = stack.pop() {
        match step {
            Step::Plan(p) => {
                if !seen.insert(std::ptr::from_ref(p) as usize) {
                    continue;
                }
                if let PlanNode::Read(ReadSource::Table { name: n, .. }) = &p.node
                    && let [n] = n.as_slice()
                    && same(n)
                {
                    return true;
                }
                if let PlanNode::WithCte { input, ctes } = &p.node {
                    // A definition of `name` hides the outer one from what
                    // follows it: the later definitions and the body.
                    let mut hidden = false;
                    for c in ctes {
                        if !hidden {
                            stack.push(Step::Plan(&c.plan));
                        }
                        hidden |= same(&c.name);
                    }
                    if !hidden {
                        stack.push(Step::Plan(input));
                    }
                } else {
                    p.for_each_child(&mut |c| stack.push(Step::Plan(c)));
                }
                p.for_each_expr(&mut |e| stack.push(Step::Expr(e)));
            }
            Step::Expr(e) => {
                if !seen.insert(std::ptr::from_ref(e) as usize) {
                    continue;
                }
                if let ExprNode::Subquery { plan, .. } = &e.node {
                    stack.push(Step::Plan(plan));
                }
                e.for_each_child(&mut |c| stack.push(Step::Expr(c)));
            }
        }
    }
    false
}

struct Lowerer {
    source: SourceId,
    depth: usize,
    /// The whole statement: `FAILED_TO_PARSE_TOO_COMPLEX` refers to it.
    root: Span,
    /// The `WINDOW` clauses around the expression being lowered, innermost
    /// last; `None` stands for a subquery expression's boundary (Spark's
    /// `WindowsSubstitution` does not enter subquery plans).
    windows: Vec<Option<Arc<WindowDefs>>>,
    /// How many `WITH RECURSIVE` queries enclose the body being lowered:
    /// there `LIMIT ALL` stays a limit (of `i32::MAX` rows), because it
    /// lifts the recursion row limit of the CTE it reads.
    recursive: usize,
    /// `spark.sql.caseSensitive`: a CTE name matches its references exactly.
    case_sensitive: bool,
    /// The names the session substituted for `IDENTIFIER(..)` clauses: a column at one of these
    /// spans is [`ColumnRef::by_identifier`].
    identifier_spans: Vec<Span>,
    /// In a pipeline definition, where `STREAM t` lowers as a read of `t` ([`lower_definition`]): the
    /// reads lowered from one so far. None anywhere else, where `STREAM` is refused.
    streams: Option<Vec<Origin>>,
}

/// A `WINDOW` clause: each name's specification, references to other
/// names followed (`validate` checked them).
type WindowDefs = Vec<(String, WindowSpec)>;

fn arc<T>(v: T) -> Arc<T> {
    Arc::new(v)
}

/// The definitions of a `WINDOW` clause, as Spark's `AstBuilder` resolves
/// them: a name defined as another name takes that one's specification.
fn window_defs(windows: &[NamedWindow]) -> WindowDefs {
    let spec = |r: &WindowRef| match r {
        WindowRef::Spec(spec) => Some((**spec).clone()),
        WindowRef::Named(_) => None,
    };
    windows
        .iter()
        .filter_map(|w| {
            let s = match &w.window {
                WindowRef::Spec(s) => Some((**s).clone()),
                WindowRef::Named(other) => windows
                    .iter()
                    .find(|d| d.name.value == other.value)
                    .and_then(|d| spec(&d.window)),
            };
            s.map(|s| (w.name.value.clone(), s))
        })
        .collect()
}
impl Lowerer {
    fn origin(&self, span: Span) -> Origin {
        let at = |v: usize| u32::try_from(v).unwrap_or(u32::MAX);
        Origin::sql(
            self.source,
            krishiv_plan::Span::new(at(span.start), at(span.end)),
        )
    }

    fn node(&self, node: PlanNode, span: Span) -> LogicalPlan {
        LogicalPlan::new(node).with_origin(self.origin(span))
    }

    fn ex(&self, node: ExprNode, span: Span) -> IrExpr {
        IrExpr::new(node).with_origin(self.origin(span))
    }

    fn call(&self, name: &str, args: Vec<Arc<IrExpr>>, span: Span) -> IrExpr {
        self.ex(
            ExprNode::Function(FunctionCall {
                sql_operator: None,
                name: name.to_owned(),
                qualifier: Vec::new(),
                arg_names: Vec::new(),
                args,
                distinct: false,
                filter: None,
                within_group: Vec::new(),
            }),
            span,
        )
    }

    /// `expr COLLATE name`: an unknown name is `COLLATION_INVALID_NAME` (with Spark's proposals).
    fn collate(
        &self,
        expr: Arc<IrExpr>,
        name: &str,
        name_span: Span,
        span: Span,
    ) -> Result<IrExpr, ParseError> {
        let collation = krishiv_types::Collation::parse(name).map_err(|e| err(e, name_span))?;
        Ok(self.ex(
            ExprNode::Collate {
                expr,
                collation,
                name: name.to_owned(),
            },
            span,
        ))
    }

    fn op(&self, b: Builtin, args: Vec<IrExpr>, span: Span) -> IrExpr {
        self.call(b.name(), args.into_iter().map(arc).collect(), span)
    }

    /// A call SQL operator syntax builds: `pretty` is Spark's name of the expression it becomes
    /// (`FunctionCall::sql_operator`), which a star among `args` is refused by.
    fn operator(&self, name: &str, pretty: &str, args: Vec<Arc<IrExpr>>, span: Span) -> IrExpr {
        let mut call = self.call(name, args, span);
        if let ExprNode::Function(f) = &mut call.node {
            f.sql_operator = Some(pretty.to_owned());
        }
        call
    }

    /// [`Self::operator`] of a builtin.
    fn op_sql(&self, b: Builtin, pretty: &str, args: Vec<IrExpr>, span: Span) -> IrExpr {
        self.operator(b.name(), pretty, args.into_iter().map(arc).collect(), span)
    }

    fn not(&self, e: IrExpr, negated: bool, span: Span) -> IrExpr {
        if negated {
            self.op_sql(Builtin::Not, "not", vec![e], span)
        } else {
            e
        }
    }

    /// Runs `f` one level deeper, on a fresh stack every `STEP` levels.
    fn deeper<T: Send>(&mut self, f: impl FnOnce(&mut Self) -> R<T> + Send) -> R<T> {
        self.depth += 1;
        let root = self.root;
        let r = if self.depth.is_multiple_of(STEP) {
            on_big_stack(|| f(self)).unwrap_or_else(|| Err(err(FailedToParseTooComplex {}, root)))
        } else {
            f(self)
        };
        self.depth -= 1;
        r
    }

    fn query(&mut self, q: &Query) -> R<LogicalPlan> {
        self.deeper(|l| l.query_inner(q))
    }

    /// A subquery expression's query: the `WINDOW` clauses around it do
    /// not reach into it.
    fn subquery(&mut self, q: &Query) -> R<LogicalPlan> {
        self.windows.push(None);
        let r = self.query(q);
        self.windows.pop();
        r
    }

    /// Runs `f` with the definitions of `windows` in scope.
    fn with_windows<T>(
        &mut self,
        windows: &[NamedWindow],
        f: impl FnOnce(&mut Self) -> R<T>,
    ) -> R<T> {
        if windows.is_empty() {
            return f(self);
        }
        self.windows.push(Some(Arc::new(window_defs(windows))));
        let r = f(self);
        self.windows.pop();
        r
    }

    /// `OVER name`, as Spark's `WindowsSubstitution` resolves it: the
    /// innermost `WINDOW` clause around decides (a name it lacks is
    /// `MISSING_WINDOW_SPECIFICATION`); with none around, the name stays
    /// for the analyzer, which reports it once the operator's input
    /// resolved.
    fn named_window(&mut self, name: &Ident, span: Span) -> R<WindowSpecRef> {
        let scope = self.windows.last().cloned().flatten();
        match scope {
            None => Ok(WindowSpecRef::Named(name.value.clone())),
            Some(defs) => match defs.iter().find(|(n, _)| *n == name.value) {
                Some((_, spec)) => Ok(WindowSpecRef::Spec(self.window_spec(spec)?)),
                None => Err(err(
                    MissingWindowSpecification {
                        window_name: name.value.clone(),
                        docroot: "https://spark.apache.org/docs/latest".to_owned(),
                    },
                    span,
                )),
            },
        }
    }

    /// `(PARTITION BY ... ORDER BY ... frame)`; `DISTRIBUTE BY` and
    /// `CLUSTER BY` partition, `SORT BY` orders, as in Spark.
    fn window_spec(&mut self, w: &WindowSpec) -> R<IrWindowSpec> {
        let partition_by = w
            .partition_by
            .iter()
            .map(|e| self.arg(e))
            .collect::<R<Vec<_>>>()?;
        let order_by = w
            .order_by
            .iter()
            .map(|s| self.sort_item(s))
            .collect::<R<Vec<_>>>()?;
        let frame = match &w.frame {
            None => None,
            Some(f) => Some(IrWindowFrame {
                units: match f.units {
                    FrameUnits::Rows => IrFrameUnits::Rows,
                    FrameUnits::Range => IrFrameUnits::Range,
                },
                lower: self.frame_bound(&f.start)?,
                upper: match &f.end {
                    Some(b) => self.frame_bound(b)?,
                    None => IrFrameBound::CurrentRow,
                },
            }),
        };
        Ok(IrWindowSpec {
            partition_by,
            order_by,
            frame,
        })
    }

    /// A frame bound; `n PRECEDING` is `-(n)`, as Spark's `AstBuilder`
    /// writes it.
    fn frame_bound(&mut self, b: &FrameBound) -> R<IrFrameBound> {
        Ok(match &b.kind {
            FrameBoundKind::UnboundedPreceding => IrFrameBound::UnboundedPreceding,
            FrameBoundKind::UnboundedFollowing => IrFrameBound::UnboundedFollowing,
            FrameBoundKind::CurrentRow => IrFrameBound::CurrentRow,
            FrameBoundKind::Preceding(e) => {
                let value = self.expr(e)?;
                IrFrameBound::Offset(arc(self.op(Builtin::Negative, vec![value], b.span)))
            }
            FrameBoundKind::Following(e) => IrFrameBound::Offset(self.arg(e)?),
        })
    }

    fn query_inner(&mut self, q: &Query) -> R<LogicalPlan> {
        // Kept for the definitions as well as the body: a later definition
        // may read a recursive one under `LIMIT ALL`.
        let recursive = q.with.as_ref().is_some_and(|w| w.recursive);
        self.recursive += usize::from(recursive);
        let planned = self.query_with(q);
        self.recursive -= usize::from(recursive);
        planned
    }

    fn query_with(&mut self, q: &Query) -> R<LogicalPlan> {
        let mut plan = self.with_windows(&q.windows, |l| {
            let plan = l.body(&q.body)?;
            l.organize(plan, q)
        })?;
        if let Some(with) = &q.with {
            let mut ctes = Vec::new();
            for c in &with.ctes {
                let max_level = match &c.max_recursion_level {
                    None => None,
                    Some(n) if with.recursive => Some(
                        n.parse::<u32>()
                            .map_err(|_| unsupported("MAX RECURSION LEVEL", c.span))?,
                    ),
                    Some(_) => return Err(unsupported("MAX RECURSION LEVEL", c.span)),
                };
                let mut body = self.query(&c.query)?;
                let columns: Vec<String> = c.columns.iter().map(|i| i.value.clone()).collect();
                if with.recursive && reads_table(&body, &c.name.value, self.case_sensitive) {
                    body = self.recursive_cte(&body, c, &columns, max_level)?;
                }
                if !columns.is_empty() {
                    body = self.node(
                        PlanNode::SubqueryAlias {
                            input: arc(body),
                            alias: c.name.value.clone(),
                            columns,
                        },
                        c.span,
                    );
                }
                ctes.push(Cte {
                    name: c.name.value.clone(),
                    plan: arc(body),
                });
            }
            plan = self.node(
                PlanNode::WithCte {
                    input: arc(plan),
                    ctes,
                },
                q.span,
            );
        }
        Ok(plan)
    }

    /// `WITH RECURSIVE name AS (anchor UNION ALL recursive)`, `body` being
    /// the lowered query: Spark's `UnionLoop`. The recursive term is
    /// wrapped in a `WithCte` that defines `name` as the loop's reference,
    /// so the name resolves there as any CTE does. A definition that reads
    /// its own name in any other shape is `INVALID_RECURSIVE_CTE`; `UNION`
    /// without `ALL` is `UNION_NOT_SUPPORTED_IN_RECURSIVE_CTE`.
    fn recursive_cte(
        &mut self,
        body: &LogicalPlan,
        c: &crate::ast::Cte,
        columns: &[String],
        max_level: Option<u32>,
    ) -> R<LogicalPlan> {
        let name = &c.name.value;
        // `WITH x AS (..) anchor UNION ALL recursive`: the local definitions
        // are in scope of both terms and may not read the name themselves.
        let (mut locals, mut inner) = (Vec::new(), body);
        while let PlanNode::WithCte { input, ctes } = &inner.node {
            locals.extend(ctes.iter().cloned());
            inner = input;
        }
        if locals
            .iter()
            .any(|l| reads_table(&l.plan, name, self.case_sensitive))
        {
            return Err(err(InvalidRecursiveCte {}, c.span));
        }
        let (anchor, recursive) = match &inner.node {
            PlanNode::Union {
                inputs,
                by_name: false,
                ..
            } if inputs.len() == 2
                && !reads_table(&inputs[0], name, self.case_sensitive)
                && reads_table(&inputs[1], name, self.case_sensitive) =>
            {
                (Arc::clone(&inputs[0]), Arc::clone(&inputs[1]))
            }
            PlanNode::Distinct { input }
                if matches!(&input.node, PlanNode::Union { inputs, .. }
                    if inputs.len() == 2
                        && !reads_table(&inputs[0], name, self.case_sensitive)
                        && reads_table(&inputs[1], name, self.case_sensitive)) =>
            {
                return Err(err(UnionNotSupportedInRecursiveCte {}, c.span));
            }
            _ => return Err(err(InvalidRecursiveCte {}, c.span)),
        };
        let (anchor, recursive) = if locals.is_empty() {
            (anchor, recursive)
        } else {
            let scoped = |input| {
                arc(self.node(
                    PlanNode::WithCte {
                        input,
                        ctes: locals.clone(),
                    },
                    c.span,
                ))
            };
            (scoped(anchor), scoped(recursive))
        };
        // Unique per process: loops of separately lowered plans (views,
        // SQL functions, DataFrames) meet in one analysis.
        static NEXT_LOOP: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let id = NEXT_LOOP.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut reference = self.node(
            PlanNode::UnionLoopRef {
                id,
                output: Vec::new(),
            },
            c.span,
        );
        if !columns.is_empty() {
            reference = self.node(
                PlanNode::SubqueryAlias {
                    input: arc(reference),
                    alias: name.clone(),
                    columns: columns.to_vec(),
                },
                c.span,
            );
        }
        let recursive = self.node(
            PlanNode::WithCte {
                input: recursive,
                ctes: vec![Cte {
                    name: name.clone(),
                    plan: arc(reference),
                }],
            },
            c.span,
        );
        Ok(self.node(
            PlanNode::UnionLoop {
                id,
                anchor,
                recursive: arc(recursive),
                max_level,
                limit: None,
                output: Vec::new(),
            },
            c.span,
        ))
    }

    /// `FROM ... SELECT ... [SELECT ...]`: the shared `FROM` lowered
    /// once, its plan shared across the bodies (as Spark's
    /// `AstBuilder.visitFromStatement` shares its `from` plan), every
    /// body reading it. One body reads as itself; several combine with
    /// `UNION ALL` (the analyzer coerces the branches); none returns
    /// the relation, as Spark does for a bare `FROM t`.
    fn multi_select_from(&mut self, f: &FromStatement) -> R<LogicalPlan> {
        let from = arc(self.from(&f.from)?);
        let mut inputs = Vec::with_capacity(f.bodies.len());
        for body in &f.bodies {
            let plan = match &body.body.kind {
                SetExprKind::Select(s) => self.with_windows(&body.windows, |l| {
                    let inner = l.select_over(s, (*from).clone())?;
                    l.organize(inner, body)
                })?,
                _ => return Err(unsupported("FROM ... SELECT with a set body", f.span)),
            };
            inputs.push(arc(plan));
        }
        if inputs.is_empty() {
            return Ok(match Arc::try_unwrap(from) {
                Ok(plan) => plan,
                Err(shared) => (*shared).clone(),
            });
        }
        if inputs.len() == 1 {
            return Ok(match Arc::try_unwrap(inputs.remove(0)) {
                Ok(plan) => plan,
                Err(shared) => (*shared).clone(),
            });
        }
        Ok(self.node(
            PlanNode::Union {
                inputs,
                by_name: false,
                allow_missing_columns: false,
            },
            f.span,
        ))
    }

    /// A query body: a `SELECT`, a set operation, a table, ...
    fn body(&mut self, body: &SetExpr) -> R<LogicalPlan> {
        Ok(match &body.kind {
            SetExprKind::Pipe(p) => self.pipe(p)?,
            SetExprKind::Transform(_) => return Err(unsupported("TRANSFORM", body.span)),
            SetExprKind::Select(s) => self.select(s, s.from.as_ref())?,
            SetExprKind::Query(inner) => self.query(inner)?,
            SetExprKind::DynamicTable(_) => return Err(unsupported("IDENTIFIER()", body.span)),
            SetExprKind::Table(name) => self.node(
                PlanNode::Read(ReadSource::Table {
                    time_travel: None,
                    name: name.parts.iter().map(|p| p.value.clone()).collect(),
                    options: BTreeMap::new(),
                }),
                name.span,
            ),
            SetExprKind::FromStatement(f) => self.multi_select_from(f)?,
            SetExprKind::SetOp {
                op,
                quantifier,
                left,
                right,
            } => {
                let left = arc(self.deeper(|l| l.body(left))?);
                let right = arc(self.deeper(|l| l.body(right))?);
                self.set_operation(*op, *quantifier, left, right, body.span)
            }
            SetExprKind::Values(v) => {
                let plan = self.inline_table(&v.rows, v.alias.as_ref(), v.span)?;
                match &v.alias {
                    None => plan,
                    Some(a) => self.with_alias(plan, a, v.span),
                }
            }
        })
    }

    /// `left op right` as Spark's `visitSetOperationImpl` builds it:
    /// `UNION` is a `Union` (under `Distinct` unless `ALL`), the rest a
    /// `SetOp`.
    fn set_operation(
        &mut self,
        op: SetOperator,
        quantifier: Option<SetQuantifier>,
        left: Arc<LogicalPlan>,
        right: Arc<LogicalPlan>,
        span: Span,
    ) -> LogicalPlan {
        let all = quantifier == Some(SetQuantifier::All);
        let op = match op {
            SetOperator::Union => {
                let union = self.node(
                    PlanNode::Union {
                        inputs: vec![left, right],
                        by_name: false,
                        allow_missing_columns: false,
                    },
                    span,
                );
                return if all {
                    union
                } else {
                    self.node(PlanNode::Distinct { input: arc(union) }, span)
                };
            }
            SetOperator::Intersect => krishiv_plan::SetOperation::Intersect,
            SetOperator::Except => krishiv_plan::SetOperation::Except,
        };
        self.node(
            PlanNode::SetOp {
                left,
                right,
                op,
                all,
            },
            span,
        )
    }

    /// A `HAVING` condition as Spark's `AstBuilder` reads it: a predicate, or else cast to boolean.
    fn having_predicate(&mut self, h: &Expr) -> R<Arc<IrExpr>> {
        let predicate = self.expr(h)?;
        Ok(arc(if is_predicate(&predicate) {
            predicate
        } else {
            let span = h.span;
            self.ex(
                ExprNode::Cast {
                    expr: arc(predicate),
                    to: krishiv_types::DataType::Boolean,
                    mode: CastMode::Default,
                },
                span,
            )
        }))
    }

    /// `ORDER BY`, `SORT BY`, `OFFSET` and `LIMIT` of `q` over `plan`.
    fn organize(&mut self, plan: LogicalPlan, q: &Query) -> R<LogicalPlan> {
        self.organize_parts(
            plan,
            &Organization {
                order_by: &q.order_by,
                cluster_by: &q.cluster_by,
                distribute_by: &q.distribute_by,
                sort_by: &q.sort_by,
                order_span: q.order_span,
                offset: q.offset.as_ref(),
                limit: q.limit.as_ref(),
                span: q.organization_span.unwrap_or(q.span),
            },
        )
    }

    /// The clauses of [`Self::organize`] given as parts, which a pipe
    /// operator shares.
    fn organize_parts(&mut self, mut plan: LogicalPlan, q: &Organization<'_>) -> R<LogicalPlan> {
        // `DISTRIBUTE BY` and `CLUSTER BY` repartition; `CLUSTER BY` then
        // sorts each partition by the same expressions, ascending (Spark's
        // `withQueryResultClauses`). Validation allowed one of them only.
        for (exprs, sorts) in [(q.distribute_by, false), (q.cluster_by, true)] {
            if exprs.is_empty() {
                continue;
            }
            // Spark's errors cite the clauses (`queryOrganization`).
            let span = q.span;
            let lowered = exprs
                .iter()
                .map(|e| self.expr(e).map(arc))
                .collect::<R<Vec<_>>>()?;
            // `CLUSTER BY` sorts by the same expressions, lowered once.
            let order: Vec<SortOrder> = if sorts {
                lowered
                    .iter()
                    .map(|x| SortOrder::asc(Arc::clone(x)))
                    .collect()
            } else {
                Vec::new()
            };
            plan = self.node(
                PlanNode::Repartition {
                    input: arc(plan),
                    exprs: lowered,
                },
                span,
            );
            if sorts {
                plan = self.node(
                    PlanNode::Sort {
                        input: arc(plan),
                        order,
                        global: false,
                    },
                    span,
                );
            }
        }
        for (items, global) in [(q.order_by, true), (q.sort_by, false)] {
            if !items.is_empty() {
                let order = items.iter().map(|s| self.sort_item(s)).collect::<R<_>>()?;
                // Spark's errors cite the ORDER BY clause.
                let span = q.order_span.filter(|_| global).unwrap_or(q.span);
                plan = self.node(
                    PlanNode::Sort {
                        input: arc(plan),
                        order,
                        global,
                    },
                    span,
                );
            }
        }
        // `LIMIT n OFFSET m` skips `m` rows, then keeps `n`.
        if let Some(offset) = q.offset {
            let offset_expr = arc(self.expr(offset)?);
            plan = self.node(
                PlanNode::Offset {
                    input: arc(plan),
                    offset: offset_expr,
                },
                offset.span,
            );
        }
        if let Some(limit) = q.limit
            && (limit.value.is_some() || self.recursive > 0)
        {
            let limit_expr = match &limit.value {
                Some(v) => arc(self.expr(v)?),
                None => arc(IrExpr::literal(IrLiteral::Integer(i32::MAX))),
            };
            plan = self.node(
                PlanNode::Limit {
                    input: arc(plan),
                    limit: limit_expr,
                },
                limit.span,
            );
        }
        Ok(plan)
    }

    pub(super) fn sort_order(&mut self, s: &SortItem) -> R<SortOrder> {
        self.sort_item(s)
    }

    fn sort_item(&mut self, s: &SortItem) -> R<SortOrder> {
        let expr = arc(self.expr(&s.expr)?);
        let asc = s.asc.unwrap_or(true);
        let mut o = if asc {
            SortOrder::asc(expr)
        } else {
            SortOrder::desc(expr)
        };
        if let Some(first) = s.nulls_first {
            o.nulls = if first {
                krishiv_plan::NullOrdering::NullsFirst
            } else {
                krishiv_plan::NullOrdering::NullsLast
            };
        }
        Ok(o)
    }

    /// A `SELECT` with its `DISTINCT` and hints: as Spark's AstBuilder,
    /// the hints wrap the rest, the first one outermost.
    fn select(&mut self, s: &Select, from: Option<&FromClause>) -> R<LogicalPlan> {
        let plan = self.with_windows(&s.windows, |l| {
            let input = match from {
                Some(from) => l.from(from)?,
                None => l.node(PlanNode::OneRowRelation, s.span),
            };
            l.select_list(s, input)
        })?;
        self.select_wrap(s, plan)
    }

    /// A `SELECT` over an already-lowered input: the bodies of a
    /// `FROM ... SELECT` statement share one. The input lowered before
    /// the body's `WINDOW` clause is in scope, as Spark lowers the
    /// shared `FROM` once outside the bodies.
    fn select_over(&mut self, s: &Select, input: LogicalPlan) -> R<LogicalPlan> {
        let plan = self.with_windows(&s.windows, |l| l.select_list(s, input))?;
        self.select_wrap(s, plan)
    }

    /// A `SELECT`'s `DISTINCT` and hints around its lowered list.
    fn select_wrap(&mut self, s: &Select, plan: LogicalPlan) -> R<LogicalPlan> {
        self.wrap_distinct_hints(plan, s.quantifier, &s.hints, s.span)
    }

    fn wrap_distinct_hints(
        &mut self,
        mut plan: LogicalPlan,
        quantifier: Option<SetQuantifier>,
        hints: &[Hint],
        span: Span,
    ) -> R<LogicalPlan> {
        if quantifier == Some(SetQuantifier::Distinct) {
            plan = self.node(PlanNode::Distinct { input: arc(plan) }, span);
        }
        for h in hints.iter().rev() {
            let params = h
                .params
                .iter()
                .map(|e| self.arg(e))
                .collect::<R<Vec<_>>>()?;
            plan = self.node(
                PlanNode::Hint {
                    input: arc(plan),
                    name: h.name.value.clone(),
                    params,
                },
                h.span,
            );
        }
        Ok(plan)
    }

    fn select_item(&mut self, item: &SelectItem) -> R<Arc<IrExpr>> {
        let e = self.expr(&item.expr)?;
        Ok(arc(match &item.alias {
            None => e,
            Some(Alias::Name(name)) => self.ex(
                ExprNode::Alias {
                    expr: arc(e),
                    name: name.value.clone(),
                },
                item.span,
            ),
            Some(Alias::List(l)) => self.ex(
                ExprNode::MultiAlias {
                    expr: arc(e),
                    names: l.iter().map(|n| n.value.clone()).collect(),
                },
                item.span,
            ),
        }))
    }

    /// `LATERAL VIEW [OUTER] generator(arg) table AS columns` over `plan`:
    /// a [`PlanNode::Generate`] per view, in order, as Spark's `AstBuilder`
    /// stacks them. The one-argument generators (`explode`, `posexplode`,
    /// `inline`, `variant_explode` and their `_outer` forms), `stack` and
    /// `json_tuple` are lowered.
    fn lateral_views(&mut self, mut plan: LogicalPlan, views: &[LateralView]) -> R<LogicalPlan> {
        for v in views {
            let [name] = &v.function.parts[..] else {
                return Err(unsupported("a qualified generator name", v.span));
            };
            let lower = name.value.to_ascii_lowercase();
            // `stack` and `json_tuple` are generated as `inline` over the rows the
            // analyzer builds from the call itself (`Resolver::generate_node`).
            if matches!(lower.as_str(), "stack" | "json_tuple") {
                let args = v
                    .args
                    .iter()
                    .map(|a| self.expr(a).map(arc))
                    .collect::<R<Vec<_>>>()?;
                let call = arc(self.call(&lower, args, v.span));
                plan = self.node(
                    PlanNode::Generate {
                        input: arc(plan),
                        kind: krishiv_plan::GeneratorKind::Inline,
                        outer: v.outer,
                        arg: call,
                        output: Vec::new(),
                        names: v.columns.iter().map(|c| c.value.clone()).collect(),
                        qualifier: Some(v.table.value.clone()),
                    },
                    v.span,
                );
                continue;
            }
            let Some((kind, outer_name)) = krishiv_plan::GeneratorKind::of_name(&lower) else {
                return Err(unsupported(
                    &format!("the generator function {}", name.value),
                    v.span,
                ));
            };
            let [arg] = &v.args[..] else {
                return Err(err(
                    WrongNumArgsWithoutSuggestion {
                        function_name: format!("`{}`", name.value),
                        expected_num: "1".to_owned(),
                        actual_num: v.args.len().to_string(),
                        docroot: "https://spark.apache.org/docs/latest".to_owned(),
                    },
                    v.span,
                ));
            };
            let arg = arc(self.expr(arg)?);
            plan = self.node(
                PlanNode::Generate {
                    input: arc(plan),
                    kind,
                    outer: v.outer || outer_name,
                    arg,
                    output: Vec::new(),
                    names: v.columns.iter().map(|c| c.value.clone()).collect(),
                    qualifier: Some(v.table.value.clone()),
                },
                v.span,
            );
        }
        Ok(plan)
    }

    /// The generator a select item is, when its expression is a call of
    /// `explode`, `posexplode`, `inline` or one of their `_outer` forms:
    /// the kind, whether it is `_outer`, and the arguments.
    fn generator_of(
        e: &Expr,
    ) -> Option<(
        krishiv_plan::GeneratorKind,
        bool,
        &[crate::ast::FunctionArg],
        &Ident,
    )> {
        let ExprKind::Function(f) = &e.kind else {
            return None;
        };
        let name = Self::builtin_call_name(f)?;
        let lower = name.value.to_ascii_lowercase();
        // `stack` is `inline` over an array of structs ([`Self::generator_arg`]).
        let (kind, outer) = match lower.as_str() {
            "stack" => (krishiv_plan::GeneratorKind::Inline, false),
            other => krishiv_plan::GeneratorKind::of_name(other)?,
        };
        // `variant_explode` is a table function only: in a select list the
        // analyzer refuses it (`NOT_A_SCALAR_FUNCTION`; Spark 4.2.0).
        if kind == krishiv_plan::GeneratorKind::VariantExplode {
            return None;
        }
        // A window, a filter, DISTINCT or `WITHIN GROUP` makes it no generator
        // call (the analyzer's refusals; Spark 4.2.0).
        (f.over.is_none()
            && f.filter.is_none()
            && f.quantifier.is_none()
            && f.within_group.is_empty())
        .then_some((kind, outer, f.args.as_slice(), name))
    }

    /// The name of a call that may be a built-in: unqualified, or qualified `builtin.` /
    /// `system.builtin.` from Spark 4.2 on (`f.builtin`).
    fn builtin_call_name(f: &crate::ast::Function) -> Option<&Ident> {
        match &f.name.parts[..] {
            [name] => Some(name),
            [.., name] if f.builtin => Some(name),
            _ => None,
        }
    }

    /// Whether `e` calls a built-in aggregate function outside a window
    /// (so a select list holding it aggregates even without `GROUP BY`).
    fn has_aggregate_call(e: &Expr) -> bool {
        if let ExprKind::Function(f) = &e.kind
            && f.over.is_none()
            && let Some(name) = Self::builtin_call_name(f)
            && krishiv_plan::analyzer::BuiltinFunctions::is_aggregate(&name.value)
        {
            return true;
        }
        let mut found = false;
        e.for_each_child(&mut |c| found = found || Self::has_aggregate_call(c));
        found
    }

    /// A named argument of a generator (not `stack`) must carry the one parameter's name in Spark's builders.
    fn check_generator_param(name: &Ident, arg: &crate::ast::FunctionArg) -> R<()> {
        let Some(given) = &arg.name else {
            return Ok(());
        };
        let lower = name.value.to_ascii_lowercase();
        let param = if lower.starts_with("explode") || lower.starts_with("posexplode") {
            "collection"
        } else {
            "input"
        };
        if given.value.eq_ignore_ascii_case(param) {
            return Ok(());
        }
        Err(err(
            UnrecognizedParameterName {
                routine_name: format!("`{}`", name.value),
                argument_name: format!("`{}`", given.value),
                proposal: format!("`{param}`"),
            },
            arg.span,
        ))
    }

    /// The one argument a generator call reads: the argument of `explode`,
    /// `posexplode` and `inline`, or for `stack(n, e1, ..., ek)` the array
    /// of `n` structs `inline` generates the rows from (`col0`, `col1`, ...
    /// the fields; a short last row is padded with NULL), as Spark's
    /// `Stack` generates them.
    fn generator_arg(
        &mut self,
        name: &Ident,
        args: &[crate::ast::FunctionArg],
        span: Span,
    ) -> R<Arc<IrExpr>> {
        let wrong = |expected: &str, actual: usize| {
            err(
                WrongNumArgsWithoutSuggestion {
                    function_name: format!("`{}`", name.value),
                    expected_num: expected.to_owned(),
                    actual_num: actual.to_string(),
                    docroot: "https://spark.apache.org/docs/latest".to_owned(),
                },
                span,
            )
        };
        if !name.value.eq_ignore_ascii_case("stack") {
            let [arg] = args else {
                return Err(wrong("1", args.len()));
            };
            Self::check_generator_param(name, arg)?;
            return self.arg(&arg.expr);
        }
        if let Some(a) = args.iter().find(|a| a.name.is_some()) {
            return Err(err(
                NamedParametersNotSupported {
                    function_name: format!("`{}`", name.value),
                },
                a.span,
            ));
        }
        if args.len() < 2 {
            return Err(wrong("> 1", args.len()));
        }
        // The analyzer types the call and generates the rows from it.
        let call_args = args
            .iter()
            .map(|a| self.arg(&a.expr))
            .collect::<R<Vec<_>>>()?;
        Ok(arc(self.call("stack", call_args, span)))
    }

    fn expr(&mut self, e: &Expr) -> R<IrExpr> {
        self.deeper(|l| l.expr_inner(e))
    }

    fn arg(&mut self, e: &Expr) -> R<Arc<IrExpr>> {
        self.expr(e).map(arc)
    }

    #[expect(clippy::too_many_lines, reason = "one arm per expression kind")]
    fn expr_inner(&mut self, e: &Expr) -> R<IrExpr> {
        let sp = e.span;
        Ok(match &e.kind {
            ExprKind::Literal(v) => self.ex(literal(v, sp)?, sp),
            ExprKind::Keyword(k) => {
                self.ex(ExprNode::Literal(IrLiteral::String(k.value.clone())), sp)
            }
            ExprKind::Column(parts) => {
                self.column(parts.iter().map(|p| p.value.clone()).collect(), sp)
            }
            ExprKind::Field(..) => {
                // `a.b.c` written through parentheses: a longer name.
                let mut fields = Vec::new();
                let mut base = e;
                loop {
                    match &base.kind {
                        ExprKind::Field(inner, f) => {
                            fields.push(f.value.clone());
                            base = inner;
                        }
                        // Parentheses make no node: `(t.a).b` is `t.a.b`.
                        ExprKind::Nested(inner) => base = inner,
                        _ => break,
                    }
                }
                let sp = base.span;
                if let ExprKind::Column(parts) = &base.kind {
                    let mut name: Vec<String> = parts.iter().map(|p| p.value.clone()).collect();
                    name.extend(fields.into_iter().rev());
                    self.column(name, sp)
                } else {
                    // `f(x).y`: field access on an expression.
                    let mut base = self.expr(base)?;
                    for name in fields.into_iter().rev() {
                        base = self.ex(
                            ExprNode::Field {
                                base: arc(base),
                                name,
                            },
                            sp,
                        );
                    }
                    base
                }
            }
            ExprKind::Wildcard {
                qualifier,
                except,
                regex,
            } => self.ex(
                ExprNode::Star(Star {
                    replace: Vec::new(),
                    position: None,
                    qualifier: qualifier.iter().map(|p| p.value.clone()).collect(),
                    except: except
                        .iter()
                        .map(|n| n.parts.iter().map(|p| p.value.clone()).collect())
                        .collect(),
                    regex: regex.as_deref().map(str::to_owned),
                    plan_id: None,
                }),
                sp,
            ),
            ExprKind::Unary(op, inner) => {
                let (name, pretty) = match op {
                    // Unary `-` keeps `"-"` so the analyzer sees it apart
                    // from the function `negative(x)` (Spark's `UnaryMinus`
                    // with and without its `FUNC_ALIAS`).
                    UnaryOp::Minus => ("-", "unaryminus"),
                    UnaryOp::Plus => ("positive", "positive"),
                    UnaryOp::BitNot => ("~", "bitwisenot"),
                };
                let arg = self.arg(inner)?;
                self.operator(name, pretty, vec![arg], sp)
            }
            ExprKind::Binary(l, op, r) => {
                let (l, r) = (self.expr(l)?, self.expr(r)?);
                // Each with Spark's pretty name of the expression it builds.
                let (name, pretty) = match op {
                    BinaryOp::NotEq => {
                        let eq = self.op_sql(Builtin::Eq, "equalto", vec![l, r], sp);
                        return Ok(self.not(eq, true, sp));
                    }
                    BinaryOp::Or => (Builtin::Or.name(), "or"),
                    BinaryOp::And => (Builtin::And.name(), "and"),
                    BinaryOp::Eq => (Builtin::Eq.name(), "equalto"),
                    BinaryOp::Lt => (Builtin::Lt.name(), "lessthan"),
                    BinaryOp::LtEq => (Builtin::LtEq.name(), "lessthanorequal"),
                    BinaryOp::Gt => (Builtin::Gt.name(), "greaterthan"),
                    BinaryOp::GtEq => (Builtin::GtEq.name(), "greaterthanorequal"),
                    BinaryOp::NullSafeEq => (Builtin::EqNullSafe.name(), "equalnullsafe"),
                    BinaryOp::Plus => (Builtin::Add.name(), "add"),
                    BinaryOp::Minus => (Builtin::Subtract.name(), "subtract"),
                    BinaryOp::Multiply => (Builtin::Multiply.name(), "multiply"),
                    BinaryOp::Divide => (Builtin::Divide.name(), "divide"),
                    BinaryOp::Modulo => (Builtin::Remainder.name(), "remainder"),
                    BinaryOp::Concat => (Builtin::Concat.name(), "concat"),
                    BinaryOp::IntegerDivide => ("div", "integraldivide"),
                    BinaryOp::BitAnd => ("&", "bitwiseand"),
                    BinaryOp::BitOr => ("|", "bitwiseor"),
                    BinaryOp::BitXor => ("^", "bitwisexor"),
                    BinaryOp::ShiftLeft => ("<<", "<<"),
                    BinaryOp::ShiftRight => (">>", ">>"),
                    BinaryOp::ShiftRightUnsigned => (">>>", ">>>"),
                };
                self.operator(name, pretty, vec![arc(l), arc(r)], sp)
            }
            ExprKind::Not(inner) => {
                let v = self.expr(inner)?;
                self.not(v, true, sp)
            }
            ExprKind::IsNull { expr, negated } => {
                let (b, pretty) = if *negated {
                    (Builtin::IsNotNull, "isnotnull")
                } else {
                    (Builtin::IsNull, "isnull")
                };
                let v = self.expr(expr)?;
                self.op_sql(b, pretty, vec![v], sp)
            }
            ExprKind::IsTruth {
                expr,
                truth,
                negated,
            } => {
                let v = self.expr(expr)?;
                match truth {
                    // Spark's `IsUnknown` / `IsNotUnknown` have an empty pretty name.
                    Truth::Unknown => {
                        let b = if *negated {
                            Builtin::IsNotNull
                        } else {
                            Builtin::IsNull
                        };
                        self.op_sql(b, "", vec![v], sp)
                    }
                    t => {
                        let lit =
                            self.ex(ExprNode::Literal(IrLiteral::Boolean(*t == Truth::True)), sp);
                        let eq =
                            self.op_sql(Builtin::EqNullSafe, "equalnullsafe", vec![v, lit], sp);
                        self.not(eq, *negated, sp)
                    }
                }
            }
            ExprKind::IsDistinctFrom {
                left,
                right,
                negated,
            } => {
                let (l, r) = (self.expr(left)?, self.expr(right)?);
                let eq = self.op_sql(Builtin::EqNullSafe, "equalnullsafe", vec![l, r], sp);
                self.not(eq, !negated, sp)
            }
            // Spark's errors cite a predicate from its keyword (or `NOT`).
            ExprKind::Between {
                expr,
                low,
                high,
                negated,
                op,
            } => {
                let args = vec![self.expr(expr)?, self.expr(low)?, self.expr(high)?];
                let b = self.op(Builtin::Between, args, *op);
                self.not(b, *negated, *op)
            }
            ExprKind::InList {
                expr,
                list,
                negated,
                op,
            } => {
                let mut args = vec![self.arg(expr)?];
                for item in list {
                    args.push(self.arg(item)?);
                }
                let b = self.operator(Builtin::In.name(), "in", args, *op);
                self.not(b, *negated, *op)
            }
            ExprKind::InSubquery {
                expr,
                query,
                negated,
                op,
            } => {
                let values = match &expr.kind {
                    ExprKind::Row(items) if items.iter().all(|i| i.alias.is_none()) => {
                        items.iter().map(|i| self.arg(&i.expr)).collect::<R<_>>()?
                    }
                    _ => vec![self.arg(expr)?],
                };
                let plan = arc(self.subquery(query)?);
                let s = self.ex(
                    ExprNode::Subquery {
                        kind: SubqueryKind::In(values),
                        plan,
                    },
                    *op,
                );
                self.not(s, *negated, *op)
            }
            ExprKind::Like {
                expr,
                pattern,
                escape,
                negated,
                case_insensitive,
            } => {
                let (b, pretty) = if *case_insensitive {
                    (Builtin::ILike, "ilike")
                } else {
                    (Builtin::Like, "like")
                };
                let mut args = vec![self.arg(expr)?, self.arg(pattern)?];
                if let Some(esc) = escape {
                    args.push(arc(
                        self.ex(ExprNode::Literal(IrLiteral::String(esc.clone())), sp)
                    ));
                }
                let like = self.operator(b.name(), pretty, args, sp);
                self.not(like, *negated, sp)
            }
            ExprKind::RLike {
                expr,
                pattern,
                negated,
            } => {
                let args = vec![self.expr(expr)?, self.expr(pattern)?];
                let like = self.op_sql(Builtin::RLike, "rlike", args, sp);
                self.not(like, *negated, sp)
            }
            ExprKind::Exists(q) => {
                let plan = arc(self.subquery(q)?);
                self.ex(
                    ExprNode::Subquery {
                        kind: SubqueryKind::Exists,
                        plan,
                    },
                    sp,
                )
            }
            ExprKind::Subquery(q) => {
                let plan = arc(self.subquery(q)?);
                self.ex(
                    ExprNode::Subquery {
                        kind: SubqueryKind::Scalar,
                        plan,
                    },
                    sp,
                )
            }
            ExprKind::Cast {
                expr,
                data_type,
                try_cast,
            } => {
                let to = data_type
                    .without_char_varchar()
                    .to_data_type()
                    .map_err(|e| err(e, data_type.span))?;
                let mode = if *try_cast {
                    CastMode::Try
                } else {
                    CastMode::Default
                };
                let expr = self.arg(expr)?;
                self.ex(ExprNode::Cast { expr, to, mode }, sp)
            }
            ExprKind::Case {
                operand,
                branches,
                else_result,
            } => {
                let operand = operand.as_ref().map(|o| self.arg(o)).transpose()?;
                let mut args = Vec::new();
                for b in branches {
                    let cond = self.arg(&b.condition)?;
                    args.push(match &operand {
                        None => cond,
                        Some(o) => arc(self.operator(
                            Builtin::Eq.name(),
                            "equalto",
                            vec![Arc::clone(o), cond],
                            b.span,
                        )),
                    });
                    args.push(self.arg(&b.result)?);
                }
                if let Some(e) = else_result {
                    args.push(self.arg(e)?);
                }
                self.operator(Builtin::When.name(), "casewhen", args, sp)
            }
            ExprKind::Function(f) => {
                if let Some(dynamic) = &f.dynamic_name {
                    return Err(unsupported("IDENTIFIER() function names", dynamic.span));
                }
                let (qualifier, name) = match &f.name.parts[..] {
                    [name] => (Vec::new(), name),
                    [qualifier @ .., name] => {
                        (qualifier.iter().map(|p| p.value.clone()).collect(), name)
                    }
                    [] => return Err(unsupported("a function name", f.name.span)),
                };
                // `collate(expr, 'name')` is the function form of `expr COLLATE name`.
                if qualifier.is_empty()
                    && !name.quoted
                    && name.value.eq_ignore_ascii_case("collate")
                    && f.args.len() == 2
                    && f.quantifier.is_none()
                    && f.within_group.is_empty()
                    && f.filter.is_none()
                    && f.null_treatment.is_none()
                    && f.over.is_none()
                    && let ExprKind::Literal(Literal::String(text)) = &f.args[1].expr.kind
                {
                    let expr = self.arg(&f.args[0].expr)?;
                    return self.collate(expr, text, f.args[1].expr.span, sp);
                }
                // With `spark.sql.legacy.identifierClause` on, `IDENTIFIER('a.b')`
                // is an ordinary call (the parser builds `dynamic_name` only
                // otherwise): Spark resolves a constant string argument to the
                // column it names.
                if qualifier.is_empty()
                    && !name.quoted
                    && name.value.eq_ignore_ascii_case("identifier")
                    && f.args.len() == 1
                    && f.quantifier.is_none()
                    && f.within_group.is_empty()
                    && f.filter.is_none()
                    && f.null_treatment.is_none()
                    && f.over.is_none()
                    && let ExprKind::Literal(Literal::String(text)) = &f.args[0].expr.kind
                    && let Some(parts) = multipart_identifier(text)
                {
                    return Ok(self.column(parts, sp));
                }
                // `WITHIN GROUP (ORDER BY ...)` rides along for the analyzer:
                // the ordered-set aggregates lower it into their arguments,
                // any other function keeps Spark's
                // `FUNCTION_WITH_UNSUPPORTED_SYNTAX` error (raised during
                // analysis, which quotes the call).
                if f.null_treatment.is_some() && !takes_null_treatment(&name.value) {
                    return Err(unsupported("IGNORE NULLS and RESPECT NULLS", sp));
                }
                let mut args = Vec::new();
                let mut arg_names = Vec::new();
                let mut any_named = false;
                for a in &f.args {
                    if let Some(n) = &a.name {
                        any_named = true;
                        arg_names.push(Some(n.value.clone()));
                    } else {
                        arg_names.push(None);
                    }
                    args.push(self.arg(&a.expr)?);
                }
                if !any_named {
                    arg_names.clear();
                }
                // Spark's builder of `lag` and `lead`: `input` NULL, `offset`
                // 1 and `default` NULL when not given.
                let lname = name.value.to_ascii_lowercase();
                // Spark registers only the one-argument `collect_union`; the
                // null-treatment flag below is appended after this check, so
                // a second argument is always the user's.
                let builtin_q = match &qualifier[..] {
                    [] => true,
                    [b] => b.eq_ignore_ascii_case("builtin"),
                    [s, b] => s.eq_ignore_ascii_case("system") && b.eq_ignore_ascii_case("builtin"),
                    _ => false,
                };
                if lname == "collect_union" && builtin_q && args.len() != 1 {
                    return Err(err(
                        WrongNumArgsWithoutSuggestion {
                            function_name: format!("`{}`", name.value),
                            expected_num: "1".to_owned(),
                            actual_num: args.len().to_string(),
                            docroot: "https://spark.apache.org/docs/latest".to_owned(),
                        },
                        sp,
                    ));
                }
                if matches!(lname.as_str(), "lag" | "lead") && args.len() < 3 {
                    let fill = [
                        IrLiteral::Null(None),
                        IrLiteral::Integer(1),
                        IrLiteral::Null(None),
                    ];
                    for v in fill.into_iter().skip(args.len()) {
                        args.push(arc(self.ex(ExprNode::Literal(v), sp)));
                        if !arg_names.is_empty() {
                            arg_names.push(None);
                        }
                    }
                }
                // `listagg(expr)` is `listagg(expr, NULL)` (and `string_agg`
                // likewise): Spark's constructor writes the default
                // delimiter, so names and errors show it.
                if matches!(lname.as_str(), "listagg" | "string_agg") && args.len() == 1 {
                    args.push(arc(self.ex(ExprNode::Literal(IrLiteral::Null(None)), sp)));
                    if !arg_names.is_empty() {
                        arg_names.push(None);
                    }
                }
                // `first(x) IGNORE NULLS` is `first(x, true)` and `RESPECT
                // NULLS` is `first(x, false)`, whatever flag was written
                // (`lag`/`lead`'s fourth argument, `nth_value`'s third); a
                // flag that is not a literal stays for the analyzer to
                // refuse, as Spark does.
                let flag_at = match lname.as_str() {
                    "lag" | "lead" => 3,
                    "nth_value" => 2,
                    _ => 1,
                };
                if let Some(t) = f.null_treatment {
                    let flag = t == NullTreatment::Ignore;
                    match args.get(flag_at).map(|a| &a.node) {
                        None | Some(ExprNode::Literal(IrLiteral::Boolean(_))) => {
                            let flag =
                                arc(self.ex(ExprNode::Literal(IrLiteral::Boolean(flag)), sp));
                            // Only the flag slot is replaced: surplus (or
                            // missing) arguments stay for the analyzer's
                            // arity error.
                            if args.len() == flag_at {
                                args.push(flag);
                                if !arg_names.is_empty() {
                                    arg_names.push(None);
                                }
                            } else if args.len() > flag_at {
                                args[flag_at] = flag;
                            }
                        }
                        Some(_) => {}
                    }
                }
                let filter = f.filter.as_ref().map(|x| self.arg(x)).transpose()?;
                // `DATEADD(unit, n, t)` and `DATEDIFF(unit, a, b)` with a unit
                // keyword are `TIMESTAMPADD` and `TIMESTAMPDIFF` (Spark's
                // AstBuilder), and are named so in output columns; any other
                // three-argument call stays the day-count function.
                let unit_form = qualifier.is_empty()
                    && f.args.len() == 3
                    && matches!(f.args[0].expr.kind, ExprKind::Keyword(_));
                let function_name = match (unit_form, lname.as_str()) {
                    (true, "timestampadd" | "dateadd" | "date_add") => "timestampadd".to_owned(),
                    (true, "timestampdiff" | "datediff" | "date_diff" | "timediff") => {
                        "timestampdiff".to_owned()
                    }
                    _ => name.value.clone(),
                };
                self.mark_non_keyword_unit(
                    qualifier.is_empty() && !name.quoted,
                    &lname,
                    &mut args,
                    sp,
                );
                let within_group = f
                    .within_group
                    .iter()
                    .map(|s| self.sort_item(s))
                    .collect::<R<Vec<_>>>()?;
                let call = self.ex(
                    ExprNode::Function(FunctionCall {
                        sql_operator: None,
                        name: function_name,
                        qualifier,
                        arg_names,
                        args,
                        distinct: f.quantifier == Some(SetQuantifier::Distinct),
                        filter,
                        within_group,
                    }),
                    sp,
                );
                match &f.over {
                    None => call,
                    Some(over) => {
                        let window = match over {
                            WindowRef::Spec(spec) => WindowSpecRef::Spec(self.window_spec(spec)?),
                            WindowRef::Named(name) => self.named_window(name, sp)?,
                        };
                        self.ex(
                            ExprNode::Window(WindowExpr {
                                function: arc(call),
                                window,
                            }),
                            sp,
                        )
                    }
                }
            }
            ExprKind::LikeQuantified {
                expr,
                quantifier,
                patterns,
                negated,
                case_insensitive,
            } => {
                use crate::ast::LikeQuantifier::{All, Any, Some};
                let b = match (quantifier, negated, case_insensitive) {
                    (Any | Some, false, false) => Builtin::LikeAny,
                    (All, false, false) => Builtin::LikeAll,
                    (Any | Some, true, false) => Builtin::NotLikeAny,
                    (All, true, false) => Builtin::NotLikeAll,
                    (Any | Some, false, true) => Builtin::ILikeAny,
                    (All, false, true) => Builtin::ILikeAll,
                    (Any | Some, true, true) => Builtin::NotILikeAny,
                    (All, true, true) => Builtin::NotILikeAll,
                };
                let mut args = vec![self.arg(expr)?];
                for p in patterns {
                    args.push(self.arg(p)?);
                }
                // Spark builds `ILIKE` forms over `lower(value)`, which a star value fails first.
                let pretty = match (quantifier, negated, case_insensitive) {
                    (_, _, true) => "lower",
                    (Any | Some, false, false) => "likeany",
                    (All, false, false) => "likeall",
                    (Any | Some, true, false) => "notlikeany",
                    (All, true, false) => "notlikeall",
                };
                self.operator(b.name(), pretty, args, sp)
            }
            ExprKind::Nested(inner) => self.expr(inner)?,
            // No arguments were bound: Spark's analysis raises `UNBOUND_SQL_PARAMETER`
            // (a `?` is `_` and its offset in the text; the session refines the offset and
            // mixed markers from the statement text).
            ExprKind::Parameter(_) => {
                return Err(err(
                    UnboundSqlParameter {
                        name: format!("_{}", sp.start),
                    },
                    sp,
                ));
            }
            ExprKind::NamedParameter(name) => {
                return Err(err(
                    UnboundSqlParameter {
                        name: name.value.clone(),
                    },
                    sp,
                ));
            }
            ExprKind::Subscript(base, index) => {
                let args = vec![self.arg(base)?, self.arg(index)?];
                self.operator("__subscript", "unresolvedextractvalue", args, sp)
            }
            ExprKind::Collate(inner, name) => {
                let text = name
                    .parts
                    .iter()
                    .map(|p| p.value.as_str())
                    .collect::<Vec<_>>()
                    .join(".");
                let expr = self.arg(inner)?;
                self.collate(expr, &text, name.span, sp)?
            }
            ExprKind::VariantGet(base, path) => self.variant_get(base, path, sp)?,
            ExprKind::TableArgument(_) => return Err(unsupported("TABLE arguments", sp)),
            ExprKind::Lambda { params, body } => {
                let params = params.iter().map(|p| p.value.clone()).collect();
                let body = self.arg(body)?;
                self.ex(
                    IrExpr::lambda(params, Arc::unwrap_or_clone(body))
                        .node
                        .clone(),
                    sp,
                )
            }
            // `(a, b)` is `struct(a, b)` to Spark's `AstBuilder`.
            ExprKind::Row(items) if row_is_named_struct(items) => self.row_ctor(items, sp)?,
            ExprKind::Row(items) | ExprKind::Struct(items) => self.struct_ctor(items, sp)?,
            // Every variant is lowered above; the wildcard stays because
            // `ExprKind` is non-exhaustive.
            #[expect(unreachable_patterns, reason = "every ExprKind variant is lowered")]
            _ => return Err(unsupported("this expression form", sp)),
        })
    }

    fn column(&self, name: Vec<String>, sp: Span) -> IrExpr {
        self.ex(
            ExprNode::Column(ColumnRef {
                name,
                plan_id: None,
                by_identifier: self.by_identifier(sp),
                metadata: false,
            }),
            sp,
        )
    }

    /// `STRUCT(items)`: `struct(...)` with the items as written (an aliased
    /// item stays an alias); the analyzer names the fields (an alias, an
    /// unaliased column or field its own name, anything else `colN`) and
    /// rewrites a call with any named child to `named_struct(name, ...)`,
    /// keeping `struct(...)` as the shown form. A `*` item passes through
    /// for the analyzer to expand, and a multi-name alias is not a field
    /// name.
    fn struct_ctor(&mut self, items: &[SelectItem], sp: Span) -> R<IrExpr> {
        let mut args = Vec::with_capacity(items.len());
        for item in items.iter() {
            let star = matches!(item.expr.kind, ExprKind::Wildcard { .. });
            if star && item.alias.is_some() {
                return Err(unsupported("row and struct constructors", sp));
            }
            let arg = self.arg(&item.expr)?;
            args.push(match &item.alias {
                None => arg,
                Some(Alias::Name(id)) => arc(self.ex(
                    ExprNode::Alias {
                        expr: arg,
                        name: id.value.clone(),
                    },
                    sp,
                )),
                Some(Alias::List(_)) => {
                    return Err(unsupported("row and struct constructors", sp));
                }
            });
        }
        Ok(self.call("struct", args, sp))
    }

    /// A row constructor `(a, b)` is Spark's `CreateStruct` built at parse time, so it shows as
    /// `named_struct(a, a, b, b)`: a column or alias names its field, anything else is `colN`.
    fn row_ctor(&mut self, items: &[SelectItem], sp: Span) -> R<IrExpr> {
        let mut args = Vec::with_capacity(items.len() * 2);
        for (i, item) in items.iter().enumerate() {
            let name = match &item.alias {
                Some(Alias::Name(id)) => id.value.clone(),
                _ => row_field_name(&item.expr).unwrap_or_else(|| format!("col{}", i + 1)),
            };
            args.push(arc(self.ex(ExprNode::Literal(IrLiteral::String(name)), sp)));
            args.push(self.arg(&item.expr)?);
        }
        Ok(self.call("named_struct", args, sp))
    }
}

/// The field name Spark's `CreateStruct.apply` gives an unaliased item: a column or field its own
/// name, a lookup by a string literal that literal; parentheses make no node.
fn row_field_name(e: &Expr) -> Option<String> {
    match &without_parens(e).kind {
        ExprKind::Column(parts) => parts.last().map(|p| p.value.clone()),
        ExprKind::Field(_, f) => Some(f.value.clone()),
        ExprKind::Subscript(_, key) => string_key(key),
        _ => None,
    }
}

/// A string literal lookup key, through any parentheses.
fn string_key(key: &Expr) -> Option<String> {
    match &without_parens(key).kind {
        ExprKind::Literal(Literal::String(k)) => Some(k.clone()),
        _ => None,
    }
}

/// `e` inside any parentheses, however deep (no recursion).
fn without_parens(mut e: &Expr) -> &Expr {
    while let ExprKind::Nested(inner) = &e.kind {
        e = inner;
    }
    e
}

/// Whether a row constructor lowers to `named_struct`: no star and no alias list among its items.
fn row_is_named_struct(items: &[SelectItem]) -> bool {
    items.iter().all(|i| {
        !matches!(i.expr.kind, ExprKind::Wildcard { .. })
            && !matches!(i.alias, Some(Alias::List(_)))
    })
}

/// The aggregates that take `IGNORE NULLS` / `RESPECT NULLS` (as their
/// `ignoreNulls` argument).
fn takes_null_treatment(name: &str) -> bool {
    [
        "first",
        "last",
        "first_value",
        "last_value",
        "any_value",
        "lag",
        "lead",
        "nth_value",
        "collect_union",
    ]
    .iter()
    .any(|n| name.eq_ignore_ascii_case(n))
}

/// A path written as a quoted name part (`parquet.`s3://b/k``).
/// Whether `e` is one of Spark's `Predicate` expressions: a comparison,
/// `AND` / `OR` / `NOT`, `IN`, `BETWEEN`, `LIKE`, `IS [NOT] NULL`,
/// `EXISTS` or `IN (subquery)`.
fn is_predicate(e: &IrExpr) -> bool {
    match &e.node {
        ExprNode::Function(f) => matches!(
            f.unqualified().and_then(Builtin::from_name),
            Some(
                Builtin::Eq
                    | Builtin::EqNullSafe
                    | Builtin::Lt
                    | Builtin::LtEq
                    | Builtin::Gt
                    | Builtin::GtEq
                    | Builtin::And
                    | Builtin::Or
                    | Builtin::Not
                    | Builtin::In
                    | Builtin::Between
                    | Builtin::Like
                    | Builtin::ILike
                    | Builtin::LikeAny
                    | Builtin::LikeAll
                    | Builtin::NotLikeAny
                    | Builtin::NotLikeAll
                    | Builtin::ILikeAny
                    | Builtin::ILikeAll
                    | Builtin::NotILikeAny
                    | Builtin::NotILikeAll
                    | Builtin::RLike
                    | Builtin::IsNull
                    | Builtin::IsNotNull
            )
        ),
        ExprNode::Subquery { kind, .. } => !matches!(kind, SubqueryKind::Scalar),
        _ => false,
    }
}

fn is_path(s: &str) -> bool {
    s.contains('/') || s.contains(':')
}

fn literal(v: &Literal, sp: Span) -> R<ExprNode> {
    Ok(match v {
        Literal::Null => ExprNode::Literal(IrLiteral::Null(None)),
        Literal::Boolean(b) => ExprNode::Literal(IrLiteral::Boolean(*b)),
        Literal::String(s) => ExprNode::Literal(IrLiteral::String(s.clone())),
        Literal::Number { text, kind } => ExprNode::Literal(number(text, *kind, sp)?),
        Literal::Typed { type_name, value } => {
            let kind = TypedKind::of(&type_name.value, type_name.quoted).map_err(|e| err(e, sp))?;
            match kind {
                TypedKind::Date => ExprNode::TypedLiteral {
                    kind: IrTypedKind::Date,
                    value: value.clone(),
                },
                TypedKind::Timestamp => ExprNode::TypedLiteral {
                    kind: IrTypedKind::Timestamp,
                    value: value.clone(),
                },
                TypedKind::TimestampNtz => ExprNode::TypedLiteral {
                    kind: IrTypedKind::TimestampNtz,
                    value: value.clone(),
                },
                TypedKind::TimestampLtz => ExprNode::TypedLiteral {
                    kind: IrTypedKind::TimestampLtz,
                    value: value.clone(),
                },
                TypedKind::Time => ExprNode::TypedLiteral {
                    kind: IrTypedKind::Time,
                    value: value.clone(),
                },
                TypedKind::Binary => ExprNode::Literal(IrLiteral::Binary(
                    literal::hex(value).ok_or_else(|| err(kind.invalid(value), sp))?,
                )),
                TypedKind::Interval => ExprNode::Literal(
                    crate::validate::interval::lowered_typed(value).map_err(|e| err(e, sp))?,
                ),
            }
        }
        Literal::Interval(iv) => {
            ExprNode::Literal(crate::validate::interval::lowered(iv).map_err(|e| err(e, sp))?)
        }
    })
}

/// A numeric literal as Spark's `AstBuilder` types it.
fn number(text: &str, kind: NumKind, sp: Span) -> R<IrLiteral> {
    Ok(match literal::number(text, kind).map_err(|e| err(e, sp))? {
        Number::Byte(v) => IrLiteral::Byte(v),
        Number::Short(v) => IrLiteral::Short(v),
        Number::Integer(v) => IrLiteral::Integer(v),
        Number::Long(v) => IrLiteral::Long(v),
        Number::Float(v) => IrLiteral::Float(v),
        Number::Double(v) => IrLiteral::Double(v),
        Number::Decimal {
            unscaled,
            precision,
            scale,
        } => IrLiteral::Decimal {
            unscaled,
            data_type: DecimalType::try_new(precision, scale).map_err(|e| err(e, sp))?,
        },
    })
}

mod relations;
