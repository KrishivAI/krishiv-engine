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

use krishiv_common::error::{
    DuplicateRoutineParameterAssignmentBothPositionalAndNamed,
    DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference, InvalidParameterValueBoolean,
    InvalidParameterValueDouble, InvalidParameterValueNull, InvalidParameterValueOccurrence,
    InvalidParameterValueString, KrishivError, KrishivUnsupportedFeature,
    RequiredParameterNotFound, UnexpectedPositionalArgument, UnrecognizedParameterName,
    WrongNumArgsWithoutSuggestion,
};
use krishiv_plan::{
    Builtin, Expr, ExprNode, Literal, LogicalPlan, NullOrdering, PlanNode, ReadSource,
    SortDirection, SortOrder, Star,
};
use krishiv_sql::ParserOptions;
use krishiv_types::{ArrayType, DataType};

/// The function's name.
const VECTOR_SEARCH: &str = "vector_search";

/// The column the distance is returned in.
const DISTANCE: &str = "_distance";

/// lance-spark's default `num_results`.
const DEFAULT_RESULTS: i32 = 10;

/// lance-spark's default `vector_column`.
const DEFAULT_COLUMN: &str = "vector";

/// The parameters that may be given by position, in order.
const POSITIONAL: [&str; 3] = ["table", "query_vector", "vector_column"];

/// The parameters given by name only.
const NAMED: [&str; 4] = [
    "num_results",
    "distance_type",
    "filter",
    "bypass_vector_index",
];

/// lance-spark's options of an index search, which an exact search has no use for.
const INDEX_OPTIONS: [&str; 5] = ["nprobes", "refine_factor", "ef", "prefilter", "fast_search"];

/// How two vectors are compared.
#[derive(Clone, Copy)]
enum Metric {
    L2,
    Cosine,
    Dot,
}

/// `plan` with its `VECTOR_SEARCH` calls replaced by the plans they stand for.
pub(crate) fn rewrite_calls(
    plan: &Arc<LogicalPlan>,
    parser: &ParserOptions,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    if !has_call(plan) {
        return Ok(Arc::clone(plan));
    }
    rewrite_in(Arc::clone(plan), parser)
}

/// Whether `plan`, or a subquery in it, calls the function.
fn has_call(plan: &Arc<LogicalPlan>) -> bool {
    if matches!(&plan.node, PlanNode::TableFunction { name, .. } if is_call(name)) {
        return true;
    }
    let found = Cell::new(false);
    plan.for_each_expr(&mut |e| {
        if !found.get() && calls_in_expr(e) {
            found.set(true);
        }
    });
    plan.for_each_child(&mut |c| {
        if !found.get() && has_call(c) {
            found.set(true);
        }
    });
    found.get()
}

fn calls_in_expr(e: &Arc<Expr>) -> bool {
    if let ExprNode::Subquery { plan, .. } = &e.node
        && has_call(plan)
    {
        return true;
    }
    let found = Cell::new(false);
    e.for_each_child(&mut |c| {
        if !found.get() && calls_in_expr(c) {
            found.set(true);
        }
    });
    found.get()
}

/// Only the bare name: the function is an extension's, not a Spark built-in, so `builtin.` does not
/// reach it.
fn is_call(name: &str) -> bool {
    name.eq_ignore_ascii_case(VECTOR_SEARCH)
}

fn rewrite_in(
    plan: Arc<LogicalPlan>,
    parser: &ParserOptions,
) -> Result<Arc<LogicalPlan>, KrishivError> {
    plan.transform_down(&mut |p: Arc<LogicalPlan>| {
        let p = match &p.node {
            PlanNode::TableFunction { name, args } if is_call(name) => {
                Search::from_args(args, parser)?.plan(&p)
            }
            _ => p,
        };
        p.map_expressions(|e| in_expr(e, parser))
    })
}

fn in_expr(e: Arc<Expr>, parser: &ParserOptions) -> Result<Arc<Expr>, KrishivError> {
    let e = e.map_children(|c| in_expr(c, parser))?;
    if let ExprNode::Subquery { kind, plan } = &e.node {
        let replaced = rewrite_in(Arc::clone(plan), parser)?;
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
        let args = by_name(args)?;
        let required = |name: &str, index: usize| {
            args.get(name).copied().ok_or_else(|| {
                KrishivError::from(RequiredParameterNotFound {
                    routine_name: quoted(VECTOR_SEARCH),
                    parameter_name: quoted(name),
                    index: index.to_string(),
                })
            })
        };
        let identifier = |text: &str| -> Result<Vec<String>, KrishivError> {
            Ok(krishiv_sql::parse_multipart_identifier(text, parser)
                .map_err(|e| e.error)?
                .parts
                .into_iter()
                .map(|p| p.value)
                .collect())
        };
        let table = identifier(string("table", required("table", 0)?)?)?;
        let query = query_vector(required("query_vector", 1)?)?;
        let column = match args.get("vector_column") {
            Some(e) => identifier(string("vector_column", e)?)?,
            None => vec![DEFAULT_COLUMN.to_owned()],
        };
        let results = args
            .get("num_results")
            .map_or(Ok(DEFAULT_RESULTS), |e| num_results(e))?;
        let metric = args
            .get("distance_type")
            .map_or(Ok(Metric::L2), |e| metric(e))?;
        // Either value is answered by the exact search.
        if let Some(e) = args.get("bypass_vector_index") {
            boolean("bypass_vector_index", e)?;
        }
        let filter = match args.get("filter") {
            Some(e) => Some(
                krishiv_sql::parse_and_lower_named_expression(
                    string("filter", e)?,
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
        // Doubles are searched as floats, as the index and the query vector are.
        let vector = || {
            column().cast(DataType::Array(Arc::new(ArrayType::new(
                DataType::Float,
                true,
            ))))
        };
        let query = || {
            let elements = self.query.iter().map(|v| Expr::literal(Literal::Float(*v)));
            Expr::function("array", elements.collect())
        };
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
            // The key checks the dimensions and gives the order; the squared distance is worked out
            // from the differences, since squaring the rounded root would lose its last digits.
            Metric::L2 => {
                let differences = || {
                    let body = Expr::builtin(
                        Builtin::Subtract,
                        vec![Expr::column(["x"]), Expr::column(["y"])],
                    );
                    Expr::function(
                        "zip_with",
                        vec![
                            vector(),
                            query(),
                            Expr::lambda(vec!["x".to_owned(), "y".to_owned()], body),
                        ],
                    )
                };
                (
                    Expr::function("vector_l2_distance", vec![vector(), query()]),
                    Expr::function("vector_inner_product", vec![differences(), differences()]),
                )
            }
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
        let star = Expr::new(ExprNode::Star(Star {
            qualifier: Vec::new(),
            except: Vec::new(),
            replace: Vec::new(),
            position: None,
            regex: None,
            plan_id: None,
        }));
        let found = node(PlanNode::Project {
            input: nearest,
            exprs: vec![Arc::new(star), Arc::new(distance.alias(DISTANCE))],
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

/// The arguments by parameter name. Names match whatever their case, as lance-spark's do.
fn by_name(args: &[Arc<Expr>]) -> Result<BTreeMap<&'static str, &Arc<Expr>>, KrishivError> {
    let routine_name = || quoted(VECTOR_SEARCH);
    let mut out: BTreeMap<&'static str, &Arc<Expr>> = BTreeMap::new();
    let mut last_named: Option<&str> = None;
    let mut positional = 0;
    for arg in args {
        let ExprNode::Alias { expr, name } = &arg.node else {
            if let Some(previous) = last_named {
                return Err(UnexpectedPositionalArgument {
                    routine_name: routine_name(),
                    parameter_name: quoted(previous),
                }
                .into());
            }
            let Some(parameter) = POSITIONAL.get(positional) else {
                return Err(WrongNumArgsWithoutSuggestion {
                    function_name: routine_name(),
                    expected_num: "[2, 3]".to_owned(),
                    actual_num: args.len().to_string(),
                    docroot: crate::call::DOC_ROOT.to_owned(),
                }
                .into());
            };
            positional += 1;
            out.insert(parameter, arg);
            continue;
        };
        last_named = Some(name);
        if let Some(option) = INDEX_OPTIONS.iter().find(|o| o.eq_ignore_ascii_case(name)) {
            return Err(unsupported(format!(
                "the VECTOR_SEARCH argument `{option}` (it steers an index search; this search is exact)"
            )));
        }
        let Some(parameter) = POSITIONAL
            .iter()
            .chain(&NAMED)
            .find(|p| p.eq_ignore_ascii_case(name))
        else {
            let known: Vec<String> = POSITIONAL.iter().chain(&NAMED).map(|p| quoted(p)).collect();
            return Err(UnrecognizedParameterName {
                routine_name: routine_name(),
                argument_name: quoted(name),
                proposal: known.join(", "),
            }
            .into());
        };
        if out.insert(parameter, expr).is_some() {
            let by_position = POSITIONAL.iter().take(positional).any(|p| p == parameter);
            let (routine_name, parameter_name) = (routine_name(), quoted(parameter));
            return Err(if by_position {
                DuplicateRoutineParameterAssignmentBothPositionalAndNamed {
                    routine_name,
                    parameter_name,
                }
                .into()
            } else {
                DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference {
                    routine_name,
                    parameter_name,
                }
                .into()
            });
        }
    }
    Ok(out)
}

/// A number written in the call.
#[derive(Clone, Copy)]
enum Number {
    Integer(i64),
    Float(f32),
    Double(f64),
}

impl Number {
    fn to_f32(self) -> Option<f32> {
        let v = match self {
            // Through text, which rounds once, to the nearest float.
            Self::Integer(v) => v.to_string().parse().ok()?,
            Self::Float(v) => v,
            Self::Double(v) => v.to_string().parse().ok()?,
        };
        v.is_finite().then_some(v)
    }
}

/// The value of a numeric literal, or of a negated or cast one; `None` for anything else.
fn number(e: &Expr) -> Option<Number> {
    match &e.node {
        ExprNode::Literal(literal) => Some(match literal {
            Literal::Byte(v) => Number::Integer(i64::from(*v)),
            Literal::Short(v) => Number::Integer(i64::from(*v)),
            Literal::Integer(v) => Number::Integer(i64::from(*v)),
            Literal::Long(v) => Number::Integer(*v),
            Literal::Float(v) => Number::Float(*v),
            Literal::Double(v) => Number::Double(*v),
            Literal::Decimal {
                unscaled,
                data_type,
            } => Number::Double(format!("{unscaled}e-{}", data_type.scale()).parse().ok()?),
            _ => return None,
        }),
        ExprNode::Function(f) if f.unqualified() == Some(Builtin::Negative.name()) => {
            let [value] = f.args.as_slice() else {
                return None;
            };
            Some(match number(value)? {
                Number::Integer(v) => Number::Integer(v.checked_neg()?),
                Number::Float(v) => Number::Float(-v),
                Number::Double(v) => Number::Double(-v),
            })
        }
        ExprNode::Cast { expr, to, .. } => {
            let value = number(expr)?;
            match to {
                DataType::Float => value.to_f32().map(Number::Float),
                DataType::Double => Some(match value {
                    Number::Integer(v) => Number::Double(v.to_string().parse().ok()?),
                    Number::Float(v) => Number::Double(f64::from(v)),
                    Number::Double(_) => value,
                }),
                // An integer that fits keeps its value; a fraction would be cut.
                DataType::Integer => match value {
                    Number::Integer(v) if i32::try_from(v).is_ok() => Some(value),
                    _ => None,
                },
                DataType::Long => matches!(value, Number::Integer(_)).then_some(value),
                _ => None,
            }
        }
        _ => None,
    }
}

/// The value of an integer constant: a literal, or `+`, `-` and `*` over such constants.
fn integer(e: &Expr) -> Option<i64> {
    if let ExprNode::Function(f) = &e.node
        && let [a, b] = f.args.as_slice()
    {
        let name = f.unqualified()?;
        let (a, b) = (integer(a)?, integer(b)?);
        return if name == Builtin::Add.name() {
            a.checked_add(b)
        } else if name == Builtin::Subtract.name() {
            a.checked_sub(b)
        } else if name == Builtin::Multiply.name() {
            a.checked_mul(b)
        } else {
            None
        };
    }
    match number(e)? {
        Number::Integer(v) => Some(v),
        Number::Float(_) | Number::Double(_) => None,
    }
}

fn num_results(e: &Expr) -> Result<i32, KrishivError> {
    not_null("num_results", e)?;
    let value = integer(e);
    value
        .and_then(|v| i32::try_from(v).ok())
        .filter(|v| *v > 0)
        .ok_or_else(|| {
            InvalidParameterValueOccurrence {
                parameter: quoted("num_results"),
                function_name: quoted(VECTOR_SEARCH),
                actual: value.map_or_else(|| shown(e), |v| v.to_string()),
            }
            .into()
        })
}

fn query_vector(e: &Expr) -> Result<Vec<f32>, KrishivError> {
    not_null("query_vector", e)?;
    let elements = match &e.node {
        ExprNode::Function(f)
            if f.unqualified()
                .is_some_and(|n| n.eq_ignore_ascii_case("array"))
                && !f.args.is_empty() =>
        {
            &f.args
        }
        _ => {
            return Err(unsupported(
                "a VECTOR_SEARCH query_vector that is not array(...) with at least one number"
                    .to_owned(),
            ));
        }
    };
    elements
        .iter()
        .map(|e| {
            not_null("query_vector", e)?;
            number(e).and_then(Number::to_f32).ok_or_else(|| {
                InvalidParameterValueDouble {
                    parameter: quoted("query_vector"),
                    function_name: quoted(VECTOR_SEARCH),
                    invalid_value: shown(e),
                }
                .into()
            })
        })
        .collect()
}

fn metric(e: &Expr) -> Result<Metric, KrishivError> {
    let name = string("distance_type", e)?;
    match name.to_ascii_lowercase().as_str() {
        "l2" => Ok(Metric::L2),
        "cosine" => Ok(Metric::Cosine),
        "dot" => Ok(Metric::Dot),
        _ => Err(unsupported(format!(
            "the VECTOR_SEARCH distance_type '{name}' (use 'l2', 'cosine' or 'dot')"
        ))),
    }
}

fn string<'e>(parameter: &str, e: &'e Expr) -> Result<&'e str, KrishivError> {
    not_null(parameter, e)?;
    match &e.node {
        ExprNode::Literal(Literal::String(s)) => Ok(s),
        _ => Err(InvalidParameterValueString {
            parameter: quoted(parameter),
            function_name: quoted(VECTOR_SEARCH),
            invalid_value: shown(e),
        }
        .into()),
    }
}

fn boolean(parameter: &str, e: &Expr) -> Result<bool, KrishivError> {
    not_null(parameter, e)?;
    match &e.node {
        ExprNode::Literal(Literal::Boolean(b)) => Ok(*b),
        _ => Err(InvalidParameterValueBoolean {
            parameter: quoted(parameter),
            function_name: quoted(VECTOR_SEARCH),
            invalid_value: shown(e),
        }
        .into()),
    }
}

/// Refuses `NULL`, bare or cast.
fn not_null(parameter: &str, e: &Expr) -> Result<(), KrishivError> {
    let mut inner = e;
    while let ExprNode::Cast { expr, .. } = &inner.node {
        inner = expr;
    }
    if matches!(&inner.node, ExprNode::Literal(Literal::Null(_))) {
        return Err(InvalidParameterValueNull {
            parameter: quoted(parameter),
            function_name: quoted(VECTOR_SEARCH),
        }
        .into());
    }
    Ok(())
}

/// `e` in an error message.
fn shown(e: &Expr) -> String {
    match &e.node {
        ExprNode::Literal(Literal::String(s)) => format!("'{s}'"),
        ExprNode::Literal(Literal::Boolean(b)) => b.to_string(),
        _ => match number(e) {
            Some(Number::Integer(v)) => v.to_string(),
            Some(Number::Float(v)) => v.to_string(),
            Some(Number::Double(v)) => v.to_string(),
            None => "an expression that is not such a literal".to_owned(),
        },
    }
}

fn quoted(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}
