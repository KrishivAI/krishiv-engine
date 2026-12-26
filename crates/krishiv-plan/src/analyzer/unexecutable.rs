// SPDX-License-Identifier: Apache-2.0
//! Types the engine parses, maps and serializes but cannot evaluate yet
//! (`TIME` while its gate is off): a resolved plan that holds one
//! anywhere (a scanned column, a cast, a typed `NULL`, a function result)
//! fails with `KRISHIV_UNSUPPORTED_FEATURE` before it reaches a planner.

use std::borrow::Cow;
use std::ops::ControlFlow;

use krishiv_common::error::{
    UnsupportedGeneratorOutsideSelect, UnsupportedTimePrecision, UnsupportedTimeType,
};
use krishiv_types::DataType;

use super::AnalysisError;
use super::bind::unsupported;
use crate::walk::{Node, visit_distinct_known};
use crate::{ExprNode, Literal, LogicalPlan, PlanNode, ResolvedExpr};

/// The feature name of the `TIME` type.
const TIME: &str = "the TIME data type";

/// The calls Spark refuses with `UNSUPPORTED_TIME_TYPE` while the gate is off: its `TimeExpression`s
/// (`timeExpressions.scala`, the same set in 4.2.0 and 4.3.0), named as the analyzer resolves them.
/// `current_time` is one but passes (checked on 4.2.0 and 4.3.0). Every other call that takes or
/// gives a `TIME` (`greatest`, `coalesce`, `array`, `min`, `make_timestamp(date, time)`, ...) is
/// evaluated, as Spark's are.
fn time_refuses(f: &crate::ResolvedFunction) -> bool {
    match super::exprs::builtin_name(f) {
        "to_time"
        | "try_to_time"
        | "make_time"
        | "time_diff"
        | "time_trunc"
        | "time_from_seconds"
        | "time_from_millis"
        | "time_from_micros"
        | "time_to_seconds"
        | "time_to_millis"
        | "time_to_micros"
        | "__time_add_interval"
        | "__subtract_times" => true,
        // `HoursOfTime`, `MinutesOfTime`, `SecondsOfTime[WithFraction]`: a field of a `TIME`.
        // A `NULL` field reads nothing: a `NULL` double, which Spark evaluates.
        "hour" | "minute" | "second" | "extract" | "date_part" | "datepart" => {
            f.data_type != DataType::Double
                && f.args
                    .iter()
                    .filter_map(|a| arg_type(a))
                    .any(|t| matches!(t, DataType::Time { .. }))
        }
        _ => false,
    }
}

fn feature(t: &DataType, time_type: bool) -> Option<&'static str> {
    // The first unevaluable type in the type or inside it (an array
    // element, a map key or value, a struct field).
    (!time_type && t.any_type(&|x| matches!(x, DataType::Time { .. }))).then_some(TIME)
}

/// A `TIME` precision above `max` (Spark 4.2's 6 under an older profile) in `t`: a type from a
/// front end that reads the 4.3 grammar (Spark Connect, schema JSON).
fn time_over(t: &DataType, max: u8) -> Option<u8> {
    t.max_time_precision().filter(|p| *p > max)
}

/// The type of a resolved argument for the `TIME` field calls: every type the expression itself
/// says (`Expr::resolved_type`: columns, calls, casts, literals, `EvalMode`), and the single output
/// column of a scalar subquery.
fn arg_type(e: &crate::Expr) -> Option<DataType> {
    match &e.node {
        ExprNode::Subquery {
            kind: crate::SubqueryKind::Scalar,
            plan,
        } => match plan.resolved_output()?.as_slice() {
            [c] => Some(c.data_type.clone()),
            _ => None,
        },
        _ => e.resolved_type(),
    }
}

/// The type of a resolved expression, when it is a column or a call.
fn expr_type(e: &crate::Expr) -> Option<&DataType> {
    match &e.node {
        ExprNode::Literal(Literal::Null(Some(t))) | ExprNode::Cast { to: t, .. } => Some(t),
        ExprNode::Resolved(
            ResolvedExpr::Column(c)
            | ResolvedExpr::LambdaVar(c)
            | ResolvedExpr::OuterColumn(c)
            | ResolvedExpr::Alias { output: c, .. },
        ) => Some(&c.data_type),
        ExprNode::Resolved(ResolvedExpr::Function(f)) => Some(&f.data_type),
        ExprNode::Resolved(ResolvedExpr::Field { data_type, .. }) => Some(data_type),
        _ => None,
    }
}

fn is_spatial(t: Option<&DataType>) -> bool {
    t.is_some_and(|t| {
        t.any_type(&|x| matches!(x, DataType::Geometry { .. } | DataType::Geography { .. }))
    })
}

fn is_collated(t: Option<&DataType>) -> bool {
    t.is_some_and(krishiv_types::DataType::contains_collation)
}

/// The use of a spatial value as a key at `node`, with its origin.
fn spatial_key(node: &Node<'_>) -> Option<(&'static str, crate::Origin)> {
    const KEY: &str =
        "a GEOMETRY or GEOGRAPHY value as a grouping, distinct, window or min/max key";
    key_use(
        node,
        is_spatial,
        KEY,
        &["min", "max", "min_by", "max_by", "mode", "collect_set"],
    )
}

/// `approx_count_distinct` over a VARIANT, GEOMETRY or GEOGRAPHY value, at any depth. Spark 4.3.0
/// fails it (`scala.MatchError`); the kernel sees only the carrier struct and would count it.
fn unhashable_sketch(node: &Node<'_>) -> Option<(&'static str, crate::Origin)> {
    const WHAT: &str = "approx_count_distinct over a VARIANT, GEOMETRY or GEOGRAPHY value";
    let Node::Expr(e) = node else {
        return None;
    };
    let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node else {
        return None;
    };
    let held = |x: &DataType| {
        matches!(
            x,
            DataType::Variant | DataType::Geometry { .. } | DataType::Geography { .. }
        )
    };
    (super::exprs::builtin_name(f) == "approx_count_distinct"
        && f.args
            .first()
            .and_then(|a| arg_type(a))
            .is_some_and(|t| t.any_type(&held)))
    .then_some((WHAT, e.origin))
}

/// Whether a collated leaf of `t` has no key here: ICU collations without the `collations-icu`
/// feature, and an indeterminate one.
fn no_key(t: Option<&DataType>) -> bool {
    t.is_some_and(|t| {
        t.any_type(&|x| {
            matches!(x, DataType::CollatedString(c) if !matches!(
                c.family(),
                krishiv_types::CollationFamily::Utf8Binary
                    | krishiv_types::CollationFamily::Utf8Lcase
            ) && !(cfg!(feature = "collations-icu")
                && matches!(c.family(), krishiv_types::CollationFamily::Icu { .. }))
                || c.is_indeterminate())
        })
    })
}

/// Whether a collated leaf of `t` is an ICU collation.
fn has_icu(t: Option<&DataType>) -> bool {
    t.is_some_and(|t| {
        t.any_type(&|x| {
            matches!(x, DataType::CollatedString(c)
                if matches!(c.family(), krishiv_types::CollationFamily::Icu { .. }))
        })
    })
}

/// Whether the plan node or expression `node` holds an ICU collation in the type of one of its
/// own expressions (the refusal of its key is then the missing feature's).
fn node_has_icu(node: &Node<'_>) -> bool {
    match node {
        // `SELECT DISTINCT` has no expressions of its own: the rows it compares are its
        // projection's (the refusal looks there).
        Node::Plan(p) if matches!(&p.node, PlanNode::Distinct { .. }) => {
            let PlanNode::Distinct { input } = &p.node else {
                return false;
            };
            matches!(&input.node, PlanNode::Project { exprs, .. }
                if exprs.iter().any(|x| has_icu(expr_type(x))))
        }
        Node::Plan(p) => {
            let mut found = false;
            p.for_each_expr(&mut |x| found = found || has_icu(expr_type(x)));
            found
        }
        Node::Expr(e) => {
            // A sketch over an ICU collation is refused in every build (ADR 0043 Decision 6): the
            // ICU build is no remedy, so no note.
            if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node
                && super::exprs::builtin_name(f) == "approx_count_distinct"
            {
                return false;
            }
            has_icu(expr_type(e))
                || matches!(&e.node, ExprNode::Resolved(ResolvedExpr::Function(f))
                    if f.args.iter().any(|a| has_icu(expr_type(a))))
        }
    }
}

/// A collated string inside an array, map or struct: it has an equality key but no ordering yet.
fn nested_order(t: Option<&DataType>) -> bool {
    t.is_some_and(|t| t.contains_collation() && !t.is_collated_string())
}

/// Every aggregate call under `e` (not those inside another call's arguments).
fn aggregate_calls<'a>(e: &'a crate::Expr, out: &mut Vec<&'a crate::ResolvedFunction>) {
    if let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node
        && f.kind == crate::FunctionKind::Aggregate
    {
        out.push(f);
        return;
    }
    e.for_each_child(&mut |c| aggregate_calls(c, out));
}

/// Whether `f` is a `DISTINCT` aggregate whose collated values must survive (`listagg`,
/// `collect_list`): the optimizer dedupes them by key in an aggregate of their own
/// (`krishiv_optimizer::collation_keys`), so the analyzer's distinct rewrite leaves it alone.
pub(super) fn keeps_collated(f: &crate::ResolvedFunction) -> bool {
    // `listagg` casts its value to a plain string: the collation is the child's.
    let value_collated = |a: &crate::Expr| match &a.node {
        ExprNode::Cast {
            expr,
            to: DataType::String,
            ..
        } if is_collated(expr_type(expr)) => true,
        _ => is_collated(expr_type(a)),
    };
    f.kind == crate::FunctionKind::Aggregate
        && f.distinct
        && !matches!(f.id.name(), "count" | "approx_count_distinct")
        && f.args.first().is_some_and(|a| value_collated(a))
}

/// A [`keeps_collated`] call beside another aggregate call or with a filter: the optimizer's
/// plan for it does not take either yet.
fn distinct_kept_beside(aggregates: &[std::sync::Arc<crate::Expr>]) -> bool {
    let mut calls = Vec::new();
    aggregates
        .iter()
        .for_each(|a| aggregate_calls(a, &mut calls));
    match calls.as_slice() {
        [one] => keeps_collated(one) && one.filter.is_some(),
        many => many.iter().any(|f| keeps_collated(f)),
    }
}

/// The execution guard of the collation units (ADR 0043, design `P2-collations.md` section 3.2),
/// the one table of what still has no key. Everything else runs on keys
/// (`krishiv_optimizer::collation_keys`, and `exprs/collation.rs` for scalars):
///
/// | Position | Refused | Owner |
/// |---|---|---|
/// | group, distinct, window partition | a leaf without a key | 6 |
/// | sort, window order, `min`/`max`/`min_by`/`max_by` ordering | a leaf without a key, nested | 6, later |
/// | `DISTINCT`, `listagg`, `approx_count_distinct` | a leaf without a key | 6 |
/// | `mode` | any collated string | 5 |
/// | `DISTINCT` `listagg`/`collect_list` beside another call or with a filter | any collated string | later |
/// | a comparison the analyzer did not key | any collated string | 6 |
fn collated_key(node: &Node<'_>) -> Option<(&'static str, crate::Origin)> {
    const KEY: &str = "a collated string as a grouping, distinct, sort, window or join key, a set \
                       operation, or a min/max/count(DISTINCT)/collect_set/listagg/mode argument";
    const COMPARISON: &str = "a comparison of collated strings";
    const DISTINCT: &str =
        "a DISTINCT aggregate of a collated string beside another aggregate or with a filter";
    let order_refused = |t: Option<&DataType>| no_key(t) || nested_order(t);
    match node {
        Node::Plan(p) => {
            let bad = match &p.node {
                PlanNode::Sort { order, .. } => {
                    order.iter().any(|o| order_refused(expr_type(&o.expr)))
                }
                PlanNode::Aggregate { aggregates, .. } if distinct_kept_beside(aggregates) => {
                    return Some((DISTINCT, p.origin));
                }
                PlanNode::Aggregate { grouping, .. } => match grouping {
                    crate::Grouping::GroupBy(e)
                    | crate::Grouping::Rollup(e)
                    | crate::Grouping::Cube(e) => e.iter().any(|x| no_key(expr_type(x))),
                    crate::Grouping::GroupingSets { exprs, .. } => {
                        exprs.iter().any(|x| no_key(expr_type(x)))
                    }
                },
                PlanNode::Window {
                    partition_by,
                    order_by,
                    ..
                } => {
                    partition_by.iter().any(|x| no_key(expr_type(x)))
                        || order_by.iter().any(|o| order_refused(expr_type(&o.expr)))
                }
                PlanNode::Distinct { input } => {
                    matches!(&input.node, PlanNode::Project { exprs, .. }
                    if exprs.iter().any(|x| no_key(expr_type(x))))
                }
                _ => false,
            };
            bad.then_some((KEY, p.origin))
        }
        Node::Expr(e) => {
            let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node else {
                return None;
            };
            if f.kind != crate::FunctionKind::Aggregate {
                let comparing = matches!(
                    f.id.name(),
                    "==" | "<=>"
                        | "<"
                        | "<="
                        | ">"
                        | ">="
                        | "in"
                        | "between"
                        | "greatest"
                        | "least"
                        | "nullif"
                        | "equal_null"
                ) && f.args.iter().any(|a| is_collated(expr_type(a)));
                return comparing.then_some((COMPARISON, e.origin));
            }
            // `listagg` casts its value to a plain string: the collation is the child's.
            let peeled = |a: &crate::Expr| match &a.node {
                ExprNode::Cast {
                    expr,
                    to: DataType::String,
                    ..
                } if is_collated(expr_type(expr)) => expr_type(expr).cloned(),
                _ => expr_type(a).cloned(),
            };
            let arg = |i: usize| f.args.get(i).and_then(|a| expr_type(a));
            let name = super::exprs::builtin_name(f);
            let bad = match name {
                "mode" => is_collated(arg(0)),
                "min" | "max" => order_refused(arg(0)),
                "min_by" | "max_by" => order_refused(arg(1)),
                "listagg" => f.args.iter().any(|a| no_key(peeled(a).as_ref())),
                // ADR 0043 Decision 6: a sketch over an ICU collation is refused even where the
                // feature gives ICU a key.
                "approx_count_distinct" => f
                    .args
                    .iter()
                    .any(|a| no_key(peeled(a).as_ref()) || has_icu(peeled(a).as_ref())),
                _ => f.distinct && f.args.iter().any(|a| no_key(expr_type(a))),
            };
            bad.then_some((KEY, e.origin))
        }
    }
}

/// The use of a value of a type `held` accepts as a key at `node`, with its origin: a grouping,
/// distinct or window key, or an argument of a comparing aggregate (`names`, or any `DISTINCT`
/// one).
fn key_use(
    node: &Node<'_>,
    held: fn(Option<&DataType>) -> bool,
    key: &'static str,
    names: &[&str],
) -> Option<(&'static str, crate::Origin)> {
    match node {
        Node::Plan(p) => match &p.node {
            PlanNode::Aggregate { grouping, .. } => {
                let exprs: Vec<&std::sync::Arc<crate::Expr>> = match grouping {
                    crate::Grouping::GroupBy(e)
                    | crate::Grouping::Rollup(e)
                    | crate::Grouping::Cube(e) => e.iter().collect(),
                    crate::Grouping::GroupingSets { exprs, .. } => exprs.iter().collect(),
                };
                exprs
                    .iter()
                    .any(|e| held(expr_type(e)))
                    .then_some((key, p.origin))
            }
            // A window partitions and orders by its keys.
            PlanNode::Window {
                partition_by,
                order_by,
                ..
            } => partition_by
                .iter()
                .chain(order_by.iter().map(|o| &o.expr))
                .any(|e| held(expr_type(e)))
                .then_some((key, p.origin)),
            PlanNode::Distinct { input } => match &input.node {
                PlanNode::Project { exprs, .. } => exprs
                    .iter()
                    .any(|e| held(expr_type(e)))
                    .then_some((key, p.origin)),
                _ => None,
            },
            _ => None,
        },
        Node::Expr(e) => match &e.node {
            ExprNode::Resolved(ResolvedExpr::Function(f))
                if f.kind == crate::FunctionKind::Aggregate
                    && (f.distinct || names.contains(&super::exprs::builtin_name(f)))
                    && f.args.iter().any(|a| held(expr_type(a))) =>
            {
                Some((key, e.origin))
            }
            _ => None,
        },
    }
}

/// Fails on the first node of `root` (in pre-order) that holds a type the
/// engine cannot evaluate.
pub(super) fn check_known(
    root: &LogicalPlan,
    time_type: bool,
    max_time_precision: u8,
    seen: &mut crate::walk::PtrSet<usize>,
) -> Result<(), AnalysisError> {
    let mut error = None;
    let _ = visit_distinct_known(Node::Plan(root), seen, |node| {
        // A generator the select-list rewrite did not take (in a filter, a
        // sort key, a grouping, an aggregate argument, ...) is outside the
        // SELECT clause, which Spark rejects at analysis.
        if let Node::Expr(e) = node
            && let ExprNode::Resolved(ResolvedExpr::Function(f)) = &e.node
            && f.kind == crate::FunctionKind::Generator
        {
            error = Some(AnalysisError::new(
                UnsupportedGeneratorOutsideSelect {
                    plan: format!("'{}'", super::exprs::pretty(e, None)),
                },
                e.origin,
            ));
            return ControlFlow::Break(());
        }
        if let Some((what, origin)) = unhashable_sketch(&node) {
            error = Some(unsupported(what, origin));
            return ControlFlow::Break(());
        }
        // A geometry or geography neither compares nor orders (Spark's
        // `INVALID_ORDERING_TYPE`), so it is no grouping key, distinct row or
        // `min`/`max` argument; the operators below would compare its
        // internal struct.
        if let Some((what, origin)) = spatial_key(&node).or_else(|| collated_key(&node)) {
            // The key a collated leaf lacks is an ICU collation's in a build without ICU: say so.
            let icu = !cfg!(feature = "collations-icu") && node_has_icu(&node);
            error = Some(unsupported(super::bind::icu_note(what, icu), origin));
            return ControlFlow::Break(());
        }
        let (types, origin) = match node {
            Node::Plan(p) => match &p.node {
                PlanNode::Scan(crate::Scan { output, .. })
                | PlanNode::StreamScan(crate::StreamScan { output, .. }) => (
                    output.iter().map(|c| Cow::Borrowed(&c.data_type)).collect(),
                    p.origin,
                ),
                _ => (Vec::new(), p.origin),
            },
            Node::Expr(e) => {
                // While the gate is off Spark still evaluates a `TIME` value that is produced,
                // compared, combined, aggregated, grouped, sorted or shown: only its time functions
                // (`hour`, `make_time`, `to_time`, `TIME + interval`, ...) and the written type (a
                // cast target, a typed `NULL`) are refused. Checked on 4.2.0 and 4.3.0
                // (`research/spark/sql26`, QA3-16).
                let t = match &e.node {
                    ExprNode::Resolved(ResolvedExpr::Function(f)) if time_refuses(f) => {
                        // Every argument type the gate can know, a scalar subquery's and an
                        // `EvalMode` body's included (review of #1133 at f209d15d9).
                        std::iter::once(Cow::Borrowed(&f.data_type))
                            .chain(f.args.iter().filter_map(|a| arg_type(a)).map(Cow::Owned))
                            .collect()
                    }
                    // A typed `NULL` of the type is the written type (Spark's parser refuses it).
                    ExprNode::Literal(Literal::Null(Some(t))) => vec![Cow::Borrowed(t)],
                    _ => Vec::new(),
                };
                (t, e.origin)
            }
        };
        // A cast's target counts for the precision only: a `TIME '..'` literal's own cast passes the
        // feature gate (`is_time_literal_cast`), but a `TIME(7..9)` target from a front end that reads
        // the 4.3 grammar is refused under an older profile.
        let cast_to = match node {
            Node::Expr(e) => match &e.node {
                ExprNode::Cast { to, .. } => Some(to),
                _ => None,
            },
            Node::Plan(_) => None,
        };
        if let Some(p) = types
            .iter()
            .map(AsRef::as_ref)
            .chain(cast_to)
            .find_map(|t| time_over(t, max_time_precision))
        {
            error = Some(AnalysisError::new(
                UnsupportedTimePrecision {
                    precision: p.to_string(),
                },
                origin,
            ));
            return ControlFlow::Break(());
        }
        match types.iter().find_map(|t| feature(t, time_type)) {
            // Spark rejects `TIME` with its own class while
            // `spark.sql.timeType.enabled` is false (the default; the type
            // cannot be evaluated here either way).
            Some(TIME) => {
                error = Some(AnalysisError::new(UnsupportedTimeType {}, origin));
                ControlFlow::Break(())
            }
            Some(f) => {
                error = Some(unsupported(f, origin));
                ControlFlow::Break(())
            }
            None => ControlFlow::Continue(()),
        }
    });
    error.map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use krishiv_types::DataType;

    use super::arg_type;
    use crate::{Expr, ExprNode, Literal, LogicalPlan, PlanNode, ResolvedExpr, SubqueryKind};

    fn time() -> DataType {
        DataType::Time { precision: 6 }
    }

    #[test]
    fn an_argument_types_its_eval_mode_body_and_its_scalar_subquery() {
        // A SQL function body bound in its own ANSI mode (review of #1133 at f209d15d9).
        let body = Expr::literal(Literal::String("12:00".into())).cast(time());
        let wrapped = Expr::new(ExprNode::Resolved(ResolvedExpr::EvalMode {
            ansi: true,
            expr: Arc::new(body),
            data_type: time(),
            nullable: false,
        }));
        assert_eq!(arg_type(&wrapped), Some(time()));
        // A scalar subquery with no resolved output column has no type here.
        let empty = Expr::subquery(
            SubqueryKind::Scalar,
            LogicalPlan::new(PlanNode::OneRowRelation),
        );
        assert_eq!(arg_type(&empty), None);
    }
}
