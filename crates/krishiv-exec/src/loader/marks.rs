// SPDX-License-Identifier: Apache-2.0
//! Which queries a loader plan may hold.
//!
//! A plan is read again later, by another user, in another time zone and
//! after a new analysis, and it must then give the same rows. So a query is
//! refused unless every part of it is **marked** here as a function of the
//! table's rows and the stored settings alone. A new expression, function or
//! plan node is refused until somebody marks it.
//!
//! The check reads the analyzed plan: only there are the types known, and
//! the reads through views and policies visible.

use krishiv_common::error::KrishivUnsupportedFeature;
use krishiv_functions::scalar::is_argument_pure;
use krishiv_plan::{
    Builtin, Expr, ExprNode, FunctionId, FunctionKind, LogicalPlan, PlanNode, ResolvedExpr,
    ResolvedFunction,
};
use krishiv_types::DataType;

use crate::error::Result;

/// Functions the analyzer keeps by name whose value is one of their
/// arguments.
const CHOICES: [&str; 5] = ["coalesce", "if", "ifnull", "nvl", "nvl2"];

/// Checks that `plan` (analyzed) is one table scan under projections and
/// filters whose expressions are all marked.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` naming the first part that is not.
pub fn check_query(plan: &LogicalPlan) -> Result<()> {
    let mut node = plan;
    loop {
        let input = match &node.node {
            PlanNode::Project { input, .. }
            | PlanNode::WithColumns { input, .. }
            | PlanNode::Filter { input, .. }
            | PlanNode::SubqueryAlias { input, .. } => Some(input),
            PlanNode::Scan(_) => None,
            PlanNode::SecurityBarrier { .. } => {
                return Err(refused("a table with a row filter or a column mask"));
            }
            other => return Err(refused(&format!("the plan node {}", node_name(other)))),
        };
        let mut checked = Ok(());
        node.for_each_expr(&mut |e| {
            if checked.is_ok() {
                checked = check_expr(e);
            }
        });
        checked?;
        match input {
            Some(input) => node = input,
            None => return Ok(()),
        }
    }
}

/// Checks one analyzed expression and everything under it.
///
/// # Errors
/// As [`check_query`].
pub fn check_expr(expr: &Expr) -> Result<()> {
    match &expr.node {
        ExprNode::Literal(_)
        | ExprNode::Alias { .. }
        | ExprNode::StoredField { .. }
        | ExprNode::Resolved(
            ResolvedExpr::Column(_)
            | ResolvedExpr::Field { .. }
            | ResolvedExpr::Alias { .. }
            | ResolvedExpr::EvalMode { .. },
        ) => {}
        ExprNode::Resolved(ResolvedExpr::Function(f)) => check_function(f)?,
        ExprNode::Cast { expr: from, to, .. } => match from.resolved_type() {
            Some(from) if cast_is_marked(&from, to) => {}
            Some(from) => return Err(refused(&format!("the cast from {from} to {to}"))),
            None => return Err(refused(&format!("a cast to {to} of an unknown type"))),
        },
        ExprNode::Subquery { .. } => return Err(refused("a subquery")),
        ExprNode::Window(_) => return Err(refused("a window function")),
        ExprNode::Lambda { .. } => return Err(refused("a lambda function")),
        // The name of the variant only: an expression can hold a literal
        // the user would not want in a log.
        other => return Err(refused(&format!("the expression {}", node_name(other)))),
    }
    let mut checked = Ok(());
    expr.for_each_child(&mut |child| {
        if checked.is_ok() {
            checked = check_expr(child);
        }
    });
    checked
}

fn check_function(f: &ResolvedFunction) -> Result<()> {
    if f.kind != FunctionKind::Scalar || f.filter.is_some() || !f.within_group.is_empty() {
        return Err(refused(&format!(
            "{}, which does not give one row for each row",
            function_name(&f.id)
        )));
    }
    if !f.deterministic {
        return Err(refused(&format!(
            "{}, which is not deterministic",
            function_name(&f.id)
        )));
    }
    let types = || f.args.iter().map(|a| a.resolved_type());
    let marked = match &f.id {
        FunctionId::Builtin(b) => match builtin_mark(*b) {
            Mark::Pure => true,
            Mark::Numeric => types().all(|t| t.is_some_and(|t| is_number(&t))),
            Mark::Text => types().all(|t| {
                t.is_some_and(|t| matches!(t, DataType::String | DataType::Binary | DataType::Null))
            }),
            Mark::Refused => false,
        },
        FunctionId::Registry { name, .. } => {
            let name = name.to_ascii_lowercase();
            CHOICES.contains(&name.as_str())
                // Such a function may print an argument, and a timestamp
                // prints in the session's time zone.
                || (is_argument_pure(&name)
                    && types().all(|t| t.is_some_and(|t| !holds_timestamp(&t))))
        }
        // By registered name; the stored query keeps no code, and the read
        // hash holds the function's identity.
        FunctionId::Udf { .. } | FunctionId::PythonUdf { .. } => true,
        _ => false,
    };
    if marked {
        Ok(())
    } else {
        Err(refused(&format!(
            "{} over ({})",
            function_name(&f.id),
            types()
                .map(|t| t.map_or_else(|| "unknown".to_owned(), |t| t.to_string()))
                .collect::<Vec<_>>()
                .join(", ")
        )))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mark {
    /// Reads its arguments only.
    Pure,
    /// Reads its arguments only when they are all numbers.
    Numeric,
    /// Reads its arguments only when they are all strings or binary.
    Text,
    Refused,
}

const fn builtin_mark(b: Builtin) -> Mark {
    match b {
        Builtin::Eq
        | Builtin::EqNullSafe
        | Builtin::Lt
        | Builtin::LtEq
        | Builtin::Gt
        | Builtin::GtEq
        | Builtin::And
        | Builtin::Or
        | Builtin::Not
        | Builtin::IsNull
        | Builtin::IsNotNull
        | Builtin::In
        | Builtin::Between
        | Builtin::Like
        | Builtin::ILike
        | Builtin::RLike
        | Builtin::LikeAny
        | Builtin::LikeAll
        | Builtin::NotLikeAny
        | Builtin::NotLikeAll
        | Builtin::ILikeAny
        | Builtin::ILikeAll
        | Builtin::NotILikeAny
        | Builtin::NotILikeAll
        | Builtin::When => Mark::Pure,
        Builtin::Concat => Mark::Text,
        Builtin::Add
        | Builtin::Subtract
        | Builtin::Multiply
        | Builtin::Divide
        | Builtin::Remainder
        | Builtin::IntegralDivide
        | Builtin::Negative => Mark::Numeric,
        // Date and interval arithmetic can read the session's time zone;
        // the others are not in ADR 0081's list. The enum is open, so a new
        // operator lands here too.
        _ => Mark::Refused,
    }
}

/// Whether a cast between the types reads nothing but its input and the
/// stored settings. A cast to or from a timestamp with time zone reads the
/// session's zone.
#[must_use]
pub fn cast_is_marked(from: &DataType, to: &DataType) -> bool {
    if from == to || *from == DataType::Null {
        return true;
    }
    match (from, to) {
        (DataType::Array(a), DataType::Array(b)) => {
            cast_is_marked(a.element_type(), b.element_type())
        }
        (DataType::Date, DataType::String | DataType::TimestampNtz)
        | (DataType::TimestampNtz, DataType::String | DataType::Date)
        | (DataType::String, DataType::Date | DataType::Binary)
        | (DataType::Binary, DataType::String) => true,
        _ => is_plain(from) && is_plain(to),
    }
}

const fn is_plain(t: &DataType) -> bool {
    matches!(t, DataType::Boolean | DataType::String) || is_number(t)
}

const fn is_number(t: &DataType) -> bool {
    matches!(
        t,
        DataType::Null
            | DataType::Byte
            | DataType::Short
            | DataType::Integer
            | DataType::Long
            | DataType::Float
            | DataType::Double
            | DataType::Decimal(_)
    )
}

/// Whether a value of the type can hold a timestamp with time zone. A type
/// not listed counts as one.
fn holds_timestamp(t: &DataType) -> bool {
    match t {
        DataType::Boolean
        | DataType::String
        | DataType::CollatedString(_)
        | DataType::Binary
        | DataType::Date
        | DataType::TimestampNtz => false,
        DataType::Array(a) => holds_timestamp(a.element_type()),
        DataType::Map(m) => holds_timestamp(m.key_type()) || holds_timestamp(m.value_type()),
        DataType::Struct(s) => s.fields().iter().any(|f| holds_timestamp(f.data_type())),
        other => !is_number(other),
    }
}

fn function_name(id: &FunctionId) -> String {
    match id {
        FunctionId::Builtin(b) => format!("the operator {b:?}"),
        FunctionId::Registry { name, .. }
        | FunctionId::Udf { name, .. }
        | FunctionId::PythonUdf { name, .. } => format!("the function {name}"),
        _ => "a function of an unknown kind".to_owned(),
    }
}

/// The variant name of a node, without what it holds.
fn node_name(node: &impl std::fmt::Debug) -> String {
    /// Takes the leading identifier, then stops the formatter.
    struct Name(String);
    impl std::fmt::Write for Name {
        fn write_str(&mut self, s: &str) -> std::fmt::Result {
            for c in s.chars() {
                if !c.is_alphanumeric() {
                    return Err(std::fmt::Error);
                }
                self.0.push(c);
            }
            Ok(())
        }
    }
    let mut name = Name(String::new());
    // The error is how the writer ends the output early.
    let _ended = std::fmt::Write::write_fmt(&mut name, format_args!("{node:?}"));
    name.0
}

fn refused(what: &str) -> krishiv_common::error::KrishivError {
    KrishivUnsupportedFeature {
        feature: format!(
            "{what} in the query of a training data loader (it takes one table, columns, filters \
             and functions of a row that read no time zone, clock, user or random seed); write \
             the result to a Parquet table first and load that"
        ),
    }
    .into()
}

#[cfg(test)]
#[path = "marks_tests.rs"]
mod tests;
