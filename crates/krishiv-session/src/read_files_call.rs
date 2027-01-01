// SPDX-License-Identifier: Apache-2.0
//! `read_files(path, format => 'excel'[, option => value]...)`, Databricks' table function, for
//! Excel files only: rewritten before analysis into the read `spark.read.format("excel")` makes,
//! so the path is authorized as that read's is. The path is the one positional argument, a
//! string; every other argument is named and a string, boolean or integer literal, passed to the
//! reader as its option. Any other format, or none, is refused by name.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use krishiv_common::error::{
    DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference, KrishivError,
    KrishivUnsupportedFeature, UnexpectedPositionalArgument,
};
use krishiv_common::secret::OptionValue;
use krishiv_plan::{
    Expr, ExprNode, Literal, LogicalPlan, PlanNode, ReadSource, TABLE_FUNCTION_NAME_SEP,
};

const FUNCTION: &str = "read_files";
const EXCEL: &str = "excel";

/// Whether `name` is `read_files`, bare or qualified as a built-in.
fn is_call(name: &str) -> bool {
    let parts: Vec<&str> = name.split(TABLE_FUNCTION_NAME_SEP).collect();
    let builtin = |p: &str| p.eq_ignore_ascii_case("builtin");
    let function = match parts.as_slice() {
        [f] => f,
        [ns, f] if builtin(ns) => f,
        [cat, ns, f] if cat.eq_ignore_ascii_case("system") && builtin(ns) => f,
        _ => return false,
    };
    function.eq_ignore_ascii_case(FUNCTION)
}

/// `plan` with every `read_files` call replaced by the file read it stands for, in subquery
/// expressions too.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for a format other than Excel or an argument of another shape,
/// `UNEXPECTED_POSITIONAL_ARGUMENT`, `DUPLICATE_ROUTINE_PARAMETER_ASSIGNMENT`.
pub(crate) fn rewrite_calls(plan: &Arc<LogicalPlan>) -> Result<Arc<LogicalPlan>, KrishivError> {
    if !has_call(plan) {
        return Ok(Arc::clone(plan));
    }
    rewrite_in(Arc::clone(plan))
}

/// Whether `plan` (subqueries included) calls the function: a cheap check before a rebuild.
fn has_call(plan: &Arc<LogicalPlan>) -> bool {
    let mut plans = vec![Arc::clone(plan)];
    let mut exprs = Vec::new();
    let (mut seen_plans, mut seen_exprs) = (HashSet::new(), HashSet::new());
    while let Some(p) = plans.pop() {
        if !seen_plans.insert(Arc::as_ptr(&p).addr()) {
            continue;
        }
        if matches!(&p.node, PlanNode::TableFunction { name, .. } if is_call(name)) {
            return true;
        }
        p.for_each_child(&mut |c| plans.push(Arc::clone(c)));
        p.for_each_expr(&mut |e| exprs.push(Arc::clone(e)));
        while let Some(e) = exprs.pop() {
            if !seen_exprs.insert(Arc::as_ptr(&e).addr()) {
                continue;
            }
            if let ExprNode::Subquery { plan, .. } = &e.node {
                plans.push(Arc::clone(plan));
            }
            e.for_each_child(&mut |c| exprs.push(Arc::clone(c)));
        }
    }
    false
}

fn rewrite_in(plan: Arc<LogicalPlan>) -> Result<Arc<LogicalPlan>, KrishivError> {
    plan.transform_down(&mut |p: Arc<LogicalPlan>| {
        let p = match &p.node {
            PlanNode::TableFunction { name, args } if is_call(name) => {
                let source = read_of(args)?;
                Arc::new(LogicalPlan::new(PlanNode::Read(source)).with_origin(p.origin))
            }
            _ => p,
        };
        p.map_expressions(in_expr)
    })
}

/// The calls in the subquery plans of `e`. A node several parents share is rewritten once.
fn in_expr(e: Arc<Expr>) -> Result<Arc<Expr>, KrishivError> {
    e.transform_up(&mut |e: Arc<Expr>| {
        if let ExprNode::Subquery { kind, plan } = &e.node {
            let replaced = rewrite_in(Arc::clone(plan))?;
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
    })
}

fn unsupported(feature: String) -> KrishivError {
    KrishivUnsupportedFeature { feature }.into()
}

/// An option value as the reader takes it.
fn option_text(e: &Expr) -> Option<String> {
    Some(match &e.node {
        ExprNode::Literal(Literal::String(s)) => s.clone(),
        ExprNode::Literal(Literal::Boolean(v)) => v.to_string(),
        ExprNode::Literal(Literal::Integer(v)) => v.to_string(),
        ExprNode::Literal(Literal::Long(v)) => v.to_string(),
        _ => return None,
    })
}

/// The read a call stands for.
fn read_of(args: &[Arc<Expr>]) -> Result<ReadSource, KrishivError> {
    let mut path = None;
    let mut format = None;
    let mut options = BTreeMap::new();
    let mut seen: Vec<String> = Vec::new();
    for arg in args {
        let ExprNode::Alias { expr, name } = &arg.node else {
            if let Some(previous) = seen.last() {
                return Err(UnexpectedPositionalArgument {
                    routine_name: format!("`{FUNCTION}`"),
                    parameter_name: format!("`{previous}`"),
                }
                .into());
            }
            let ExprNode::Literal(Literal::String(s)) = &arg.node else {
                return Err(unsupported(format!(
                    "a {FUNCTION} path that is not a string literal"
                )));
            };
            if path.replace(s.clone()).is_some() {
                return Err(unsupported(format!(
                    "{FUNCTION} with more than one positional argument"
                )));
            }
            continue;
        };
        if seen.iter().any(|s| s.eq_ignore_ascii_case(name)) {
            return Err(
                DuplicateRoutineParameterAssignmentDoubleNamedArgumentReference {
                    routine_name: format!("`{FUNCTION}`"),
                    parameter_name: format!("`{name}`"),
                }
                .into(),
            );
        }
        seen.push(name.clone());
        let Some(value) = option_text(expr) else {
            return Err(unsupported(format!(
                "a {FUNCTION} option `{name}` that is not a string, boolean or integer literal"
            )));
        };
        if name.eq_ignore_ascii_case("format") {
            format = Some(value);
        } else {
            options.insert(name.clone(), OptionValue::from_user(name, value));
        }
    }
    let Some(path) = path else {
        return Err(unsupported(format!(
            "{FUNCTION} without a path as its first argument"
        )));
    };
    if !format.is_some_and(|f| f.eq_ignore_ascii_case(EXCEL)) {
        return Err(unsupported(format!(
            "{FUNCTION} without format => '{EXCEL}' (read other formats with spark.read)"
        )));
    }
    Ok(ReadSource::files(
        EXCEL,
        vec![OptionValue::from_user("path", path)],
        options,
    ))
}
