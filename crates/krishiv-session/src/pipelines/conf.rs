// SPDX-License-Identifier: Apache-2.0
//! What a pipeline may not store: configuration that reaches credentials, isolation or access, and literal
//! credentials in the definitions.
//!
//! A deployment is stored, read back by later runs under the owner, and readable by everyone with `MANAGE`. So
//! a key is accepted only when any user may `SET` it and its group is `General`, and a definition holds a
//! reference to a secret, never the secret. Errors name the key or the position, never the value.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use krishiv_common::config::{lookup, prefix_group};
use krishiv_common::error::{
    KrishivError, KrishivPipelineConfNotSettable, KrishivPipelineSecretLiteral,
};
use krishiv_common::secret::{OptionValue, SecretValue, is_sensitive_key, path_has_credential};
use krishiv_plan::analyzer::SparkProfile;
use krishiv_plan::{Expr, ExprNode, Literal, LogicalPlan, PlanNode, ReadSource, SqlArgs};

use crate::conf::{check_pairs, is_modifiable};

/// Object-store settings outside `fs.*`: the names the stores' own clients read.
const STORE_PREFIXES: &[&str] = &["s3.", "gcs.", "azure."];

/// Registered keys of the general group that make no sense for a pipeline: the write key names one write, so a
/// stored one would turn every later run's writes into repeats that do nothing.
const PER_WRITE: &[&str] = &["krishiv.write.idempotencyKey"];

/// Refuses the first key of `conf` that a pipeline may not set, then the values `SET` refuses.
pub(crate) fn check_conf(
    conf: &BTreeMap<String, String>,
    profile: SparkProfile,
) -> Result<(), KrishivError> {
    if let Some(key) = conf.keys().find(|key| !settable(key, profile)) {
        return Err(KrishivPipelineConfNotSettable { key: key.clone() }.into());
    }
    let pairs: Vec<_> = conf.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
    check_pairs(&pairs)
}

fn settable(key: &str, profile: SparkProfile) -> bool {
    if !is_modifiable(key, profile) || prefix_group(key).is_some() {
        return false;
    }
    match lookup(key) {
        Some(entry) => entry.pipeline_settable() && !PER_WRITE.contains(&entry.key),
        // Stored and inert, unless its name says that it configures a store or holds a credential.
        None => {
            let lower = key.to_ascii_lowercase();
            !is_sensitive_key(key) && !STORE_PREFIXES.iter().any(|p| lower.starts_with(p))
        }
    }
}

/// Turns the SQL text inside a plan (`spark.sql(..)` sent as a relation) into its unresolved plan.
pub(crate) type Lower<'a> = &'a dyn Fn(&str, &SqlArgs) -> Result<Arc<LogicalPlan>, KrishivError>;

/// Refuses a literal credential in the options, paths and table-function arguments of `plan`, the unresolved
/// plan of `member`: the views it names are other objects with their own owners and are not looked into.
///
/// A credential inside a string literal of an expression cannot be told from data and is not found.
pub(crate) fn check_plan(
    member: &str,
    plan: &Arc<LogicalPlan>,
    lower: Lower<'_>,
) -> Result<(), KrishivError> {
    // Plans are visited once however often they are shared.
    let mut plans = vec![Arc::clone(plan)];
    let mut visited = Vec::new();
    let mut seen = BTreeSet::new();
    while let Some(plan) = plans.pop() {
        if !seen.insert(Arc::as_ptr(&plan) as usize) {
            continue;
        }
        let mut exprs: Vec<Arc<Expr>> = Vec::new();
        match &plan.node {
            PlanNode::Read(source) => check_source(member, source)?,
            PlanNode::Scan(scan) => check_source(member, &scan.source)?,
            PlanNode::TableFunction { name, args } => {
                check_arguments(member, name, args)?;
                exprs.extend(args.iter().cloned());
            }
            PlanNode::Sql { query, args } => {
                plans.push(lower(query, args)?);
                match args {
                    SqlArgs::None => {}
                    SqlArgs::Positional(args) => exprs.extend(args.iter().cloned()),
                    SqlArgs::Named(args) => exprs.extend(args.values().cloned()),
                    _ => {
                        return Err(super::unsupported(
                            "this kind of SQL argument in a declarative pipeline",
                        ));
                    }
                }
            }
            _ => {}
        }
        plan.for_each_child(&mut |child| plans.push(Arc::clone(child)));
        plan.for_each_expr(&mut |expr| exprs.push(Arc::clone(expr)));
        while let Some(expr) = exprs.pop() {
            if let ExprNode::Subquery { plan, .. } = &expr.node {
                plans.push(Arc::clone(plan));
            }
            expr.for_each_child(&mut |child| exprs.push(Arc::clone(child)));
        }
        // Pointers in `seen` must stay unique, so no visited plan may be freed before the walk ends.
        visited.push(plan);
    }
    Ok(())
}

/// Refuses a literal credential in the string options stored beside a member's query (`sink option`,
/// `table property`: `what`).
pub(crate) fn check_options(
    member: &str,
    what: &str,
    options: &BTreeMap<String, String>,
) -> Result<(), KrishivError> {
    options.iter().try_for_each(|(key, value)| {
        check_option(
            member,
            what,
            key,
            &OptionValue::from_user(key, value.as_str()),
        )
    })
}

fn check_source(member: &str, source: &ReadSource) -> Result<(), KrishivError> {
    let options = match source {
        // parquet.`s3://..` is a table name whose last part is a path.
        ReadSource::Table { name, options, .. } => {
            if name.iter().any(|part| path_has_credential(part)) {
                return Err(refused(member, "a path".to_owned()));
            }
            options
        }
        ReadSource::Files { paths, options, .. } => {
            for (i, path) in paths.iter().enumerate() {
                if location_is_secret(path) {
                    return Err(refused(member, format!("path {}", i + 1)));
                }
            }
            options
        }
        ReadSource::Local(_) => return Ok(()),
        // A kind of read added later is refused until its options are checked here.
        _ => return Err(refused(member, "a data source".to_owned())),
    };
    options
        .iter()
        .try_for_each(|(key, value)| check_option(member, "option", key, value))
}

fn check_arguments(member: &str, function: &str, args: &[Arc<Expr>]) -> Result<(), KrishivError> {
    for (i, arg) in args.iter().enumerate() {
        let (name, value) = match &arg.node {
            ExprNode::Alias { expr, name } => (Some(name.as_str()), expr),
            _ => (None, arg),
        };
        let ExprNode::Literal(Literal::String(text)) = &value.node else {
            continue;
        };
        let secret = match name {
            Some(name) => option_is_secret(name, &OptionValue::from_user(name, text.as_str())),
            None => path_has_credential(text),
        };
        if secret {
            let which = name.map_or_else(|| (i + 1).to_string(), |name| format!("`{name}`"));
            return Err(refused(member, format!("argument {which} of {function}")));
        }
    }
    Ok(())
}

fn check_option(
    member: &str,
    what: &str,
    key: &str,
    value: &OptionValue,
) -> Result<(), KrishivError> {
    if option_is_secret(key, value) {
        return Err(refused(member, format!("the {what} `{key}`")));
    }
    Ok(())
}

fn option_is_secret(key: &str, value: &OptionValue) -> bool {
    let lower = key.to_ascii_lowercase();
    if lower == "path" || lower == "paths" || lower.ends_with("location") {
        return location_is_secret(value);
    }
    match value {
        OptionValue::Plain(text) => path_has_credential(text),
        OptionValue::Secret(SecretValue::Reference { .. }) => false,
        OptionValue::Secret(_) | OptionValue::Url(_) => true,
    }
}

/// The narrower rule of locations: an Azure `container@account` is redacted as a precaution but is no credential.
fn location_is_secret(value: &OptionValue) -> bool {
    match value {
        OptionValue::Plain(text) => path_has_credential(text),
        OptionValue::Url(url) => path_has_credential(url.expose_secret().expose_secret()),
        OptionValue::Secret(SecretValue::Reference { .. }) => false,
        OptionValue::Secret(_) => true,
    }
}

fn refused(member: &str, position: String) -> KrishivError {
    KrishivPipelineSecretLiteral {
        member: member.to_owned(),
        position,
    }
    .into()
}

#[cfg(test)]
#[path = "conf_tests.rs"]
mod tests;
