// SPDX-License-Identifier: Apache-2.0
//! What a deploy plan says about a member besides its change: whether it runs user code, takes an
//! AUTO CDC flow, declares checks, and what it reads or writes outside the catalog.
//!
//! A caller refuses a deploy by these fields, so what is not known is never reported as absent.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_common::error::KrishivError;
use krishiv_common::secret::{OptionValue, SecretValue};
use krishiv_plan::{LogicalPlan, ReadSource};

use super::analysis::graph_invalid;
use super::record::{Member, StoredDefinition};
use super::{AutoCdcPlan, DatasetName, Definition, MemberKind, MemberSpec};
use crate::pipeline_graph::AutoCdcSpec;

/// The prefix Spark keeps for the columns and tables of AUTO CDC.
pub(super) const RESERVED_PREFIX: &str = "__spark_autocdc_";

const CHECK_PREFIX: &str = "krishiv.check.";
/// What a check can do with a row that fails it.
const CHECK_ACTIONS: [&str; 4] = ["drop", "fail", "quarantine", "warn"];
/// Stands for a value a record or a caller leaves out.
pub(super) const UNKNOWN: &str = "unknown";

/// The lint of a member that declares checks.
pub(super) const CHECKS_NOT_EVALUATED: &str = "the declared checks are not evaluated";

/// What a plan says of one member that does not come from the comparison.
#[derive(Clone)]
pub(super) struct Facts {
    pub(super) kind: MemberKind,
    pub(super) reads: Vec<DatasetName>,
    pub(super) user_code: bool,
    pub(super) auto_cdc: bool,
    pub(super) auto_cdc_flow: Option<AutoCdcPlan>,
    pub(super) check_actions: BTreeSet<String>,
    pub(super) connections: BTreeSet<String>,
}

impl Facts {
    /// Of a member nothing is known about.
    pub(super) fn unknown() -> Self {
        Self {
            kind: MemberKind::MaterializedView,
            reads: Vec::new(),
            user_code: true,
            auto_cdc: true,
            auto_cdc_flow: None,
            check_actions: BTreeSet::from([UNKNOWN.to_owned()]),
            connections: BTreeSet::from([UNKNOWN.to_owned()]),
        }
    }

    /// Of a member of the current deployment, as it was recorded.
    pub(super) fn recorded(member: &Member) -> Self {
        let kind = MemberKind::from(member.kind);
        let spec = member
            .source
            .iter()
            .chain(member.flows.iter().map(|flow| &flow.source))
            .find_map(|definition| match definition {
                StoredDefinition::Sql(_) | StoredDefinition::Connect { .. } => None,
                StoredDefinition::AutoCdc(stored) => {
                    Some(AutoCdcSpec::from(stored.as_ref().clone()))
                }
            });
        Self {
            kind,
            reads: Vec::new(),
            user_code: !member.client_code.is_empty(),
            auto_cdc: spec.is_some(),
            auto_cdc_flow: spec.and_then(|spec| auto_cdc_plan(&member.ident, &spec)),
            check_actions: check_actions(&member.options.table_properties),
            connections: sink(kind, member.sink_format.as_deref()),
        }
    }

    /// Of a member of the requested graph. `user_code` and `connections` are what the analysis of
    /// its definitions found.
    pub(super) fn requested(
        member: &MemberSpec,
        reads: Vec<DatasetName>,
        user_code: bool,
        mut connections: BTreeSet<String>,
    ) -> Self {
        connections.append(&mut sink(member.kind, member.format.as_deref()));
        let spec = member
            .source
            .iter()
            .chain(member.flows.iter().map(|flow| &flow.source))
            .find_map(|definition| match definition {
                Definition::Sql(_) | Definition::Connect { .. } => None,
                Definition::AutoCdc(spec) => Some(spec.as_ref()),
            });
        Self {
            kind: member.kind,
            reads,
            user_code,
            auto_cdc: spec.is_some(),
            auto_cdc_flow: spec.and_then(|spec| auto_cdc_plan(&member.name, spec)),
            check_actions: check_actions(&member.table_properties),
            connections,
        }
    }
}

/// The helper table of an AUTO CDC flow into `target`, in the target's namespace; `None` for an empty name.
pub(super) fn helper_table(target: &[String]) -> Option<DatasetName> {
    let (last, namespace) = target.split_last()?;
    let mut name = namespace.to_vec();
    name.push(format!("{RESERVED_PREFIX}aux_state_{last}"));
    Some(name)
}

fn auto_cdc_plan(target: &[String], spec: &AutoCdcSpec) -> Option<AutoCdcPlan> {
    Some(AutoCdcPlan {
        scd_type: spec.scd_type,
        helper_table: helper_table(target)?,
        keys: spec.keys.clone(),
        sequence_by: spec.sequence_by.clone(),
    })
}

/// The format a sink writes; a table or view writes nothing outside the catalog.
fn sink(kind: MemberKind, format: Option<&str>) -> BTreeSet<String> {
    match kind {
        MemberKind::Sink => {
            BTreeSet::from([format.map_or_else(|| UNKNOWN.to_owned(), str::to_ascii_lowercase)])
        }
        _ => BTreeSet::new(),
    }
}

/// What the analyzed `plan` reads outside the catalog: the format of each such source, and the
/// scope of every secret an option of a read refers to. Views are part of an analyzed plan, so
/// what they read is among them, except for a temporary view that is a read by path and nothing
/// more: the plan names it as a table, and `view_files` holds its read.
pub(super) fn connections(plan: &LogicalPlan, view_files: &[ReadSource]) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut add = |source: &ReadSource| {
        let (format, paths, options) = match source {
            ReadSource::Table { options, .. } => (None, &[][..], options),
            ReadSource::Files {
                format,
                paths,
                options,
                ..
            } => (Some(format.as_str()), &paths[..], options),
            ReadSource::Connector { name, options, .. } => (Some(name.as_str()), &[][..], options),
            // Rows the plan itself holds.
            ReadSource::Local(_) => return,
            // A kind of source added later is outside the catalog until this match says otherwise.
            _ => {
                out.insert(UNKNOWN.to_owned());
                return;
            }
        };
        out.extend(format.map(str::to_ascii_lowercase));
        for value in paths.iter().chain(options.values()) {
            if let OptionValue::Secret(SecretValue::Reference { scope, .. }) = value {
                out.insert(scope.clone());
            }
        }
    };
    plan.for_each_source(&mut add);
    view_files.iter().for_each(add);
    out
}

/// The name and the last part of the key of a check property; `None` for any other property. The
/// prefix is compared without case, so that a misspelled check is refused instead of ignored.
fn check_property(key: &str) -> Option<(&str, &str)> {
    let prefix = key.get(..CHECK_PREFIX.len())?;
    if !prefix.eq_ignore_ascii_case(CHECK_PREFIX) {
        return None;
    }
    let rest = key.get(CHECK_PREFIX.len()..)?;
    Some(rest.rsplit_once('.').unwrap_or((rest, "")))
}

/// The actions of the checks the table properties declare, in lower case.
fn check_actions(properties: &BTreeMap<String, String>) -> BTreeSet<String> {
    let mut actions: BTreeMap<&str, Option<String>> = BTreeMap::new();
    for (key, value) in properties {
        if let Some((name, part)) = check_property(key) {
            let action = actions.entry(name).or_default();
            if part == "action" {
                *action = Some(value.trim().to_ascii_lowercase());
            }
        }
    }
    actions
        .into_values()
        .map(|action| action.unwrap_or_else(|| UNKNOWN.to_owned()))
        .collect()
}

/// Refuses a check that is not `krishiv.check.<name>.expr` with `krishiv.check.<name>.action`.
/// `member` is the quoted name of the dataset.
pub(super) fn check_checks(
    member: &str,
    properties: &BTreeMap<String, String>,
) -> Result<(), KrishivError> {
    let mut parts: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for (key, value) in properties {
        let Some((name, part)) = check_property(key) else {
            continue;
        };
        let known = key.starts_with(CHECK_PREFIX) && matches!(part, "expr" | "action");
        if name.is_empty() || !known {
            return Err(graph_invalid(format!(
                "{member} has the table property `{key}`, which is neither \
                 `krishiv.check.<name>.expr` nor `krishiv.check.<name>.action`"
            )));
        }
        let value = value.trim().to_ascii_lowercase();
        if part == "action" && !CHECK_ACTIONS.contains(&value.as_str()) {
            return Err(graph_invalid(format!(
                "the check `{name}` of {member} has an unknown action; the actions are {}",
                CHECK_ACTIONS.join(", ")
            )));
        }
        parts.entry(name).or_default().insert(part);
    }
    for (name, found) in parts {
        for part in ["expr", "action"] {
            if !found.contains(part) {
                return Err(graph_invalid(format!(
                    "the check `{name}` of {member} has no `krishiv.check.{name}.{part}`"
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "plan_fields_tests.rs"]
mod tests;
