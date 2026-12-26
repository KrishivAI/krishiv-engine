// SPDX-License-Identifier: Apache-2.0
//! What a deploy changes: the class of every member against the current version, the decision a
//! changed one takes and what the next run does because of it (design
//! `0.4-M4-pipeline-deploy.md` §4).
//!
//! [`diff`] is pure. It reads no catalog and no checkpoint: whether a member's saved state fits
//! its new plan is asked through [`SavedState`].

use std::collections::{BTreeMap, BTreeSet};

use krishiv_common::error::{
    KrishivError, KrishivPipelineDefinitionChanged, KrishivPipelineFormatChanged,
    KrishivPipelineKeepStateIncompatible,
};

use super::record::{
    ClientCode, Member, OwnerIdentity, PipelineDeployment, StoredDecision, StoredFormat,
    StoredKind, StoredSurface,
};
use super::{DatasetName, Effect, MemberClass};
use crate::partitions::quote_identifier;

/// What a changed member gets when the deploy names no decision for it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OnChange {
    /// Nothing: the deploy is refused.
    Error,
    /// What Spark does: a materialized view is recomputed, a flow goes on from its state.
    Spark,
    /// A full refresh, as `CREATE OR REPLACE` asks for.
    Replace,
}

/// Whether the saved state of a member can go on under a new plan.
pub(crate) trait SavedState {
    /// `Err` names the operator of `member` that has no state it could restore, in words. A
    /// member that never saved any state has nothing to restore and passes.
    fn check(&self, member: &Member) -> Result<(), String>;
}

/// What the runs so far did, as far as the next one depends on it.
#[derive(Debug, Default)]
pub(crate) struct Progress {
    /// The members some run refreshed.
    pub(crate) refreshed: BTreeSet<DatasetName>,
    /// The members a version since their last refresh gave a full refresh.
    pub(crate) pending_full: BTreeSet<DatasetName>,
}

/// The inputs of a [`diff`] besides the two versions.
pub(crate) struct Rules<'a> {
    pub(crate) surface: StoredSurface,
    pub(crate) on_change: OnChange,
    /// The decisions the deploy names. One for a member that did not change has no effect.
    pub(crate) decisions: &'a BTreeMap<DatasetName, StoredDecision>,
    pub(crate) progress: &'a Progress,
    pub(crate) state: &'a dyn SavedState,
}

/// Why the definition of a member counts as changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cause {
    /// Its text, code or layout is another one.
    Edited,
    /// The same text gives another plan: the analyzer, or something the text names, changed.
    AnalyzerChanged,
    /// The recorded fingerprint is of a walk this build no longer computes.
    FingerprintUpgrade,
}

impl Cause {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Edited => "edited",
            Self::AnalyzerChanged => "analyzer_changed",
            Self::FingerprintUpgrade => "fingerprint_upgrade",
        }
    }
}

/// The outcome for one member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct MemberDiff {
    pub(crate) name: DatasetName,
    pub(crate) class: MemberClass,
    /// Set for [`MemberClass::DefinitionChanged`].
    pub(crate) cause: Option<Cause>,
    pub(crate) decision: Option<StoredDecision>,
    pub(crate) effect: Effect,
    /// The owner takes over client code someone else deployed.
    pub(crate) code_accepted: bool,
}

/// A deploy against the version before it.
#[derive(Debug)]
pub(crate) struct Diff {
    /// Every member of both versions: the new ones in their order, then the removed ones.
    pub(crate) members: Vec<MemberDiff>,
    /// The new version writes nothing the current one does not say.
    pub(crate) no_op: bool,
}

/// Compares `new` with `current` and settles it: a member that did not change keeps the stored
/// source, code and artifacts of `current`, a changed one records its decision.
///
/// # Errors
///
/// Every member that needs a decision and has none is listed in one error. A format change and a
/// `keep` that cannot work are refused too.
pub(crate) fn diff(
    current: Option<&PipelineDeployment>,
    new: &mut PipelineDeployment,
    rules: &Rules<'_>,
) -> Result<Diff, KrishivError> {
    let mut before: BTreeMap<&DatasetName, &Member> = current
        .into_iter()
        .flat_map(|deployment| &deployment.members)
        .map(|member| (&member.ident, member))
        .collect();
    let by_owner = new.deployed_by == new.owner;
    let deployer = new.deployed_by.clone();

    let mut members = Vec::with_capacity(new.members.len());
    let mut undecided = Vec::new();
    for member in &mut new.members {
        let old = before.remove(&member.ident);
        let (class, cause) = match old {
            Some(old) => classify(old, member)?,
            None => (MemberClass::Added, None),
        };
        member.decision = None;
        let mut code_accepted = false;
        match old {
            Some(old) if matches!(class, MemberClass::Unchanged | MemberClass::OptionsChanged) => {
                code_accepted = by_owner && accepts_code(old, &deployer);
                carry_definition(old, member);
                if code_accepted {
                    member.code_set_by = Some(deployer.clone());
                }
            }
            _ => {
                member.code_set_by = (!member.client_code.is_empty()).then(|| deployer.clone());
            }
        }
        let changed = old.filter(|_| needs_decision(class));
        if let Some(old) = changed.filter(|old| holds_state(old.kind) && holds_state(member.kind)) {
            match decide(member, rules) {
                Some(decision) => {
                    if decision == StoredDecision::Keep {
                        check_keep(old, member, class, rules)?;
                    }
                    member.decision = Some(decision);
                }
                None => undecided.push((member.ident.clone(), class)),
            }
        }
        members.push(MemberDiff {
            name: member.ident.clone(),
            class,
            cause,
            decision: member.decision,
            effect: effect(old, member, rules.progress),
            code_accepted,
        });
    }
    if !undecided.is_empty() {
        return Err(needs_decisions(&undecided, rules.surface));
    }
    members.extend(before.into_keys().map(|name| MemberDiff {
        name: name.clone(),
        class: MemberClass::Removed,
        cause: None,
        decision: None,
        effect: Effect::None,
        code_accepted: false,
    }));

    let no_op = current
        .is_some_and(|current| current.owner == new.owner && current.analysis == new.analysis)
        && members
            .iter()
            .all(|member| member.class == MemberClass::Unchanged && !member.code_accepted);
    Ok(Diff { members, no_op })
}

fn needs_decision(class: MemberClass) -> bool {
    matches!(
        class,
        MemberClass::DefinitionChanged | MemberClass::KeyChanged
    )
}

/// Whether a refresh leaves something behind: rows, or a checkpoint. A temporary view does not.
fn holds_state(kind: StoredKind) -> bool {
    kind != StoredKind::TemporaryView
}

fn classify(old: &Member, new: &Member) -> Result<(MemberClass, Option<Cause>), KrishivError> {
    if let (Some(from), Some(to)) = (old.format, new.format)
        && from != to
    {
        return Err(KrishivPipelineFormatChanged {
            member: quoted(&new.ident),
            from: format_name(from).to_owned(),
            to: format_name(to).to_owned(),
        }
        .into());
    }
    if let Some(cause) = definition_change(old, new) {
        return Ok((MemberClass::DefinitionChanged, Some(cause)));
    }
    let class = if old.def_fp.key_fp != new.def_fp.key_fp {
        MemberClass::KeyChanged
    } else if old.options != new.options {
        MemberClass::OptionsChanged
    } else {
        MemberClass::Unchanged
    };
    Ok((class, None))
}

/// Why the definitions differ, `None` when they do not.
fn definition_change(old: &Member, new: &Member) -> Option<Cause> {
    let same_code = code_set(old) == code_set(new);
    let same_layout =
        same_layout(old, new) && old.schema == new.schema && old.sink_format == new.sink_format;
    if old.kind != new.kind || !same_layout || !same_code || !same_flows(old, new) {
        return Some(Cause::Edited);
    }
    if old.def_fp.version == new.def_fp.version && old.def_fp.plan_fp == new.def_fp.plan_fp {
        return None;
    }
    Some(if !same_text(old, new) {
        Cause::Edited
    } else if old.def_fp.version != new.def_fp.version {
        Cause::FingerprintUpgrade
    } else {
        Cause::AnalyzerChanged
    })
}

/// Partitioning and clustering: rows already written stay where they are.
fn same_layout(old: &Member, new: &Member) -> bool {
    old.partition_columns == new.partition_columns
        && old.clustering_columns == new.clustering_columns
}

/// The client code as a set: the order an analysis met it in means nothing.
fn code_set(member: &Member) -> BTreeSet<&ClientCode> {
    member.client_code.iter().collect()
}

/// Whether the members have the same flows by name. What each one computes is in the plan
/// fingerprint; its name keys its checkpoint, and `once` says how often it runs.
fn same_flows(old: &Member, new: &Member) -> bool {
    let flows = |member: &Member| -> BTreeSet<(DatasetName, bool)> {
        member
            .flows
            .iter()
            .map(|flow| (flow.name.clone(), flow.once))
            .collect()
    };
    flows(old) == flows(new)
}

fn same_text(old: &Member, new: &Member) -> bool {
    old.source == new.source
        && old.analysis == new.analysis
        && old.flows.iter().all(|flow| {
            new.flows.iter().any(|other| {
                other.name == flow.name
                    && other.source == flow.source
                    && other.analysis == flow.analysis
            })
        })
}

/// Whether `old` runs client code that `owner` did not deploy.
fn accepts_code(old: &Member, owner: &OwnerIdentity) -> bool {
    !old.client_code.is_empty() && old.code_set_by.as_ref() != Some(owner)
}

/// Keeps what `current` stores for a member whose definition is the same, in place of what the
/// request sent.
fn carry_definition(old: &Member, new: &mut Member) {
    new.source.clone_from(&old.source);
    new.analysis.clone_from(&old.analysis);
    new.flows.clone_from(&old.flows);
    new.artifacts.clone_from(&old.artifacts);
    new.client_code.clone_from(&old.client_code);
    new.code_set_by.clone_from(&old.code_set_by);
}

/// The decision for a changed member: the one the deploy names, or the default.
fn decide(member: &Member, rules: &Rules<'_>) -> Option<StoredDecision> {
    rules
        .decisions
        .get(&member.ident)
        .copied()
        .or(match (rules.on_change, member.kind) {
            (OnChange::Error, _) => None,
            (OnChange::Spark, StoredKind::StreamingTable | StoredKind::Sink) => {
                Some(StoredDecision::Keep)
            }
            (OnChange::Spark | OnChange::Replace, _) => Some(StoredDecision::FullRefresh),
        })
}

/// Refuses a `keep` that would leave rows or state of the old definition in the way of the new
/// one.
fn check_keep(
    old: &Member,
    new: &Member,
    class: MemberClass,
    rules: &Rules<'_>,
) -> Result<(), KrishivError> {
    let reason = if new.kind == StoredKind::MaterializedView {
        "a materialized view always equals its query, and its rows come from the old one".to_owned()
    } else if old.kind != new.kind {
        "it was another kind of dataset".to_owned()
    } else if class == MemberClass::KeyChanged || old.def_fp.key_fp != new.def_fp.key_fp {
        "its PRIMARY KEY changed".to_owned()
    } else if !same_layout(old, new) {
        "its partitioning or clustering changed".to_owned()
    } else if rules.progress.pending_full.contains(&new.ident) {
        // The next run rebuilds it: what is saved now does not matter.
        return Ok(());
    } else if let Err(reason) = rules.state.check(new) {
        reason
    } else {
        return Ok(());
    };
    Err(KrishivPipelineKeepStateIncompatible {
        member: quoted(&new.ident),
        reason,
        retry: match rules.surface {
            StoredSurface::Sdp => format!(
                "run `spark-pipelines run --full-refresh {}`",
                new.ident.join(".")
            ),
            StoredSurface::Api => "deploy with the decision full_refresh for it".to_owned(),
            StoredSurface::Sql => "use CREATE OR REPLACE".to_owned(),
        },
    }
    .into())
}

/// What the next run does to `new`.
fn effect(old: Option<&Member>, new: &Member, progress: &Progress) -> Effect {
    if !holds_state(new.kind) {
        return Effect::None;
    }
    let held = old.is_some_and(|old| holds_state(old.kind));
    if !held || !progress.refreshed.contains(&new.ident) {
        Effect::Initial
    } else if new.decision == Some(StoredDecision::FullRefresh)
        || progress.pending_full.contains(&new.ident)
    {
        Effect::Full
    } else if new.decision == Some(StoredDecision::Keep) {
        Effect::Keep
    } else {
        Effect::None
    }
}

fn needs_decisions(members: &[(DatasetName, MemberClass)], surface: StoredSurface) -> KrishivError {
    let members: Vec<String> = members
        .iter()
        .map(|(name, class)| {
            let class = if *class == MemberClass::KeyChanged {
                "key_changed"
            } else {
                "definition_changed"
            };
            format!("{} ({class})", quoted(name))
        })
        .collect();
    KrishivPipelineDefinitionChanged {
        members: members.join(", "),
        how_to: match surface {
            StoredSurface::Sdp => {
                "run `spark-pipelines run --full-refresh <table>` to recompute a table, or set krishiv.pipeline.onDefinitionChange to spark to let flows go on from their state"
            }
            StoredSurface::Api => {
                "name keep or full_refresh for each of them in the decisions of the deploy"
            }
            StoredSurface::Sql => {
                "leave out ON DEFINITION CHANGE ERROR to recompute the table"
            }
        }
        .to_owned(),
    }
    .into()
}

fn format_name(format: StoredFormat) -> &'static str {
    match format {
        StoredFormat::Delta => "delta",
        StoredFormat::Iceberg => "iceberg",
    }
}

pub(super) fn quoted(name: &DatasetName) -> String {
    let parts: Vec<String> = name.iter().map(|part| quote_identifier(part)).collect();
    parts.join(".")
}

#[cfg(test)]
#[path = "diff_tests.rs"]
mod tests;
