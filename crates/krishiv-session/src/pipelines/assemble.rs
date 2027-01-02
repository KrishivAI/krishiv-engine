// SPDX-License-Identifier: Apache-2.0

//! The parts of a deploy that need no session: the record built from a request and what the
//! analysis found, and the plan the caller is shown.

use std::collections::{BTreeMap, BTreeSet};

use krishiv_types::StructType;

use super::diff::Diff;
use super::plan_fields::{CHECKS_NOT_EVALUATED, Facts};
use super::record::{
    ArtifactRef, ClientCode, DefFp, Fp128, Member, MemberOptions, OperatorState, OwnerIdentity,
    PipelineDeployment, StoredFlow, StoredFormat, StoredKind, StoredLocation,
};
use super::store::DeployNames;
use super::{
    DatasetName, Decision, DeployPlan, DeployRequest, Effect, MemberClass, MemberKind, MemberPlan,
    MemberSpec, PipelineKey,
};

/// Whether a run refreshes datasets of this kind and name, and so applies their checks. A run that
/// cannot refresh one for another reason (`refresh::check`) is refused and writes no row.
fn refreshed(name: &DatasetName, kind: MemberKind) -> bool {
    kind == MemberKind::MaterializedView
        && name.first().is_some_and(|c| c != crate::catalog::CATALOG)
}

/// What the owner's analysis found about one member.
pub(super) struct Analysed {
    /// Fingerprint of the member's own definition and key.
    pub(super) def_fp: DefFp,
    /// One fingerprint per flow, in the order of the flows.
    pub(super) flow_fps: Vec<DefFp>,
    /// The schema the member produces; none for a sink.
    pub(super) schema: Option<StructType>,
    /// The declared schema in the text form the record stores.
    pub(super) declared_schema: Option<String>,
    pub(super) state: Vec<OperatorState>,
    pub(super) format: Option<StoredFormat>,
    pub(super) client_code: Vec<ClientCode>,
    pub(super) artifacts: Vec<ArtifactRef>,
    /// Why a refresh is predicted not to be incremental.
    pub(super) refresh_reasons: Vec<String>,
    pub(super) lints: Vec<String>,
}

/// Who deploys what, and as which version.
pub(super) struct Stamp {
    pub(super) pipeline_id: String,
    pub(super) parent_version: Option<u64>,
    pub(super) owner: OwnerIdentity,
    pub(super) deployed_by: OwnerIdentity,
    pub(super) deployed_at: i64,
    pub(super) graph_fingerprint: Fp128,
    pub(super) names: DeployNames,
    pub(super) expected_parent_version: Option<u64>,
}

/// The name shown for a pipeline: the given one, else the last segment of its storage, else its
/// key name.
pub(super) fn display_name(request: &DeployRequest) -> String {
    if let Some(name) = &request.display_name {
        return name.clone();
    }
    match &request.key {
        PipelineKey::Storage(uri) => uri
            .trim_end_matches('/')
            .rsplit('/')
            .next()
            .unwrap_or(uri)
            .to_owned(),
        PipelineKey::Name(name) | PipelineKey::Id(name) => name.clone(),
    }
}

/// The first dataset the graph defines twice.
pub(super) fn duplicate_member(members: &[MemberSpec]) -> Option<&DatasetName> {
    let mut seen = BTreeSet::new();
    members
        .iter()
        .map(|member| &member.name)
        .find(|name| !seen.insert(*name))
}

/// The record of this deploy, before the diff settles which members keep their stored source.
/// `analysed` has one entry per member of the graph, in its order.
pub(super) fn deployment(
    request: &DeployRequest,
    analysed: &[Analysed],
    stamp: Stamp,
) -> PipelineDeployment {
    let specs = &request.graph.members;
    PipelineDeployment {
        pipeline_id: stamp.pipeline_id,
        version: stamp.parent_version.map_or(1, |version| version + 1),
        parent_version: stamp.parent_version,
        graph_fingerprint: stamp.graph_fingerprint,
        analysis: request.analysis.clone().into(),
        members: specs
            .iter()
            .zip(analysed)
            .map(|(spec, found)| member(spec, found))
            .collect(),
        owner: stamp.owner,
        deployed_by: stamp.deployed_by,
        deployed_at: stamp.deployed_at,
        surface: request.surface.into(),
        engine_version: env!("CARGO_PKG_VERSION").to_owned(),
        source_locations: specs.iter().flat_map(locations).collect(),
        deploy_id: stamp.names.deploy_id,
        writer: stamp.names.writer,
        expected_parent_version: stamp.expected_parent_version,
    }
}

fn member(spec: &MemberSpec, found: &Analysed) -> Member {
    Member {
        ident: spec.name.clone(),
        kind: spec.kind.into(),
        source: spec.source.clone().map(Into::into),
        analysis: spec.analysis.clone().map(Into::into),
        flows: spec
            .flows
            .iter()
            .zip(&found.flow_fps)
            .map(|(flow, def_fp)| StoredFlow {
                name: flow.name.clone(),
                once: flow.once,
                source: flow.source.clone().into(),
                analysis: flow.analysis.clone().map(Into::into),
                def_fp: *def_fp,
            })
            .collect(),
        primary_key: spec.primary_key.clone(),
        schema: found.declared_schema.clone(),
        partition_columns: spec.partition_columns.clone(),
        clustering_columns: spec.clustering_columns.clone(),
        def_fp: found.def_fp,
        state: found.state.clone(),
        options: MemberOptions {
            refresh: spec.schedule.clone(),
            table_properties: spec.table_properties.clone(),
            sink_options: spec.sink_options.clone(),
            comment: spec.comment.clone(),
        },
        format: found.format,
        sink_format: match StoredKind::from(spec.kind) {
            StoredKind::Sink => spec.format.as_deref().map(str::to_ascii_lowercase),
            _ => None,
        },
        artifacts: found.artifacts.clone(),
        // The diff sets both.
        decision: None,
        code_set_by: None,
        client_code: found.client_code.clone(),
    }
}

fn locations(spec: &MemberSpec) -> Vec<StoredLocation> {
    let own = spec.location.iter().map(|at| (None, at));
    let flows = spec
        .flows
        .iter()
        .filter_map(|flow| Some((Some(flow.name.clone()), flow.location.as_ref()?)));
    own.chain(flows)
        .map(|(flow, at)| StoredLocation {
            member: spec.name.clone(),
            flow,
            file: at.file.clone(),
            line: at.line,
        })
        .collect()
}

/// What a plan says about the graph itself.
pub(super) struct Shape {
    /// Every member of the requested graph and of the deployment it is compared with.
    pub(super) members: BTreeMap<DatasetName, Facts>,
    pub(super) fingerprint: String,
    pub(super) compared_version: Option<u64>,
}

/// The plan shown to the caller. A dry run has no version; it names the pipeline only when the
/// pipeline exists.
pub(super) fn plan(
    diff: &Diff,
    shape: &Shape,
    found: &BTreeMap<&DatasetName, &Analysed>,
    (selection, downstream): (&[DatasetName], &BTreeSet<DatasetName>),
    pipeline_id: Option<String>,
    version: Option<u64>,
) -> DeployPlan {
    let members = diff
        .members
        .iter()
        .map(|member| {
            let analysed = found.get(&member.name);
            let mut refresh_reasons: Vec<String> =
                member.cause.iter().map(|c| c.as_str().to_owned()).collect();
            let mut lints = Vec::new();
            if let Some(analysed) = analysed {
                refresh_reasons.extend(analysed.refresh_reasons.iter().cloned());
                lints.extend(analysed.lints.iter().cloned());
            }
            if member.code_accepted {
                lints.push("code_accepted".to_owned());
            }
            if member.class == MemberClass::Removed {
                lints.push("the table is kept and no longer refreshed".to_owned());
            }
            // The shape has every member of both graphs.
            let facts = shape
                .members
                .get(&member.name)
                .cloned()
                .unwrap_or_else(Facts::unknown);
            if member.class != MemberClass::Removed
                && !facts.check_actions.is_empty()
                && !refreshed(&member.name, facts.kind)
            {
                lints.push(CHECKS_NOT_EVALUATED.to_owned());
            }
            MemberPlan {
                name: member.name.clone(),
                kind: facts.kind,
                reads: facts.reads,
                class: member.class,
                decision: member.decision.map(Decision::from),
                // A run with a selection leaves every other dataset as it is.
                effect: if selection.is_empty()
                    || selection.contains(&member.name)
                    || downstream.contains(&member.name)
                {
                    member.effect
                } else {
                    Effect::None
                },
                refresh_reasons,
                lints,
                schema: analysed.and_then(|a| a.schema.clone()),
                downstream: downstream.contains(&member.name),
                user_code: facts.user_code,
                auto_cdc: facts.auto_cdc,
                check_actions: facts.check_actions.into_iter().collect(),
                connections: facts.connections.into_iter().collect(),
            }
        })
        .collect();
    DeployPlan {
        pipeline_id,
        version,
        graph_fingerprint: shape.fingerprint.clone(),
        compared_version: shape.compared_version,
        members,
    }
}
