// SPDX-License-Identifier: Apache-2.0
//! `Pipelines::deploy`: checks a pipeline graph, compares it with the deployed one and records the
//! new version in one catalog write. It creates no table and writes no object (M4 design §2–§5).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use krishiv_common::config::{
    ConfigEntry, ConfigValue, PIPELINE_DEPLOYMENT_RETENTION, PIPELINE_ON_DEFINITION_CHANGE,
};
use krishiv_common::error::{
    KrishivError, KrishivPipelineConcurrentDeploy, KrishivPipelineDatasetOwned,
    KrishivPipelineDefinitionChanged, KrishivPipelineIdentityConflict,
    KrishivPipelineSessionScopedReference, KrishivPipelineStaleParent,
    KrishivPipelineStorageAccessDenied, KrishivPipelineStorageNotEmpty,
    KrishivPipelineStorageRequired, KrishivPipelineTargetExists,
    KrishivPipelineUserCodeRequiresOwner,
};
use krishiv_common::principal::{Principal, PrincipalKind};
use krishiv_common::secret::OptionValue;
use krishiv_exec::files::{LocatedPath, ObjectPaths, PathLocator as _};
use krishiv_io::StoreId;
use krishiv_plan::FINGERPRINT_VERSION;
use krishiv_plan::analyzer::{AccessDecision, Privilege, Securable, TableIdent};
use krishiv_types::DataType;

use super::analysis::{
    Graph, GraphFound, MemberError, analyse_graph, case_sensitivity, folded, graph_invalid, hex,
    lower_graph, schema_columns, text_fingerprint,
};
use super::assemble::{Analysed, Shape, Stamp, deployment, display_name, duplicate_member, plan};
use super::conf::{check_conf, check_options};
use super::diff::{OnChange, Progress, Rules, SavedState, diff, quoted};
use super::plan_fields::{Facts, check_checks};
use super::record::{
    DefFp, Member, OwnerIdentity, OwnerKind, PipelineDeployment, StoredDecision, StoredFormat,
};
use super::run::{named_member, with_readers};
use super::storage::{canonical_storage, holds_catalog, is_managed, located};
use super::store::runs::LifecycleRefused;
use super::store::{
    DeployNames, DeployRefused, DeployWrite, PipelineCatalog, PipelineRow, Retention, StorageClaim,
};
use super::{
    DatasetName, Decision, DeployPlan, DeployRequest, Effect, MemberKind, MemberSpec, PipelineKey,
    RunWriter, Surface, marker,
};
use crate::Session;
use crate::access::GLOBAL_TEMP;
use crate::store::CatalogStore as _;

/// The object the first run writes under a pipeline's storage.
pub(super) const MARKER: &str = "_krishiv_pipeline";
/// The table property that names the pipeline a table belongs to.
const TAG: &str = "krishiv.pipeline.id";
/// Shown on a member whose table existed before the pipeline.
const ADOPTED: &str = "a table with this name exists; the first run replaces its rows";

pub(super) async fn deploy(
    session: &Session,
    request: DeployRequest,
) -> Result<DeployPlan, KrishivError> {
    let this = session.clone();
    // The executor is another task, which has no task-local of the caller's.
    #[cfg(test)]
    let gate = GATE.try_with(std::sync::Arc::clone).ok();
    session
        .on_executor(async move {
            let prepared = prepare(&this, request).await?;
            // Another pipeline may take a location between the check of ours and the write: the
            // deploy starts again, once.
            for _ in 0..2 {
                let store = &this.state.runtime.catalog_store;
                let known = || store.pipelines(|c| existing_pipeline(c, &prepared).is_some());
                let first_start = prepared.request.writer.is_some() && !known();
                let pass = attempt(&this, &prepared);
                #[cfg(test)]
                // Boxed, so that the wrapper does not grow the future of every test's deploy.
                let pass = Box::pin(async {
                    match &gate {
                        Some(gate) => GATE.scope(std::sync::Arc::clone(gate), pass).await,
                        None => pass.await,
                    }
                });
                match pass.await {
                    Ok(Some(plan)) => return Ok(plan),
                    Ok(None) => {}
                    // The same start, sent twice, made the pipeline meanwhile: its tables and its marker are
                    // no conflict, and the next pass finds it.
                    Err(_) if first_start && known() => {}
                    // Or it was recorded before a newer deploy, which this old graph does not fit.
                    Err(refused) => {
                        let made = sent_twice(&this, &prepared).await;
                        return made.ok().flatten().ok_or(refused);
                    }
                }
            }
            Err(concurrent(&prepared.request, None))
        })
        .await
}

/// The graph's `sql_conf` keys that name this deploy and the version it was made from. They are
/// taken out of the configuration: they are no setting of a flow and are not part of the graph.
const DEPLOY_ID: &str = "krishiv.pipelines.deployId";
const EXPECTED_PARENT: &str = "krishiv.pipelines.expectedParentVersion";

/// A request that passed the checks that need no catalog.
struct Prepared {
    request: DeployRequest,
    /// The location in canonical form, for a pipeline keyed by one.
    storage: Option<String>,
    caller: OwnerIdentity,
    case_sensitive: bool,
    formats: Vec<Option<StoredFormat>>,
    /// A start may come late: under its request id in the catalog, it cannot deploy its graph over a newer one.
    names: DeployNames,
    /// The version the client's graph was made from, 0 for none.
    expected_parent: Option<u64>,
}

/// Takes [`DEPLOY_ID`] and [`EXPECTED_PARENT`] out of the graph's configuration and out of every
/// member's and flow's, which inherit it.
fn take_deploy_keys(
    request: &mut DeployRequest,
) -> Result<(Option<String>, Option<u64>), KrishivError> {
    let deploy_id = request.analysis.conf.remove(DEPLOY_ID);
    let expected = request.analysis.conf.remove(EXPECTED_PARENT);
    for member in &mut request.graph.members {
        let flows = member.flows.iter_mut().filter_map(|f| f.analysis.as_mut());
        for inputs in member.analysis.iter_mut().chain(flows) {
            inputs.conf.remove(DEPLOY_ID);
            inputs.conf.remove(EXPECTED_PARENT);
        }
    }
    if deploy_id.as_ref().is_some_and(|id| id.trim().is_empty()) {
        return Err(graph_invalid(format!("{DEPLOY_ID} is empty")));
    }
    let expected = expected
        .map(|value| {
            value
                .trim()
                .parse()
                .map_err(|_| graph_invalid(format!("{EXPECTED_PARENT} is not a version number")))
        })
        .transpose()?;
    Ok((deploy_id, expected))
}

fn stale_parent(request: &DeployRequest, expected: u64, version: Option<u64>) -> KrishivError {
    KrishivPipelineStaleParent {
        pipeline: key_text(request),
        expected: expected.to_string(),
        version: version.unwrap_or(0).to_string(),
    }
    .into()
}

/// The plan of a deploy that was made before: nothing is changed by sending it again.
pub(super) fn repeated(
    store: &crate::store::InMemoryCatalogStore,
    pipeline_id: String,
    version: u64,
) -> DeployPlan {
    let graph_fingerprint = store.pipelines(|catalog| {
        let made = catalog.deployment(&pipeline_id, version);
        made.map(|d| hex(d.graph_fingerprint)).unwrap_or_default()
    });
    DeployPlan {
        pipeline_id: Some(pipeline_id),
        version: Some(version),
        graph_fingerprint,
        compared_version: Some(version),
        members: Vec::new(),
    }
}

impl Prepared {
    /// The writer the deploy is made for. A dry run records nothing, so it belongs to no start.
    fn writer(&self) -> Option<&RunWriter> {
        self.request
            .writer
            .as_ref()
            .filter(|_| !self.request.dry_run)
    }

    /// Whether the pipeline has nowhere to keep state, and so is only checked.
    fn storage_less(&self) -> bool {
        self.request.surface == Surface::Sdp && self.storage.is_none()
    }
}

fn persisted(member: &MemberSpec) -> bool {
    matches!(
        member.kind,
        MemberKind::MaterializedView | MemberKind::StreamingTable
    )
}

fn key_text(request: &DeployRequest) -> String {
    display_name(request)
}

fn concurrent(request: &DeployRequest, version: Option<u64>) -> KrishivError {
    KrishivPipelineConcurrentDeploy {
        pipeline: key_text(request),
        version: version.map_or_else(|| "unknown".to_owned(), |v| v.to_string()),
    }
    .into()
}

async fn prepare(session: &Session, mut request: DeployRequest) -> Result<Prepared, KrishivError> {
    if session.is_read_only() {
        return Err(session.refuse_read_only(krishiv_sql::StatementClass::Session));
    }
    let caller = OwnerIdentity::of(&session.state.principal)
        .ok_or_else(|| super::unsupported("deploying a pipeline inside a view of another user"))?;
    let storage = match &request.key {
        PipelineKey::Storage(uri) => Some(canonical_storage(uri)?),
        PipelineKey::Name(name) if name.trim().is_empty() => {
            return Err(graph_invalid("the pipeline has an empty name"));
        }
        PipelineKey::Name(_) => None,
        PipelineKey::Id(_) => return Err(super::unsupported("deploying a pipeline by its id")),
    };
    if request.analysis.default_catalog.is_none() {
        request.analysis.default_catalog = Some(session.catalog().current_catalog());
    }
    if request.analysis.default_database.is_none() {
        request.analysis.default_database = Some(session.catalog().current_database());
    }
    let profile = session.state.profile;
    let (deploy_id, expected_parent) = take_deploy_keys(&mut request)?;
    check_conf(&request.analysis.conf, profile)?;
    let case_sensitive = match case_sensitivity(&request.analysis.conf) {
        Some(value) => value,
        // The runtime's value, not this session's: it is what the members are analysed under.
        None => {
            clean_session(session)
                .query_env()
                .analysis
                .conf
                .case_sensitive
        }
    };
    let mut formats = Vec::new();
    for member in &mut request.graph.members {
        for part in &mut member.name {
            *part = folded(part, case_sensitive);
        }
        let declared = member.name.first().is_some_and(|catalog| {
            let env = session.query_env();
            env.catalog.declared_catalog(catalog).is_some()
        });
        formats.push(check_member(member, profile, declared)?);
    }
    if let Some(name) = duplicate_member(&request.graph.members) {
        return Err(graph_invalid(format!("{} is defined twice", quoted(name))));
    }
    request.decisions = std::mem::take(&mut request.decisions)
        .into_iter()
        .map(|(name, decision)| {
            let name = name.iter().map(|p| folded(p, case_sensitive)).collect();
            (name, decision)
        })
        .collect();
    for name in request.decisions.keys() {
        if !request.graph.members.iter().any(|m| m.name == *name) {
            return Err(graph_invalid(format!(
                "there is a decision for {}, which the pipeline does not define",
                quoted(name)
            )));
        }
    }
    let selection = std::mem::take(&mut request.selection);
    let members = || request.graph.members.iter().map(|member| &member.name);
    request.selection = selection
        .iter()
        .map(|name| named_member(members(), name, case_sensitive, graph_invalid).cloned())
        .collect::<Result<_, _>>()?;
    let mut prepared = Prepared {
        request,
        storage,
        caller,
        case_sensitive,
        formats,
        names: DeployNames {
            deploy_id,
            writer: None,
        },
        expected_parent,
    };
    prepared.names.writer = prepared.writer().cloned();
    if prepared.storage_less() && prepared.request.graph.members.iter().any(persisted) {
        return Err(KrishivPipelineStorageRequired {}.into());
    }
    Ok(prepared)
}

/// Checks the shape of one member and gives the format of its table. `declared`: its catalog is a
/// declared one, whose tables are Iceberg.
fn check_member(
    member: &MemberSpec,
    profile: krishiv_plan::analyzer::SparkProfile,
    declared: bool,
) -> Result<Option<StoredFormat>, KrishivError> {
    let name = quoted(&member.name);
    let invalid = |reason: &str| Err(graph_invalid(format!("{name} {reason}")));
    if persisted(member) {
        match member.name.as_slice() {
            [catalog, _, _] if catalog == crate::catalog::CATALOG || declared => {}
            [_, _, _] => {
                return Err(super::unsupported(
                    "a pipeline dataset outside the session catalog",
                ));
            }
            _ => return invalid("is not a full name of catalog, namespace and table"),
        }
    } else if member.name.len() != 1 {
        return invalid("is a temporary view or a sink, whose name has one part");
    }
    let one_query = matches!(
        member.kind,
        MemberKind::MaterializedView | MemberKind::TemporaryView
    );
    if one_query && (member.source.is_none() || !member.flows.is_empty()) {
        return invalid("needs one defining query and no flows");
    }
    if !one_query && (member.source.is_some() || member.flows.is_empty()) {
        return invalid("needs at least one flow and no defining query of its own");
    }
    let mut flows = BTreeSet::new();
    if let Some(flow) = member.flows.iter().find(|f| !flows.insert(&f.name)) {
        return invalid(&format!("has two flows named {}", quoted(&flow.name)));
    }
    if !persisted(member)
        && !(member.primary_key.is_empty()
            && member.partition_columns.is_empty()
            && member.clustering_columns.is_empty())
    {
        return invalid("is not a table and cannot have key, partition or clustering columns");
    }
    for inputs in member
        .analysis
        .iter()
        .chain(member.flows.iter().filter_map(|f| f.analysis.as_ref()))
    {
        check_conf(&inputs.conf, profile)?;
    }
    check_options(&name, "sink option", &member.sink_options)?;
    check_options(&name, "table property", &member.table_properties)?;
    check_checks(&name, &member.table_properties)?;
    if !persisted(member) {
        return Ok(None);
    }
    match member.format.as_deref() {
        None if declared => Ok(Some(StoredFormat::Iceberg)),
        None => Ok(Some(StoredFormat::Delta)),
        Some(f) if declared && !f.eq_ignore_ascii_case("iceberg") => Err(super::unsupported(
            "a pipeline dataset of a declared catalog that is not an Iceberg table",
        )),
        Some(f) if f.eq_ignore_ascii_case("delta") => Ok(Some(StoredFormat::Delta)),
        Some(f) if f.eq_ignore_ascii_case("iceberg") => Ok(Some(StoredFormat::Iceberg)),
        Some(_) => Err(super::unsupported(
            "a pipeline table in a format other than delta or iceberg",
        )),
    }
}

/// A session of the caller with nothing of this one's settings.
pub(super) fn clean_session(session: &Session) -> Session {
    session.deploy_session(
        Arc::clone(&session.state.runtime.catalog_store),
        (*session.state.principal).clone(),
        Arc::clone(&session.state.policy),
    )
}

/// What the catalog knows of the pipeline of a request.
struct Existing {
    id: String,
    row: PipelineRow,
    current: Arc<PipelineDeployment>,
}

/// The pipeline a deploy of `prepared` changes, if it exists.
fn existing_pipeline(catalog: &PipelineCatalog, prepared: &Prepared) -> Option<Existing> {
    let id = match (&prepared.storage, &prepared.request.key) {
        (Some(uri), _) => catalog.storage_mapping(uri).map(|m| m.pipeline_id),
        (None, PipelineKey::Name(name)) if !prepared.storage_less() => {
            catalog.id_of_name(name).map(str::to_owned)
        }
        _ => None,
    }?;
    let row = catalog.row(&id)?.clone();
    let current = Arc::clone(catalog.deployment(&id, row.current_version)?);
    Some(Existing { id, row, current })
}

/// The version an earlier send of this deploy got: by the run its writer's request started, else by its names.
///
/// A start found by its deploy id alone has its request recorded: later sends are found by either. Not the deploy id: it
/// is forgotten with the version that has it.
///
/// `KRISHIV_PIPELINE_WRITER_INVALID` when the request was used with another token or left the history.
/// `KRISHIV_PIPELINE_CONCURRENT_DEPLOY` when a start was deployed but got no run, and a newer graph replaced its own: a run
/// now would be one of that other graph.
async fn made_before(
    session: &Session,
    prepared: &Prepared,
    existing: &Existing,
) -> Result<Option<u64>, KrishivError> {
    let request = &prepared.request;
    let id = existing.id.as_str();
    let store = &session.state.runtime.catalog_store;
    let Some(writer) = prepared.writer().cloned() else {
        return Ok(store.pipelines(|catalog| catalog.version_of_deploy(id, &prepared.names)));
    };
    let (pipeline, names) = (id.to_owned(), prepared.names.clone());
    let first_sent = request.first_sent.clone();
    let owner = existing.row.owner.clone();
    let found = store
        .commit_pipelines(move |catalog| -> Result<_, LifecycleRefused> {
            // The caller was allowed by this owner; after a transfer the request is checked again from the start.
            if let Some(row) = catalog.row(&pipeline).filter(|row| row.owner != owner) {
                return Ok(Err(Some(row.current_version)));
            }
            if let Some(run) = catalog.run_of_start(&pipeline, &writer, first_sent.as_ref())? {
                return Ok(Ok(Some(run.version)));
            }
            let known = catalog.version_of_request(&pipeline, &writer)?;
            let Some(version) = known.or_else(|| catalog.version_of_deploy(&pipeline, &names))
            else {
                return Ok(Ok(None));
            };
            let current = catalog.row(&pipeline).map(|row| row.current_version);
            if current != Some(version) {
                return Ok(Err(current));
            }
            if known.is_none() {
                let start = DeployNames {
                    deploy_id: None,
                    writer: Some(writer),
                };
                catalog.record_unchanged_deploy(&pipeline, &start, version);
            }
            Ok(Ok(Some(version)))
        })
        .await?;
    found
        .map_err(|why| super::lifecycle::refusal(why, &key_text(request)))?
        .map_err(|current| concurrent(request, current))
}

/// The answer to `prepared` when another send of it was recorded while it ran. The pipeline is
/// looked up again: for a first deploy the winner made it, under an id this attempt never had.
async fn sent_twice(
    session: &Session,
    prepared: &Prepared,
) -> Result<Option<DeployPlan>, KrishivError> {
    let store = &session.state.runtime.catalog_store;
    let Some(winner) = store.pipelines(|catalog| existing_pipeline(catalog, prepared)) else {
        return Ok(None);
    };
    // Also for a deploy without names: what it is refused with tells the version of the winner.
    authorize_pipeline(session, prepared, Some(&winner)).await?;
    if prepared.names == DeployNames::default() {
        return Ok(None);
    }
    if let Some(writer) = &prepared.request.writer {
        writer.check_scope(&winner.id, &key_text(&prepared.request))?;
    }
    let version = made_before(session, prepared, &winner).await?;
    Ok(version.map(|version| repeated(store, winner.id, version)))
}

/// Where a test can hold one deploy while another one runs.
#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Point {
    AfterSnapshot,
    BeforeWrite,
}

/// The test's side of a held deploy: told when it arrives, then asked to let it go.
#[cfg(test)]
pub(crate) struct Gate {
    pub(crate) at: Point,
    pub(crate) reached: tokio::sync::Notify,
    pub(crate) release: tokio::sync::Notify,
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static GATE: std::sync::Arc<Gate>;
}

#[cfg(test)]
async fn pause(point: Point) {
    let Ok(gate) = GATE.try_with(std::sync::Arc::clone) else {
        return;
    };
    if gate.at == point {
        gate.reached.notify_one();
        gate.release.notified().await;
        // The gate stays open: a deploy that starts again passes here a second time.
        gate.release.notify_one();
    }
}

/// One pass over the deploy; `None` when another pipeline took a location meanwhile.
async fn attempt(
    session: &Session,
    prepared: &Prepared,
) -> Result<Option<DeployPlan>, KrishivError> {
    let request = &prepared.request;
    let store = &session.state.runtime.catalog_store;
    let (existing, conflict, read_at) = store.pipelines(|catalog| {
        let existing = existing_pipeline(catalog, prepared);
        let conflict = existing.is_none()
            && prepared
                .storage
                .as_ref()
                .is_some_and(|uri| catalog.storage_conflict(uri).is_some());
        (existing, conflict, catalog.storage_version())
    });
    authorize_pipeline(session, prepared, existing.as_ref()).await?;
    // Before anything is analysed or written. A pipeline made since the start looked for it is caught here too.
    let chosen = match (&request.writer, &existing) {
        (None, _) => None,
        (Some(writer), Some(found)) => {
            writer.check_scope(&found.id, &key_text(request))?;
            None
        }
        (Some(writer), None) => {
            let taken = store.pipelines(|catalog| catalog.row(&writer.scope).is_some());
            Some(writer.new_id(taken, &key_text(request))?)
        }
    };
    if let Some(found) = &existing
        && let Some(version) = made_before(session, prepared, found).await?
    {
        return Ok(Some(repeated(store, found.id.clone(), version)));
    }
    if let Some(expected) = prepared.expected_parent {
        let current = existing.as_ref().map(|e| e.row.current_version);
        if expected != current.unwrap_or(0) {
            return Err(stale_parent(request, expected, current));
        }
    }
    if conflict {
        return Err(identity_conflict());
    }
    let adopted_marker = match &prepared.storage {
        Some(uri) if existing.is_none() => {
            check_location(session, &located(uri), request.adopt, chosen.as_deref()).await?
        }
        _ => None,
    };

    let owner = existing
        .as_ref()
        .map_or_else(|| prepared.caller.clone(), |e| e.row.owner.clone());
    let clean = clean_session(session);
    let graph = lower_graph(&clean, request, prepared.case_sensitive).await?;
    check_references(session, prepared, &graph, owner == prepared.caller)?;
    #[cfg(test)]
    pause(Point::AfterSnapshot).await;
    let targets = match check_targets(session, prepared, existing.as_ref()).await {
        Ok(targets) => targets,
        // This same deploy, sent twice, may have been recorded since the catalog was read.
        Err(refused) => {
            return sent_twice(session, prepared)
                .await?
                .map(Some)
                .ok_or(refused);
        }
    };
    let found = analyse_for_both(session, prepared, &graph, &owner, &targets.added).await?;

    let left_behind = existing.as_ref().map_or_else(BTreeSet::new, |e| {
        store.pipelines(|catalog| catalog.out_of_step(&e.id))
    });
    let downstream = downstream(prepared, &graph, &left_behind);
    let mut request = request.clone();
    let mut analysed = assemble(&mut request, prepared, &graph, &found)?;
    for (member, analysed) in request.graph.members.iter().zip(&mut analysed) {
        if targets.adopted.contains(&member.name) {
            analysed.lints.push(ADOPTED.to_owned());
        }
    }
    let id_was_chosen = chosen.is_some();
    let id = existing
        .as_ref()
        .map(|e| e.id.clone())
        .or(chosen)
        .unwrap_or_else(crate::session::job_uuid);
    let current = existing.as_ref().map(|e| &*e.current);
    let mut new = deployment(
        &request,
        &analysed,
        Stamp {
            pipeline_id: id.clone(),
            parent_version: existing.as_ref().map(|e| e.row.current_version),
            owner,
            deployed_by: prepared.caller.clone(),
            deployed_at: crate::table_commands::now_ms().saturating_mul(1000),
            graph_fingerprint: graph_fingerprint(&request, &graph, &analysed),
            names: prepared.names.clone(),
            expected_parent_version: prepared.expected_parent,
        },
    );
    let (refreshed, progress) = store.pipelines(|catalog| {
        let refreshed = catalog.refreshed_versions(&id);
        let progress = catalog.progress(&id, &refreshed);
        (refreshed, progress)
    });
    let decisions: BTreeMap<DatasetName, StoredDecision> = request
        .decisions
        .iter()
        .map(|(name, decision)| (name.clone(), (*decision).into()))
        .collect();
    let changes = diff(
        current,
        &mut new,
        &Rules {
            surface: request.surface.into(),
            on_change: on_change(session, &request)?,
            decisions: &decisions,
            progress: &progress,
            state: &Unchecked {
                progress: &progress,
            },
        },
    )?;
    check_force(&request, &changes, &progress)?;
    let shape = shape(
        current,
        &request,
        &graph,
        &found,
        hex(new.graph_fingerprint),
        existing.as_ref().map(|e| e.row.current_version),
    );
    let by_name: BTreeMap<&DatasetName, &Analysed> = request
        .graph
        .members
        .iter()
        .map(|m| &m.name)
        .zip(&analysed)
        .collect();
    let existing_id = existing.as_ref().map(|e| e.id.clone());
    if request.dry_run || prepared.storage_less() {
        return Ok(Some(plan(
            &changes,
            &shape,
            &by_name,
            (&request.selection, &downstream),
            existing_id,
            None,
        )));
    }
    #[cfg(test)]
    pause(Point::BeforeWrite).await;
    if changes.no_op {
        let version = existing.as_ref().map(|e| e.row.current_version);
        if let (Some(found), Some(version)) = (&existing, version) {
            let (pipeline, names) = (found.id.clone(), prepared.names.clone());
            let owner = found.row.owner.clone();
            let (starts, first_sent) = (prepared.writer().is_some(), request.first_sent.clone());
            // A new display name of an unchanged pipeline is still registered.
            let alias = match request.key {
                PipelineKey::Storage(_) => request.display_name.clone(),
                PipelineKey::Name(_) | PipelineKey::Id(_) => None,
            };
            let recorded = store
                .commit_pipelines(move |catalog| {
                    let row = catalog.row(&pipeline);
                    let current = row.map(|row| row.current_version);
                    // A start runs what is current, so its graph must still be that.
                    let moved = starts && current != Some(version);
                    // The caller was allowed by the owner of then.
                    let transferred = row.is_some_and(|row| row.owner != owner);
                    if moved
                        || transferred
                        || catalog.sent_before(&pipeline, &names, first_sent.as_ref())
                    {
                        return Err(current);
                    }
                    if let Some(alias) = alias {
                        catalog.offer_alias(&pipeline, alias);
                    }
                    catalog.record_unchanged_deploy(&pipeline, &names, version);
                    Ok(())
                })
                .await?;
            if let Err(current) = recorded {
                let made = sent_twice(session, prepared).await?;
                return made.map(Some).ok_or_else(|| concurrent(&request, current));
            }
        }
        return Ok(Some(plan(
            &changes,
            &shape,
            &by_name,
            (&request.selection, &downstream),
            existing_id,
            version,
        )));
    }
    let version = new.version;
    let write = DeployWrite {
        expected: existing.as_ref().map(|e| e.row.current_version),
        deployment: Arc::new(new),
        name: match (&existing, &request.key) {
            (None, PipelineKey::Name(name)) => Some(name.clone()),
            _ => None,
        },
        alias: match request.key {
            PipelineKey::Storage(_) => request.display_name.clone(),
            _ => None,
        },
        storage: match (&existing, &prepared.storage) {
            (None, Some(uri)) => Some(StorageClaim {
                uri: uri.clone(),
                adopted_marker,
                read_at,
            }),
            _ => None,
        },
        retention: Retention {
            keep: retention(session, &request)?,
            held: BTreeSet::new(),
            refreshed,
        },
        first_sent: request.first_sent.clone(),
    };
    match store.deploy_pipeline(write).await? {
        Ok(()) => Ok(Some(plan(
            &changes,
            &shape,
            &by_name,
            (&request.selection, &downstream),
            Some(id),
            Some(version),
        ))),
        Err(DeployRefused::StorageVersionMoved) => Ok(None),
        // Another first start took the chosen id: the next pass finds its pipeline, or refuses the id.
        Err(DeployRefused::Moved { .. }) if id_was_chosen => Ok(None),
        // Another deploy was recorded first; it may be this one, sent twice.
        Err(DeployRefused::Moved { version }) => {
            match (
                sent_twice(session, prepared).await?,
                prepared.expected_parent,
            ) {
                (Some(made), _) => Ok(Some(made)),
                (None, Some(expected)) => Err(stale_parent(&request, expected, version)),
                (None, None) => Err(concurrent(&request, version)),
            }
        }
        Err(DeployRefused::StorageConflict { .. }) => Err(identity_conflict()),
        Err(DeployRefused::DatasetOwned { member, .. }) => Err(dataset_owned(&member)),
    }
}

/// What the plan says of each member itself: the requested graph, then the members only the current
/// deployment has, which read nothing anymore.
fn shape(
    current: Option<&PipelineDeployment>,
    request: &DeployRequest,
    graph: &Graph,
    found: &GraphFound,
    fingerprint: String,
    compared_version: Option<u64>,
) -> Shape {
    let mut members: BTreeMap<DatasetName, Facts> = current
        .into_iter()
        .flat_map(|deployment| &deployment.members)
        .map(|member| (member.ident.clone(), Facts::recorded(member)))
        .collect();
    for (index, member) in request.graph.members.iter().enumerate() {
        let mut reads = BTreeSet::new();
        let mut connections = BTreeSet::new();
        let mut user_code = false;
        for (position, definition) in graph.of_member(index) {
            reads.extend(definition.reads.iter().cloned());
            match found.definitions.get(position) {
                Some(found) => {
                    user_code |= found.user_code;
                    connections.extend(found.connections.iter().cloned());
                }
                // Every definition was analysed.
                None => {
                    user_code = true;
                    connections.insert(super::plan_fields::UNKNOWN.to_owned());
                }
            }
        }
        let reads = reads.into_iter().collect();
        members.insert(
            member.name.clone(),
            Facts::requested(member, reads, user_code, connections),
        );
    }
    Shape {
        members,
        fingerprint,
        compared_version,
    }
}

/// The datasets a run of the request's selection refreshes without being asked for them: those an
/// earlier run left out of step, and everything that reads one of these or a selected one.
fn downstream(
    prepared: &Prepared,
    graph: &Graph,
    left_behind: &BTreeSet<DatasetName>,
) -> BTreeSet<DatasetName> {
    let request = &prepared.request;
    if request.selection.is_empty() {
        return BTreeSet::new();
    }
    let selected = |name: &DatasetName| request.selection.contains(name);
    let members = &request.graph.members;
    let names: Vec<&DatasetName> = members.iter().map(|member| &member.name).collect();
    with_readers(graph, &names, prepared.case_sensitive, |name| {
        selected(name) || left_behind.contains(name)
    })
    .into_iter()
    .filter_map(|index| members.get(index))
    .filter(|member| member.kind != MemberKind::TemporaryView && !selected(&member.name))
    .map(|member| member.name.clone())
    .collect()
}

/// Names no pipeline: the caller may not be allowed to know of the other one.
fn identity_conflict() -> KrishivError {
    KrishivPipelineIdentityConflict {
        reason: "the storage location is inside, or contains, the one of another pipeline"
            .to_owned(),
    }
    .into()
}

pub(super) fn dataset_owned(member: &DatasetName) -> KrishivError {
    KrishivPipelineDatasetOwned {
        member: quoted(member),
    }
    .into()
}

/// Whether the caller holds `privilege` on `securable` without conditions. An error of the policy
/// is a refusal.
pub(super) async fn holds(session: &Session, securable: &Securable, privilege: Privilege) -> bool {
    let state = &session.state;
    let decision = state
        .policy
        .check(&state.principal, securable, privilege)
        .await;
    let allowed = matches!(decision, Ok(AccessDecision::Allow));
    if !allowed {
        state.policy.denied(&state.principal, securable, privilege);
    }
    allowed
}

/// Refuses unless the session's principal holds `privilege` on `securable`.
pub(super) async fn require(
    session: &Session,
    securable: &Securable,
    privilege: Privilege,
) -> Result<(), KrishivError> {
    if holds(session, securable, privilege).await {
        return Ok(());
    }
    Err(krishiv_plan::analyzer::insufficient_permissions(
        &session.state.principal,
        securable,
        privilege,
    ))
}

/// Refuses a caller who may not write the location or manage the pipeline, before any plan is
/// built. For a location both refusals read the same: they must not tell whether a pipeline is
/// there.
async fn authorize_pipeline(
    session: &Session,
    prepared: &Prepared,
    existing: Option<&Existing>,
) -> Result<(), KrishivError> {
    let denied = || KrishivError::from(KrishivPipelineStorageAccessDenied {});
    if let Some(uri) = &prepared.storage
        && holds_catalog(&session.query_env().config, uri)
    {
        return Err(denied());
    }
    // A direct child of the server's managed storage root needs no `WRITE FILES` (design M4 §6).
    if let Some(uri) = &prepared.storage
        && !is_managed(&session.query_env().config, uri)
    {
        let path = Securable::Path(OptionValue::from_user("path", &*located(uri)));
        if !holds(session, &path, Privilege::Modify).await {
            return Err(denied());
        }
    }
    if existing.is_none_or(|e| e.row.owner == prepared.caller) {
        return Ok(());
    }
    let cluster = Securable::System("cluster".to_owned());
    match require(session, &cluster, Privilege::Manage).await {
        Err(_) if prepared.storage.is_some() => Err(denied()),
        other => other,
    }
}

/// Refuses a location that holds what a pipeline wrote and that this catalog maps to none. Returns the pipeline that the
/// marker at the location names, when the deploy may take it over.
///
/// That is a marker this durable catalog wrote (its record was lost, or an older state restored): with `adopt`, or
/// when it names `chosen`, the id the caller's writer picked, whose own data this is then. Every other marker is
/// refused with `adopt` too, which otherwise takes a `checkpoints/` tree only.
async fn check_location(
    session: &Session,
    uri: &str,
    adopt: bool,
    chosen: Option<&str>,
) -> Result<Option<String>, KrishivError> {
    let refused = || KrishivError::from(KrishivPipelineStorageNotEmpty {});
    let env = session.query_env();
    let at = object_paths(session, &env.config).locate(uri)?;
    if marker_above(&env.io, &at).await {
        return Err(refused());
    }
    let Some(objects) = env.io.list_directory(&at.store, &at.path).await? else {
        return Ok(None);
    };
    let own = at.path.clone().join(MARKER);
    let mut marked = None;
    if objects.iter().any(|object| object.location == own) {
        let catalog_id = session.state.runtime.catalog_store.pipeline_catalog_id();
        let found = env.io.get_object(&at.store, &own).await?;
        let pipeline = found.and_then(|found| marker::pipeline_of(&found, catalog_id));
        marked = Some(pipeline.ok_or_else(refused)?);
    }
    let adopt = adopt || (marked.is_some() && marked.as_deref() == chosen);
    let checkpoints = at.path.clone().join("checkpoints");
    let foreign = objects.iter().any(|object| {
        let below = object.location != own && object.location.filename() == Some(MARKER);
        below || (!adopt && object.location.prefix_matches(&checkpoints))
    });
    if foreign || (marked.is_some() && !adopt) {
        return Err(refused());
    }
    Ok(marked)
}

/// How a query of `session` places paths.
pub(super) fn object_paths(
    session: &Session,
    config: &Arc<krishiv_common::config::Config>,
) -> ObjectPaths {
    ObjectPaths::new(
        StoreId::new(crate::session::LOCAL_STORE),
        session.state.cwd.clone(),
        Arc::clone(&session.state.io),
        session.scoped_stores(config),
    )
}

/// Whether a directory above the location holds a pipeline's marker.
///
/// The credentials may not reach above the location, so only an answer counts.
pub(super) async fn marker_above(io: &krishiv_io::IoContext, at: &LocatedPath) -> bool {
    for ancestor in ancestors(&at.path) {
        let marker = ancestor.join(MARKER);
        if let Ok(Some(_)) = io.head(&at.store, &marker).await {
            return true;
        }
    }
    false
}

/// The directories above `path`, without the root of the store when it is `path` itself.
fn ancestors(path: &object_store::path::Path) -> Vec<object_store::path::Path> {
    let parts: Vec<_> = path.parts().collect();
    (0..parts.len())
        .map(|n| parts.iter().take(n).cloned().collect())
        .collect()
}

/// Refuses what a definition names that the pipeline cannot keep: temporary objects of the
/// calling session and client code.
fn check_references(
    session: &Session,
    prepared: &Prepared,
    graph: &Graph,
    is_owner: bool,
) -> Result<(), KrishivError> {
    let members = &prepared.request.graph.members;
    let temporary: BTreeSet<String> = session
        .temp_table_names()
        .iter()
        .map(|name| folded(name, prepared.case_sensitive))
        .collect();
    for definition in &graph.definitions {
        let Some(member) = members.get(definition.member) else {
            continue;
        };
        let object = definition.unqualified.iter().find(|name| {
            temporary.contains(*name)
                && !members
                    .iter()
                    .any(|m| m.name.last() == Some(*name) && definition.reads.contains(&m.name))
        });
        let object = object.map(|name| crate::partitions::quote_identifier(name));
        // Global temporary views belong to the running application, not to the pipeline.
        let object = object.or_else(|| {
            definition
                .reads
                .iter()
                .find_map(|read| match read.as_slice() {
                    [.., database, view] if database.eq_ignore_ascii_case(GLOBAL_TEMP) => {
                        Some(quoted(&vec![database.clone(), view.clone()]))
                    }
                    _ => None,
                })
        });
        if let Some(object) = object {
            return Err(KrishivPipelineSessionScopedReference {
                member: quoted(&member.name),
                object,
            }
            .into());
        }
        if let Some(item) = definition.code.first() {
            if is_owner {
                return Err(super::unsupported(
                    "client code (Python or JVM functions) in a pipeline definition",
                ));
            }
            return Err(KrishivPipelineUserCodeRequiresOwner {
                member: quoted(&member.name),
                item: item.clone(),
            }
            .into());
        }
    }
    Ok(())
}

/// What the catalog holds under the names of the datasets.
#[derive(Default)]
struct Targets {
    /// The members with no table yet.
    added: BTreeSet<DatasetName>,
    /// The members whose table no pipeline has written.
    adopted: BTreeSet<DatasetName>,
}

/// Whether a table of this name exists that no pipeline has written. The grants on it are the ones
/// its rows were given, so they hold until the pipeline has replaced the rows.
pub(super) fn is_unowned_table(session: &Session, name: &DatasetName) -> bool {
    let [_, namespace, table] = name.as_slice() else {
        return false;
    };
    let store = &session.state.runtime.catalog_store;
    store
        .table(namespace, table)
        .is_some_and(|table| !table.properties.contains_key(TAG))
}

/// The refusal of a deploy whose dataset `member` belongs to the pipeline `owner`. That may be this very pipeline, made by
/// another first deploy since the catalog was read: its version is told only to a caller who may manage it.
async fn owned_by(
    session: &Session,
    prepared: &Prepared,
    existing: Option<&Existing>,
    owner: &str,
    member: &DatasetName,
) -> KrishivError {
    let store = &session.state.runtime.catalog_store;
    let made = store.pipelines(|catalog| existing_pipeline(catalog, prepared));
    let Some(made) = made.filter(|made| existing.is_none() && made.id == owner) else {
        return dataset_owned(member);
    };
    if let Err(denied) = authorize_pipeline(session, prepared, Some(&made)).await {
        return denied;
    }
    let version = Some(made.row.current_version);
    match prepared.expected_parent {
        Some(expected) => stale_parent(&prepared.request, expected, version),
        None => concurrent(&prepared.request, version),
    }
}

/// Checks that the caller may write each table and that no one else holds it. A table that no
/// pipeline has written is adopted, as in Spark; a view or a table of another pipeline is refused.
async fn check_targets(
    session: &Session,
    prepared: &Prepared,
    existing: Option<&Existing>,
) -> Result<Targets, KrishivError> {
    let store = &session.state.runtime.catalog_store;
    let id = existing.map(|e| e.id.as_str());
    let mut targets = Targets::default();
    for member in prepared
        .request
        .graph
        .members
        .iter()
        .filter(|m| persisted(m))
    {
        let [catalog, namespace, name] = member.name.as_slice() else {
            continue;
        };
        let owned_by_other = || {
            let owner = store.pipelines(|c| c.owner_of(&member.name).map(str::to_owned));
            owner.filter(|owner| Some(owner.as_str()) != id)
        };
        if catalog != crate::catalog::CATALOG {
            // The table exists already: the engine creates none in a declared catalog, whose
            // tables carry no pipeline tag either.
            let ident = TableIdent {
                catalog: catalog.clone(),
                namespace: vec![namespace.clone()],
                name: name.clone(),
            };
            require(session, &Securable::Table(ident), Privilege::Modify).await?;
            session.declared_insert_target(&member.name).await?;
            if let Some(owner) = owned_by_other() {
                return Err(owned_by(session, prepared, existing, &owner, &member.name).await);
            }
            continue;
        }
        let table = store.table(namespace, name);
        let (securable, privilege) = if table.is_some() {
            let ident = TableIdent {
                catalog: catalog.clone(),
                namespace: vec![namespace.clone()],
                name: name.clone(),
            };
            (Securable::Table(ident), Privilege::Modify)
        } else {
            let parts = vec![catalog.clone(), namespace.clone()];
            (Securable::Namespace(parts), Privilege::Create)
        };
        require(session, &securable, privilege).await?;
        if !store.has_namespace(namespace) {
            return Err(graph_invalid(format!(
                "the namespace of {} does not exist",
                quoted(&member.name)
            )));
        }
        if let Some(owner) = owned_by_other() {
            return Err(owned_by(session, prepared, existing, &owner, &member.name).await);
        }
        match table {
            None => {
                targets.added.insert(member.name.clone());
            }
            Some(table) => {
                let tag = table.properties.get(TAG).map(String::as_str);
                if table.view.is_some() || (tag.is_some() && tag != id) {
                    return Err(KrishivPipelineTargetExists {
                        member: quoted(&member.name),
                    }
                    .into());
                }
                if tag.is_none() {
                    targets.adopted.insert(member.name.clone());
                }
            }
        }
    }
    Ok(targets)
}

/// Analyses the graph as the caller, whose errors are shown, and as the owner, who runs it. What
/// the owner's analysis found is recorded.
async fn analyse_for_both(
    session: &Session,
    prepared: &Prepared,
    graph: &Graph,
    owner: &OwnerIdentity,
    added: &BTreeSet<DatasetName>,
) -> Result<GraphFound, KrishivError> {
    let request = &prepared.request;
    let caller = &session.state.principal;
    let case_sensitive = prepared.case_sensitive;
    // The analysis of a deploy never stores a view's evolved schema: the deploy may still be refused.
    // The next ordinary query stores it.
    let mut analysing = session.clone();
    analysing.keep_stored_views = true;
    let found = analyse_graph(&analysing, request, graph, caller, added, case_sensitive)
        .await
        .map_err(|e| e.error)?;
    let is_owner = *owner == prepared.caller;
    if is_owner && caller.groups.is_empty() && caller.delegated_by.is_none() {
        return Ok(found);
    }
    let runs_as = owner_principal(owner, caller);
    let policy = &session.state.policy;
    // The table would show rows the policy hides from the caller, unless the caller owns the
    // pipeline and its runs get the same filters and masks.
    for read in found.definitions.iter().flat_map(|d| &d.securables) {
        let decision = policy
            .check(caller, &read.securable, read.privilege)
            .await?;
        if !matches!(decision, AccessDecision::AllowWith(_)) {
            continue;
        }
        if !is_owner {
            return Err(super::unsupported(
                "deploying another user's pipeline over tables with row filters or column masks",
            ));
        }
        if policy
            .check(&runs_as, &read.securable, read.privilege)
            .await?
            != decision
        {
            return Err(super::unsupported(
                "deploying a pipeline over tables with row filters or column masks that its runs, which have no groups, would not apply",
            ));
        }
    }
    analyse_graph(&analysing, request, graph, &runs_as, added, case_sensitive)
        .await
        .map_err(|MemberError { member, .. }| {
            let member = request.graph.members.get(member);
            // The owner's error can name what the caller may not see.
            graph_invalid(format!(
                "the owner of the pipeline cannot read what {} is defined over; access that the owner has only through a group does not count",
                member.map_or_else(|| "a dataset".to_owned(), |m| quoted(&m.name))
            ))
        })
}

/// The principal a pipeline runs as: its owner, with no groups. When `acting_for` is somebody
/// else it is marked as acting for them, so it holds the owner's grants only and never their
/// session's admin role.
pub(super) fn owner_principal(owner: &OwnerIdentity, acting_for: &Principal) -> Principal {
    let kind = match owner.kind {
        OwnerKind::Service => PrincipalKind::Service,
        OwnerKind::User => PrincipalKind::User,
    };
    let mut principal = Principal::new(owner.name.clone(), kind);
    principal.tenant.clone_from(&owner.tenant);
    if OwnerIdentity::of(acting_for).as_ref() != Some(owner) {
        principal.definer_for = Some(acting_for.name.clone());
    }
    principal
}

/// What the record needs of each member, whose key and layout columns are respelled as its schema
/// has them.
fn assemble(
    request: &mut DeployRequest,
    prepared: &Prepared,
    graph: &Graph,
    found: &GraphFound,
) -> Result<Vec<Analysed>, KrishivError> {
    let mut all = Vec::new();
    for (index, member) in request.graph.members.iter_mut().enumerate() {
        let schema = found.schemas.get(index).cloned().flatten();
        if let Some(schema) = &schema {
            let columns = |what: &str, columns: &[String]| {
                schema_columns(&member.name, what, columns, schema, prepared.case_sensitive)
            };
            let primary_key = columns("PRIMARY KEY", &member.primary_key)?;
            let partition = columns("PARTITIONED BY", &member.partition_columns)?;
            let clustering = columns("CLUSTER BY", &member.clustering_columns)?;
            member.primary_key = primary_key;
            member.partition_columns = partition;
            member.clustering_columns = clustering;
        }
        let (def_fp, flow_fps) = fingerprints(member, index, graph, found);
        all.push(Analysed {
            def_fp,
            flow_fps,
            schema,
            declared_schema: member
                .schema
                .as_ref()
                .map(|s| DataType::Struct(s.clone()).json()),
            state: Vec::new(),
            format: prepared.formats.get(index).copied().flatten(),
            client_code: Vec::new(),
            artifacts: Vec::new(),
            refresh_reasons: Vec::new(),
            lints: Vec::new(),
        });
    }
    Ok(all)
}

/// The fingerprint of the member at `index`, and one for each of its flows in the member's order.
/// The order of the flows does not change the member's.
pub(super) fn fingerprints(
    member: &MemberSpec,
    index: usize,
    graph: &Graph,
    found: &GraphFound,
) -> (DefFp, Vec<DefFp>) {
    let plans: Vec<_> = graph
        .definitions
        .iter()
        .zip(&found.definitions)
        .filter(|(d, _)| d.member == index)
        .map(|(_, f)| f.plan_fp)
        .collect();
    let no_key = text_fingerprint(&[]);
    let fp = |plan_fp, key_fp| DefFp {
        version: FINGERPRINT_VERSION,
        plan_fp,
        key_fp,
    };
    let key_fp = text_fingerprint(&member.primary_key);
    if member.flows.is_empty() {
        let plan_fp = plans.first().copied().unwrap_or(no_key);
        return (fp(plan_fp, key_fp), Vec::new());
    }
    let mut flows: Vec<_> = member.flows.iter().zip(&plans).collect();
    flows.sort_by(|(a, _), (b, _)| a.name.cmp(&b.name));
    let parts: Vec<String> = flows
        .iter()
        .flat_map(|(f, plan)| [quoted(&f.name), f.once.to_string(), hex(**plan)])
        .collect();
    let flow_fps = plans.iter().map(|plan| fp(*plan, no_key)).collect();
    (fp(text_fingerprint(&parts), key_fp), flow_fps)
}

/// The fingerprint of the whole graph: its members and who reads whom, in no particular order.
fn graph_fingerprint(
    request: &DeployRequest,
    graph: &Graph,
    analysed: &[Analysed],
) -> super::record::Fp128 {
    let members = &request.graph.members;
    let mut parts: BTreeSet<String> = members
        .iter()
        .zip(analysed)
        .map(|(member, found)| {
            let DefFp {
                plan_fp, key_fp, ..
            } = found.def_fp;
            format!("{} {} {}", quoted(&member.name), hex(plan_fp), hex(key_fp))
        })
        .collect();
    for definition in &graph.definitions {
        let Some(reader) = members.get(definition.member) else {
            continue;
        };
        for read in members
            .iter()
            .filter(|m| definition.reads.contains(&m.name))
        {
            parts.insert(format!("{} < {}", quoted(&read.name), quoted(&reader.name)));
        }
    }
    text_fingerprint(&parts.into_iter().collect::<Vec<_>>())
}

/// Saved state no one can read yet: only a member that never ran passes.
struct Unchecked<'a> {
    progress: &'a Progress,
}

impl SavedState for Unchecked<'_> {
    fn check(&self, member: &Member) -> Result<(), String> {
        if self.progress.refreshed.contains(&member.ident) {
            return Err("its saved state cannot be checked against the new plan yet".to_owned());
        }
        Ok(())
    }
}

/// A deploy setting: the value the pipeline's own configuration gives it, else the session's.
fn setting(
    session: &Session,
    request: &DeployRequest,
    entry: &'static ConfigEntry,
) -> Result<Option<ConfigValue>, KrishivError> {
    if let Some(raw) = request.analysis.conf.get(entry.key) {
        return entry.parse(entry.key, raw).map(Some);
    }
    Ok(session.query_env().config.get(entry).cloned())
}

/// What an undecided change gets: `CREATE OR REPLACE` replaces, else the configured rule, else
/// what the surface is used to.
pub(super) fn on_change(
    session: &Session,
    request: &DeployRequest,
) -> Result<OnChange, KrishivError> {
    let configured = setting(session, request, &PIPELINE_ON_DEFINITION_CHANGE)?;
    if request.surface == Surface::Sql {
        return Ok(OnChange::Replace);
    }
    Ok(match configured.as_ref().and_then(ConfigValue::as_str) {
        Some("spark") => OnChange::Spark,
        None if request.surface == Surface::Sdp => OnChange::Spark,
        Some(_) | None => OnChange::Error,
    })
}

fn retention(session: &Session, request: &DeployRequest) -> Result<usize, KrishivError> {
    Ok(setting(session, request, &PIPELINE_DEPLOYMENT_RETENTION)?
        .and_then(|value| value.as_int())
        .and_then(|keep| usize::try_from(keep).ok())
        .unwrap_or(100))
}

/// A full refresh of a streaming table drops rows its source may not have any more: outside Spark
/// Declarative Pipelines, which has its own flag for it, that takes `force`.
fn check_force(
    request: &DeployRequest,
    changes: &super::diff::Diff,
    progress: &Progress,
) -> Result<(), KrishivError> {
    if request.force || request.surface == Surface::Sdp {
        return Ok(());
    }
    let members: Vec<String> = changes
        .members
        .iter()
        .filter(|change| {
            // Asking for the recomputation of an unchanged definition loses the same rows.
            (change.effect == Effect::Full
                || request.decisions.get(&change.name) == Some(&Decision::FullRefresh))
                && progress.refreshed.contains(&change.name)
                // One already waiting for a run was accepted by the deploy that asked for it.
                && !progress.pending_full.contains(&change.name)
                && request
                    .graph
                    .members
                    .iter()
                    .any(|m| m.name == change.name && m.kind == MemberKind::StreamingTable)
        })
        .map(|change| quoted(&change.name))
        .collect();
    if members.is_empty() {
        return Ok(());
    }
    Err(KrishivPipelineDefinitionChanged {
        members: members.join(", "),
        how_to: "a full refresh of a streaming table loses the rows its source no longer has; deploy with force to accept that, or decide to keep its state".to_owned(),
    }
    .into())
}

#[cfg(test)]
#[path = "deploy_tests.rs"]
pub(super) mod tests;
