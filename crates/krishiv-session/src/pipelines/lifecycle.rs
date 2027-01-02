// SPDX-License-Identifier: Apache-2.0
//! Who may see and change a pipeline, and what they see of it (M4 design §6, §7).
//!
//! A pipeline the caller may not see answers exactly as one that does not exist, and nothing here shows a stored
//! source, an option value or the identity an ownership transfer waits for.

use std::collections::BTreeMap;

use krishiv_common::error::{
    ErrorClass, KrishivError, KrishivPipelineAwaitingOwner, KrishivPipelineConcurrentDeploy,
    KrishivPipelineNotFound, KrishivPipelinePaused, KrishivPipelineUserCodeRequiresOwner,
    KrishivPipelineWriterInvalidRequestExpired, KrishivPipelineWriterInvalidRequestInUse,
};
use krishiv_plan::analyzer::{Privilege, Securable};

use super::analysis::hex;
use super::deploy::holds;
use super::diff::quoted;
use super::record::{OwnerIdentity, OwnerKind, PipelineDeployment};
use super::run_record::RunRecord as StoredRun;
use super::storage::canonical_storage;
use super::store::runs::{LifecycleRefused, StateChange};
use super::store::{PipelineCatalog, PipelineState};
use super::{DatasetName, PipelineKey, RefreshKind, RunStatus, RunTrigger};
use crate::{PrincipalKind, Session};

/// A member is stale when its last refresh is more than this many versions old.
const STALE_AFTER: u64 = 100;

/// Whether a pipeline accepts runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LifecycleState {
    /// Runs may start.
    Active,
    /// No run starts; one that was running may finish.
    Paused,
    /// No run starts, and the running one is cancelled.
    Stopped,
}

impl LifecycleState {
    /// The state in lower case: `active`, `paused` or `stopped`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Stopped => "stopped",
        }
    }
}

impl From<PipelineState> for LifecycleState {
    fn from(state: PipelineState) -> Self {
        match state {
            PipelineState::Active => Self::Active,
            PipelineState::Paused => Self::Paused,
            PipelineState::Stopped => Self::Stopped,
        }
    }
}

/// A deployed pipeline as its owner or an administrator sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct PipelineStatus {
    /// The id the pipeline got at its first deploy.
    pub pipeline_id: String,
    /// The name shown for it: its explicit name, else the last segment of its storage.
    pub name: String,
    /// Its storage location, when it has one.
    pub storage: Option<String>,
    /// The name of the principal its runs act as.
    pub owner: String,
    /// Whether runs may start.
    pub state: LifecycleState,
    /// Whether it waits for its new owner to resume it after a transfer.
    pub awaiting_owner: bool,
    /// The newest deployed version.
    pub version: u64,
    /// The fingerprint of that version's graph, in hexadecimal.
    pub graph_fingerprint: String,
    /// How many members that version has.
    pub members: usize,
    /// When that version was deployed, in microseconds since the epoch.
    pub updated_at: i64,
    /// The newest run.
    pub last_run: Option<RunRecord>,
    /// The epoch of the newest run that published one.
    pub last_epoch: Option<u64>,
    /// The members whose last refresh is more than 100 versions old.
    pub stale_members: Vec<DatasetName>,
}

/// One run of a pipeline.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RunRecord {
    /// The id of the run.
    pub run_id: String,
    /// The pipeline it ran.
    pub pipeline_id: String,
    /// The deployed version it ran.
    pub version: u64,
    /// What asked for it.
    pub trigger: RunTrigger,
    /// The name of the principal that asked for it.
    pub triggered_by: String,
    /// The name of the principal it acted as.
    pub run_as: String,
    /// When it was queued or, once running, started, in milliseconds since the epoch.
    pub started_at: i64,
    /// When the run was closed, in milliseconds since the epoch. A commit that began before may still finish after it.
    pub ended_at: Option<i64>,
    /// Where it stands. An end says that the run was closed: a commit that began before may still finish.
    pub status: RunStatus,
    /// The error class of a failed run.
    pub error_class: Option<String>,
    /// The SQLSTATE of a failed run.
    pub sqlstate: Option<String>,
    /// The epoch it published: only a run whose members all succeeded has one.
    pub epoch: Option<u64>,
    /// The members it reached, in the order they ran.
    pub members: Vec<MemberRun>,
}

/// What a run did to one member.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct MemberRun {
    /// The member.
    pub member: DatasetName,
    /// How its refresh ended.
    pub status: RunStatus,
    /// The id of the refresh, when one committed.
    pub refresh_id: Option<String>,
    /// How the member was brought up to its definition. `None` when the run
    /// record does not say.
    pub refresh_kind: Option<RefreshKind>,
    /// Why, when it was not its first or an ordinary refresh: `full_refresh_requested`,
    /// `decision_full_refresh`, `definition_changed` or `full_recompute_only` (the
    /// refresher computed a member planned as incremental in full).
    pub refresh_reasons: Vec<String>,
    /// The error class of a failed refresh.
    pub error_class: Option<String>,
    /// Whether the run was asked for other datasets only, and refreshed this one because it reads
    /// one of them or was left out of step by an earlier run.
    pub downstream: bool,
}

impl From<&StoredRun> for RunRecord {
    fn from(run: &StoredRun) -> Self {
        Self {
            run_id: run.run_id.clone(),
            pipeline_id: run.pipeline_id.clone(),
            version: run.version,
            trigger: run.trigger,
            triggered_by: run.triggered_by.name.clone(),
            run_as: run.run_as.name.clone(),
            started_at: run.started_at,
            ended_at: run.ended_at,
            status: run.status,
            error_class: run.error.as_ref().map(|e| e.class.clone()),
            sqlstate: run.error.as_ref().and_then(|e| e.sqlstate.clone()),
            epoch: run.epoch,
            members: run
                .members
                .iter()
                .map(|member| MemberRun {
                    member: member.member.clone(),
                    status: member.status,
                    refresh_id: member.refresh_id.clone(),
                    error_class: member.error.as_ref().map(|e| e.class.clone()),
                    downstream: run.selections.adds(&member.member),
                    refresh_kind: member.kind,
                    refresh_reasons: member.reasons.clone(),
                })
                .collect(),
        }
    }
}

/// A pipeline the caller may act on, and the name their errors give it.
#[derive(Debug, Clone)]
pub(super) struct Target {
    pub(super) id: String,
    pub(super) shown: String,
    pub(super) caller: OwnerIdentity,
    /// Whether the caller owns it, and does not only hold `MANAGE`.
    pub(super) owned: bool,
}

/// The right a [`Target`] was found with, to check again where the catalog is changed: a transfer may have come between.
#[derive(Debug, Clone)]
pub(super) struct StillAllowed {
    id: String,
    /// The caller, when being the owner is what allowed it.
    owner: Option<OwnerIdentity>,
}

impl StillAllowed {
    pub(super) fn check(&self, catalog: &PipelineCatalog) -> Result<(), LifecycleRefused> {
        let Some(owner) = &self.owner else {
            return Ok(());
        };
        match catalog.row(&self.id) {
            Some(row) if row.owner == *owner => Ok(()),
            _ => Err(LifecycleRefused::NotFound),
        }
    }
}

impl Target {
    pub(super) fn still(&self) -> StillAllowed {
        StillAllowed {
            id: self.id.clone(),
            owner: self.owned.then(|| self.caller.clone()),
        }
    }

    /// Whether to try again after `error`: the caller was the owner when the pipeline was looked up, may not be any
    /// more, and holds `MANAGE` on the cluster. They act by that right from here on.
    pub(super) async fn manages_instead(
        &mut self,
        session: &Session,
        error: &KrishivError,
    ) -> bool {
        if !self.owned || error.error_class() != ErrorClass::KrishivPipelineNotFound {
            return false;
        }
        self.owned = false;
        manages(session).await
    }
}

/// The pipeline of `key`, for its owner or a holder of `MANAGE` on the cluster. Everyone else gets the error of a
/// pipeline that does not exist, and both take the same path through the policy.
pub(super) async fn resolve(session: &Session, key: &PipelineKey) -> Result<Target, KrishivError> {
    let caller = caller(session)?;
    let shown = shown(key);
    let storage = match key {
        PipelineKey::Storage(uri) => Some(canonical_storage(uri)?),
        PipelineKey::Name(_) | PipelineKey::Id(_) => None,
    };
    let found = session.state.runtime.catalog_store.pipelines(|catalog| {
        let id = match (key, &storage) {
            (PipelineKey::Name(name), _) => catalog.id_of_name_or_alias(name).map(str::to_owned),
            (PipelineKey::Id(id), _) => Some(id.clone()),
            (PipelineKey::Storage(_), uri) => uri
                .as_ref()
                .and_then(|uri| catalog.storage_mapping(uri))
                .map(|mapping| mapping.pipeline_id),
        }?;
        let owned = catalog.row(&id)?.owner == caller;
        Some((id, owned))
    });
    let owned = matches!(found, Some((_, true)));
    let allowed = owned || manages(session).await;
    match found {
        Some((id, owned)) if allowed => Ok(Target {
            id,
            shown,
            caller,
            owned,
        }),
        _ => Err(KrishivPipelineNotFound { pipeline: shown }.into()),
    }
}

/// The identity of the session's principal; a view's query run as its definer has none.
pub(super) fn caller(session: &Session) -> Result<OwnerIdentity, KrishivError> {
    OwnerIdentity::of(&session.state.principal)
        .ok_or_else(|| super::unsupported("managing a pipeline inside a view of another user"))
}

async fn manages(session: &Session) -> bool {
    holds(
        session,
        &Securable::System("cluster".to_owned()),
        Privilege::Manage,
    )
    .await
}

/// A read-only session starts no run and changes no state.
pub(super) fn writable(session: &Session) -> Result<(), KrishivError> {
    if session.is_read_only() {
        return Err(session.refuse_read_only(krishiv_sql::StatementClass::Session));
    }
    Ok(())
}

/// The name a key goes by: the last segment of a storage location, else the key itself.
pub(super) fn shown(key: &PipelineKey) -> String {
    match key {
        PipelineKey::Storage(uri) => last_segment(uri),
        PipelineKey::Name(name) | PipelineKey::Id(name) => name.clone(),
    }
}

fn last_segment(uri: &str) -> String {
    uri.trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(uri)
        .to_owned()
}

/// The error of a refused lifecycle change. It never says whom a transferred pipeline waits for.
pub(super) fn refusal(refused: LifecycleRefused, shown: &str) -> KrishivError {
    let pipeline = shown.to_owned();
    match refused {
        LifecycleRefused::NotFound => KrishivPipelineNotFound { pipeline }.into(),
        LifecycleRefused::NotActive(state) => KrishivPipelinePaused {
            pipeline,
            state: LifecycleState::from(state).as_str().to_owned(),
        }
        .into(),
        LifecycleRefused::RequestInUse(request_id) => {
            KrishivPipelineWriterInvalidRequestInUse { request_id }.into()
        }
        LifecycleRefused::RequestExpired(request_id) => {
            KrishivPipelineWriterInvalidRequestExpired { request_id }.into()
        }
        LifecycleRefused::Redeployed(version) => KrishivPipelineConcurrentDeploy {
            pipeline,
            version: version.to_string(),
        }
        .into(),
        LifecycleRefused::AwaitingOwner => KrishivPipelineAwaitingOwner { pipeline }.into(),
        LifecycleRefused::ForeignCode(members) => KrishivPipelineUserCodeRequiresOwner {
            member: members.iter().map(quoted).collect::<Vec<_>>().join(", "),
            item: "client code of the previous owner".to_owned(),
        }
        .into(),
    }
}

/// The members of `deployment` whose client code someone other than `owner` set.
pub(super) fn foreign_code(
    deployment: &PipelineDeployment,
    owner: &OwnerIdentity,
) -> Vec<DatasetName> {
    deployment
        .members
        .iter()
        .filter(|member| !member.client_code.is_empty())
        .filter(|member| member.code_set_by.as_ref() != Some(owner))
        .map(|member| member.ident.clone())
        .collect()
}

/// Applies `change` in one catalog write.
pub(super) async fn change(
    session: &Session,
    key: &PipelineKey,
    change: StateChange,
) -> Result<PipelineStatus, KrishivError> {
    writable(session)?;
    let mut target = resolve(session, key).await?;
    match apply(session, &target, change).await {
        Err(error) if target.manages_instead(session, &error).await => {
            apply(session, &target, change).await
        }
        applied => applied,
    }
}

/// The write of [`change`], for the right that `target` was found with.
pub(super) async fn apply(
    session: &Session,
    target: &Target,
    change: StateChange,
) -> Result<PipelineStatus, KrishivError> {
    let (id, caller, still) = (target.id.clone(), target.caller.clone(), target.still());
    let now = crate::table_commands::now_ms();
    session
        .state
        .runtime
        .catalog_store
        .commit_pipelines(move |catalog| {
            still.check(catalog)?;
            catalog.change_state(&id, &caller, change, foreign_code, now)?;
            status_of(catalog, &id).ok_or(LifecycleRefused::NotFound)
        })
        .await?
        .map_err(|refused| refusal(refused, &target.shown))
}

/// Gives the pipeline of `key` to another owner, for a holder of `MANAGE` on the cluster.
pub(super) async fn transfer(
    session: &Session,
    key: &PipelineKey,
    kind: PrincipalKind,
    name: &str,
) -> Result<PipelineStatus, KrishivError> {
    writable(session)?;
    let target = resolve(session, key).await?;
    if !manages(session).await {
        return Err(krishiv_plan::analyzer::insufficient_permissions(
            &session.state.principal,
            &Securable::System("cluster".to_owned()),
            Privilege::Manage,
        ));
    }
    let (id, caller, name) = (target.id, target.caller, name.to_owned());
    let now = crate::table_commands::now_ms();
    session
        .state
        .runtime
        .catalog_store
        .commit_pipelines(move |catalog| {
            let owner = catalog
                .row(&id)
                .map(|row| row.owner.clone())
                .ok_or(LifecycleRefused::NotFound)?;
            let to = OwnerIdentity {
                kind: match kind {
                    PrincipalKind::Service => OwnerKind::Service,
                    _ => OwnerKind::User,
                },
                tenant: owner.tenant,
                name,
            };
            catalog.transfer(&id, to, &caller, now)?;
            status_of(catalog, &id).ok_or(LifecycleRefused::NotFound)
        })
        .await?
        .map_err(|refused| refusal(refused, &target.shown))
}

pub(super) async fn status(
    session: &Session,
    key: &PipelineKey,
) -> Result<PipelineStatus, KrishivError> {
    let target = resolve(session, key).await?;
    session
        .state
        .runtime
        .catalog_store
        .pipelines(|catalog| status_of(catalog, &target.id))
        .ok_or_else(|| refusal(LifecycleRefused::NotFound, &target.shown))
}

/// The pipelines the caller owns, or all of them for a holder of `MANAGE` on the cluster, by id.
pub(super) async fn list(session: &Session) -> Result<Vec<PipelineStatus>, KrishivError> {
    let caller = caller(session)?;
    let all = manages(session).await;
    Ok(session.state.runtime.catalog_store.pipelines(|catalog| {
        catalog
            .rows()
            .filter(|(_, row)| all || row.owner == caller)
            .filter_map(|(id, _)| status_of(catalog, id))
            .collect()
    }))
}

/// The newest `limit` runs, newest first.
pub(super) async fn runs(
    session: &Session,
    key: &PipelineKey,
    limit: usize,
) -> Result<Vec<RunRecord>, KrishivError> {
    let target = resolve(session, key).await?;
    Ok(session.state.runtime.catalog_store.pipelines(|catalog| {
        catalog
            .runs_of(&target.id)
            .iter()
            .rev()
            .take(limit)
            .map(RunRecord::from)
            .collect()
    }))
}

/// A pipeline as the `system` tables list it.
pub(crate) struct VisiblePipeline {
    pub(crate) status: PipelineStatus,
    pub(crate) created_at: i64,
    /// Oldest first.
    pub(crate) runs: Vec<super::run_record::RunRecord>,
}

/// The pipelines `caller` owns, or every one when `all`, by id.
pub(crate) fn visible_pipelines(
    catalog: &PipelineCatalog,
    caller: &OwnerIdentity,
    all: bool,
) -> Vec<VisiblePipeline> {
    catalog
        .rows()
        .filter(|(_, row)| all || row.owner == *caller)
        .filter_map(|(id, row)| {
            Some(VisiblePipeline {
                status: status_of(catalog, id)?,
                created_at: row.created_at,
                runs: catalog.runs_of(id).to_vec(),
            })
        })
        .collect()
}

fn status_of(catalog: &PipelineCatalog, id: &str) -> Option<PipelineStatus> {
    let row = catalog.row(id)?;
    let current = catalog.deployment(id, row.current_version)?;
    let refreshed: BTreeMap<DatasetName, u64> = catalog.refreshed_versions(id);
    let runs = catalog.runs_of(id);
    let name = catalog
        .name_of(id)
        .or_else(|| catalog.alias_of(id))
        .map(str::to_owned)
        .or_else(|| row.storage.as_deref().map(last_segment))
        .unwrap_or_else(|| id.to_owned());
    Some(PipelineStatus {
        pipeline_id: id.to_owned(),
        name,
        storage: row.storage.clone(),
        owner: row.owner.name.clone(),
        state: row.state.into(),
        awaiting_owner: row.awaiting_owner.is_some(),
        version: row.current_version,
        graph_fingerprint: hex(current.graph_fingerprint),
        members: current.members.len(),
        updated_at: current.deployed_at,
        last_run: runs.last().map(RunRecord::from),
        last_epoch: catalog.last_epoch(id),
        stale_members: current
            .members
            .iter()
            .filter(|member| {
                refreshed
                    .get(&member.ident)
                    .is_some_and(|at| row.current_version.saturating_sub(*at) > STALE_AFTER)
            })
            .map(|member| member.ident.clone())
            .collect(),
    })
}
