// SPDX-License-Identifier: Apache-2.0
//! The pipelines of a catalog: their rows, deployments, storage claims and member ownership
//! (design `0.4-M4-pipeline-deploy.md` §2 and §3.1).
//!
//! [`PipelineCatalog`] is plain data that a catalog store holds beside its tables, under the same
//! lock. A deploy is one [`PipelineCatalog::deploy`]: it checks every condition first and changes
//! nothing when one fails, so a refused deploy leaves no trace and a crash cannot leave half of
//! one.
//!
//! A clone is cheap, because the pipelines are shared until one of them changes: a durable catalog is changed on a
//! clone, which replaces the one that is read once the change is written.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::diff::Progress;
use super::record::{OwnerIdentity, PipelineDeployment, StoredDecision, StoredKind};
use super::run_record::RunRecord;
use super::{DatasetName, FirstSent, RunStatus, RunWriter};
use image::PipelineImage;

pub(crate) mod image;
pub(crate) mod runs;

/// How many versions stay only because a member was last refreshed with them or before them: the
/// one it was refreshed with holds the fingerprint the next run compares with. Past it the
/// decisions of the dropped versions are carried in the row, and a run cannot tell whether the
/// member changed (`history_expired`).
const MAX_UNREFRESHED_VERSIONS: usize = 1_000;

/// Whether runs of a pipeline start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum PipelineState {
    #[default]
    Active,
    /// No run starts; one that runs finishes.
    Paused,
    /// No run starts, and one that runs is cancelled.
    Stopped,
}

/// A decision whose version aged out before the member was refreshed under it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CarriedDecision {
    pub(crate) decision: StoredDecision,
    /// The newest version whose decision this includes.
    pub(crate) version: u64,
}

/// What the catalog keeps of a pipeline beside its deployments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PipelineRow {
    pub(crate) current_version: u64,
    /// When the first version was deployed, in microseconds since the Unix epoch.
    pub(crate) created_at: i64,
    pub(crate) owner: OwnerIdentity,
    pub(crate) state: PipelineState,
    /// Set by a transfer until the new owner starts or resumes the pipeline.
    pub(crate) awaiting_owner: Option<OwnerIdentity>,
    /// The canonical storage location, for a pipeline that has one of its own.
    pub(crate) storage: Option<String>,
    pub(crate) carried_decisions: BTreeMap<DatasetName, CarriedDecision>,
    /// Removed members whose tables still carry this pipeline's tags.
    pub(crate) untag_pending: BTreeSet<DatasetName>,
}

/// Which pipeline a storage location belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StorageMapping {
    pub(crate) pipeline_id: String,
    /// The id in the marker of an adopted location, which the first run may replace.
    pub(crate) adopted_marker: Option<String>,
}

/// A storage location a deploy takes for its pipeline.
#[derive(Debug, Clone)]
pub(crate) struct StorageClaim {
    /// In canonical form.
    pub(crate) uri: String,
    pub(crate) adopted_marker: Option<String>,
    /// [`PipelineCatalog::storage_version`] when the deploy checked the location.
    pub(crate) read_at: u64,
}

/// What decides which old versions a deploy drops.
#[derive(Debug, Clone, Default)]
pub(crate) struct Retention {
    /// The newest versions that always stay (`krishiv.pipeline.deploymentRetention`).
    pub(crate) keep: usize,
    /// Versions a retained epoch or a running run names.
    pub(crate) held: BTreeSet<u64>,
    /// The version each member was last refreshed under. A member that never was is absent: its
    /// first refresh is a full one whatever was decided.
    pub(crate) refreshed: BTreeMap<DatasetName, u64>,
}

/// What a deploy is recognised by when it is sent again; one equal name is enough. They are kept apart because a caller
/// chooses both freely: a deploy id is never a request id.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct DeployNames {
    /// The id the client gave the deploy.
    pub(crate) deploy_id: Option<String>,
    /// The writer the deploy is made for.
    pub(crate) writer: Option<RunWriter>,
}

impl DeployNames {
    fn name(&self, deploy_id: Option<&String>, writer: Option<&RunWriter>) -> bool {
        (self.deploy_id.is_some() && self.deploy_id.as_ref() == deploy_id)
            || (self.writer.is_some() && self.writer.as_ref() == writer)
    }

    fn is_empty(&self) -> bool {
        self.deploy_id.is_none() && self.writer.is_none()
    }
}

/// The one write of a deploy.
#[derive(Debug, Clone)]
pub(crate) struct DeployWrite {
    /// The version the deploy was prepared against; `None` for the first one.
    pub(crate) expected: Option<u64>,
    pub(crate) deployment: Arc<PipelineDeployment>,
    /// The explicit name, for a first deploy of a pipeline keyed by one.
    pub(crate) name: Option<String>,
    /// The name a pipeline keyed by storage was defined with: it finds the pipeline unless another
    /// one has it already, and never refuses the deploy.
    pub(crate) alias: Option<String>,
    /// Set by the first deploy only: a location never changes.
    pub(crate) storage: Option<StorageClaim>,
    pub(crate) retention: Retention,
    /// When the start the deploy is made for was first sent.
    pub(crate) first_sent: Option<FirstSent>,
}

/// Why a [`DeployWrite`] changed nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DeployRefused {
    /// Another deploy or a transfer came first; the pipeline is at `version` now.
    Moved { version: Option<u64> },
    /// Another pipeline took a location since `read_at`: check again, once.
    StorageVersionMoved,
    /// The location is, contains or lies under the one of `pipeline_id`.
    StorageConflict { pipeline_id: String },
    /// `member` belongs to `pipeline_id`.
    DatasetOwned {
        member: DatasetName,
        pipeline_id: String,
    },
}

/// How many unchanged deploys a pipeline remembers, the newest: as many with a deploy id, and as many that only a start
/// names. Older ones whose run is still queued come on top.
const MAX_UNCHANGED_DEPLOY_IDS: usize = 1_000;

/// How many display names a pipeline can have.
const MAX_ALIASES: usize = 100;

/// How many request ids of dropped runs and dropped starts a pipeline keeps.
const MAX_DROPPED_REQUESTS: usize = 1_000;

/// The pipelines of one catalog.
#[derive(Debug, Default, Clone)]
pub(crate) struct PipelineCatalog {
    /// What is known of each pipeline. The other maps find one by something it holds.
    pipelines: BTreeMap<String, Arc<PipelineImage>>,
    names: BTreeMap<String, String>,
    /// The display names of storage-keyed pipelines: found by the lifecycle and status calls, never by a
    /// deploy, so a name-keyed deploy cannot take such a pipeline over.
    aliases: BTreeMap<String, String>,
    storage: BTreeMap<String, String>,
    storage_version: u64,
    owners: BTreeMap<DatasetName, String>,
    /// The running runs a stop asked to end. A later resume does not take the stop back.
    stopping: BTreeSet<String>,
}

impl PipelineCatalog {
    fn pipeline(&self, pipeline_id: &str) -> Option<&PipelineImage> {
        self.pipelines.get(pipeline_id).map(Arc::as_ref)
    }

    /// The pipeline to change, as this catalog's own copy.
    fn pipeline_mut(&mut self, pipeline_id: &str) -> Option<&mut PipelineImage> {
        self.pipelines.get_mut(pipeline_id).map(Arc::make_mut)
    }

    /// The row of a pipeline.
    pub(crate) fn row(&self, pipeline_id: &str) -> Option<&PipelineRow> {
        self.pipeline(pipeline_id).map(|pipeline| &pipeline.row)
    }

    /// The row of a pipeline to change.
    #[cfg(test)]
    pub(crate) fn row_mut(&mut self, pipeline_id: &str) -> &mut PipelineRow {
        &mut self.pipeline_mut(pipeline_id).unwrap().row
    }

    /// One retained version of a pipeline.
    pub(crate) fn deployment(
        &self,
        pipeline_id: &str,
        version: u64,
    ) -> Option<&Arc<PipelineDeployment>> {
        self.pipeline(pipeline_id)?.deployments.get(&version)
    }

    /// Every pipeline with its id.
    pub(crate) fn rows(&self) -> impl Iterator<Item = (&str, &PipelineRow)> {
        self.pipelines
            .iter()
            .map(|(id, pipeline)| (id.as_str(), &pipeline.row))
    }

    /// The version that the deploy `names` returned: the retained one it made, or the one it
    /// found unchanged.
    pub(crate) fn version_of_deploy(&self, pipeline_id: &str, names: &DeployNames) -> Option<u64> {
        let pipeline = self.pipeline(pipeline_id)?;
        let made = pipeline
            .deployments
            .values()
            .find(|d| names.name(d.deploy_id.as_ref(), d.writer.as_ref()))
            .map(|d| d.version);
        made.or_else(|| {
            pipeline
                .unchanged_deploys
                .iter()
                .find(|(sent, _)| names.name(sent.deploy_id.as_ref(), sent.writer.as_ref()))
                .map(|(_, version)| *version)
        })
    }

    /// Registers `alias` for a pipeline that has no name, unless another pipeline holds it or this one has
    /// [`MAX_ALIASES`] already. An old one is never dropped for a new one: it may be in use.
    pub(crate) fn offer_alias(&mut self, pipeline_id: &str, alias: String) {
        let Some(pipeline) = self.pipelines.get_mut(pipeline_id) else {
            return;
        };
        if pipeline.name.is_some()
            || pipeline.aliases.len() >= MAX_ALIASES
            || self.aliases.contains_key(&alias)
        {
            return;
        }
        Arc::make_mut(pipeline).aliases.insert(alias.clone());
        self.aliases.insert(alias, pipeline_id.to_owned());
    }

    /// Whether an earlier send of a deploy was recorded, or its writer's request was used before (also with another
    /// token) or may be forgotten since `first`: its graph must not be deployed again.
    pub(crate) fn sent_before(
        &self,
        pipeline_id: &str,
        names: &DeployNames,
        first: Option<&FirstSent>,
    ) -> bool {
        self.version_of_deploy(pipeline_id, names).is_some()
            || names.writer.as_ref().is_some_and(|writer| {
                !matches!(self.run_of_start(pipeline_id, writer, first), Ok(None))
            })
    }

    /// Records that the deploy `names` changed nothing and returned `version`, so that sending
    /// it again after a later deploy does not apply its graph. A deploy without a name is not recorded.
    pub(crate) fn record_unchanged_deploy(
        &mut self,
        pipeline_id: &str,
        names: &DeployNames,
        version: u64,
    ) {
        if names.is_empty() {
            return;
        }
        let Some(pipeline) = self.pipeline_mut(pipeline_id) else {
            return;
        };
        let unchanged = &mut pipeline.unchanged_deploys;
        unchanged.push_back((names.clone(), version));
        // Counted apart: a start without a deploy id takes no place of a deploy id.
        let with_id = |names: &DeployNames| names.deploy_id.is_some();
        let ids = unchanged.iter().filter(|(names, _)| with_id(names)).count();
        let mut over_ids = ids.saturating_sub(MAX_UNCHANGED_DEPLOY_IDS);
        let mut over_starts = (unchanged.len() - ids).saturating_sub(MAX_UNCHANGED_DEPLOY_IDS);
        if over_ids == 0 && over_starts == 0 {
            return;
        }
        // The newest stay. An older one stays only while the run of its start waits: it says which graph that run is for.
        let waiting: BTreeSet<&str> = pipeline
            .runs
            .iter()
            .filter(|run| run.status == RunStatus::Queued)
            .filter_map(|run| Some(run.writer.as_ref()?.request_id.as_str()))
            .collect();
        let mut given_up = Vec::new();
        unchanged.retain(|(names, _)| {
            let writer = names.writer.as_ref();
            let over = if with_id(names) {
                &mut over_ids
            } else {
                &mut over_starts
            };
            let newest = *over == 0;
            *over = over.saturating_sub(1);
            let stays = newest || writer.is_some_and(|by| waiting.contains(&*by.request_id));
            if !stays {
                given_up.extend(writer.cloned());
            }
            stays
        });
        self.drop_starts(pipeline_id, given_up);
    }

    /// The recorded runs of a pipeline, oldest first.
    pub(crate) fn runs_of(&self, pipeline_id: &str) -> &[RunRecord] {
        self.pipeline(pipeline_id)
            .map_or(&[], |pipeline| pipeline.runs.as_slice())
    }

    /// Drops one version, as the cap on kept versions does.
    #[cfg(test)]
    pub(crate) fn forget_version_for_test(&mut self, pipeline_id: &str, version: u64) {
        let pipeline = self.pipeline_mut(pipeline_id).unwrap();
        pipeline.deployments.remove(&version).unwrap();
    }

    /// Records on every member of the current version that `by` deployed client code with it. No
    /// deploy can do that yet.
    #[cfg(test)]
    pub(crate) fn add_client_code_for_test(&mut self, pipeline_id: &str, by: &OwnerIdentity) {
        use super::record::{ClientCode, ClientCodeKind, Sha256};
        let pipeline = self.pipeline_mut(pipeline_id).unwrap();
        let version = pipeline.row.current_version;
        let deployment = pipeline.deployments.get_mut(&version).unwrap();
        for member in &mut Arc::make_mut(deployment).members {
            member.code_set_by = Some(by.clone());
            member.client_code = vec![ClientCode {
                kind: ClientCodeKind::Inline,
                ident: "mine".to_owned(),
                sha256: Sha256([8; 32]),
            }];
        }
    }

    /// The explicit name of a pipeline keyed by one.
    pub(crate) fn name_of(&self, pipeline_id: &str) -> Option<&str> {
        self.pipeline(pipeline_id)?.name.as_deref()
    }

    /// The retained versions of a pipeline, oldest first.
    #[cfg(test)]
    pub(crate) fn versions(&self, pipeline_id: &str) -> impl Iterator<Item = u64> + '_ {
        self.pipeline(pipeline_id)
            .into_iter()
            .flat_map(|pipeline| pipeline.deployments.keys().copied())
    }

    /// The display name a storage-keyed pipeline is shown under.
    pub(crate) fn alias_of(&self, pipeline_id: &str) -> Option<&str> {
        self.pipeline(pipeline_id)?
            .aliases
            .first()
            .map(String::as_str)
    }

    /// The pipeline of an explicit name, else of a display name.
    pub(crate) fn id_of_name_or_alias(&self, name: &str) -> Option<&str> {
        self.id_of_name(name)
            .or_else(|| self.aliases.get(name).map(String::as_str))
    }

    /// The pipeline of an explicit name.
    pub(crate) fn id_of_name(&self, name: &str) -> Option<&str> {
        self.names.get(name).map(String::as_str)
    }

    /// The pipeline at a canonical location.
    pub(crate) fn storage_mapping(&self, uri: &str) -> Option<StorageMapping> {
        let pipeline = self.pipeline(self.storage.get(uri)?)?;
        Some(StorageMapping {
            pipeline_id: pipeline.id.clone(),
            adopted_marker: pipeline.adopted_marker.clone(),
        })
    }

    /// Counts the locations taken so far; a deploy that takes one compares it.
    pub(crate) fn storage_version(&self) -> u64 {
        self.storage_version
    }

    /// The pipeline a dataset is a member of.
    pub(crate) fn owner_of(&self, dataset: &DatasetName) -> Option<&str> {
        self.owners.get(dataset).map(String::as_str)
    }

    /// Whether `dataset`, a member of `version`, has been one of the pipeline's ever since.
    pub(crate) fn still_has(&self, pipeline_id: &str, dataset: &DatasetName, version: u64) -> bool {
        self.pipeline(pipeline_id)
            .is_some_and(|pipeline| pipeline.still_has(dataset, version))
    }

    /// The pipeline whose location is, contains or lies under `uri`.
    pub(crate) fn storage_conflict(&self, uri: &str) -> Option<&str> {
        self.storage
            .iter()
            .find(|(taken, _)| contains(taken, uri) || contains(uri, taken))
            .map(|(_, id)| id.as_str())
    }

    /// How far the runs of a pipeline got, given the version each member was last refreshed under.
    /// A full refresh stays pending until a refresh under its version or a later one.
    pub(crate) fn progress(
        &self,
        pipeline_id: &str,
        refreshed: &BTreeMap<DatasetName, u64>,
    ) -> Progress {
        let mut progress = Progress {
            refreshed: refreshed.keys().cloned().collect(),
            pending_full: BTreeSet::new(),
        };
        let since = |member: &DatasetName, version: u64| {
            refreshed.get(member).is_some_and(|last| *last < version)
        };
        let Some(pipeline) = self.pipeline(pipeline_id) else {
            return progress;
        };
        for (member, carried) in &pipeline.row.carried_decisions {
            if carried.decision == StoredDecision::FullRefresh && since(member, carried.version) {
                progress.pending_full.insert(member.clone());
            }
        }
        for (version, deployment) in &pipeline.deployments {
            for member in &deployment.members {
                if member.decision == Some(StoredDecision::FullRefresh)
                    && since(&member.ident, *version)
                {
                    progress.pending_full.insert(member.ident.clone());
                }
            }
        }
        progress
    }

    /// Records a deployment and moves the pipeline to it, with the storage claim, the member
    /// ownership and the retention that go with it: all of it, or nothing.
    pub(crate) fn deploy(&mut self, write: DeployWrite) -> Result<(), DeployRefused> {
        self.check(&write)?;
        let DeployWrite {
            expected: _,
            deployment,
            name,
            alias,
            storage,
            mut retention,
            first_sent: _,
        } = write;
        let id = deployment.pipeline_id.clone();
        // Read here, under the lock of the write: a run may have started since the deploy was prepared.
        retention.held.extend(self.versions_in_use(&id));
        let version = deployment.version;

        let pipeline = self.pipelines.entry(id.clone()).or_insert_with(|| {
            let (uri, adopted_marker) = storage
                .as_ref()
                .map(|claim| (claim.uri.clone(), claim.adopted_marker.clone()))
                .unzip();
            Arc::new(PipelineImage::first(
                &deployment,
                uri,
                adopted_marker.flatten(),
            ))
        });
        let pipeline = Arc::make_mut(pipeline);
        pipeline.forget_removed(&deployment);
        pipeline.row.current_version = version;
        if let Some(name) = name {
            pipeline.name = Some(name.clone());
            self.names.insert(name, id.clone());
        }
        if let Some(claim) = storage {
            self.storage.insert(claim.uri, id.clone());
            self.storage_version += 1;
        }

        let members: BTreeSet<&DatasetName> = datasets(&deployment).collect();
        self.owners.retain(|dataset, owner| {
            let stays = *owner != id || members.contains(dataset);
            if !stays {
                pipeline.row.untag_pending.insert(dataset.clone());
            }
            stays
        });
        for member in &members {
            pipeline.row.untag_pending.remove(*member);
            self.owners.insert((*member).clone(), id.clone());
        }
        pipeline.members = members.iter().copied().cloned().collect();

        let versions = &mut pipeline.deployments;
        versions.insert(version, Arc::clone(&deployment));
        let dropped = age_out(versions, &members, &retention);
        carry(&mut pipeline.row, &dropped, &members, &retention.refreshed);
        self.drop_starts(&id, dropped.iter().filter_map(|old| old.writer.clone()));
        if let Some(alias) = alias {
            self.offer_alias(&id, alias);
        }
        Ok(())
    }

    /// Every condition of a deploy, before anything changes.
    fn check(&self, write: &DeployWrite) -> Result<(), DeployRefused> {
        let deployment = &write.deployment;
        let id = &deployment.pipeline_id;
        let row = self.row(id);
        let current = row.map(|row| row.current_version);
        // A transfer since the deploy was prepared makes its analysis one of the wrong owner.
        if current != write.expected || row.is_some_and(|row| row.owner != deployment.owner) {
            return Err(DeployRefused::Moved { version: current });
        }
        // Another send of this deploy was recorded first, or only its run was: neither needs to have moved the version.
        let names = DeployNames {
            deploy_id: deployment.deploy_id.clone(),
            writer: deployment.writer.clone(),
        };
        if self.sent_before(id, &names, write.first_sent.as_ref()) {
            return Err(DeployRefused::Moved { version: current });
        }
        if let Some(other) = write.name.as_ref().and_then(|name| self.names.get(name))
            && other != id
        {
            return Err(DeployRefused::Moved {
                version: self.row(other).map(|row| row.current_version),
            });
        }
        if let Some(claim) = &write.storage {
            if claim.read_at != self.storage_version {
                return Err(DeployRefused::StorageVersionMoved);
            }
            if let Some(other) = self.storage_conflict(&claim.uri) {
                return Err(DeployRefused::StorageConflict {
                    pipeline_id: other.to_owned(),
                });
            }
        }
        for member in datasets(deployment) {
            if let Some(owner) = self.owners.get(member)
                && owner != id
            {
                return Err(DeployRefused::DatasetOwned {
                    member: member.clone(),
                    pipeline_id: owner.clone(),
                });
            }
        }
        Ok(())
    }
}

/// The members that are tables of the catalog. A temporary view and a sink are names inside
/// their pipeline.
fn datasets(deployment: &PipelineDeployment) -> impl Iterator<Item = &DatasetName> {
    deployment
        .members
        .iter()
        .filter(|member| {
            matches!(
                member.kind,
                StoredKind::MaterializedView | StoredKind::StreamingTable
            )
        })
        .map(|member| &member.ident)
}

/// Whether `inner` is `outer` or lies under it, by whole segments: `s3://b/p` contains
/// `s3://b/p/x` and not `s3://b/p2`.
pub(super) fn contains(outer: &str, inner: &str) -> bool {
    inner
        .strip_prefix(outer)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

/// Takes the versions nothing keeps any more out of `versions`.
fn age_out(
    versions: &mut BTreeMap<u64, Arc<PipelineDeployment>>,
    members: &BTreeSet<&DatasetName>,
    retention: &Retention,
) -> Vec<Arc<PipelineDeployment>> {
    // The newest version is the one the pipeline is at.
    let keep = retention.keep.max(1);
    let oldest_refresh = retention
        .refreshed
        .iter()
        .filter(|(member, _)| members.contains(member))
        .map(|(_, version)| *version)
        .min();
    let dropped: Vec<u64> = versions
        .keys()
        .rev()
        .enumerate()
        .filter(|(age, version)| {
            let unrefreshed = *age < MAX_UNREFRESHED_VERSIONS
                && oldest_refresh.is_some_and(|oldest| **version >= oldest);
            *age >= keep && !retention.held.contains(version) && !unrefreshed
        })
        .map(|(_, version)| *version)
        .collect();
    dropped
        .iter()
        .filter_map(|version| versions.remove(version))
        .collect()
}

/// Keeps in `row` what the dropped versions decided for members not refreshed since: a full
/// refresh that was asked for still happens after its version is gone.
fn carry(
    row: &mut PipelineRow,
    dropped: &[Arc<PipelineDeployment>],
    members: &BTreeSet<&DatasetName>,
    refreshed: &BTreeMap<DatasetName, u64>,
) {
    let carried = &mut row.carried_decisions;
    // Before the merge: a refresh that covered an entry must not make the next one stronger.
    carried.retain(|member, entry| {
        members.contains(member)
            && refreshed
                .get(member)
                .is_none_or(|version| *version < entry.version)
    });
    for deployment in dropped {
        for member in &deployment.members {
            let Some(decision) = member.decision else {
                continue;
            };
            let pending = refreshed
                .get(&member.ident)
                .is_some_and(|version| *version < deployment.version);
            if !pending || !members.contains(&member.ident) {
                continue;
            }
            let entry = carried
                .entry(member.ident.clone())
                .or_insert(CarriedDecision {
                    decision,
                    version: deployment.version,
                });
            entry.decision = entry.decision.max(decision);
            entry.version = entry.version.max(deployment.version);
        }
    }
}

#[cfg(test)]
#[path = "store_tests.rs"]
mod tests;
