// SPDX-License-Identifier: Apache-2.0
//! The pipelines of a catalog: their rows, deployments, storage claims and member ownership
//! (design `0.4-M4-pipeline-deploy.md` §2 and §3.1).
//!
//! [`PipelineCatalog`] is plain data that a catalog store holds beside its tables, under the same
//! lock. A deploy is one [`PipelineCatalog::deploy`]: it checks every condition first and changes
//! nothing when one fails, so a refused deploy leaves no trace and a crash cannot leave half of
//! one.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use super::diff::Progress;
use super::record::{DefFp, OwnerIdentity, PipelineDeployment, StoredDecision, StoredKind};
use super::run_record::RunRecord;
use super::{DatasetName, FirstSent, RunStatus, RunWriter};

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
    /// When the first version was deployed, in milliseconds since the Unix epoch.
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

/// How many request ids of dropped runs and dropped starts a pipeline keeps.
const MAX_DROPPED_REQUESTS: usize = 1_000;

/// The pipelines of one catalog.
#[derive(Debug, Default)]
pub(crate) struct PipelineCatalog {
    rows: BTreeMap<String, PipelineRow>,
    deployments: BTreeMap<String, BTreeMap<u64, Arc<PipelineDeployment>>>,
    names: BTreeMap<String, String>,
    /// The display names of storage-keyed pipelines: found by the lifecycle and status calls, never by a
    /// deploy, so a name-keyed deploy cannot take such a pipeline over.
    aliases: BTreeMap<String, String>,
    storage: BTreeMap<String, StorageMapping>,
    storage_version: u64,
    owners: BTreeMap<DatasetName, String>,
    /// The runs of each pipeline, oldest first.
    runs: BTreeMap<String, Vec<RunRecord>>,
    /// The version each member was last refreshed under, by pipeline.
    refreshed: BTreeMap<String, BTreeMap<DatasetName, u64>>,
    /// The definition each member was last refreshed with. A view outside the pipeline can change it
    /// without a new version.
    refreshed_defs: BTreeMap<String, BTreeMap<DatasetName, DefFp>>,
    /// The last epoch each pipeline committed. Kept apart from `runs`, whose old entries are dropped.
    epochs: BTreeMap<String, u64>,
    /// The members of each pipeline refreshed since its last epoch, also by runs no longer in `runs`.
    out_of_step: BTreeMap<String, BTreeSet<DatasetName>>,
    /// The last version that removed each member a deploy took out: a run of an older version that
    /// is still open records no refresh of it.
    removed_at: BTreeMap<String, BTreeMap<DatasetName, u64>>,
    /// The running runs a stop asked to end. A later resume does not take the stop back.
    stopping: BTreeSet<String>,
    /// The names of deploys that changed nothing, with the version each returned, oldest first.
    unchanged_deploys: BTreeMap<String, VecDeque<(DeployNames, u64)>>,
    /// The request ids of runs the history dropped, and of starts that got no run and whose version is no longer
    /// kept, oldest first: such a request starts nothing.
    dropped_requests: BTreeMap<String, VecDeque<String>>,
    /// How many ids each pipeline's `dropped_requests` gave up, oldest first.
    forgotten_requests: BTreeMap<String, u64>,
    /// The ids among the forgotten ones that a kept version or unchanged deploy still names: refused like the dropped
    /// ones, and not counted again when that goes too.
    forgotten_but_named: BTreeMap<String, BTreeSet<String>>,
}

impl PipelineCatalog {
    /// The row of a pipeline.
    pub(crate) fn row(&self, pipeline_id: &str) -> Option<&PipelineRow> {
        self.rows.get(pipeline_id)
    }

    /// One retained version of a pipeline.
    pub(crate) fn deployment(
        &self,
        pipeline_id: &str,
        version: u64,
    ) -> Option<&Arc<PipelineDeployment>> {
        self.deployments.get(pipeline_id)?.get(&version)
    }

    /// Every pipeline with its id.
    pub(crate) fn rows(&self) -> impl Iterator<Item = (&str, &PipelineRow)> {
        self.rows.iter().map(|(id, row)| (id.as_str(), row))
    }

    /// The version that the deploy `names` returned: the retained one it made, or the one it
    /// found unchanged.
    pub(crate) fn version_of_deploy(&self, pipeline_id: &str, names: &DeployNames) -> Option<u64> {
        let versions = self.deployments.get(pipeline_id)?;
        let made = versions
            .values()
            .find(|d| names.name(d.deploy_id.as_ref(), d.writer.as_ref()))
            .map(|d| d.version);
        made.or_else(|| {
            let unchanged = self.unchanged_deploys.get(pipeline_id)?;
            unchanged
                .iter()
                .find(|(sent, _)| names.name(sent.deploy_id.as_ref(), sent.writer.as_ref()))
                .map(|(_, version)| *version)
        })
    }

    /// Registers `alias` for a pipeline that has no name, unless another pipeline holds it.
    pub(crate) fn offer_alias(&mut self, pipeline_id: &str, alias: String) {
        if self.rows.contains_key(pipeline_id) && self.name_of(pipeline_id).is_none() {
            self.aliases
                .entry(alias)
                .or_insert_with(|| pipeline_id.to_owned());
        }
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
        let unchanged = self
            .unchanged_deploys
            .entry(pipeline_id.to_owned())
            .or_default();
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
        let runs = self.runs.get(pipeline_id).map_or(&[][..], Vec::as_slice);
        let waiting: BTreeSet<&str> = runs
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
        self.runs.get(pipeline_id).map_or(&[], Vec::as_slice)
    }

    /// Drops one version, as the cap on kept versions does.
    #[cfg(test)]
    pub(crate) fn forget_version_for_test(&mut self, pipeline_id: &str, version: u64) {
        let versions = self.deployments.get_mut(pipeline_id).unwrap();
        versions.remove(&version).unwrap();
    }

    /// Records on every member of the current version that `by` deployed client code with it. No
    /// deploy can do that yet.
    #[cfg(test)]
    pub(crate) fn add_client_code_for_test(&mut self, pipeline_id: &str, by: &OwnerIdentity) {
        use super::record::{ClientCode, ClientCodeKind, Sha256};
        let version = self.rows[pipeline_id].current_version;
        let versions = self.deployments.get_mut(pipeline_id).unwrap();
        for member in &mut Arc::make_mut(versions.get_mut(&version).unwrap()).members {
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
        self.names
            .iter()
            .find(|(_, id)| *id == pipeline_id)
            .map(|(name, _)| name.as_str())
    }

    /// The retained versions of a pipeline, oldest first.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "read once a durable catalog keeps the record")
    )]
    pub(crate) fn versions(&self, pipeline_id: &str) -> impl Iterator<Item = u64> + '_ {
        self.deployments
            .get(pipeline_id)
            .into_iter()
            .flat_map(|versions| versions.keys().copied())
    }

    /// The display name of a storage-keyed pipeline.
    pub(crate) fn alias_of(&self, pipeline_id: &str) -> Option<&str> {
        self.aliases
            .iter()
            .find(|(_, id)| *id == pipeline_id)
            .map(|(alias, _)| alias.as_str())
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
    pub(crate) fn storage_mapping(&self, uri: &str) -> Option<&StorageMapping> {
        self.storage.get(uri)
    }

    /// Counts the locations taken so far; a deploy that takes one compares it.
    pub(crate) fn storage_version(&self) -> u64 {
        self.storage_version
    }

    /// The pipeline a dataset is a member of.
    pub(crate) fn owner_of(&self, dataset: &DatasetName) -> Option<&str> {
        self.owners.get(dataset).map(String::as_str)
    }

    /// The pipeline whose location is, contains or lies under `uri`.
    pub(crate) fn storage_conflict(&self, uri: &str) -> Option<&str> {
        self.storage
            .iter()
            .find(|(taken, _)| contains(taken, uri) || contains(uri, taken))
            .map(|(_, mapping)| mapping.pipeline_id.as_str())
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
        if let Some(row) = self.rows.get(pipeline_id) {
            for (member, carried) in &row.carried_decisions {
                if carried.decision == StoredDecision::FullRefresh && since(member, carried.version)
                {
                    progress.pending_full.insert(member.clone());
                }
            }
        }
        for (version, deployment) in self.deployments.get(pipeline_id).into_iter().flatten() {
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

        let unnamed = name.is_none() && self.name_of(&id).is_none();
        self.forget_removed(&id, &deployment);
        let row = self.rows.entry(id.clone()).or_insert_with(|| PipelineRow {
            current_version: version,
            created_at: deployment.deployed_at,
            owner: deployment.owner.clone(),
            state: PipelineState::default(),
            awaiting_owner: None,
            storage: storage.as_ref().map(|claim| claim.uri.clone()),
            carried_decisions: BTreeMap::new(),
            untag_pending: BTreeSet::new(),
        });
        row.current_version = version;
        if let Some(name) = name {
            self.names.insert(name, id.clone());
        }
        if let Some(alias) = alias
            && unnamed
        {
            self.aliases.entry(alias).or_insert_with(|| id.clone());
        }
        if let Some(claim) = storage {
            self.storage.insert(
                claim.uri,
                StorageMapping {
                    pipeline_id: id.clone(),
                    adopted_marker: claim.adopted_marker,
                },
            );
            self.storage_version += 1;
        }

        let members: BTreeSet<&DatasetName> = datasets(&deployment).collect();
        self.owners.retain(|dataset, owner| {
            let stays = *owner != id || members.contains(dataset);
            if !stays {
                row.untag_pending.insert(dataset.clone());
            }
            stays
        });
        for member in &members {
            row.untag_pending.remove(*member);
            self.owners.insert((*member).clone(), id.clone());
        }

        let versions = self.deployments.entry(id.clone()).or_default();
        versions.insert(version, Arc::clone(&deployment));
        let dropped = age_out(versions, &members, &retention);
        carry(row, &dropped, &members, &retention.refreshed);
        self.drop_starts(&id, dropped.iter().filter_map(|old| old.writer.clone()));
        Ok(())
    }

    /// Drops the refresh state of the members `deployment` no longer has (a temporary view has
    /// none): a member added again is a new one, refreshed from the start.
    fn forget_removed(&mut self, id: &str, deployment: &PipelineDeployment) {
        let kept: BTreeSet<&DatasetName> = deployment
            .members
            .iter()
            .filter(|member| member.kind != StoredKind::TemporaryView)
            .map(|member| &member.ident)
            .collect();
        let mut removed = BTreeSet::new();
        if let Some(refreshed) = self.refreshed.get_mut(id) {
            refreshed.retain(|member, _| {
                let stays = kept.contains(member);
                if !stays {
                    removed.insert(member.clone());
                }
                stays
            });
        }
        // An open run may refresh a member it has not recorded yet.
        let previous = self.deployments.get(id).into_iter().flatten();
        removed.extend(
            previous
                .flat_map(|(_, old)| old.members.iter())
                .filter(|member| !kept.contains(&member.ident))
                .map(|member| member.ident.clone()),
        );
        if let Some(defs) = self.refreshed_defs.get_mut(id) {
            defs.retain(|member, _| kept.contains(member));
        }
        if let Some(members) = self.out_of_step.get_mut(id) {
            members.retain(|member| kept.contains(member));
        }
        let at = self.removed_at.entry(id.to_owned()).or_default();
        for member in removed {
            at.insert(member, deployment.version);
        }
    }

    /// Every condition of a deploy, before anything changes.
    fn check(&self, write: &DeployWrite) -> Result<(), DeployRefused> {
        let deployment = &write.deployment;
        let id = &deployment.pipeline_id;
        let row = self.rows.get(id);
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
                version: self.rows.get(other).map(|row| row.current_version),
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
fn contains(outer: &str, inner: &str) -> bool {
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
