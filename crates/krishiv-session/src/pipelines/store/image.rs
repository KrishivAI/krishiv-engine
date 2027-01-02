// SPDX-License-Identifier: Apache-2.0
//! One pipeline of the catalog as a value: what a durable catalog writes when the pipeline changes and reads when the
//! server starts (design `0.4-C0-durable-pipeline-catalog.md` §2).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use super::super::DatasetName;
use super::super::record::{DefFp, PipelineDeployment, StoredKind};
use super::super::run_record::RunRecord;
use super::{DeployNames, PipelineCatalog, PipelineRow, PipelineState};

/// Everything the catalog knows of one pipeline, except which runs were asked to stop: a run does not outlive its
/// process, so that is over when the catalog is read again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PipelineImage {
    pub(crate) id: String,
    pub(crate) row: PipelineRow,
    /// The explicit name of a pipeline keyed by one.
    pub(crate) name: Option<String>,
    /// The display names of a storage-keyed pipeline. Each finds it; the first in order is the one it is shown under.
    pub(crate) aliases: BTreeSet<String>,
    /// The id in the marker of an adopted location. The location itself is `row.storage`.
    pub(crate) adopted_marker: Option<String>,
    /// The datasets the pipeline owns.
    pub(crate) members: BTreeSet<DatasetName>,
    pub(crate) deployments: BTreeMap<u64, Arc<PipelineDeployment>>,
    /// Oldest first, in the order they were accepted.
    pub(crate) runs: Vec<RunRecord>,
    /// The version each member was last refreshed under.
    pub(crate) refreshed: BTreeMap<DatasetName, u64>,
    /// The definition each member was last refreshed with. A view outside the pipeline can change it without a new
    /// version.
    pub(crate) refreshed_defs: BTreeMap<DatasetName, DefFp>,
    /// The last epoch the pipeline committed. Kept apart from `runs`, whose old entries are dropped.
    pub(crate) epoch: Option<u64>,
    /// The members refreshed since the last epoch, also by runs no longer in `runs`.
    pub(crate) out_of_step: BTreeSet<DatasetName>,
    /// The last version that removed each member a deploy took out: a run of an older version that is still open
    /// records no refresh of it.
    pub(crate) removed_at: BTreeMap<DatasetName, u64>,
    /// The names of deploys that changed nothing, with the version each returned, oldest first.
    pub(crate) unchanged_deploys: VecDeque<(DeployNames, u64)>,
    /// The request ids of runs the history dropped, and of starts that got no run and whose version is no longer
    /// kept, oldest first: such a request starts nothing.
    pub(crate) dropped_requests: VecDeque<String>,
    /// How many ids `dropped_requests` gave up, the oldest first. Never goes back: a caller that sends a start again
    /// compares it with what it was at the first send.
    pub(crate) forgotten_requests: u64,
    /// The ids among the forgotten ones that a kept version or unchanged deploy still names: refused like the dropped
    /// ones, and not counted again when that goes too.
    pub(crate) forgotten_but_named: BTreeSet<String>,
}

/// What two pipelines of one catalog both claim. The text never quotes the claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ImageConflict {
    pub(crate) what: &'static str,
    pub(crate) pipeline_ids: [String; 2],
}

impl PipelineImage {
    /// A pipeline before its first deployment is recorded.
    pub(super) fn first(
        deployment: &PipelineDeployment,
        storage: Option<String>,
        adopted_marker: Option<String>,
    ) -> Self {
        Self {
            id: deployment.pipeline_id.clone(),
            row: PipelineRow {
                current_version: deployment.version,
                created_at: deployment.deployed_at,
                owner: deployment.owner.clone(),
                state: PipelineState::default(),
                awaiting_owner: None,
                storage,
                carried_decisions: BTreeMap::new(),
                untag_pending: BTreeSet::new(),
            },
            name: None,
            aliases: BTreeSet::new(),
            adopted_marker,
            members: BTreeSet::new(),
            deployments: BTreeMap::new(),
            runs: Vec::new(),
            refreshed: BTreeMap::new(),
            refreshed_defs: BTreeMap::new(),
            epoch: None,
            out_of_step: BTreeSet::new(),
            removed_at: BTreeMap::new(),
            unchanged_deploys: VecDeque::new(),
            dropped_requests: VecDeque::new(),
            forgotten_requests: 0,
            forgotten_but_named: BTreeSet::new(),
        }
    }

    /// The request ids that a kept version or a remembered unchanged deploy names.
    pub(super) fn named_requests(&self) -> BTreeSet<&str> {
        let made = self.deployments.values().map(|made| &made.writer);
        let unchanged = self.unchanged_deploys.iter();
        made.chain(unchanged.map(|(names, _)| &names.writer))
            .filter_map(|writer| Some(writer.as_ref()?.request_id.as_str()))
            .collect()
    }

    /// Whether a deploy after `version` took `member` out: one of that name is a new member.
    pub(super) fn removed_since(&self, member: &DatasetName, version: u64) -> bool {
        self.removed_at.get(member).is_some_and(|at| *at > version)
    }

    /// Whether the dataset `member` of `version` is still one of the pipeline's.
    pub(super) fn still_has(&self, member: &DatasetName, version: u64) -> bool {
        let current = self.deployments.get(&self.row.current_version);
        let mut members = current.into_iter().flat_map(|current| &current.members);
        members.any(|now| now.ident == *member && now.kind != StoredKind::TemporaryView)
            && !self.removed_since(member, version)
    }

    /// Drops the refresh state of the members `deployment` no longer has (a temporary view has
    /// none): a member added again is a new one, refreshed from the start.
    pub(super) fn forget_removed(&mut self, deployment: &PipelineDeployment) {
        let kept: BTreeSet<&DatasetName> = deployment
            .members
            .iter()
            .filter(|member| member.kind != StoredKind::TemporaryView)
            .map(|member| &member.ident)
            .collect();
        // An open run may refresh a member it has not recorded yet.
        let previous = self
            .deployments
            .values()
            .flat_map(|old| old.members.iter().map(|member| &member.ident));
        for member in self.refreshed.keys().chain(previous) {
            if !kept.contains(member) {
                self.removed_at.insert(member.clone(), deployment.version);
            }
        }
        self.refreshed.retain(|member, _| kept.contains(member));
        self.refreshed_defs
            .retain(|member, _| kept.contains(member));
        self.out_of_step.retain(|member| kept.contains(member));
    }
}

impl PipelineCatalog {
    /// The pipeline `id` as it is now.
    #[cfg(test)]
    pub(crate) fn image(&self, id: &str) -> Option<PipelineImage> {
        self.pipeline(id).cloned()
    }

    /// The pipelines that a change of a clone of `old` touched.
    pub(crate) fn changed_since(&self, old: &Self) -> Vec<Arc<PipelineImage>> {
        self.pipelines
            .iter()
            .filter(|(id, now)| {
                old.pipelines
                    .get(*id)
                    .is_none_or(|before| !Arc::ptr_eq(before, now))
            })
            .map(|(_, now)| Arc::clone(now))
            .collect()
    }

    /// The catalog that holds exactly `images`. Its count of taken locations starts again: it only guards a deploy
    /// inside one process.
    ///
    /// # Errors
    /// The first claim that two pipelines share, which no sequence of deploys can make.
    pub(crate) fn from_images(
        images: impl IntoIterator<Item = PipelineImage>,
    ) -> Result<Self, ImageConflict> {
        let mut catalog = Self::default();
        for image in images {
            catalog.add_image(image)?;
        }
        Ok(catalog)
    }

    fn add_image(&mut self, image: PipelineImage) -> Result<(), ImageConflict> {
        let id = &image.id;
        let conflict = |what, other: &str| {
            Err(ImageConflict {
                what,
                pipeline_ids: [other.to_owned(), id.clone()],
            })
        };
        if self.pipelines.contains_key(id) {
            return conflict("id", id);
        }
        if let Some(uri) = &image.row.storage {
            if let Some(other) = self.storage_conflict(uri) {
                return conflict("storage location", other);
            }
            self.storage.insert(uri.clone(), id.clone());
        }
        if let Some(name) = &image.name
            && let Some(other) = self.names.insert(name.clone(), id.clone())
        {
            return conflict("name", &other);
        }
        for alias in &image.aliases {
            if let Some(other) = self.aliases.insert(alias.clone(), id.clone()) {
                return conflict("display name", &other);
            }
        }
        for member in &image.members {
            if let Some(other) = self.owners.insert(member.clone(), id.clone()) {
                return conflict("dataset", &other);
            }
        }
        self.pipelines.insert(id.clone(), Arc::new(image));
        Ok(())
    }
}
