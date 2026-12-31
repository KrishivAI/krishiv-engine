// SPDX-License-Identifier: Apache-2.0
//! One pipeline of the catalog as a value: what a durable catalog writes when the pipeline changes and reads when the
//! server starts (design `0.4-C0-durable-pipeline-catalog.md` §2).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use super::super::DatasetName;
use super::super::record::{DefFp, PipelineDeployment};
use super::super::run_record::RunRecord;
use super::{PipelineCatalog, PipelineRow, StorageMapping};

/// Everything the catalog knows of one pipeline, except which runs were asked to stop: a run does not outlive its
/// process, so that is over when the catalog is read again.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PipelineImage {
    pub(crate) id: String,
    pub(crate) row: PipelineRow,
    /// The explicit name of a pipeline keyed by one.
    pub(crate) name: Option<String>,
    /// The display name of a storage-keyed pipeline.
    pub(crate) alias: Option<String>,
    /// The id in the marker of an adopted location. The location itself is `row.storage`.
    pub(crate) adopted_marker: Option<String>,
    /// The datasets the pipeline owns.
    pub(crate) members: BTreeSet<DatasetName>,
    pub(crate) deployments: BTreeMap<u64, Arc<PipelineDeployment>>,
    /// Oldest first, in the order they were accepted.
    pub(crate) runs: Vec<RunRecord>,
    pub(crate) refreshed: BTreeMap<DatasetName, u64>,
    pub(crate) refreshed_defs: BTreeMap<DatasetName, DefFp>,
    pub(crate) epoch: Option<u64>,
    pub(crate) out_of_step: BTreeSet<DatasetName>,
    pub(crate) removed_at: BTreeMap<DatasetName, u64>,
    /// Oldest first.
    pub(crate) unchanged_deploys: VecDeque<(String, u64)>,
}

/// What two pipelines of one catalog both claim. The text never quotes the claim.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ImageConflict {
    pub(crate) what: &'static str,
    pub(crate) pipeline_ids: [String; 2],
}

impl PipelineCatalog {
    /// The pipeline `id` as it is now.
    pub(crate) fn image(&self, id: &str) -> Option<PipelineImage> {
        let row = self.rows.get(id)?.clone();
        let mapping = row.storage.as_ref().and_then(|uri| self.storage.get(uri));
        Some(PipelineImage {
            id: id.to_owned(),
            name: self.name_of(id).map(str::to_owned),
            alias: self.alias_of(id).map(str::to_owned),
            adopted_marker: mapping.and_then(|mapping| mapping.adopted_marker.clone()),
            members: self
                .owners
                .iter()
                .filter(|(_, owner)| *owner == id)
                .map(|(member, _)| member.clone())
                .collect(),
            deployments: of(&self.deployments, id),
            runs: of(&self.runs, id),
            refreshed: of(&self.refreshed, id),
            refreshed_defs: of(&self.refreshed_defs, id),
            epoch: self.epochs.get(id).copied(),
            out_of_step: of(&self.out_of_step, id),
            removed_at: of(&self.removed_at, id),
            unchanged_deploys: of(&self.unchanged_deploys, id),
            row,
        })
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
        let PipelineImage {
            id,
            row,
            name,
            alias,
            adopted_marker,
            members,
            deployments,
            runs,
            refreshed,
            refreshed_defs,
            epoch,
            out_of_step,
            removed_at,
            unchanged_deploys,
        } = image;
        let conflict = |what, other: &str| {
            Err(ImageConflict {
                what,
                pipeline_ids: [other.to_owned(), id.clone()],
            })
        };
        if self.rows.contains_key(&id) {
            return conflict("id", &id);
        }
        if let Some(uri) = &row.storage {
            if let Some(other) = self.storage_conflict(uri) {
                return conflict("storage location", other);
            }
            self.storage.insert(
                uri.clone(),
                StorageMapping {
                    pipeline_id: id.clone(),
                    adopted_marker,
                },
            );
        }
        if let Some(name) = name
            && let Some(other) = self.names.insert(name, id.clone())
        {
            return conflict("name", &other);
        }
        if let Some(alias) = alias
            && let Some(other) = self.aliases.insert(alias, id.clone())
        {
            return conflict("display name", &other);
        }
        for member in members {
            if let Some(other) = self.owners.insert(member, id.clone()) {
                return conflict("dataset", &other);
            }
        }
        put(&mut self.deployments, &id, deployments);
        put(&mut self.runs, &id, runs);
        put(&mut self.refreshed, &id, refreshed);
        put(&mut self.refreshed_defs, &id, refreshed_defs);
        put(&mut self.out_of_step, &id, out_of_step);
        put(&mut self.removed_at, &id, removed_at);
        put(&mut self.unchanged_deploys, &id, unchanged_deploys);
        if let Some(epoch) = epoch {
            self.epochs.insert(id.clone(), epoch);
        }
        self.rows.insert(id, row);
        Ok(())
    }
}

/// The value of `id`, or an empty one: the maps leave a pipeline out that has nothing to record.
fn of<T: Clone + Default>(map: &BTreeMap<String, T>, id: &str) -> T {
    map.get(id).cloned().unwrap_or_default()
}

/// Records `value` for `id` unless it is empty.
fn put<T: Default + PartialEq>(map: &mut BTreeMap<String, T>, id: &str, value: T) {
    if value != T::default() {
        map.insert(id.to_owned(), value);
    }
}
