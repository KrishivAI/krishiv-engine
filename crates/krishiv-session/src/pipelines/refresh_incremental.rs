// SPDX-License-Identifier: Apache-2.0
//! Where a pipeline's materialized view keeps what its incremental refreshes record (design
//! `0.4-ivm-refresh-core-interface.md` §11).
//!
//! The refresh itself is the one of `mv`, which works on an [`MvEntry`]. A view of a pipeline has none in the view
//! store: [`MemberHome`] builds one from the deployment for each refresh and keeps its table id and state in the
//! pipeline catalog. The saved state of its operators lies in the pipeline's storage and never below the view's
//! Iceberg table, whose orphan cleanup would delete it.

use std::path::PathBuf;

use krishiv_common::error::{InternalError, KrishivError};

use super::diff::quoted;
use super::record::{
    Member, OwnerKind, PipelineDeployment, StoredDefinition, StoredFormat, StoredKind,
};
use super::refresh::mark_id;
use super::store::member_states::MemberState;
use crate::mv::STATE_DIR;
use crate::mv::store::{
    ENTRY_FORMAT_VERSION, MvDefinition, MvEntry, MvFormat, MvOwner, MvState, MvStorage, StoredMv,
};
use crate::store::InMemoryCatalogStore;

/// The revision of an entry whose member has no recorded state: the catalog's own start at 1.
const NOT_RECORDED: u64 = 0;

/// The entry and the state folder of one member of a deployment.
pub(super) struct MemberHome<'a> {
    catalog: &'a InMemoryCatalogStore,
    deployment: &'a PipelineDeployment,
    member: &'a Member,
    /// The query's text.
    query: &'a str,
    /// The pipeline's storage, in its canonical form.
    storage: &'a str,
    /// The member's own folder in that storage.
    folder: PathBuf,
}

impl<'a> MemberHome<'a> {
    /// `None` for a member that cannot keep state: its query is not SQL text, its table is not Iceberg, or the
    /// pipeline's storage is no local folder.
    pub(super) fn new(
        catalog: &'a InMemoryCatalogStore,
        deployment: &'a PipelineDeployment,
        member: &'a Member,
        storage: Option<&'a str>,
    ) -> Option<Self> {
        let query = query_with_state(member)?;
        let storage = storage?;
        let folder = url::Url::parse(storage)
            .ok()
            .filter(|url| url.scheme() == "file")?
            .to_file_path()
            .ok()?
            .join(STATE_DIR)
            .join(mark_id(&deployment.pipeline_id, &member.ident));
        Some(Self {
            catalog,
            deployment,
            member,
            query,
            storage,
            folder,
        })
    }

    /// The folder of the saved state that the query `query_id` writes.
    pub(super) fn root_folder(&self, query_id: &str) -> PathBuf {
        self.folder.join(query_id)
    }

    /// The member as an entry of a view, with what its last refresh recorded.
    pub(super) fn load(&self) -> StoredMv {
        let found = self.catalog.pipelines(|catalog| {
            catalog
                .member_state(&self.deployment.pipeline_id, &self.member.ident)
                .cloned()
        });
        let (MemberState { table_id, state }, revision) = match found {
            Some(stored) => (stored.member, stored.revision),
            None => (MemberState::default(), NOT_RECORDED),
        };
        StoredMv {
            entry: self.entry(table_id, state),
            revision,
        }
    }

    fn entry(&self, table_id: Option<String>, state: MvState) -> MvEntry {
        let (deployment, member) = (self.deployment, self.member);
        MvEntry {
            entry_format_version: ENTRY_FORMAT_VERSION,
            id: mark_id(&deployment.pipeline_id, &member.ident),
            name: member.ident.clone(),
            owner: MvOwner {
                name: deployment.owner.name.clone(),
                tenant: deployment.owner.tenant.clone(),
                service: deployment.owner.kind == OwnerKind::Service,
            },
            definition: MvDefinition {
                query: self.query.to_owned(),
                // Where its names resolve is the deployment's analysis, not the entry.
                current_catalog: String::new(),
                current_namespace: Vec::new(),
                primary_key: member.primary_key.clone(),
                every: None,
                incremental: "AUTO".to_owned(),
            },
            storage: MvStorage::Lake {
                format: MvFormat::Iceberg,
                location: self.storage.to_owned(),
                table_ident: Some(quoted(&member.ident)),
            },
            table_id,
            state,
        }
    }

    /// Records the table id and the state of `entry`, loaded or saved at `revision`, and returns the new revision.
    ///
    /// # Errors
    /// Another run recorded the member since, or a deploy removed it.
    pub(super) fn save(&self, entry: MvEntry, revision: u64) -> Result<u64, KrishivError> {
        let state = MemberState {
            table_id: entry.table_id,
            state: entry.state,
        };
        let expected = (revision != NOT_RECORDED).then_some(revision);
        self.catalog
            .change_pipelines(|catalog| {
                catalog.replace_member_state(
                    &self.deployment.pipeline_id,
                    &self.member.ident,
                    self.deployment.version,
                    expected,
                    state,
                )
            })
            .ok_or_else(|| {
                InternalError {
                    message: format!(
                        "{} changed in its pipeline during its refresh",
                        quoted(&self.member.ident)
                    ),
                }
                .into()
            })
    }
}

/// The query of `member` when saved state can be kept for it, as far as the member alone tells.
pub(super) fn query_with_state(member: &Member) -> Option<&str> {
    match &member.source {
        Some(StoredDefinition::Sql(query))
            if member.kind == StoredKind::MaterializedView
                && member.format == Some(StoredFormat::Iceberg) =>
        {
            Some(query)
        }
        _ => None,
    }
}

#[cfg(test)]
#[path = "refresh_incremental_tests.rs"]
mod tests;
