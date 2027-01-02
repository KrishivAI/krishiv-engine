// SPDX-License-Identifier: Apache-2.0
//! Where a pipeline's materialized view keeps what its incremental refreshes record (design
//! `0.4-ivm-refresh-core-interface.md` §11).
//!
//! The refresh itself is the one of `mv`, which works on an [`MvEntry`]. A view of a pipeline has none in the view
//! store: [`MemberHome`] builds one from the deployment for each refresh and keeps its table id and state in the
//! pipeline catalog. The saved state of its operators lies in the pipeline's storage and never below the view's
//! Iceberg table, whose orphan cleanup would delete it.
//!
//! [`IncrementalRefresher`] refreshes every member it can keep state for that way and leaves the others to
//! [`super::refresh`], which computes them again in full. A member that an earlier member of the same run feeds reads
//! it at the snapshot that refresh committed.

use std::path::PathBuf;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::mv_table::{MvSink, MvTarget, TableVersion};
use krishiv_plan::ivm::reason::RefreshReason;

use super::diff::quoted;
use super::record::{
    Member, OwnerKind, PipelineDeployment, StoredDefinition, StoredFormat, StoredKind,
};
use super::refresh::{self, Prepared, checked_analysis, mark_id, pins};
use super::run::{MemberRefresh, RefreshJob, RefreshKind, Refresher};
use super::store::member_states::MemberState;
use crate::Session;
use crate::mv::home::{EntryQuery, MvHome};
use crate::mv::store::{
    ENTRY_FORMAT_VERSION, MvDefinition, MvEntry, MvFormat, MvOwner, MvState, MvStorage, StoredMv,
};
use crate::mv::{NO_SOURCE_CHANGE, Ran, RefreshMode, STATE_DIR};
use crate::store::InMemoryCatalogStore;

/// The reason of a member that this refresher can only compute again in full.
const FULL_ONLY: &str = "full_recompute_only";

/// Refreshes a pipeline's views from the changes of their sources where it can.
pub(super) struct IncrementalRefresher;

impl Refresher for IncrementalRefresher {
    fn effective(
        &self,
        member: &Member,
        planned: RefreshKind,
    ) -> (RefreshKind, Option<&'static str>) {
        match planned {
            RefreshKind::Incremental if query_with_state(member).is_none() => {
                (RefreshKind::Full, Some(FULL_ONLY))
            }
            other => (other, None),
        }
    }

    fn before_run(&self, session: &Session, pipeline_id: &str, storage: Option<&str>) {
        delete_removed_roots(&session.state.runtime.catalog_store, pipeline_id, storage);
    }

    fn refresh<'a>(
        &'a self,
        job: RefreshJob<'a>,
    ) -> BoxFuture<'a, Result<MemberRefresh, KrishivError>> {
        Box::pin(refresh_from_changes(job))
    }
}

async fn refresh_from_changes(job: RefreshJob<'_>) -> Result<MemberRefresh, KrishivError> {
    let started_us = crate::system::now_ms().saturating_mul(1_000);
    let prepared = Prepared::new(&job).await?;
    let (deployment, member) = (job.deployment, job.member);
    let catalog = &*job.session.state.runtime.catalog_store;
    let Some(home) = MemberHome::new(catalog, deployment, member, job.storage) else {
        // First, so that a crash after the commit leaves no state that is not that of the rows in the table.
        give_up_state(catalog, deployment, member)?;
        let mut done = refresh::refresh(&job, &prepared).await?;
        if job.kind == RefreshKind::Incremental {
            done.reasons.push(FULL_ONLY.to_owned());
        }
        return Ok(done);
    };
    let df = prepared.declared_frame().await?;
    let session = &prepared.session;
    let analysis = checked_analysis(session, &df).await?;
    let target = session.declared_mv_sink(&member.ident).await?;
    let mut stored = home.load();
    if stored.entry.table_id.as_ref() != Some(&target.table_id) {
        // Its commit, if it made one, is not in this table. The recorded version stays: that the table does not have
        // it is why the view is computed again. The folder is remembered, so that the cleanup finds it.
        stored.entry.state.abandon_pending(started_us);
    }
    let pins = pins(job.upstream, prepared.case_sensitive);
    let query = EntryQuery::of_member(df, analysis, started_us, &pins);
    let mode = match job.kind {
        RefreshKind::Full => RefreshMode::Full,
        RefreshKind::Initial | RefreshKind::Incremental => RefreshMode::Auto,
    };
    let table_uuid = target.table_id.clone();
    let home = OpenMember {
        home,
        session,
        target,
    };
    let (ran, committed) = session.refresh_member(&home, stored, query, mode).await?;
    let (kind, reasons) = outcome(job.kind, &ran);
    let version = committed.map(|snapshot| TableVersion::Iceberg {
        table_uuid,
        ref_name: "main".to_owned(),
        snapshot_id: Some(snapshot),
    });
    let refresh_id = crate::session::job_uuid();
    tracing::info!(
        target: "krishiv::pipelines",
        run = %job.run.run_id,
        dataset = %quoted(&member.ident),
        refresh = %refresh_id,
        ?kind,
        ?reasons,
        ?version,
        "refreshed a pipeline dataset"
    );
    Ok(MemberRefresh {
        refresh_id,
        kind,
        reasons,
        version,
    })
}

/// The kind a run records for a refresh it planned as `planned` and that ran as `ran`, and the reasons to add to the
/// run's own.
fn outcome(planned: RefreshKind, ran: &Ran) -> (RefreshKind, Vec<String>) {
    match ran {
        Ran::Nothing => (RefreshKind::Incremental, vec![NO_SOURCE_CHANGE.to_owned()]),
        Ran::Incremental => (RefreshKind::Incremental, Vec::new()),
        Ran::Full(reasons) => {
            let kind = match planned {
                RefreshKind::Incremental => RefreshKind::Full,
                other => other,
            };
            let said = |reason: &&RefreshReason| match planned {
                // The kind says it, or the run's own reason.
                RefreshKind::Initial => **reason == RefreshReason::InitialRefresh,
                RefreshKind::Full => **reason == RefreshReason::FullRequested,
                RefreshKind::Incremental => false,
            };
            let reasons = reasons.iter().filter(|reason| !said(reason));
            (kind, reasons.map(ToString::to_string).collect())
        }
    }
}

/// Deletes the saved state of the members that deploys removed from `pipeline_id`. What cannot be deleted now is
/// tried again by the next run.
fn delete_removed_roots(catalog: &InMemoryCatalogStore, pipeline_id: &str, storage: Option<&str>) {
    let mut roots = catalog.pipelines(|catalog| catalog.removed_roots(pipeline_id).to_vec());
    roots.retain(|(member, query_id)| {
        // Only ever a folder this module named; without a local storage it named none.
        let folder = uuid::Uuid::try_parse(query_id)
            .ok()
            .and_then(|_| member_folder(storage?, pipeline_id, member));
        let Some(folder) = folder else {
            return true;
        };
        match std::fs::remove_dir_all(folder.join(query_id)) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                tracing::warn!(target: "krishiv::pipelines", dataset = %quoted(member), error = %e,
                    "the saved state of a removed pipeline dataset was not deleted");
                false
            }
            _ => {
                // Only when it is empty now.
                let _ = std::fs::remove_dir(&folder);
                true
            }
        }
    });
    if !roots.is_empty() {
        catalog.change_pipelines(|catalog| catalog.forget_removed_roots(pipeline_id, &roots));
    }
}

/// The folder of `member`'s saved state; `None` when `storage` is no local folder.
fn member_folder(storage: &str, pipeline_id: &str, member: &[String]) -> Option<PathBuf> {
    let root = url::Url::parse(storage)
        .ok()
        .filter(|url| url.scheme() == "file")?
        .to_file_path()
        .ok()?;
    Some(root.join(STATE_DIR).join(mark_id(pipeline_id, member)))
}

/// Forgets what `member`'s incremental refreshes recorded, for a refresh that does not go on from it.
///
/// # Errors
/// Another run recorded the member since.
fn give_up_state(
    catalog: &InMemoryCatalogStore,
    deployment: &PipelineDeployment,
    member: &Member,
) -> Result<(), KrishivError> {
    let (pipeline, ident) = (&deployment.pipeline_id, &member.ident);
    let Some(mut found) =
        catalog.pipelines(|catalog| catalog.member_state(pipeline, ident).cloned())
    else {
        return Ok(());
    };
    let state = &mut found.member.state;
    if state.root.is_none() && state.pending_root.is_none() {
        return Ok(());
    }
    state.abandon_roots(crate::system::now_ms().saturating_mul(1_000));
    // Not skipped as unchanged: what this refresh read is not recorded.
    state.source_versions.clear();
    state.source_reads.clear();
    record(
        catalog,
        deployment,
        member,
        Some(found.revision),
        found.member,
    )
    .map(|_| ())
}

fn record(
    catalog: &InMemoryCatalogStore,
    deployment: &PipelineDeployment,
    member: &Member,
    expected: Option<u64>,
    state: MemberState,
) -> Result<u64, KrishivError> {
    catalog
        .change_pipelines(|catalog| {
            catalog.replace_member_state(
                &deployment.pipeline_id,
                &member.ident,
                deployment.version,
                expected,
                state,
            )
        })
        .ok_or_else(|| {
            InternalError {
                message: format!(
                    "{} changed in its pipeline during its refresh",
                    quoted(&member.ident)
                ),
            }
            .into()
        })
}

/// A member's home with its table open.
struct OpenMember<'a> {
    home: MemberHome<'a>,
    session: &'a Session,
    target: MvTarget,
}

impl MvHome for OpenMember<'_> {
    fn save(&self, entry: MvEntry, revision: u64) -> Result<u64, KrishivError> {
        self.home.save(entry, revision)
    }

    fn table(&self) -> Result<Arc<dyn MvSink>, KrishivError> {
        Ok(Arc::clone(&self.target.sink))
    }

    /// The deploy made the table, so only its id is left to record. Its columns are checked by the commit.
    fn writable<'a>(
        &'a self,
        entry: &'a mut MvEntry,
        revision: u64,
        _schema: &'a SchemaRef,
    ) -> BoxFuture<'a, Result<u64, KrishivError>> {
        Box::pin(async move {
            if entry.table_id.as_ref() == Some(&self.target.table_id) {
                return Ok(revision);
            }
            entry.table_id = Some(self.target.table_id.clone());
            self.home.save(entry.clone(), revision)
        })
    }

    fn root_folder(&self, query_id: &str) -> Option<PathBuf> {
        Some(self.home.root_folder(query_id))
    }

    fn changed(&self) {
        let name = self.home.member.ident.join(".");
        self.session.state.cache.invalidate_table(&name);
    }
}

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
        let folder = member_folder(storage, &deployment.pipeline_id, &member.ident)?;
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
        record(self.catalog, self.deployment, self.member, expected, state)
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
