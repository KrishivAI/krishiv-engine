// SPDX-License-Identifier: Apache-2.0
//! Where a materialized view lives, for the one refresh path of `mv` (design
//! `0.4-ivm-refresh-core-interface.md` §11.1): who keeps its entry, which table holds its rows, and where its
//! saved state lies.
//!
//! A view made by `CREATE MATERIALIZED VIEW` has a [`StoreHome`]: the view store, a Delta table and a folder in it.
//! A view of a pipeline has a home of its own in `pipelines`, over the pipeline catalog and an Iceberg table. What a
//! refresh decides, and in which order it saves and commits, is the same for both and knows neither.

#[cfg(feature = "streaming-state")]
use std::path::PathBuf;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_connectors_delta::commit::RetryLimits;
use krishiv_connectors_delta::mv::MvWriter;
use krishiv_exec::mv_table::{MvSink, OwnCommit, SinkMark, TableVersion};
use krishiv_plan::ivm::reason::RefreshReasons;

use super::choose::asked;
use super::data_time::Before;
use super::refresh::{RETENTION, Refreshed, SINK, internal, quoted};
use super::refresher::{Ran, RefreshMode};
use super::store::{MvEntry, MvFormat, MvStorage, PlanError, RefreshCost, StoredMv};
use crate::catalog::declared_pins::Pins;
use crate::dataframe::{Analysis, DataFrame};
use crate::session::{QueryEnv, Session};

/// The branch of an Iceberg table that a view's rows are on.
const MAIN: &str = "main";

/// The home of one view, for one refresh.
pub(crate) trait MvHome: Send + Sync {
    /// Records `entry`, loaded or saved at `revision`, and returns the new revision.
    ///
    /// # Errors
    /// Another refresh recorded the view since, or it is gone.
    fn save(&self, entry: MvEntry, revision: u64) -> Result<u64, KrishivError>;

    /// The view's table. Every call of the table reads its newest version, so one serves a whole refresh.
    ///
    /// # Errors
    /// A table that cannot be opened.
    fn table(&self) -> Result<Arc<dyn MvSink>, KrishivError>;

    /// Makes sure that the view has a table with the columns of `schema` and that `entry` names it, and returns the
    /// entry's revision. To be called before a full refresh begins to write.
    ///
    /// # Errors
    /// A table that cannot be created, and those of [`Self::save`].
    fn writable<'a>(
        &'a self,
        entry: &'a mut MvEntry,
        revision: u64,
        schema: &'a SchemaRef,
    ) -> BoxFuture<'a, Result<u64, KrishivError>>;

    /// The folder of the saved state that the query `query_id` writes; `None` outside the local file system.
    #[cfg(feature = "streaming-state")]
    fn root_folder(&self, query_id: &str) -> Option<PathBuf>;

    /// Drops what the caches hold of the view's table. To be called right after a commit, also one that may have
    /// failed.
    fn changed(&self);
}

/// The query of a view, analyzed for one refresh.
pub(crate) struct EntryQuery<'a> {
    pub(super) df: DataFrame,
    pub(super) analysis: Arc<Analysis>,
    /// Taken before the analysis, so the view's data time is never newer than its rows.
    pub(super) before: Before,
    /// The snapshots to read the sources at that the same pipeline run refreshed.
    pub(super) pins: &'a Pins,
}

impl<'a> EntryQuery<'a> {
    /// The query of a pipeline's view. `started_us` is a time before its analysis.
    #[cfg_attr(
        not(feature = "streaming-state"),
        expect(
            dead_code,
            reason = "only a build that keeps state refreshes a pipeline's view here"
        )
    )]
    pub(crate) fn of_member(
        df: DataFrame,
        analysis: Arc<Analysis>,
        started_us: i64,
        pins: &'a Pins,
    ) -> Self {
        Self {
            df,
            analysis,
            // The views whose data time a source could hand on are in the view store, over Delta tables.
            before: Before::new(started_us, &[]),
            pins,
        }
    }
}

/// What a refresh found out about itself. It is there too when the refresh failed.
#[derive(Debug)]
pub(super) struct Told {
    /// Why the view is recomputed; empty for a refresh from changes.
    pub(super) reasons: RefreshReasons,
    /// Why no incremental plan could be built.
    pub(super) plan_error: Option<PlanError>,
    /// What the cost rule found, when it was asked.
    pub(super) cost: Option<RefreshCost>,
}

impl Told {
    /// What is known of a refresh of `entry` before it begins.
    pub(super) fn new(entry: &MvEntry, mode: RefreshMode) -> Self {
        Self {
            reasons: RefreshReasons::new(asked(entry, mode)),
            plan_error: None,
            cost: None,
        }
    }
}

impl Session {
    /// Refreshes a pipeline's view in its own session, and returns how, with the version of its table that the refresh
    /// committed as its entry records it. The caller holds the run lock of the pipeline.
    ///
    /// # Errors
    /// Those of the view's query, of its sources and of the commit.
    #[cfg_attr(
        not(feature = "streaming-state"),
        expect(
            dead_code,
            reason = "only a build that keeps state refreshes a pipeline's view here"
        )
    )]
    pub(crate) async fn refresh_member(
        &self,
        home: &dyn MvHome,
        stored: StoredMv,
        query: EntryQuery<'_>,
        mode: RefreshMode,
    ) -> Result<(Ran, Option<i64>), KrishivError> {
        let name = quoted(&stored.entry.name);
        let mut told = Told::new(&stored.entry, mode);
        // Boxed: its future is large, and every caller's would hold it.
        let refreshed = Box::pin(self.refresh_entry(home, stored, query, mode, &mut told)).await;
        if let Some(error) = &told.plan_error {
            // A run's record has no place for it.
            tracing::warn!(target: "krishiv::mv", view = %name, class = %error.class, error = %error.message,
                "no incremental plan could be built for a pipeline's materialized view");
        }
        Ok(match refreshed? {
            Refreshed::Skipped { .. } => (Ran::Nothing, None),
            Refreshed::Committed { table_version, .. } if told.reasons.is_empty() => {
                (Ran::Incremental, Some(table_version))
            }
            Refreshed::Committed { table_version, .. } => (
                Ran::Full(told.reasons.as_slice().to_vec()),
                Some(table_version),
            ),
        })
    }
}

/// The home of a view of the view store.
pub(super) struct StoreHome<'a> {
    session: &'a Session,
    /// The view's table, as a URL.
    location: &'a str,
    /// Held for the whole refresh: the reads of a Delta table end with the environment they were opened in.
    env: Arc<QueryEnv>,
}

impl<'a> StoreHome<'a> {
    pub(super) fn new(session: &'a Session, location: &'a str, env: Arc<QueryEnv>) -> Self {
        Self {
            session,
            location,
            env,
        }
    }
}

impl MvHome for StoreHome<'_> {
    fn save(&self, entry: MvEntry, revision: u64) -> Result<u64, KrishivError> {
        self.session.save(entry, revision)
    }

    fn table(&self) -> Result<Arc<dyn MvSink>, KrishivError> {
        let source = crate::table_commands::delta_source(self.location);
        let writer = MvWriter::new(
            Arc::clone(&self.session.state.memory),
            RetryLimits::default(),
        )
        .with_retention(RETENTION);
        let table = self.env.catalog.delta.mv_table(&source)?;
        Ok(Arc::new(table.with_writer(writer)))
    }

    fn writable<'a>(
        &'a self,
        entry: &'a mut MvEntry,
        revision: u64,
        schema: &'a SchemaRef,
    ) -> BoxFuture<'a, Result<u64, KrishivError>> {
        Box::pin(
            self.session
                .view_table(entry, revision, self.location, schema),
        )
    }

    #[cfg(feature = "streaming-state")]
    fn root_folder(&self, query_id: &str) -> Option<PathBuf> {
        let table = url::Url::parse(self.location).ok()?.to_file_path().ok()?;
        Some(table.join(super::STATE_DIR).join(query_id))
    }

    fn changed(&self) {
        self.session.refresh_files();
    }
}

/// The version of a table as an entry records it: a Delta version or an Iceberg snapshot id. Two of them are the same
/// version or not; which is the newer one only [`is_newer`] may say.
///
/// # Errors
/// An internal error for a version no entry can hold.
pub(super) fn recorded_version(version: &TableVersion) -> Result<i64, KrishivError> {
    match version {
        TableVersion::Delta { version } => i64::try_from(*version)
            .map_err(|_| internal("the table version does not fit the catalog entry")),
        TableVersion::Iceberg {
            snapshot_id: Some(id),
            ..
        } => Ok(*id),
        other => Err(internal(format!(
            "a commit of a materialized view reported the version {other:?}"
        ))),
    }
}

/// [`recorded_version`] the other way: `recorded` as a version of the table `entry` names.
///
/// # Errors
/// An internal error for an entry without a table, or with a version its format does not have.
pub(super) fn table_version(entry: &MvEntry, recorded: i64) -> Result<TableVersion, KrishivError> {
    match format_of(entry) {
        MvFormat::Delta => u64::try_from(recorded)
            .map(|version| TableVersion::Delta { version })
            .map_err(|_| internal("a negative table version")),
        MvFormat::Iceberg => Ok(TableVersion::Iceberg {
            table_uuid: (entry.table_id.clone())
                .ok_or_else(|| internal("the materialized view has no table"))?,
            ref_name: MAIN.to_owned(),
            snapshot_id: Some(recorded),
        }),
    }
}

/// Whether `found`, a commit of the view that its table still holds, came after the `recorded` one.
///
/// Delta versions count up. Iceberg snapshot ids are random, but a refresh records the newest commit it made, so a
/// commit that is another one was made after that and did not get recorded.
pub(super) fn is_newer(entry: &MvEntry, found: i64, recorded: Option<i64>) -> bool {
    recorded.is_none_or(|recorded| match format_of(entry) {
        MvFormat::Delta => found > recorded,
        MvFormat::Iceberg => found != recorded,
    })
}

fn format_of(entry: &MvEntry) -> MvFormat {
    let MvStorage::Lake { format, .. } = &entry.storage;
    *format
}

/// The newest commit that the query `query_id` made in `table`.
///
/// # Errors
/// The table cannot be read.
pub(super) async fn newest(
    table: &dyn MvSink,
    query_id: &str,
) -> Result<Option<OwnCommit>, KrishivError> {
    let mark = SinkMark::new(query_id.to_owned(), SINK.to_owned())?;
    table.newest_own_commit(&mark).await
}

#[cfg(test)]
mod tests;
