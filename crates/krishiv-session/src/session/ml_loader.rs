// SPDX-License-Identifier: Apache-2.0
//! What the ML data loader reads a frame with (ADR 0081): the frame analyzed as the current user,
//! its files as listed now, and a reader that runs its physical plan over one row group at a time.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::loader::{
    LoaderUnit, PlanUnitReader, QueryContexts, UnitReader, check_query, count_units, list_units,
    loader_settings,
};
use krishiv_exec::physical::{PhysNode, ScanId, SplitFileRef};
use krishiv_exec::planner::{FileTable, PhysicalPlan};
use krishiv_exec::{ExecConfig, Executor, QueryContext, QueryId, WorkloadClass};
use krishiv_io::{IoContext, MetadataPins};
use krishiv_plan::analyzer::AnalyzedPlan;
use object_store::path::Path;

use super::Session;
use crate::dataframe::DataFrame;

/// A frame opened for the ML data loader: analyzed, planned, its files listed.
///
/// Every unit is read by a query of its own, with `krishiv.deterministicOrder` set, under the
/// session's memory pool. These queries do not wait for admission: the loader bounds them itself.
pub struct LoaderFrame {
    analyzed: Arc<AnalyzedPlan>,
    schema: SchemaRef,
    table: Arc<FileTable>,
    files: Vec<SplitFileRef>,
    io: IoContext,
    reader: Arc<PlanUnitReader>,
    executor: Arc<dyn Executor>,
    pool: Arc<dyn krishiv_memory::MemoryPool>,
    settings: BTreeMap<String, String>,
    session: Session,
    // The plan's scans find the footers as long as these are held.
    _footers: Arc<[Arc<MetadataPins>]>,
}

impl fmt::Debug for LoaderFrame {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoaderFrame")
            .field("files", &self.files.len())
            .finish_non_exhaustive()
    }
}

impl LoaderFrame {
    /// The frame's analyzed query, as the current user reads it.
    #[must_use]
    pub fn analyzed(&self) -> &Arc<AnalyzedPlan> {
        &self.analyzed
    }

    /// The Arrow schema of the rows the query gives. A fixed-size vector shows its length only
    /// here: the Spark type of the column is a plain array.
    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The files the query reads, as listed when the frame was opened.
    #[must_use]
    pub fn files(&self) -> &[SplitFileRef] {
        &self.files
    }

    /// Reads one unit: the query's rows over it, in file order.
    #[must_use]
    pub fn reader(&self) -> Arc<dyn UnitReader> {
        Arc::clone(&self.reader) as Arc<dyn UnitReader>
    }

    /// The executor the loader's tasks run on.
    #[must_use]
    pub fn executor(&self) -> Arc<dyn Executor> {
        Arc::clone(&self.executor)
    }

    /// The pool the loader's buffers are reserved in.
    #[must_use]
    pub fn pool(&self) -> Arc<dyn krishiv_memory::MemoryPool> {
        Arc::clone(&self.pool)
    }

    /// The engine settings the query's expressions are evaluated with.
    #[must_use]
    pub fn settings(&self) -> &BTreeMap<String, String> {
        &self.settings
    }

    /// The memory limit of this process in bytes, and whether the user set it
    /// (`krishiv.memory.limit`) or it is the default share of the machine.
    #[must_use]
    pub fn memory_limit(&self) -> (Option<u64>, bool) {
        self.session.state.runtime.loader_memory_limit()
    }

    /// The row groups of the files, each with the number of rows the query keeps of it. `filtered`
    /// says that the query drops rows, so its rows are counted by running it, `at_once` row groups
    /// at a time; else the footers give the counts.
    ///
    /// # Errors
    /// Errors reading a footer or running the query.
    pub async fn units(
        &self,
        filtered: bool,
        at_once: usize,
    ) -> Result<Vec<LoaderUnit>, KrishivError> {
        let (io, files) = (self.io.clone(), self.files.clone());
        let table = Arc::clone(&self.table);
        let reader = Arc::clone(&self.reader);
        self.session
            .on_executor(async move {
                let format = table.format();
                let mut units = list_units(&io, format.as_ref(), &table.options(), files).await?;
                count_units(reader.as_ref(), &mut units, filtered, at_once).await?;
                Ok(units)
            })
            .await
    }
}

impl DataFrame {
    /// Opens this frame for the ML data loader: analyzes it as the current user, checks that the
    /// loader accepts the query, plans it and lists its files.
    ///
    /// # Errors
    /// Analysis errors; `KRISHIV_UNSUPPORTED_FEATURE` for a query the loader does not read.
    pub async fn loader_frame(&self) -> Result<LoaderFrame, KrishivError> {
        let df = self.clone();
        let session = self.session.clone();
        session
            .clone()
            .on_executor(async move {
                let analysis = df.action_analysis().await?;
                check_query(analysis.analyzed.plan.root())?;
                // The frame shows its plan and files, which a definer view's reader may not see.
                session
                    .authorize_shown_definer_reads(&analysis.analyzed)
                    .await?;
                session.open_loader_frame(&analysis).await
            })
            .await
    }
}

/// How often a waiting loader read checks that its session may still read.
const LOADER_RECHECK: std::time::Duration = std::time::Duration::from_millis(50);

impl Session {
    /// Whether the ML data loader may still read for this session. Loader reads are not
    /// registered queries, so the loader asks before it reads and before it hands a batch out.
    ///
    /// # Errors
    /// `INVALID_HANDLE.SESSION_CLOSED` once the session closed; `KRISHIV_SERVER_DRAINING` once a
    /// drain cancelled the running queries, unless the session is exempt from the drain.
    pub fn check_loader_read(&self) -> Result<(), KrishivError> {
        self.check_open()?;
        if !self.drain_exempt && self.state.runtime.is_drain_cancelled() {
            return Err(krishiv_common::error::KrishivServerDraining {}.into());
        }
        Ok(())
    }

    /// Runs one wait of the ML data loader for this session.
    ///
    /// The wait is dropped, which cancels its reads, within a short time of the session closing
    /// or a drain cancelling the running queries. Its result is not handed out after either.
    ///
    /// # Errors
    /// Those of [`Session::check_loader_read`] and of `read`.
    pub async fn loader_read<T>(
        &self,
        read: impl std::future::Future<Output = Result<T, KrishivError>>,
    ) -> Result<T, KrishivError> {
        self.check_loader_read()?;
        let mut read = std::pin::pin!(read);
        loop {
            if let Ok(done) = tokio::time::timeout(LOADER_RECHECK, &mut read).await {
                self.check_loader_read()?;
                return done;
            }
            self.check_loader_read()?;
        }
    }

    async fn open_loader_frame(
        self,
        analysis: &crate::dataframe::Analysis,
    ) -> Result<LoaderFrame, KrishivError> {
        let env = &analysis.env;
        let (_, planned) = self.physical(&analysis.analyzed, env).await?;
        let (plan, footers) = planned.into_parts();
        let scan = only_scan(&plan)?;
        let settings = loader_settings(&plan);
        let table = env.catalog.only_file_table().ok_or_else(not_files)?;
        let files = table
            .files()
            .iter()
            .map(SplitFileRef::from_file_ref)
            .collect::<Vec<_>>();
        refuse_lake_folders(&env.io, &files).await?;
        let schema = Arc::clone(plan.schema());
        let worker = self.worker(env);
        let state = Arc::clone(&self.state);
        let config = ExecConfig {
            deterministic_order: true,
            ..ExecConfig::from_config(&env.config)
        };
        let reading = self.clone();
        let contexts: QueryContexts = Arc::new(move || {
            reading.check_loader_read()?;
            let id = QueryId(state.runtime.next_index());
            let pool = state.memory.child(&format!("query-loader-{}", id.0), None);
            Ok(QueryContext::new(
                id,
                WorkloadClass::Batch,
                config.clone(),
                pool,
            ))
        });
        let executor = Arc::clone(&self.state.runtime.executor);
        Ok(LoaderFrame {
            settings,
            schema,
            analyzed: Arc::clone(&analysis.analyzed),
            files,
            io: env.io.clone(),
            reader: Arc::new(PlanUnitReader::new(
                Arc::new(plan),
                scan,
                worker,
                Arc::clone(&executor),
                contexts,
            )),
            table,
            executor,
            pool: self.state.memory.child("ml-loader", None),
            session: self,
            _footers: footers.into(),
        })
    }
}

/// The plan's one scan. `check_query` accepts one table only, so another count is a bug.
fn only_scan(plan: &PhysicalPlan) -> Result<ScanId, KrishivError> {
    let mut found = None;
    let mut stack = vec![plan.root()];
    while let Some(node) = stack.pop() {
        if let PhysNode::Scan(scan) = node
            && found.replace(scan.id).is_some()
        {
            return Err(InternalError {
                message: "a loader query planned into two scans".to_owned(),
            }
            .into());
        }
        stack.extend(node.children());
    }
    // The optimizer proved the query empty, or the table is not read by a scan.
    found.ok_or_else(not_files)
}

/// Refuses files that lie in the folder of a Delta or Iceberg table: read as plain Parquet they
/// would give rows that the table has deleted or replaced.
async fn refuse_lake_folders(io: &IoContext, files: &[SplitFileRef]) -> Result<(), KrishivError> {
    let mut seen = HashSet::new();
    for file in files {
        let parts: Vec<_> = file.path.parts().collect();
        // Deepest folder first; a folder that was looked at had its parents looked at too.
        for depth in (0..parts.len()).rev() {
            let folder: Path = parts.iter().take(depth).cloned().collect();
            if !seen.insert((file.store.clone(), folder.clone())) {
                break;
            }
            let lake = match lake_of(io, file, &folder).await? {
                (Some(lake), _) => lake,
                // Above the allowed roots there is nothing further the session may list.
                (None, true) => break,
                (None, false) => continue,
            };
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "krishiv.ml over the files of a {lake} table (write the rows to a Parquet \
                     folder of their own and load that)"
                ),
            }
            .into());
        }
    }
    Ok(())
}

/// The kind of lake table whose marker `folder` holds, and whether the allowed roots refuse `folder`
/// itself. A marker refused there is passed over, so that the other one, which a root may hold, is
/// still looked at.
async fn lake_of(
    io: &IoContext,
    file: &SplitFileRef,
    folder: &Path,
) -> Result<(Option<&'static str>, bool), KrishivError> {
    let mut outside = false;
    for (lake, marker, suffix) in [
        ("Delta", "_delta_log", ".json"),
        ("Iceberg", "metadata", ".metadata.json"),
    ] {
        match holds(io, file, &folder.clone().join(marker), suffix).await {
            Ok(true) => return Ok((Some(lake), outside)),
            Ok(false) => {}
            Err(e) if denied(&e) && outside_roots(io, file, folder).await => outside = true,
            Err(e) => return Err(e),
        }
    }
    Ok((None, outside))
}

/// Whether the store refuses `folder` itself, and not only a marker in it that links out: a name
/// that does not exist lists as empty inside the allowed roots and is refused outside them.
async fn outside_roots(io: &IoContext, file: &SplitFileRef, folder: &Path) -> bool {
    let absent = folder.clone().join("_krishiv_absent");
    matches!(io.list(&file.store, &absent).await, Err(e) if denied(&e))
}

fn denied(e: &KrishivError) -> bool {
    e.error_class().name() == "KRISHIV_INSUFFICIENT_PERMISSIONS"
}

/// Whether `folder`, in the store of `file`, holds a file whose name ends with `suffix`.
async fn holds(
    io: &IoContext,
    file: &SplitFileRef,
    folder: &Path,
    suffix: &str,
) -> Result<bool, KrishivError> {
    let found = io.list(&file.store, folder).await?;
    Ok(found
        .iter()
        .any(|object| object.location.as_ref().ends_with(suffix)))
}

fn not_files() -> KrishivError {
    KrishivUnsupportedFeature {
        feature: "krishiv.ml over a query that does not read Parquet files, or that no row can \
                  pass"
            .to_owned(),
    }
    .into()
}
