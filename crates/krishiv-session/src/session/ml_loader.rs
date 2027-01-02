// SPDX-License-Identifier: Apache-2.0
//! What the ML data loader reads a frame with (ADR 0081): the frame analyzed as the current user,
//! its files as listed now, and a reader that runs its physical plan over one row group at a time.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::config::{
    ConfigEntry, IO_COALESCE_BYTES, IO_COALESCE_WASTE_BYTES, IO_COALESCE_WASTE_DIVISOR,
    IO_MAX_REQUEST_BYTES, IO_PARQUET_BLOOM_FILTER_ENABLED, IO_PARQUET_DICTIONARY_FILTER_ENABLED,
    IO_PARQUET_PAGE_INDEX_ENABLED,
};
use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_exec::loader::{
    LoaderUnit, PlanUnitReader, QueryContexts, UnitReader, check_query, count_rows, list_costs,
    list_units, loader_settings, measure_units,
};
use krishiv_exec::physical::{PhysNode, ScanId, SplitFileRef};
use krishiv_exec::planner::{FileTable, PhysicalPlan};
use krishiv_exec::{ExecConfig, Executor, QueryContext, QueryId, WorkloadClass};
use krishiv_io::{FormatOptions, IoConfig, IoContext, MetadataPins, StoreId};
use krishiv_plan::analyzer::AnalyzedPlan;
use object_store::path::Path;

use super::Session;
use crate::catalog::VectorsOf;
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

    /// The engine settings the query's expressions are evaluated with, and those that decide how
    /// much of a file one read takes: the plan's memory limits are calculated with them.
    #[must_use]
    pub fn settings(&self) -> &BTreeMap<String, String> {
        &self.settings
    }

    /// The bytes the loader may use in this process, `ranks_here` ranks running on this machine:
    /// the smaller of the process limit and the limits of the session's pool
    /// (`krishiv.session.memoryLimit`). A process limit the user did not set is a share of the whole
    /// machine, which its ranks divide. `None` without a limit.
    #[must_use]
    pub fn memory_limit(&self, ranks_here: u32) -> Option<u64> {
        let (process, set) = self.session.state.runtime.loader_memory_limit();
        let share = if set { 1 } else { u64::from(ranks_here.max(1)) };
        let session = self.session.state.memory.effective_limit();
        process
            .map(|limit| limit / share)
            .into_iter()
            .chain(session.map(|limit| limit as u64))
            .min()
    }

    /// Whether the user set the process limit (`krishiv.memory.limit`); else it is the default share
    /// of the machine.
    #[must_use]
    pub fn memory_limit_is_set(&self) -> bool {
        self.session.state.runtime.loader_memory_limit().1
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
        let pool = self.pool();
        self.session
            .on_executor(async move {
                let format = table.format();
                let (format, options) = (format.as_ref(), table.options());
                let mut units = list_units(&io, format, &options, files).await?;
                let reader = reader.as_ref();
                // The rows first: a file the query keeps nothing of is not opened for its costs.
                count_rows(reader, &mut units, filtered, at_once, Arc::clone(&pool)).await?;
                let request = reader.file_request()?;
                let costs = list_costs(&io, format, &options, &units, &request).await?;
                measure_units(reader, &mut units, &costs, filtered, at_once, pool).await?;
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
        self.loader_frame_of(VectorsOf::AllFiles).await
    }

    /// As [`Self::loader_frame`], for a loader plan that reads `units`: its columns have the types
    /// they had when the plan was made, whatever files were added since. The frame still lists
    /// every file.
    ///
    /// # Errors
    /// Those of [`Self::loader_frame`].
    pub async fn planned_loader_frame(
        &self,
        units: &[LoaderUnit],
    ) -> Result<LoaderFrame, KrishivError> {
        let files = units
            .chunk_by(|a, b| a.file == b.file)
            .filter_map(|of_file| of_file.first())
            .map(|unit| (unit.file.store.to_string(), unit.file.path.to_string()))
            .collect();
        self.loader_frame_of(VectorsOf::Files(files)).await
    }

    async fn loader_frame_of(&self, vectors: VectorsOf) -> Result<LoaderFrame, KrishivError> {
        let df = self.clone();
        let session = self.session.clone();
        session
            .clone()
            .on_executor(async move {
                let analysis = df.action_analysis().await?;
                // First: the files, the saved plan and the text of a refusal below show a
                // definer view's sources.
                session
                    .authorize_shown_definer_reads(&analysis.analyzed)
                    .await?;
                check_query(analysis.analyzed.plan.root())?;
                session.open_loader_frame(&analysis, vectors).await
            })
            .await
    }
}

impl Session {
    async fn open_loader_frame(
        self,
        analysis: &crate::dataframe::Analysis,
        vectors: VectorsOf,
    ) -> Result<LoaderFrame, KrishivError> {
        let env = &analysis.env;
        env.catalog.keep_vectors(vectors);
        let (_, planned) = self.physical(&analysis.analyzed, env).await?;
        let (plan, footers) = planned.into_parts();
        let scan = only_scan(&plan)?;
        let table = env.catalog.only_file_table().ok_or_else(not_files)?;
        let mut settings = loader_settings(&plan);
        settings.extend(read_settings(env.io.config(), &table.options()));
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
        let contexts: QueryContexts = Arc::new(move || {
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

/// The settings `krishiv_io::unit_costs` depends on, with the values in use: those of this process's
/// reads, and the table's read options.
fn read_settings(io: &IoConfig, options: &FormatOptions) -> BTreeMap<String, String> {
    let sizes = [
        (&IO_COALESCE_BYTES, Some(io.coalesce_bytes)),
        (&IO_COALESCE_WASTE_BYTES, io.coalesce_waste_bytes),
        (&IO_COALESCE_WASTE_DIVISOR, Some(io.coalesce_waste_divisor)),
        (&IO_MAX_REQUEST_BYTES, Some(io.max_request_bytes)),
    ];
    let switches = [
        (&IO_PARQUET_PAGE_INDEX_ENABLED, "pageIndex"),
        (&IO_PARQUET_BLOOM_FILTER_ENABLED, "bloomFilter"),
        (&IO_PARQUET_DICTIONARY_FILTER_ENABLED, "dictionaryFilter"),
    ];
    let named = |entry: &ConfigEntry, value: String| (entry.key.to_owned(), value);
    let sizes = sizes
        .into_iter()
        .filter_map(|(entry, value)| Some(named(entry, value?.to_string())));
    let switches = switches
        .into_iter()
        .filter_map(|(entry, name)| Some(named(entry, options.bool(name)?.to_string())));
    sizes.chain(switches).collect()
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
        for depth in (top_folder(&file.store, cfg!(windows))..parts.len()).rev() {
            let folder: Path = parts.iter().take(depth).cloned().collect();
            if !seen.insert((file.store.clone(), folder.clone())) {
                break;
            }
            let lake = if holds(io, file, &folder.clone().join("_delta_log"), ".json").await? {
                "Delta"
            } else if holds(io, file, &folder.clone().join("metadata"), ".metadata.json").await? {
                "Iceberg"
            } else {
                continue;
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

/// How many parts the path of the topmost folder of `store` has: none, but on Windows a local path
/// starts with its drive, and nothing lies above that.
fn top_folder(store: &StoreId, windows: bool) -> usize {
    usize::from(windows && store.key() == "file")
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_topmost_local_folder_on_windows_is_a_drive() {
        let (local, remote) = (StoreId::new("file"), StoreId::new("s3://bucket"));
        assert_eq!(top_folder(&local, true), 1);
        assert_eq!(top_folder(&local, false), 0);
        assert_eq!(top_folder(&remote, true), 0);
    }
}
