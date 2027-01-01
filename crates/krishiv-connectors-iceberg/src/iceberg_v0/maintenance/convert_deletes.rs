// SPDX-License-Identifier: Apache-2.0
//! `convert_equality_deletes`: the equality deletes of a format 3 table become deletion vectors.
//!
//! A Krishiv extension, with no counterpart in Iceberg's Spark procedures. The equality delete files that share data
//! files form a group; the rows they delete are found by a scan of those data files, and every data file that loses
//! rows gets one deletion vector, which also holds the positions its older deletion vector and position delete files
//! deleted. The commit is a `delete`, never a `replace`: a concurrent compaction that keeps its starting sequence
//! number must see it as a conflict, or the deleted rows come back.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use futures::StreamExt;
use iceberg::spec::{DataFile, FormatVersion};
use krishiv_common::config::Config;
use krishiv_common::error::{KrishivError, KrishivIcebergProcedureArgument};
use krishiv_exec::{
    ExecConfig, ExecNode, ExecutorConfig, PipelineBuilder, QueryContext, QueryId, QueryRunner,
    Source, TokioExecutor, WorkloadClass,
};
use krishiv_memory::{ConsumerHandle, MemoryConfig, MemoryPool, TreePool};
use roaring::RoaringTreemap;

use super::rewrite_deletes::{
    TARGET_FILE_SIZE, bytes_of, commit_deletes, internal, locate, plan_current,
};
use super::rewrite_deletes_plan::{batches, root};
use super::rewrite_options::RewriteOptions;
use crate::iceberg_v0::commit::CommitClock;
use crate::iceberg_v0::data_file::{DataLocations, delete_file_name};
use crate::iceberg_v0::delete_write::{created_by, dv_file, dv_puffin, partition_struct, put};
use crate::iceberg_v0::deletes::{read_dv, read_position_file};
use crate::iceberg_v0::filter::Removals;
use crate::iceberg_v0::lazy::Locate;
use crate::iceberg_v0::provider::IcebergTableProvider;
use crate::iceberg_v0::rewrite_batch::delete_key;
use crate::iceberg_v0::sink::{Overwrite, WriteTarget, Written, random_uuid};
use crate::iceberg_v0::table::IcebergTable;
use crate::iceberg_v0::table_keys::FileKeys;
use crate::iceberg_v0::validate::{Checks, Validation};
use crate::plan::DeleteKind;
use crate::plan::entry::{DeleteFileEntry, FileScanTask, ScanPlan};
use crate::plan::snapshot::VersionSpec;

/// Small groups are packed together up to this many equality delete rows, whose keys are held in memory at once. A
/// group of files that share data files is never split, whatever its size.
const GROUP_RECORDS: u64 = 1_000_000;

/// What a call did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Converted {
    /// Equality delete files removed.
    pub(crate) equality_files: usize,
    /// Deletion vectors added.
    pub(crate) added_dvs: usize,
    /// Deletion vectors and position delete files removed.
    pub(crate) replaced_files: usize,
    /// Rows the equality deletes deleted and no older delete did.
    pub(crate) rows: u64,
    /// Commits that failed under partial progress.
    pub(crate) failed_batches: usize,
}

/// Equality delete files converted together, and the data files they apply to.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Group {
    /// Indexes into [`ScanPlan::delete_files`].
    equality: Vec<usize>,
    /// Indexes into [`ScanPlan::tasks`].
    tasks: BTreeSet<usize>,
    records: u64,
}

/// The groups of the equality delete files `equality` (index, row count). `applies`: the data files each applies to;
/// a file that applies to none is in no group.
fn groups(
    equality: &[(usize, u64)],
    applies: &BTreeMap<usize, BTreeSet<usize>>,
    max_records: u64,
) -> Vec<Group> {
    let mut parent: Vec<usize> = (0..equality.len()).collect();
    let mut first_of: BTreeMap<usize, usize> = BTreeMap::new();
    for (n, (file, _)) in equality.iter().enumerate() {
        for &task in applies.get(file).into_iter().flatten() {
            let other = *first_of.entry(task).or_insert(n);
            let (a, b) = (root(&mut parent, n), root(&mut parent, other));
            if let Some(p) = parent.get_mut(a.max(b)) {
                *p = a.min(b);
            }
        }
    }
    let mut linked: BTreeMap<usize, Group> = BTreeMap::new();
    for (n, &(file, records)) in equality.iter().enumerate() {
        let Some(tasks) = applies.get(&file).filter(|t| !t.is_empty()) else {
            continue;
        };
        let group = linked.entry(root(&mut parent, n)).or_default();
        group.equality.push(file);
        group.tasks.extend(tasks);
        group.records = group.records.saturating_add(records);
    }
    let mut packed: Vec<Group> = Vec::new();
    for group in linked.into_values() {
        match packed.last_mut() {
            Some(last) if last.records.saturating_add(group.records) <= max_records => {
                last.equality.extend(group.equality);
                last.tasks.extend(group.tasks);
                last.records = last.records.saturating_add(group.records);
            }
            _ => packed.push(group),
        }
    }
    packed
}

/// The position delete files whose every data file is in `covered`, the data files with a new deletion vector: they
/// apply to nothing any more.
fn superseded<'a>(
    position: impl IntoIterator<Item = &'a usize>,
    applies: &BTreeMap<usize, BTreeSet<usize>>,
    covered: &BTreeSet<usize>,
) -> Vec<usize> {
    position
        .into_iter()
        .copied()
        .filter(|d| {
            applies
                .get(d)
                .is_some_and(|t| !t.is_empty() && t.is_subset(covered))
        })
        .collect()
}

/// Converts the equality deletes of `target`'s table, open as `table`, to deletion vectors.
///
/// # Errors
/// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for a table below format 3 or a bad option; the scan's, the write's and the
/// commit's errors, unless partial progress lets the other commits go on.
pub(crate) async fn convert_equality_deletes(
    target: &WriteTarget,
    table: &IcebergTable,
    clock: &dyn CommitClock,
    options: &BTreeMap<String, String>,
    memory: Option<&Arc<dyn MemoryPool>>,
) -> Result<Converted, KrishivError> {
    let base = &target.base;
    if base.format_version() != FormatVersion::V3 {
        return Err(KrishivIcebergProcedureArgument {
            message: format!(
                "convert_equality_deletes writes deletion vectors, which need format version 3; the table has format \
                 version {}. Upgrade it first: ALTER TABLE ... SET TBLPROPERTIES ('format-version' = '3')",
                base.format_version() as u8
            ),
        }
        .into());
    }
    let table_target = base.properties().get(TARGET_FILE_SIZE).map(String::as_str);
    let options = RewriteOptions::parse_deletes(options, table_target)?;
    if base.current_snapshot().is_none() {
        return Ok(Converted::default());
    }
    let (_, scan) = plan_current(target).await?;
    let deletes = LiveDeletes::of(&scan)?;
    let equality: Vec<(usize, u64)> = scan
        .delete_files
        .iter()
        .enumerate()
        .filter(|(_, d)| d.kind == DeleteKind::EqualityDelete)
        .map(|(n, d)| (n, d.entry.file.record_count))
        .collect();
    if equality.is_empty() {
        return Ok(Converted::default());
    }
    let groups = groups(&equality, &deletes.applies, GROUP_RECORDS);
    let pool: Arc<dyn MemoryPool> = match memory {
        Some(pool) => Arc::clone(pool),
        None => TreePool::new(&MemoryConfig::default()),
    };
    let runner = Runner {
        target,
        scan: &scan,
        deletes: &deletes,
        provider: IcebergTableProvider::open(table, &VersionSpec::Current, &Config::default(), 1)
            .await?,
        queries: QueryRunner::new(TokioExecutor::new(&ExecutorConfig::default())?),
        locate: locate(target),
        mem: ConsumerHandle::register(Arc::clone(&pool), "iceberg-convert-equality-deletes", None),
        pool,
        write_id: random_uuid(),
        created_by: created_by(),
    };
    let mut commits = batches(groups, &options);
    if commits.is_empty() {
        // Every equality delete file applies to nothing: one commit removes them.
        commits.push(Vec::new());
    }
    // Removed by the first commit that succeeds.
    let mut dangling = deletes.dangling(scan.delete_files.len());
    let mut covered = BTreeSet::new();
    let mut done = Converted::default();
    let mut first_task = 0_u64;
    for (n, batch) in commits.into_iter().enumerate() {
        let tasks = u64::try_from(batch.len()).unwrap_or(u64::MAX);
        let result = match runner.write(&batch, first_task, &options).await {
            Ok(written) => {
                runner
                    .commit(clock, written, &dangling, &covered, n > 0)
                    .await
            }
            Err(e) => Err(e),
        };
        first_task = first_task.saturating_add(tasks);
        match result {
            Ok((counts, tasks)) => {
                covered.extend(tasks);
                dangling.clear();
                done.equality_files = done.equality_files.saturating_add(counts.equality_files);
                done.added_dvs = done.added_dvs.saturating_add(counts.added_dvs);
                done.replaced_files = done.replaced_files.saturating_add(counts.replaced_files);
                done.rows = done.rows.saturating_add(counts.rows);
            }
            Err(error) if options.partial_progress => {
                tracing::warn!(%error, "a commit of convert_equality_deletes failed; the others go on");
                done.failed_batches = done.failed_batches.saturating_add(1);
            }
            Err(error) => return Err(error),
        }
    }
    Ok(done)
}

/// Which data files each live delete file applies to.
struct LiveDeletes {
    /// Delete file → data files, as indexes into the plan. A file that applies to none is absent.
    applies: BTreeMap<usize, BTreeSet<usize>>,
    /// Data file → its delete files that hold positions (its deletion vector, or its position delete files).
    positions: BTreeMap<usize, Vec<usize>>,
}

impl LiveDeletes {
    fn of(scan: &ScanPlan) -> Result<Self, KrishivError> {
        let index: BTreeMap<_, usize> = scan
            .delete_files
            .iter()
            .enumerate()
            .map(|(n, d)| (delete_key(&d.entry), n))
            .collect();
        let find = |d: &DeleteFileEntry| {
            index.get(&delete_key(&d.entry)).copied().ok_or_else(|| {
                internal(format!(
                    "the plan does not list the delete file {}",
                    d.entry.file.path
                ))
            })
        };
        let mut out = Self {
            applies: BTreeMap::new(),
            positions: BTreeMap::new(),
        };
        for (t, task) in scan.tasks.iter().enumerate() {
            let deletes = &task.deletes;
            for d in &deletes.equality_deletes {
                out.applies.entry(find(d)?).or_default().insert(t);
            }
            for d in deletes
                .deletion_vector
                .iter()
                .chain(&deletes.position_deletes)
            {
                let d = find(d)?;
                out.applies.entry(d).or_default().insert(t);
                out.positions.entry(t).or_default().push(d);
            }
        }
        Ok(out)
    }

    /// The delete files, of `count`, that apply to no data file.
    fn dangling(&self, count: usize) -> BTreeSet<usize> {
        (0..count)
            .filter(|d| !self.applies.contains_key(d))
            .collect()
    }
}

/// The files written for the groups of one commit.
struct Batch {
    written: Written,
    entries: Vec<(i32, DataFile)>,
    /// The equality delete files whose every row is in the new deletion vectors.
    equality: Vec<usize>,
    /// The data files with a new deletion vector.
    tasks: BTreeSet<usize>,
    sequence_numbers: BTreeMap<String, i64>,
    rows: u64,
}

impl Batch {
    fn new(target: &WriteTarget) -> Self {
        Self {
            written: Written::on_current_runtime(target.file_io.clone()),
            entries: Vec::new(),
            equality: Vec::new(),
            tasks: BTreeSet::new(),
            sequence_numbers: BTreeMap::new(),
            rows: 0,
        }
    }

    fn merge(&mut self, mut other: Self) {
        self.written.data.append(&mut other.written.data);
        // Its files are this guard's now.
        other.written.armed = false;
        self.entries.append(&mut other.entries);
        self.equality.append(&mut other.equality);
        self.tasks.append(&mut other.tasks);
        self.sequence_numbers.append(&mut other.sequence_numbers);
        self.rows = self.rows.saturating_add(other.rows);
    }
}

/// The scan of the deleted rows, as a plan of one source.
struct Rows(Arc<dyn Source>);

impl ExecNode for Rows {
    fn build_pipelines(self: Arc<Self>, builder: &mut PipelineBuilder) -> krishiv_exec::Result<()> {
        builder.set_source(Arc::clone(&self.0)).map(drop)
    }
}

struct Runner<'a> {
    target: &'a WriteTarget,
    scan: &'a ScanPlan,
    deletes: &'a LiveDeletes,
    provider: IcebergTableProvider,
    queries: QueryRunner,
    locate: Locate,
    pool: Arc<dyn MemoryPool>,
    mem: Arc<ConsumerHandle>,
    write_id: String,
    created_by: String,
}

impl Runner<'_> {
    fn task(&self, t: usize) -> Result<&FileScanTask, KrishivError> {
        self.scan
            .tasks
            .get(t)
            .ok_or_else(|| internal(format!("no data file {t} in the plan")))
    }

    fn file(&self, d: usize) -> Result<&Arc<DeleteFileEntry>, KrishivError> {
        self.scan
            .delete_files
            .get(d)
            .ok_or_else(|| internal(format!("no delete file {d} in the plan")))
    }

    /// Writes the groups of one commit, `max-concurrent-file-group-rewrites` at a time. One that fails fails the
    /// commit: under partial progress the other commits go on.
    async fn write(
        &self,
        groups: &[Group],
        first_task: u64,
        options: &RewriteOptions,
    ) -> Result<Batch, KrishivError> {
        let writes: Vec<_> = groups
            .iter()
            .zip(first_task..)
            .map(|(group, task)| self.write_group(group, task))
            .collect();
        let mut writes =
            futures::stream::iter(writes).buffered(options.max_concurrent_groups.max(1));
        let mut all = Batch::new(self.target);
        let mut failed = None;
        while let Some(result) = writes.next().await {
            match result {
                Ok(group) => all.merge(group),
                Err(error) => {
                    failed = Some(error);
                    break;
                }
            }
        }
        // The groups still being written delete their own files.
        drop(writes);
        match failed {
            None => Ok(all),
            Some(error) => {
                all.written.delete().await;
                Err(error)
            }
        }
    }

    async fn write_group(&self, group: &Group, task: u64) -> Result<Batch, KrishivError> {
        let mut out = Batch::new(self.target);
        match self.write_dvs(group, task, &mut out).await {
            Ok(()) => Ok(out),
            Err(error) => {
                out.written.delete().await;
                Err(error)
            }
        }
    }

    async fn write_dvs(
        &self,
        group: &Group,
        task: u64,
        out: &mut Batch,
    ) -> Result<(), KrishivError> {
        let mut held = self.mem.reservation();
        let mut positions = self.deleted_rows(group, task, &mut held).await?;
        out.equality.clone_from(&group.equality);
        out.rows = positions.values().map(RoaringTreemap::len).sum();
        if positions.is_empty() {
            return Ok(());
        }
        let olds = self.add_older(&mut positions, &mut held).await?;

        let mut list: Vec<(&str, &RoaringTreemap)> = Vec::with_capacity(positions.len());
        for (&t, p) in &positions {
            list.push((self.task(t)?.file.file.path.as_str(), p));
        }
        let (bytes, blobs) = dv_puffin(&list, &self.created_by)?;
        held.grow_without_abort(bytes.len()).await?;
        let base = &self.target.base;
        let io = &self.target.registered.io;
        let name = delete_file_name(0, task, &self.write_id, 1, "puffin");
        let location = DataLocations::for_table(base)?.unpartitioned(&name);
        // Recorded before the upload starts, so a partial file is deleted too.
        out.written.data.push(location.clone());
        let runtime = io.scheduler().runtime();
        let keys = FileKeys::of(base)?;
        let stored = put(&self.target.file_io, runtime, &location, keys, bytes).await?;
        for (&t, blob) in positions.keys().zip(blobs) {
            let f = &self.task(t)?.file.file;
            let partition = partition_struct(base, f.spec_id, &f.partition)?;
            let file = dv_file(&location, &stored, blob, &f.path, f.spec_id, partition)?;
            out.entries.push((f.spec_id, file));
            out.tasks.insert(t);
        }
        let sequence_number = self.sequence_number(group.equality.iter().chain(&olds))?;
        out.sequence_numbers.insert(location, sequence_number);
        Ok(())
    }

    /// The rows of the group's data files that its equality deletes delete and no older delete does. A data file
    /// without one is absent.
    async fn deleted_rows(
        &self,
        group: &Group,
        task: u64,
        held: &mut krishiv_memory::Reservation,
    ) -> Result<BTreeMap<usize, RoaringTreemap>, KrishivError> {
        let mut by_path: BTreeMap<&str, usize> = BTreeMap::new();
        for &t in &group.tasks {
            by_path.insert(&self.task(t)?.file.file.path, t);
        }
        let paths: Vec<&str> = by_path.keys().copied().collect();
        let rows = Rows(self.provider.equality_deleted_rows(&paths)?);
        let query = QueryContext::new(
            QueryId(task.saturating_add(1)),
            WorkloadClass::Interactive,
            ExecConfig::default(),
            Arc::clone(&self.pool),
        );
        let mut found: BTreeMap<usize, RoaringTreemap> = BTreeMap::new();
        let mut stream = self
            .queries
            .execute(Arc::new(rows), Arc::clone(&query))
            .await?;
        while let Some(batch) = stream.next().await {
            let (data, _) = batch?.into_parts();
            let bad = || internal("the scan of deleted rows has the wrong columns".to_owned());
            let [ordinals, at] = data.columns() else {
                return Err(bad());
            };
            let ordinals = ordinals
                .as_primitive_opt::<Int32Type>()
                .ok_or_else(bad)?
                .values();
            let at = at.as_primitive_opt::<Int64Type>().ok_or_else(bad)?.values();
            held.grow_without_abort(bytes_of(u64::try_from(at.len()).unwrap_or(u64::MAX)))
                .await?;
            // The rows of one data file come together.
            let mut start = 0;
            for run in ordinals.chunk_by(|a, b| a == b) {
                let end = start + run.len();
                let ordinal = run.first().copied().ok_or_else(bad)?;
                let entry = usize::try_from(ordinal)
                    .ok()
                    .and_then(|n| self.provider.entry_at(n))
                    .ok_or_else(|| {
                        internal(format!("deleted rows of the unknown file {ordinal}"))
                    })?;
                let t = by_path.get(entry.file.path.as_str()).ok_or_else(|| {
                    internal(format!(
                        "deleted rows of the unplanned file {}",
                        entry.file.path
                    ))
                })?;
                let to = found.entry(*t).or_default();
                for &position in at.get(start..end).ok_or_else(bad)? {
                    to.insert(u64::try_from(position).map_err(|_| bad())?);
                }
                start = end;
            }
        }
        drop(stream);
        query.finished().await;
        Ok(found)
    }

    /// Adds what the older deletion vectors and position delete files of the data files in `positions` delete; those
    /// delete files are returned.
    async fn add_older(
        &self,
        positions: &mut BTreeMap<usize, RoaringTreemap>,
        held: &mut krishiv_memory::Reservation,
    ) -> Result<BTreeSet<usize>, KrishivError> {
        let io = &self.target.registered.io;
        // Each position delete file is read once, for every data file it applies to.
        let mut wanted: BTreeMap<usize, BTreeMap<String, usize>> = BTreeMap::new();
        for &t in positions.keys() {
            for &d in self.deletes.positions.get(&t).into_iter().flatten() {
                let path = self.task(t)?.file.file.path.clone();
                wanted.entry(d).or_default().insert(path, t);
            }
        }
        for (&d, of) in &wanted {
            let file = self.file(d)?;
            if file.kind == DeleteKind::DeletionVector {
                let (p, charge) = read_dv(io, &*self.locate, &self.mem, &file.entry.file).await?;
                held.grow_without_abort(bytes_of(p.len())).await?;
                for t in of.values() {
                    *positions.entry(*t).or_default() |= &p;
                }
                drop(charge);
            } else {
                let paths: BTreeSet<String> = of.keys().cloned().collect();
                let (read, charge) =
                    read_position_file(io, &*self.locate, &self.mem, file, &paths).await?;
                for (path, p) in read {
                    let Some(t) = of.get(&path) else { continue };
                    let to = positions.entry(*t).or_default();
                    let before = to.len();
                    to.extend(p);
                    held.grow_without_abort(bytes_of(to.len().saturating_sub(before)))
                        .await?;
                }
                drop(charge);
            }
        }
        Ok(wanted.into_keys().collect())
    }

    /// The greatest data sequence number of the delete files `of`: the new deletion vectors delete what they did.
    fn sequence_number<'b>(
        &self,
        of: impl Iterator<Item = &'b usize>,
    ) -> Result<i64, KrishivError> {
        let mut max = 0;
        for &d in of {
            let entry = &self.file(d)?.entry;
            let number = entry.data_sequence_number.ok_or_else(|| {
                internal(format!(
                    "the live delete file {} has no data sequence number",
                    entry.file.path
                ))
            })?;
            max = max.max(number);
        }
        Ok(max)
    }

    /// Commits one batch, which also removes `dangling` and the position delete files that the data files in
    /// `covered` (those of the earlier commits) and the batch's leave without a use. Returns the counts and the data
    /// files that got a deletion vector.
    async fn commit(
        &self,
        clock: &dyn CommitClock,
        batch: Batch,
        dangling: &BTreeSet<usize>,
        covered: &BTreeSet<usize>,
        again: bool,
    ) -> Result<(Converted, BTreeSet<usize>), KrishivError> {
        let covered: BTreeSet<usize> = covered | &batch.tasks;
        let mut removed = dangling.clone();
        removed.extend(&batch.equality);
        // The files of this batch's data files only: an earlier commit removed those it left without a use.
        let older: BTreeSet<usize> = batch
            .tasks
            .iter()
            .filter_map(|t| self.deletes.positions.get(t))
            .flatten()
            .copied()
            .collect();
        removed.extend(superseded(&older, &self.deletes.applies, &covered));

        let mut counts = Converted {
            added_dvs: batch.entries.len(),
            rows: batch.rows,
            ..Converted::default()
        };
        let mut delete_files = BTreeSet::new();
        for &d in &removed {
            let file = self.file(d)?;
            if file.kind == DeleteKind::EqualityDelete {
                counts.equality_files = counts.equality_files.saturating_add(1);
            } else {
                counts.replaced_files = counts.replaced_files.saturating_add(1);
            }
            delete_files.insert(delete_key(&file.entry));
        }
        let mut dvs_for = BTreeSet::new();
        for &t in &batch.tasks {
            dvs_for.insert(self.task(t)?.file.file.path.clone());
        }
        let overwrite = Overwrite {
            removals: Removals {
                delete_files,
                // Operation `delete`: see the module documentation.
                streaming_delete: true,
                delete_sequence_numbers: batch.sequence_numbers,
                ..Removals::default()
            },
            validation: Validation {
                checks: Checks {
                    added_dvs: true,
                    removed_data_files: true,
                    history: true,
                    ..Checks::default()
                },
                references: dvs_for.clone(),
                dvs_for,
                max_intervening: self.target.max_intervening,
                start: Some(self.target.base.current_snapshot_id()),
                ..Validation::none()
            },
            lineage: true,
        };
        commit_deletes(
            self.target,
            clock,
            again,
            batch.entries,
            batch.written,
            &overwrite,
        )
        .await?;
        Ok((counts, batch.tasks))
    }
}

#[cfg(test)]
#[path = "convert_deletes_tests.rs"]
mod tests;
