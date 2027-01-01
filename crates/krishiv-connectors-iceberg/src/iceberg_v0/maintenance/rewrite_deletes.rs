// SPDX-License-Identifier: Apache-2.0
//! `rewrite_position_delete_files`: the live position deletes of the current snapshot, read, written as fewer files
//! (format 2) or as deletion vectors (format 3), and committed as `replace` snapshots that touch no data file.
//!
//! [`super::rewrite_deletes_plan`] decides which delete files go together; this module reads and writes them.
//!
//! - A position that names no live data file it applies to is dropped.
//! - Each file a group adds carries the greatest data sequence number the group read, so it applies to the data files
//!   its positions came from and to nothing added since.
//! - Every commit is validated from the planned snapshot, by history too: a `DELETE` that wrote a deletion vector for
//!   one of the same data files meanwhile is a conflict, and so is a rollback below that snapshot.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use futures::StreamExt;
use iceberg::spec::{DataFile, FormatVersion, TableMetadata};
use krishiv_common::error::{InternalError, KrishivError, KrishivIcebergProcedureArgument};
use krishiv_io::{FileRef, PushdownExpr, VersionToken};
use krishiv_memory::{ConsumerHandle, MemoryConfig, MemoryPool, TreePool};
use roaring::RoaringTreemap;

use super::rewrite_deletes_plan::{DeletesGroup, LiveDelete, batches, plan_deletes};
use super::rewrite_options::RewriteOptions;
use crate::iceberg_v0::append::WriteIds;
use crate::iceberg_v0::commit::{CommitClock, REMOVED};
use crate::iceberg_v0::data_file::{DataLocations, delete_file_name};
use crate::iceberg_v0::delete_write::{
    DeleteTarget, created_by, dv_file, dv_puffin, partition_struct, put, write_position_deletes_of,
};
use crate::iceberg_v0::deletes::{read_dv, read_position_file};
use crate::iceberg_v0::filter::{Compaction, DeleteKey, Removals};
use crate::iceberg_v0::lazy::Locate;
use crate::iceberg_v0::rewrite_batch::{delete_key, same_table};
use crate::iceberg_v0::scan::{PlanEnv, plan, schema_fields};
use crate::iceberg_v0::sink::{Overwrite, WriteTarget, Written, commit_overwrite, random_uuid};
use crate::iceberg_v0::table_keys::{FileKeys, current_snapshot};
use crate::iceberg_v0::validate::{Checks, Validation};
use crate::plan::DeleteKind;
use crate::plan::entry::{
    ContentFile, DataFileEntry, DeleteFileEntry, ManifestFilter, PartitionValue, ScanPlan,
};
use crate::plan::metrics::WriterMetrics;
use crate::plan::prune::{PruneOptions, Pruner};
use crate::plan::snapshot::TableSnapshot;

/// The table property with the default target size of a delete file.
pub(super) const TARGET_FILE_SIZE: &str = "write.delete.target-file-size-bytes";
/// The table property that says whether a position delete file covers one data file or a partition's.
const GRANULARITY: &str = "write.delete.granularity";
/// Bytes a decoded position takes.
const POSITION_BYTES: usize = 8;

/// What a call did: the row the procedure returns.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DeletesRewritten {
    pub rewritten_files: usize,
    pub added_files: usize,
    pub rewritten_bytes: i64,
    pub added_bytes: i64,
}

impl DeletesRewritten {
    fn add(&mut self, other: Self) {
        self.rewritten_files = self.rewritten_files.saturating_add(other.rewritten_files);
        self.added_files = self.added_files.saturating_add(other.added_files);
        self.rewritten_bytes = self.rewritten_bytes.saturating_add(other.rewritten_bytes);
        self.added_bytes = self.added_bytes.saturating_add(other.added_bytes);
    }
}

pub(super) fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// How many data files one position delete file may cover (Iceberg's `DeleteGranularity`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Granularity {
    File,
    Partition,
}

impl Granularity {
    fn of(metadata: &TableMetadata) -> Result<Self, KrishivError> {
        match metadata.properties().get(GRANULARITY) {
            None => Ok(Self::File),
            Some(v) if v.eq_ignore_ascii_case("file") => Ok(Self::File),
            Some(v) if v.eq_ignore_ascii_case("partition") => Ok(Self::Partition),
            Some(v) => Err(KrishivIcebergProcedureArgument {
                message: format!("Unknown delete granularity: {v}"),
            }
            .into()),
        }
    }
}

/// The delete files of the planned snapshot and the data files they apply to.
struct Planned {
    data: Vec<Arc<DataFileEntry>>,
    files: Vec<Arc<DeleteFileEntry>>,
    /// `files`, as the planner sees them.
    live: Vec<LiveDelete>,
}

/// A group whose files are written and not committed.
struct WrittenGroup {
    written: Written,
    entries: Vec<(i32, DataFile)>,
    removed: BTreeSet<DeleteKey>,
    /// The data files that got a deletion vector.
    dvs_for: BTreeSet<String>,
    /// The written files' data sequence numbers, by location.
    sequence_numbers: BTreeMap<String, i64>,
    counts: DeletesRewritten,
}

/// Rewrites the position delete files of `target`'s table, as `options` and `filter` (the resolved `where`) say.
///
/// # Errors
/// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for a bad option; `KRISHIV_ICEBERG_COMMIT_CONFLICT` when the table moved in a
/// way that the rewrite cannot follow; what reading and writing the files raises. With `partial-progress.enabled` a
/// group or a commit that fails is logged and left out of the counts.
pub(crate) async fn rewrite_position_delete_files(
    target: &WriteTarget,
    clock: &dyn CommitClock,
    options: &BTreeMap<String, String>,
    filter: Option<&PushdownExpr>,
    memory: Option<&Arc<dyn MemoryPool>>,
) -> Result<DeletesRewritten, KrishivError> {
    let base = &target.base;
    // An empty table is done before its options are read, as in Iceberg.
    if base.current_snapshot().is_none() {
        return Ok(DeletesRewritten::default());
    }
    let table_target = base.properties().get(TARGET_FILE_SIZE).map(String::as_str);
    let options = RewriteOptions::parse_deletes(options, table_target)?;
    let planned = live_deletes(target, filter).await?;
    let dvs = base.format_version() == FormatVersion::V3;
    let groups = plan_deletes(&planned.live, &options, dvs);
    if groups.is_empty() {
        return Ok(DeletesRewritten::default());
    }
    let pool: Arc<dyn MemoryPool> = match memory {
        Some(pool) => Arc::clone(pool),
        None => TreePool::new(&MemoryConfig::default()),
    };
    let runner = Runner {
        target,
        planned: &planned,
        locate: locate(target),
        mem: ConsumerHandle::register(pool, "iceberg-rewrite-position-deletes", None),
        granularity: Granularity::of(base)?,
        dvs,
        write_id: random_uuid(),
        created_by: created_by(),
    };
    let mut done = DeletesRewritten::default();
    let mut first_task = 0_u64;
    for (n, batch) in batches(groups, &options).into_iter().enumerate() {
        let groups = u64::try_from(batch.len()).unwrap_or(u64::MAX);
        let result = match runner.write(&batch, first_task, &options).await {
            Ok(Some(written)) => runner.commit(clock, written, n > 0).await,
            Ok(None) => Ok(DeletesRewritten::default()),
            Err(e) => Err(e),
        };
        first_task = first_task.saturating_add(groups);
        match result {
            Ok(counts) => done.add(counts),
            Err(error) if options.partial_progress => {
                tracing::warn!(%error, "a commit of rewrite_position_delete_files failed; the others go on");
            }
            Err(error) => return Err(error),
        }
    }
    Ok(done)
}

/// Finds a file of the table by its location.
pub(super) fn locate(target: &WriteTarget) -> Locate {
    let registered = target.registered.clone();
    Arc::new(move |path: &str| {
        let at = registered.paths.locate(path)?;
        Ok(FileRef {
            store: at.store,
            path: at.path,
            size: 0,
            version: VersionToken::Immutable,
            modified_micros: None,
        })
    })
}

/// The current snapshot of `target`'s table and its plan, unfiltered: every live data file with the deletes that apply
/// to it.
pub(in crate::iceberg_v0) async fn plan_current(
    target: &WriteTarget,
) -> Result<(TableSnapshot, ScanPlan), KrishivError> {
    let metadata = &target.base;
    let snapshot = current_snapshot(target.keys.as_deref(), metadata).await?;
    let fields = schema_fields(metadata.current_schema());
    let metrics = WriterMetrics::from_properties(
        metadata
            .properties()
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str())),
        &fields,
    );
    let env = PlanEnv {
        max_metadata_bytes: target.max_metadata_bytes,
        metrics: &metrics,
        cache: None,
    };
    let scan = plan(
        &target.file_io,
        &snapshot,
        None,
        ManifestFilter::All,
        PruneOptions::default(),
        env,
    )
    .await?;
    Ok((snapshot, scan))
}

/// Every live position delete file and deletion vector of the current snapshot, with what it applies to.
async fn live_deletes(
    target: &WriteTarget,
    filter: Option<&PushdownExpr>,
) -> Result<Planned, KrishivError> {
    // Planned without the filter: a file it leaves out may still apply to a data file that gets a deletion vector.
    let (snapshot, scan) = plan_current(target).await?;
    let mut applies: BTreeMap<DeleteKey, Vec<usize>> = BTreeMap::new();
    let mut data = Vec::with_capacity(scan.tasks.len());
    for (n, task) in scan.tasks.iter().enumerate() {
        data.push(Arc::clone(&task.file));
        let deletes = &task.deletes;
        for d in deletes
            .deletion_vector
            .iter()
            .chain(&deletes.position_deletes)
        {
            applies.entry(delete_key(&d.entry)).or_default().push(n);
        }
    }
    let pruner = filter.map(|f| {
        Pruner::new(
            f,
            &snapshot.fields,
            &snapshot.partition_specs,
            PruneOptions::default(),
        )
    });
    let files: Vec<Arc<DeleteFileEntry>> = scan
        .delete_files
        .iter()
        .filter(|d| d.kind != DeleteKind::EqualityDelete)
        .cloned()
        .collect();
    let live = files
        .iter()
        .map(|d| {
            let file = &d.entry.file;
            LiveDelete {
                partition: group_key(file),
                length: length(d),
                dv: d.kind == DeleteKind::DeletionVector,
                selected: pruner.as_ref().is_none_or(|p| p.partition_may_match(file)),
                applies: applies.remove(&delete_key(&d.entry)).unwrap_or_default(),
            }
        })
        .collect();
    Ok(Planned { data, files, live })
}

/// The partition a delete file is grouped by. Files of two specs never meet: a group's output has one spec.
fn group_key(file: &ContentFile) -> Vec<String> {
    std::iter::once(format!("spec {}", file.spec_id))
        .chain(file.partition.iter().map(|v| match v {
            PartitionValue::Null => "null".to_owned(),
            PartitionValue::Value(bound) => format!("v{bound:?}"),
            PartitionValue::Unreadable => "unreadable".to_owned(),
        }))
        .collect()
}

/// A deletion vector's bytes are its blob's: its Puffin file may hold many.
fn length(d: &DeleteFileEntry) -> i64 {
    let file = &d.entry.file;
    let whole = i64::try_from(file.size).unwrap_or(i64::MAX);
    match d.kind {
        DeleteKind::DeletionVector => file.content_size_in_bytes.unwrap_or(whole),
        _ => whole,
    }
}

struct Runner<'a> {
    target: &'a WriteTarget,
    planned: &'a Planned,
    locate: Locate,
    mem: Arc<ConsumerHandle>,
    granularity: Granularity,
    /// Format 3: deletion vectors are written.
    dvs: bool,
    write_id: String,
    created_by: String,
}

impl Runner<'_> {
    /// Writes the groups of one commit, `max-concurrent-file-group-rewrites` at a time. `None`: every group failed,
    /// which only partial progress lets pass.
    async fn write(
        &self,
        groups: &[DeletesGroup],
        first_task: u64,
        options: &RewriteOptions,
    ) -> Result<Option<WrittenGroup>, KrishivError> {
        let writes: Vec<_> = groups
            .iter()
            .zip(first_task..)
            .map(|(group, task)| self.write_group(group, task))
            .collect();
        let mut writes =
            futures::stream::iter(writes).buffered(options.max_concurrent_groups.max(1));
        let mut all: Option<WrittenGroup> = None;
        let mut failed = None;
        while let Some(result) = writes.next().await {
            match result {
                Ok(group) => match &mut all {
                    Some(all) => all.merge(group),
                    None => all = Some(group),
                },
                Err(error) if options.partial_progress => {
                    tracing::warn!(%error, "a group of rewrite_position_delete_files failed; the others go on");
                }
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
                if let Some(mut all) = all {
                    all.written.delete().await;
                }
                Err(error)
            }
        }
    }

    async fn write_group(
        &self,
        group: &DeletesGroup,
        task: u64,
    ) -> Result<WrittenGroup, KrishivError> {
        let mut out = WrittenGroup {
            written: Written::on_current_runtime(self.target.file_io.clone()),
            entries: Vec::new(),
            removed: BTreeSet::new(),
            dvs_for: BTreeSet::new(),
            sequence_numbers: BTreeMap::new(),
            counts: DeletesRewritten::default(),
        };
        for &d in &group.removed {
            out.removed.insert(delete_key(&self.file(d)?.entry));
            out.counts.rewritten_bytes = out
                .counts
                .rewritten_bytes
                .saturating_add(length(self.file(d)?));
        }
        out.counts.rewritten_files = group.removed.len();
        let result = if self.dvs {
            self.write_dvs(group, task, &mut out).await
        } else {
            self.write_positions(group, task, &mut out).await
        };
        if let Err(e) = result {
            out.written.delete().await;
            return Err(e);
        }
        Ok(out)
    }

    fn file(&self, d: usize) -> Result<&Arc<DeleteFileEntry>, KrishivError> {
        self.planned
            .files
            .get(d)
            .ok_or_else(|| internal(format!("no delete file {d} was planned")))
    }

    fn data(&self, n: usize) -> Result<&ContentFile, KrishivError> {
        self.planned
            .data
            .get(n)
            .map(|e| &e.file)
            .ok_or_else(|| internal(format!("no data file {n} was planned")))
    }

    /// The greatest data sequence number of `deletes`.
    fn sequence_number(&self, deletes: impl Iterator<Item = usize>) -> Result<i64, KrishivError> {
        let mut max = None;
        for d in deletes {
            let entry = &self.file(d)?.entry;
            let number = entry.data_sequence_number.ok_or_else(|| {
                internal(format!(
                    "the live delete file {} has no data sequence number",
                    entry.file.path
                ))
            })?;
            max = max.max(Some(number));
        }
        max.ok_or_else(|| internal("a group of no delete files".to_owned()))
    }

    /// Adds the positions that the position delete file `d` holds for `paths` to `into`.
    async fn read_into(
        &self,
        d: usize,
        paths: &BTreeSet<String>,
        into: &mut BTreeMap<String, RoaringTreemap>,
        held: &mut krishiv_memory::Reservation,
    ) -> Result<(), KrishivError> {
        // Nothing it could name is alive.
        if paths.is_empty() {
            return Ok(());
        }
        let io = &self.target.registered.io;
        let (by_path, charge) =
            read_position_file(io, &*self.locate, &self.mem, self.file(d)?, paths).await?;
        for (path, positions) in by_path {
            if positions.is_empty() {
                continue;
            }
            let all = into.entry(path).or_default();
            let before = all.len();
            all.extend(positions);
            held.grow_without_abort(bytes_of(all.len().saturating_sub(before)))
                .await?;
        }
        drop(charge);
        Ok(())
    }

    /// Format 3: one Puffin file with a deletion vector for each of the group's data files.
    async fn write_dvs(
        &self,
        group: &DeletesGroup,
        task: u64,
        out: &mut WrittenGroup,
    ) -> Result<(), KrishivError> {
        let io = &self.target.registered.io;
        let mut held = self.mem.reservation();
        // Each position delete file is read once, for every data file of the group it applies to.
        let mut wanted: BTreeMap<usize, BTreeSet<String>> = BTreeMap::new();
        let mut positions: BTreeMap<String, RoaringTreemap> = BTreeMap::new();
        let mut data: BTreeMap<&str, &ContentFile> = BTreeMap::new();
        for dv in &group.dvs {
            let file = self.data(dv.data_file)?;
            data.insert(&file.path, file);
            for &source in &dv.sources {
                let d = self.file(source)?;
                if d.kind == DeleteKind::DeletionVector {
                    let (p, charge) = read_dv(io, &*self.locate, &self.mem, &d.entry.file).await?;
                    held.grow_without_abort(bytes_of(p.len())).await?;
                    *positions.entry(file.path.clone()).or_default() |= p;
                    drop(charge);
                } else {
                    wanted.entry(source).or_default().insert(file.path.clone());
                }
            }
        }
        for (d, paths) in &wanted {
            self.read_into(*d, paths, &mut positions, &mut held).await?;
        }
        positions.retain(|_, p| !p.is_empty());
        if positions.is_empty() {
            return Ok(());
        }
        let sources = group.dvs.iter().flat_map(|dv| dv.sources.iter().copied());
        let sequence_number = self.sequence_number(group.removed.iter().copied().chain(sources))?;
        let list: Vec<(&str, &RoaringTreemap)> = positions
            .iter()
            .map(|(path, p)| (path.as_str(), p))
            .collect();
        let (bytes, blobs) = dv_puffin(&list, &self.created_by)?;
        held.grow_without_abort(bytes.len()).await?;
        let base = &self.target.base;
        let name = delete_file_name(0, task, &self.write_id, 1, "puffin");
        let location = DataLocations::for_table(base)?.unpartitioned(&name);
        // Recorded before the upload starts, so a partial file is deleted too.
        out.written.data.push(location.clone());
        let runtime = io.scheduler().runtime();
        let keys = FileKeys::of(base)?;
        let stored = put(&self.target.file_io, runtime, &location, keys, bytes).await?;
        for ((path, _), blob) in list.iter().zip(blobs) {
            let f = data
                .get(path)
                .ok_or_else(|| internal(format!("positions of the unplanned data file {path}")))?;
            let partition = partition_struct(base, f.spec_id, &f.partition)?;
            out.counts.added_bytes = out.counts.added_bytes.saturating_add(blob.length);
            out.counts.added_files = out.counts.added_files.saturating_add(1);
            let file = dv_file(&location, &stored, blob, path, f.spec_id, partition)?;
            out.entries.push((f.spec_id, file));
            out.dvs_for.insert((*path).to_owned());
        }
        out.sequence_numbers.insert(location, sequence_number);
        Ok(())
    }

    /// Format 2: the group's positions, in as many Parquet files as the granularity and the target size ask for.
    async fn write_positions(
        &self,
        group: &DeletesGroup,
        task: u64,
        out: &mut WrittenGroup,
    ) -> Result<(), KrishivError> {
        let mut held = self.mem.reservation();
        let mut positions: BTreeMap<String, RoaringTreemap> = BTreeMap::new();
        let mut records = 0_u64;
        for &d in &group.removed {
            let mut paths = BTreeSet::new();
            let applies = self.planned.live.get(d).map_or(&[][..], |l| &l.applies);
            for &n in applies {
                paths.insert(self.data(n)?.path.clone());
            }
            records = records.saturating_add(self.file(d)?.entry.file.record_count);
            self.read_into(d, &paths, &mut positions, &mut held).await?;
        }
        if positions.is_empty() {
            return Ok(());
        }
        let first = group
            .removed
            .first()
            .ok_or_else(|| internal("a group of no delete files".to_owned()))?;
        // The planner never mixes partitions or specs in a group.
        let of = &self.file(*first)?.entry.file;
        let base = &self.target.base;
        let spec = base
            .partition_spec_by_id(of.spec_id)
            .ok_or_else(|| internal(format!("a delete file of the unknown spec {}", of.spec_id)))?;
        let sequence_number = self.sequence_number(group.removed.iter().copied())?;
        let rows = rows_per_file(
            group.write_max_file_size,
            out.counts.rewritten_bytes,
            records,
        );
        let locations = DataLocations::for_table(base)?;
        let target = DeleteTarget {
            io: &self.target.registered.io,
            file_io: &self.target.file_io,
            metadata: base,
        };
        for (n, file) in split(positions, self.granularity, rows).iter().enumerate() {
            let n = u32::try_from(n.saturating_add(1))
                .map_err(|_| internal("too many delete files in one group".to_owned()))?;
            let partition = partition_struct(base, of.spec_id, &of.partition)?;
            let name = delete_file_name(0, task, &self.write_id, n, "parquet");
            let location = locations.location(spec, base.current_schema(), &partition, &name)?;
            let deletes: Vec<(&str, &RoaringTreemap)> =
                file.iter().map(|(path, p)| (path.as_str(), p)).collect();
            // The file is built whole in memory: its positions are the bound.
            let built = bytes_of(
                deletes
                    .iter()
                    .fold(0, |n, (_, p)| p.len().saturating_add(n)),
            );
            held.grow_without_abort(built).await?;
            out.written.data.push(location.clone());
            let written =
                write_position_deletes_of(&target, &location, of.spec_id, partition, &deletes)
                    .await?;
            held.shrink(built);
            let size = i64::try_from(written.file_size_in_bytes()).unwrap_or(i64::MAX);
            out.counts.added_bytes = out.counts.added_bytes.saturating_add(size);
            out.counts.added_files = out.counts.added_files.saturating_add(1);
            out.entries.push((of.spec_id, written));
            out.sequence_numbers.insert(location, sequence_number);
        }
        Ok(())
    }

    /// Commits `group`. `again`: an earlier commit of this call may have moved the table, so it is loaded again.
    async fn commit(
        &self,
        clock: &dyn CommitClock,
        mut group: WrittenGroup,
        again: bool,
    ) -> Result<DeletesRewritten, KrishivError> {
        let overwrite = Overwrite {
            removals: Removals {
                delete_files: std::mem::take(&mut group.removed),
                // Not the compaction's own sequence number: it is the data files', and would drop older deletes.
                compaction: Some(Compaction {
                    data_sequence_number: None,
                }),
                delete_sequence_numbers: std::mem::take(&mut group.sequence_numbers),
                ..Removals::default()
            },
            validation: Validation {
                checks: Checks {
                    added_dvs: self.dvs,
                    history: true,
                    ..Checks::default()
                },
                dvs_for: std::mem::take(&mut group.dvs_for),
                max_intervening: self.target.max_intervening,
                start: Some(self.target.base.current_snapshot_id()),
                ..Validation::none()
            },
            lineage: self.dvs,
        };
        commit_deletes(
            self.target,
            clock,
            again,
            group.entries,
            group.written,
            &overwrite,
        )
        .await?;
        Ok(group.counts)
    }
}

impl WrittenGroup {
    /// Takes over `other`'s files, for one commit of both.
    fn merge(&mut self, mut other: Self) {
        self.written.data.append(&mut other.written.data);
        other.written.armed = false;
        self.entries.append(&mut other.entries);
        self.removed.append(&mut other.removed);
        self.dvs_for.append(&mut other.dvs_for);
        self.sequence_numbers.append(&mut other.sequence_numbers);
        self.counts.add(other.counts);
    }
}

/// Commits written delete files onto `target`'s table. `again`: an earlier commit of this call may have moved the
/// table, so it is loaded again.
pub(super) async fn commit_deletes(
    target: &WriteTarget,
    clock: &dyn CommitClock,
    again: bool,
    entries: Vec<(i32, DataFile)>,
    mut written: Written,
    overwrite: &Overwrite,
) -> Result<(), KrishivError> {
    let planned = &target.base;
    let fresh = if again {
        let committer = &target.committer;
        let loaded = match committer.load(true).await {
            Ok(now) => same_table(planned, &committer.name(), &now, REMOVED).map(|()| now),
            Err(e) => Err(e),
        };
        match loaded {
            Ok(now) => Some(now),
            Err(e) => {
                written.delete().await;
                return Err(e);
            }
        }
    } else {
        None
    };
    commit_overwrite(
        target,
        clock,
        fresh.as_ref().unwrap_or(planned),
        entries,
        written,
        overwrite,
        WriteIds {
            branch: "main",
            write_id: &random_uuid(),
            query_id: None,
            idempotency_key: None,
            extra: &[],
        },
    )
    .await?;
    Ok(())
}

pub(super) fn bytes_of(positions: u64) -> usize {
    usize::try_from(positions)
        .unwrap_or(usize::MAX)
        .saturating_mul(POSITION_BYTES)
}

/// How many positions fill a file of `max_file_size` bytes, going by the files read.
///
/// A position takes 8 bytes at most (its path is dictionary encoded). Small files are mostly footer: taking their
/// average as it is would write files as small again, and the next call would find them to rewrite.
fn rows_per_file(max_file_size: i64, input_bytes: i64, input_records: u64) -> u64 {
    let size = u64::try_from(max_file_size).unwrap_or(1);
    let input = u64::try_from(input_bytes).unwrap_or(0);
    let per_row = input.div_ceil(input_records.max(1)).clamp(1, 8);
    (size / per_row).max(1)
}

/// The files to write: for each its data files, sorted by path, and their positions, `rows` at most.
fn split(
    positions: BTreeMap<String, RoaringTreemap>,
    granularity: Granularity,
    rows: u64,
) -> Vec<Vec<(String, RoaringTreemap)>> {
    let mut files: Vec<Vec<(String, RoaringTreemap)>> = Vec::new();
    // The room left in the last file.
    let mut room = 0_u64;
    for (path, all) in positions {
        if granularity == Granularity::File {
            room = 0;
        }
        let mut rest = all;
        while !rest.is_empty() {
            if room == 0 {
                files.push(Vec::new());
                room = rows.max(1);
            }
            let part = if rest.len() <= room {
                std::mem::take(&mut rest)
            } else {
                let part: RoaringTreemap = rest
                    .iter()
                    .take(usize::try_from(room).unwrap_or(usize::MAX))
                    .collect();
                rest -= &part;
                part
            };
            room = room.saturating_sub(part.len());
            if let Some(file) = files.last_mut() {
                file.push((path.clone(), part));
            }
        }
    }
    files
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input() -> BTreeMap<String, RoaringTreemap> {
        BTreeMap::from([
            ("a".to_owned(), (0..5).collect()),
            ("b".to_owned(), (0..2).collect()),
            ("c".to_owned(), (7..8).collect()),
        ])
    }

    fn shape(files: &[Vec<(String, RoaringTreemap)>]) -> Vec<Vec<(&str, Vec<u64>)>> {
        files
            .iter()
            .map(|f| {
                f.iter()
                    .map(|(p, r)| (p.as_str(), r.iter().collect()))
                    .collect()
            })
            .collect()
    }

    #[test]
    fn file_granularity_never_mixes_data_files() {
        assert_eq!(
            shape(&split(input(), Granularity::File, 3)),
            [
                vec![("a", vec![0, 1, 2])],
                vec![("a", vec![3, 4])],
                vec![("b", vec![0, 1])],
                vec![("c", vec![7])],
            ]
        );
        assert_eq!(split(input(), Granularity::File, 100).len(), 3);
    }

    #[test]
    fn partition_granularity_fills_files() {
        assert_eq!(
            shape(&split(input(), Granularity::Partition, 3)),
            [
                vec![("a", vec![0, 1, 2])],
                vec![("a", vec![3, 4]), ("b", vec![0])],
                vec![("b", vec![1]), ("c", vec![7])],
            ]
        );
        assert_eq!(split(input(), Granularity::Partition, 100).len(), 1);
    }

    #[test]
    fn small_inputs_do_not_shrink_the_output() {
        // 1,600 bytes for one position is footer, not data.
        assert_eq!(rows_per_file(64 << 20, 1_600, 1), 8 << 20);
        assert_eq!(rows_per_file(100, 100, 50), 50);
        assert_eq!(rows_per_file(1, 1_600, 1), 1);
        assert_eq!(rows_per_file(100, 0, 0), 100);
    }
}
