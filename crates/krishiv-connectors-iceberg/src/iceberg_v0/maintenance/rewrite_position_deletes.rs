// SPDX-License-Identifier: Apache-2.0
//! `rewrite_position_delete_files` (design `0.4-W2-iceberg-v3.md` §4.5), as Spark's
//! `RewritePositionDeleteFilesSparkAction` with the bin-pack planner and
//! `RewritePositionDeletesCommitManager` (apache-iceberg 1.12.0): the live position delete files
//! of each partition are packed into groups, each group's still valid positions written into new
//! delete files, and the old files replaced by them in a `replace` snapshot.
//!
//! - **Which files.** [`RewriteOptions::parse_position_deletes`] gives the sizes, and
//!   [`super::rewrite_plan::plan`] the groups (its data file thresholds are off): files outside
//!   the size range, groups of `min-input-files` or more, or over the target size; every file
//!   under `rewrite-all`. Partitions are compared across specs by field id, as Java's
//!   `Partitioning.partitionType`, **but files of two specs never share a group** (Java fails
//!   such a group, "All scan tasks ... are expected to have same spec id"; a divergence that only
//!   turns that failure into two groups).
//! - **What is written.** One delete file per data file (Spark's `file` granularity, as
//!   `row_delta.rs` writes), holding the union of the group's positions of it. A position whose
//!   data file is no longer live is dropped; a group with none left adds no file. Java starts
//!   another file past `(target + max) / 2` bytes; here a data file's positions stay in one.
//! - **Commit.** `RewriteFiles` with delete files only: each replaced file must still be live
//!   (Java's `failMissingDeletePaths`; `KRISHIV_ICEBERG_COMMIT_CONFLICT`), deletes added since
//!   are no conflict. The files a group adds carry the highest data sequence number of the files
//!   it replaces, so they apply to no data file the old ones did not reach.
//! - **Partial progress.** `ceil(groups / max-commits)` groups a commit; a group that cannot be
//!   read or written and a commit that fails are logged and left out of the result, as Java does.
//!   Otherwise the call is one commit of every group. `max-concurrent-file-group-rewrites` is
//!   checked and has no other effect: groups run one after another.
//! - **Format v3.** With deletion vectors only, nothing to do (the empty result). Otherwise the
//!   groups become deletion vectors, one Puffin file a group, under the two rules of the spec (at
//!   most one DV per data file; a reader that finds one ignores the file's position deletes):
//!   - a data file with a live DV keeps exactly that DV's positions: rewritten when the DV is in
//!     the group, else left alone. One without gets the positions of **every** position delete file
//!     that applies to it, also of those the options left out; of these the file-scoped ones are
//!     replaced too (and counted), the others stay live for their other data files;
//!   - groups that may write a DV for one data file are joined ([`join_shared`]), before
//!     `max-commits` is applied.
//!
//!   Java 1.12.0 does neither (golden `v3_position_delete_conversion`): it can commit a second DV
//!   for a data file, after which the table cannot be read, or fail on two groups' DVs.
//! - **Commit of DVs.** Checked against everything committed since the **planned** snapshot, in
//!   every batch: a DV added meanwhile for a data file this commit writes one for, or a rollback
//!   below that snapshot, is `KRISHIV_ICEBERG_COMMIT_CONFLICT`. Java has no such check and can
//!   leave two DVs (golden `v3_rewrite_position_delete_files_race`).
//! - **Bytes of a DV** are its blob's, not its Puffin file's, in the sizes and in the result.
//! - **Cancellation.** A call dropped before its commit loop starts deletes the files it wrote
//!   ([`Written`]); after that `commit.rs`'s rules hold.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use iceberg::spec::{DataFile, FormatVersion, TableMetadata};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_io::{FileRef, VersionToken};
use krishiv_memory::{ConsumerHandle, MemoryPool, Reservation};
use roaring::RoaringTreemap;

use super::super::append::{WriteIds, write_manifests_at};
use super::super::commit::{CommitClock, CommitContext, CommitTable, commit_validated};
use super::super::data_file::{DataLocations, delete_file_name};
use super::super::delete_write::{
    DeleteTarget, created_by, dv_file, dv_puffin, partition_struct, put, write_position_deletes,
};
use super::super::deletes::{all_positions_of, positions_of, read_position_file};
use super::super::filter::{Compaction, DeleteKey, Removals};
use super::super::lazy::Locate;
use super::super::row_delta::{delete_key, file_scoped};
use super::super::sink::{Written, random_uuid, snapshot_id, unique_u64};
use super::super::table::IcebergTable;
use super::super::validate::{Checks, Validation};
use super::rewrite_options::RewriteOptions;
use super::rewrite_plan::{CandidateFile, plan};
use crate::plan::{DeleteFileEntry, DeleteKind, FileScanTask, PartitionValue, VersionSpec};

/// `write.delete.target-file-size-bytes`: the planner's target when the option is absent.
const DELETE_TARGET_FILE_SIZE: &str = "write.delete.target-file-size-bytes";

/// The bytes a held position is charged (an upper bound of its bitmap's).
const POSITION_BYTES: usize = 8;

/// The result row: files and bytes replaced and added.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct DeletesRewritten {
    /// `rewritten_delete_files_count`.
    pub(crate) rewritten: usize,
    /// `added_delete_files_count`.
    pub(crate) added: usize,
    /// `rewritten_bytes_count`.
    pub(crate) rewritten_bytes: i64,
    /// `added_bytes_count`.
    pub(crate) added_bytes: i64,
}

impl DeletesRewritten {
    fn add(&mut self, o: Self) {
        self.rewritten += o.rewritten;
        self.added += o.added;
        self.rewritten_bytes = self.rewritten_bytes.saturating_add(o.rewritten_bytes);
        self.added_bytes = self.added_bytes.saturating_add(o.added_bytes);
    }
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

fn long(n: u64) -> i64 {
    i64::try_from(n).unwrap_or(i64::MAX)
}

/// The bytes of `d`: a DV's are its blob's (module docs).
fn length(d: &DeleteFileEntry) -> i64 {
    let f = &d.entry.file;
    match (d.kind, f.content_size_in_bytes) {
        (DeleteKind::DeletionVector, Some(n)) => n,
        _ => long(f.size),
    }
}

/// The data sequence number of `d`.
fn sequence_of(d: &DeleteFileEntry) -> Result<i64, KrishivError> {
    d.entry.data_sequence_number.ok_or_else(|| {
        internal(format!(
            "the delete file {} has no data sequence number",
            d.entry.file.path
        ))
    })
}

/// The key deletes are grouped by: the spec, then the partition's non-null values by field id
/// (module docs).
fn partition_of(meta: &TableMetadata, d: &DeleteFileEntry) -> Result<Vec<String>, KrishivError> {
    let f = &d.entry.file;
    let spec = meta
        .partition_spec_by_id(f.spec_id)
        .ok_or_else(|| internal(format!("a delete file of the unknown spec {}", f.spec_id)))?;
    let mut key = vec![format!("spec {}", f.spec_id)];
    key.extend(
        spec.fields()
            .iter()
            .zip(&f.partition)
            .filter_map(|(field, v)| match v {
                PartitionValue::Null => None,
                PartitionValue::Value(b) => Some(format!("{}={b:?}", field.field_id)),
                PartitionValue::Unreadable => Some(format!("{} unreadable", field.field_id)),
            }),
    );
    Ok(key)
}

/// The groups of `files` the options select, each the files it replaces, in execution order.
fn groups(
    meta: &TableMetadata,
    files: &[Arc<DeleteFileEntry>],
    options: &RewriteOptions,
) -> Result<Vec<Vec<Arc<DeleteFileEntry>>>, KrishivError> {
    let candidates = files
        .iter()
        .enumerate()
        .map(|(i, d)| {
            Ok(CandidateFile {
                // The planner only carries it: the file's index, read back below.
                path: i.to_string(),
                partition: partition_of(meta, d)?,
                default_spec: true,
                length: length(d),
                record_count: long(d.entry.file.record_count),
                delete_files: 0,
                file_scoped_deleted_records: 0,
            })
        })
        .collect::<Result<Vec<_>, KrishivError>>()?;
    plan(candidates, options)
        .groups
        .into_iter()
        .map(|g| {
            g.files
                .iter()
                .map(|c| {
                    c.path
                        .parse::<usize>()
                        .ok()
                        .and_then(|i| files.get(i))
                        .cloned()
                        .ok_or_else(|| internal(format!("a planned delete file {}", c.path)))
                })
                .collect()
        })
        .collect()
}

/// `groups` with those joined that could each write a DV for one data file: groups holding position
/// delete files that apply to the same data file without a live DV, transitively. A file that is
/// not file-scoped applies to every data file of its partition here, whichever it names (they are
/// not read yet), so such files of one partition end in one group. A joined group takes the place of
/// its first.
fn join_shared(
    groups: Vec<Vec<Arc<DeleteFileEntry>>>,
    tasks: &[FileScanTask],
) -> Vec<Vec<Arc<DeleteFileEntry>>> {
    fn root(parents: &[usize], mut g: usize) -> usize {
        while parents[g] != g {
            g = parents[g];
        }
        g
    }
    let mut group_of: HashMap<&str, usize> = HashMap::new();
    for (g, files) in groups.iter().enumerate() {
        for d in files
            .iter()
            .filter(|d| d.kind == DeleteKind::PositionDelete)
        {
            group_of.insert(&d.entry.file.path, g);
        }
    }
    let mut parents: Vec<usize> = (0..groups.len()).collect();
    for t in tasks.iter().filter(|t| t.deletes.deletion_vector.is_none()) {
        let mut first = None;
        for d in &t.deletes.position_deletes {
            let Some(&g) = group_of.get(d.entry.file.path.as_str()) else {
                continue;
            };
            let g = root(&parents, g);
            match first {
                None => first = Some(g),
                Some(f) => {
                    let (low, high) = (g.min(f), g.max(f));
                    parents[high] = low;
                    first = Some(low);
                }
            }
        }
    }
    let mut joined: BTreeMap<usize, Vec<Arc<DeleteFileEntry>>> = BTreeMap::new();
    for (g, files) in groups.into_iter().enumerate() {
        joined.entry(root(&parents, g)).or_default().extend(files);
    }
    joined.into_values().collect()
}

/// One rewritten group, not committed yet.
struct Rewritten {
    replaced: Vec<Arc<DeleteFileEntry>>,
    added: Vec<(i32, DataFile)>,
    /// The highest data sequence number of `replaced`, which `added` carry.
    sequence: i64,
}

impl Rewritten {
    fn result(&self) -> DeletesRewritten {
        let sum = |sizes: &mut dyn Iterator<Item = i64>| sizes.fold(0_i64, i64::saturating_add);
        DeletesRewritten {
            rewritten: self.replaced.len(),
            added: self.added.len(),
            rewritten_bytes: sum(&mut self.replaced.iter().map(|d| length(d))),
            added_bytes: sum(&mut self.added.iter().map(|(_, f)| {
                f.content_size_in_bytes()
                    .unwrap_or_else(|| long(f.file_size_in_bytes()))
            })),
        }
    }
}

/// What every group of a call is rewritten with.
struct Rewrite<'a> {
    table: &'a IcebergTable,
    meta: &'a TableMetadata,
    /// The snapshot's live data files by path, with the deletes that apply to each.
    live: HashMap<&'a str, &'a FileScanTask>,
    /// Owned (not a closure over the table): a borrowing one held across an await makes the
    /// procedure's future fail rustc's `Send` check.
    locate: Locate,
    memory: Arc<ConsumerHandle>,
    write_id: String,
    attempt: u64,
}

impl Rewrite<'_> {
    /// Reads group `n`'s positions and writes its new files, each path pushed onto `written`
    /// before the file exists.
    async fn group(
        &self,
        n: usize,
        replaced: Vec<Arc<DeleteFileEntry>>,
        written: &mut Written,
    ) -> Result<Rewritten, KrishivError> {
        let io = &self.table.registered.io;
        let Some(first) = replaced.first().cloned() else {
            return Err(internal("a group of no delete files".to_owned()));
        };
        let mut sequence = 0;
        let mut held: Reservation = self.memory.reservation();
        let mut positions: BTreeMap<String, RoaringTreemap> = BTreeMap::new();
        for d in &replaced {
            sequence = sequence.max(sequence_of(d)?);
            let (by_path, charge) = all_positions_of(io, &*self.locate, &self.memory, d).await?;
            for (path, p) in by_path {
                if !self.live.contains_key(path.as_str()) {
                    continue;
                }
                held.grow_without_abort(p.len().saturating_mul(POSITION_BYTES))
                    .await?;
                positions.entry(path).or_default().extend(p);
            }
            drop(charge);
        }
        // Every file of a group is of one spec and partition (`partition_of`).
        let spec_id = first.entry.file.spec_id;
        let spec = self
            .meta
            .partition_spec_by_id(spec_id)
            .ok_or_else(|| internal(format!("a delete file of the unknown spec {spec_id}")))?;
        let partition = partition_struct(self.meta, spec_id, &first.entry.file.partition)?;
        let locations = DataLocations::for_table(self.meta)?;
        let file_io = self.table.table.file_io();
        let target = DeleteTarget {
            io,
            file_io,
            metadata: self.meta,
        };
        let group = u32::try_from(n).map_err(|_| internal("too many file groups".to_owned()))?;
        let mut added = Vec::with_capacity(positions.len());
        for (i, (path, p)) in positions.iter().enumerate() {
            let i = u32::try_from(i + 1)
                .map_err(|_| internal("too many delete files in one group".to_owned()))?;
            let name = delete_file_name(group, self.attempt, &self.write_id, i, "parquet");
            let location =
                locations.location(spec, self.meta.current_schema(), &partition, &name)?;
            written.data.push(location.clone());
            let file =
                write_position_deletes(&target, &location, path, spec_id, partition.clone(), p)
                    .await?;
            added.push((spec_id, file));
        }
        Ok(Rewritten {
            replaced,
            added,
            sequence,
        })
    }

    /// [`Self::group`] under format v3: the group's deletes as deletion vectors, in one Puffin file
    /// (module docs).
    async fn group_dvs(
        &self,
        n: usize,
        mut replaced: Vec<Arc<DeleteFileEntry>>,
        written: &mut Written,
    ) -> Result<Rewritten, KrishivError> {
        let io = &self.table.registered.io;
        let mut held: Reservation = self.memory.reservation();
        let in_group: BTreeSet<DeleteKey> = replaced.iter().map(|d| delete_key(d)).collect();
        let mut positions: BTreeMap<String, RoaringTreemap> = BTreeMap::new();
        for d in &replaced {
            if d.kind == DeleteKind::DeletionVector {
                // A DV whose data file is gone is dropped.
                let key = delete_key(d);
                let Some(path) = &d.entry.file.referenced_data_file else {
                    continue;
                };
                let applies = self.live.get(path.as_str()).is_some_and(|t| {
                    t.deletes
                        .deletion_vector
                        .as_ref()
                        .is_some_and(|dv| delete_key(dv) == key)
                });
                if applies {
                    let files = std::slice::from_ref(d);
                    let p = positions_of(io, &*self.locate, &self.memory, path, files).await?;
                    self.hold(&mut held, p.len()).await?;
                    positions.insert(path.clone(), p);
                }
                continue;
            }
            let (by_path, charge) = all_positions_of(io, &*self.locate, &self.memory, d).await?;
            for (path, p) in by_path {
                // Readers ignore the position deletes of a data file with a DV, and those older
                // than the data file.
                let applies = self.live.get(path.as_str()).is_some_and(|t| {
                    t.deletes
                        .position_deletes
                        .iter()
                        .any(|a| a.entry.file.path == d.entry.file.path)
                });
                if applies {
                    self.hold(&mut held, p.len() as u64).await?;
                    positions.entry(path).or_default().extend(p);
                }
            }
            drop(charge);
        }
        // The deletes outside the group that apply to a data file which now gets a DV: each read
        // once, for all of those data files.
        let mut others: BTreeMap<DeleteKey, (Arc<DeleteFileEntry>, BTreeSet<String>)> =
            BTreeMap::new();
        for path in positions.keys() {
            let Some(t) = self.live.get(path.as_str()) else {
                continue;
            };
            for d in &t.deletes.position_deletes {
                let key = delete_key(d);
                if !in_group.contains(&key) {
                    others
                        .entry(key)
                        .or_insert_with(|| (Arc::clone(d), BTreeSet::new()))
                        .1
                        .insert(path.clone());
                }
            }
        }
        for (d, paths) in others.into_values() {
            let (by_path, charge) =
                read_position_file(io, &*self.locate, &self.memory, &d, &paths).await?;
            for (path, p) in by_path {
                self.hold(&mut held, p.len() as u64).await?;
                positions.entry(path).or_default().extend(p);
            }
            drop(charge);
            if file_scoped(&d) {
                replaced.push(d);
            }
        }
        let mut sequence = 0;
        for d in &replaced {
            sequence = sequence.max(sequence_of(d)?);
        }
        let mut added = Vec::with_capacity(positions.len());
        if !positions.is_empty() {
            let group =
                u32::try_from(n).map_err(|_| internal("too many file groups".to_owned()))?;
            let name = delete_file_name(group, self.attempt, &self.write_id, 1, "puffin");
            let location = DataLocations::for_table(self.meta)?.unpartitioned(&name);
            let (bytes, blobs) = {
                let list: Vec<(&str, &RoaringTreemap)> =
                    positions.iter().map(|(p, b)| (p.as_str(), b)).collect();
                dv_puffin(&list, &created_by())?
            };
            held.grow_without_abort(bytes.len()).await?;
            written.data.push(location.clone());
            let runtime = io.scheduler().runtime();
            let size = put(self.table.table.file_io(), runtime, &location, bytes).await?;
            for (path, blob) in positions.keys().zip(blobs) {
                let Some(t) = self.live.get(path.as_str()) else {
                    return Err(internal(format!("a DV of the unknown data file {path}")));
                };
                let f = &t.file.file;
                let partition = partition_struct(self.meta, f.spec_id, &f.partition)?;
                let dv = dv_file(&location, size, blob, path, f.spec_id, partition)?;
                added.push((f.spec_id, dv));
            }
        }
        Ok(Rewritten {
            replaced,
            added,
            sequence,
        })
    }

    /// Charges `held` for `n` positions.
    async fn hold(&self, held: &mut Reservation, n: u64) -> Result<(), KrishivError> {
        let bytes = usize::try_from(n)
            .unwrap_or(usize::MAX)
            .saturating_mul(POSITION_BYTES);
        Ok(held.grow_without_abort(bytes).await?)
    }
}

/// Commits `groups` over `base` as one snapshot; the table's new metadata. From the call on the
/// files belong to it: they are deleted on a failure whose outcome is known.
async fn commit(
    table: &dyn CommitTable,
    cx: CommitContext<'_>,
    base: &TableMetadata,
    groups: &[Rewritten],
    validation: &Validation,
    written: &mut Written,
) -> Result<TableMetadata, KrishivError> {
    let mut sequences = HashMap::new();
    let mut files = Vec::new();
    let mut replaced = BTreeSet::new();
    for g in groups {
        for (spec_id, f) in &g.added {
            sequences.insert(f.file_path().to_owned(), g.sequence);
            files.push((*spec_id, f.clone()));
        }
        replaced.extend(g.replaced.iter().map(|d| delete_key(d)));
    }
    let snapshot_id = snapshot_id(base);
    let mut new = match write_manifests_at(
        cx.io,
        base,
        files,
        None,
        &sequences,
        snapshot_id,
        &random_uuid(),
        &mut written.manifests,
    )
    .await
    {
        Ok(n) => n,
        Err(e) => {
            written.delete().await;
            return Err(e);
        }
    };
    new.removals = Some(Removals {
        delete_files: replaced,
        compaction: Some(Compaction::default()),
        ..Removals::default()
    });
    // From here the commit loop owns the files (§7.4 cleanup; an unknown outcome keeps them).
    written.armed = false;
    let write_id = random_uuid();
    commit_validated(
        table,
        cx,
        base,
        &mut new,
        WriteIds {
            branch: "main",
            write_id: &write_id,
            query_id: None,
            idempotency_key: None,
        },
        validation,
    )
    .await
}

/// What the commit of `groups`, planned at the snapshot `planned`, is checked against (module docs):
/// nothing more than its replaced files on v2, as Java.
fn validation(t: &IcebergTable, planned: Option<i64>, groups: &[Rewritten]) -> Validation {
    if t.table.metadata().format_version() < FormatVersion::V3 {
        return Validation::none();
    }
    Validation {
        checks: Checks {
            added_dvs: true,
            // Also when no DV is written: a rollback may bring back a replaced file but not the
            // DV that stood for it.
            history: true,
            ..Checks::default()
        },
        dvs_for: groups
            .iter()
            .flat_map(|g| &g.added)
            .filter_map(|(_, f)| f.referenced_data_file())
            .collect(),
        // Not the base of this batch, which a commit made before an earlier batch is already in.
        start: Some(planned),
        max_intervening: t.max_intervening,
        ..Validation::none()
    }
}

/// Runs `rewrite_position_delete_files` on `table` (module docs).
///
/// # Errors
/// The options' texts ([`RewriteOptions::parse_position_deletes`]);
/// the memory error past the pool; without partial progress, the commit loop's errors; read and
/// write failures.
pub(crate) async fn rewrite_position_deletes(
    t: &IcebergTable,
    committer: &dyn CommitTable,
    clock: &dyn CommitClock,
    options: &BTreeMap<String, String>,
    memory: &Arc<dyn MemoryPool>,
) -> Result<DeletesRewritten, KrishivError> {
    let meta = t.table.metadata();
    if meta.current_snapshot().is_none() {
        return Ok(DeletesRewritten::default());
    }
    let options = RewriteOptions::parse_position_deletes(
        options,
        meta.properties()
            .get(DELETE_TARGET_FILE_SIZE)
            .map(String::as_str),
    )?;
    let snapshot = t.snapshot(&VersionSpec::Current)?;
    let (scan, _) = t.plan_files(&snapshot).await?;
    let deletes: Vec<Arc<DeleteFileEntry>> = scan
        .delete_files
        .iter()
        .filter(|d| d.kind != DeleteKind::EqualityDelete)
        .cloned()
        .collect();
    let dvs = meta.format_version() >= FormatVersion::V3;
    if dvs && deletes.iter().all(|d| d.kind == DeleteKind::DeletionVector) {
        return Ok(DeletesRewritten::default());
    }
    let mut groups = groups(meta, &deletes, &options)?;
    if dvs {
        groups = join_shared(groups, &scan.tasks);
    }
    if groups.is_empty() {
        return Ok(DeletesRewritten::default());
    }
    let registered = t.registered.clone();
    let locate: Locate = Arc::new(move |path: &str| -> Result<FileRef, KrishivError> {
        let at = registered.paths.locate(path)?;
        Ok(FileRef {
            store: at.store,
            path: at.path,
            size: 0,
            version: VersionToken::Immutable,
            modified_micros: None,
        })
    });
    let rewrite = Rewrite {
        locate,
        table: t,
        meta,
        live: scan
            .tasks
            .iter()
            .map(|f| (f.file.file.path.as_str(), f))
            .collect(),
        memory: ConsumerHandle::register(
            Arc::clone(memory),
            "iceberg-rewrite-position-deletes",
            None,
        ),
        write_id: random_uuid(),
        attempt: unique_u64(),
    };
    let file_io = t.table.file_io();
    let per_commit = if options.partial_progress {
        groups.len().div_ceil(options.max_commits.max(1))
    } else {
        groups.len()
    };
    let mut base = meta.clone();
    let mut done = DeletesRewritten::default();
    let mut ready: Vec<Rewritten> = Vec::with_capacity(per_commit);
    let mut written = Written::on_current_runtime(file_io.clone());
    let mut rest = groups.into_iter().enumerate();
    loop {
        let next = rest.next();
        let last = next.is_none();
        if let Some((n, files)) = next {
            // A failed group's own files go at once; the batch's others stay.
            let mut own = Written::on_current_runtime(file_io.clone());
            let group = if dvs {
                rewrite.group_dvs(n, files, &mut own).await
            } else {
                rewrite.group(n, files, &mut own).await
            };
            match group {
                Ok(g) => {
                    own.armed = false;
                    written.data.append(&mut own.data);
                    ready.push(g);
                }
                Err(e) => {
                    own.delete().await;
                    if !options.partial_progress {
                        written.delete().await;
                        return Err(e);
                    }
                    tracing::warn!(group = n, error = %e, "a position delete group was not rewritten");
                }
            }
        }
        // As Java's commit service: a full batch, or what is left once every group is written.
        if ready.len() >= per_commit || (last && !ready.is_empty()) {
            let batch = std::mem::take(&mut ready);
            let mut files =
                std::mem::replace(&mut written, Written::on_current_runtime(file_io.clone()));
            let cx = CommitContext {
                io: file_io,
                clock,
                max_metadata_bytes: t.max_metadata_bytes(),
            };
            let checks = validation(t, scan.snapshot_id, &batch);
            match commit(committer, cx, &base, &batch, &checks, &mut files).await {
                Ok(m) => {
                    base = m;
                    for g in &batch {
                        done.add(g.result());
                    }
                }
                Err(e) if options.partial_progress => {
                    tracing::warn!(error = %e, "a commit of rewritten position deletes failed");
                }
                Err(e) => return Err(e),
            }
        }
        if last {
            return Ok(done);
        }
    }
}
