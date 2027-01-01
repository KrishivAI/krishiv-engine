// SPDX-License-Identifier: Apache-2.0
//! The prepared half of a two-phase Delta write (0.4 commit protocol §9): what one task staged,
//! as a value another process can commit. The committer that writes it is `write/committer.rs`.
//!
//! A [`PreparedCommit`] holds the staged actions, the metadata they were written against, the
//! files they need (for a live abort) and the task's counts. The read set, the write id and the
//! idempotency key belong to the commit, not to a part, and are arguments of the commit; so
//! will a stream's identity and epoch. Whoever stores a part stores its commit's key beside it.
//!
//! # Encoding
//! The magic `KDPC`, the format version (`u32`), the header's length (`u64`; both little
//! endian), a JSON header, one Arrow IPC stream per batch in the header's order, whose lengths
//! the header holds, then the CRC32C of all of it (`u32`, little endian).
//!
//! A new version reads the one before it. A reader ignores a header field it does not know, so a
//! field may be added under the same version only when a commit without it is still the right
//! commit; one that changes what is committed needs a new version, never a default. A count the
//! bytes do not hold (`rows: null`) is unknown, never 0.

use std::collections::{BTreeMap, HashMap, HashSet};

use arrow_array::RecordBatch;
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use delta_kernel::SnapshotRef;
use delta_kernel::actions::deletion_vector::DeletionVectorDescriptor;
use krishiv_common::checksum::crc32c;
use krishiv_common::error::{
    InternalError, KrishivError, KrishivPreparedCommitCorrupt, KrishivUnsupportedFeature,
};
use object_store::path::Path;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::actions::{CdcFile, TableActions};
use super::run::{remove_actions, strings};
use super::{CommitOperation, ReadSet, StagedCommit, StagedRemoves};

const MAGIC: &[u8; 4] = b"KDPC";
/// The version this build writes, and the newest it reads.
const FORMAT_VERSION: u32 = 1;
/// The magic, the version and the header's length.
const PREFIX: usize = 16;
/// The checksum at the end.
const CHECKSUM: usize = 4;

pub(crate) type Pairs = Vec<(String, Option<String>)>;

/// What makes a commit idempotent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CommitKey {
    /// A batch statement.
    Batch {
        /// The write's id (`commitInfo.tags."krishiv.writeId"`).
        write_id: String,
        /// The user's idempotency key.
        user_key: Option<String>,
    },
}

/// The rows a write changed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct WriteRows {
    pub(crate) inserted: u64,
    pub(crate) updated: u64,
    pub(crate) deleted: u64,
}

/// A task's counts. `None` is unknown.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct TaskCounts {
    /// The rows changed (`None` also for an overwrite: Delta does not count what it removed).
    pub(crate) rows: Option<WriteRows>,
    /// `numCopiedRows` or `numTargetRowsCopied`.
    pub(crate) copied: Option<u64>,
    /// `numOutputRows`.
    pub(crate) output: Option<u64>,
}

impl TaskCounts {
    fn of(operation: CommitOperation, metrics: &Pairs, removes: bool) -> Self {
        let get = |name: &str| number(metric(metrics, name)?);
        let rows = |inserted, updated, deleted| WriteRows {
            inserted,
            updated,
            deleted,
        };
        let output = get("numOutputRows");
        Self {
            rows: match operation {
                CommitOperation::Write if !removes => output.map(|n| rows(n, 0, 0)),
                CommitOperation::Delete => get("numDeletedRows").map(|n| rows(0, 0, n)),
                CommitOperation::Update => get("numUpdatedRows").map(|n| rows(0, n, 0)),
                CommitOperation::Merge => get("numTargetRowsInserted")
                    .zip(get("numTargetRowsUpdated"))
                    .zip(get("numTargetRowsDeleted"))
                    .map(|((i, u), d)| rows(i, u, d)),
                _ => None,
            },
            copied: get(match operation {
                CommitOperation::Merge => "numTargetRowsCopied",
                _ => "numCopiedRows",
            }),
            output,
        }
    }

    /// The counts of both: unknown when either is.
    fn plus(self, other: Self) -> Self {
        let add = |a: Option<u64>, b: Option<u64>| a?.checked_add(b?);
        Self {
            rows: self.rows.zip(other.rows).and_then(|(a, b)| {
                Some(WriteRows {
                    inserted: a.inserted.checked_add(b.inserted)?,
                    updated: a.updated.checked_add(b.updated)?,
                    deleted: a.deleted.checked_add(b.deleted)?,
                })
            }),
            copied: add(self.copied, other.copied),
            output: add(self.output, other.output),
        }
    }
}

/// What one task staged for a commit. Not `Clone`: a part is committed or aborted once.
#[derive(Debug)]
#[cfg_attr(test, derive(Clone))]
pub(crate) struct PreparedCommit {
    table: String,
    /// The table's `metaData` the files were written against.
    metadata: Value,
    operation: CommitOperation,
    operation_parameters: Pairs,
    operation_metrics: Pairs,
    adds: Vec<RecordBatch>,
    removes: Vec<StagedRemoves>,
    dv_updates: Vec<StagedRemoves>,
    dv_descriptors: HashMap<String, DeletionVectorDescriptor>,
    cdc: Vec<CdcFile>,
    user_metadata: Option<String>,
    /// The files the task wrote (store paths).
    pub(crate) files: Vec<Path>,
    pub(crate) counts: TaskCounts,
    /// Read back from bytes: an earlier try may have committed it, so its files may be live.
    /// Not encoded.
    pub(crate) recovered: bool,
}

impl PreparedCommit {
    /// Splits `staged`, written against `snapshot` with the new files `files`, into the commit's
    /// key and read set and the part that can be committed elsewhere.
    pub(crate) fn split(
        staged: StagedCommit,
        snapshot: &SnapshotRef,
        files: Vec<Path>,
    ) -> Result<(CommitKey, ReadSet, Self), KrishivError> {
        let StagedCommit {
            table,
            write_id,
            idempotency_key,
            ingest_marks,
            operation,
            operation_parameters,
            operation_metrics,
            adds,
            removes,
            dv_updates,
            dv_descriptors,
            read_set,
            user_metadata,
            sink,
            actions,
        } = staged;
        let TableActions {
            schema_ops,
            metadata,
            protocol,
            cdc,
            cubes,
            restore,
        } = actions;
        // Only a rearranging commit has cubes, and only a restore puts files back: neither is
        // prepared.
        if sink.is_some()
            || !ingest_marks.is_empty()
            || !schema_ops.is_empty()
            || metadata.is_some()
            || protocol.is_some()
            || !cubes.is_empty()
            || restore.is_some()
        {
            return Err(internal(
                "a prepared Delta commit holds no sink or ingest mark and no metadata or protocol \
                 change",
            ));
        }
        operation_name(operation)?;
        let counts = TaskCounts::of(operation, &operation_metrics, !removes.is_empty());
        let part = Self {
            table,
            metadata: metadata_of(snapshot)?,
            operation,
            operation_parameters,
            operation_metrics,
            adds,
            removes,
            dv_updates,
            dv_descriptors,
            cdc,
            user_metadata,
            files,
            counts,
            recovered: false,
        };
        let key = CommitKey::Batch {
            write_id,
            user_key: idempotency_key,
        };
        Ok((key, read_set, part))
    }

    /// One commit's parts as one part, in the order given: the files of all, the counts and metrics summed.
    ///
    /// # Errors
    /// An internal error without parts; when two parts are not of the same commit or name the same file.
    pub(crate) fn join(parts: Vec<Self>) -> Result<Self, KrishivError> {
        let several = parts.len() > 1;
        let mut parts = parts.into_iter();
        let mut all = parts
            .next()
            .ok_or_else(|| internal("a Delta commit of no prepared parts"))?;
        for part in parts {
            all.append(part)?;
        }
        if several {
            all.check_files_once()?;
        }
        Ok(all)
    }

    /// This part with the files its commit removes, which only the driver knows, and the metrics that tell of them.
    /// Joined parts drop a metric that one of them lacks, so this comes after [`Self::join`].
    pub(crate) fn with_removes(mut self, removes: Vec<StagedRemoves>, metrics: Pairs) -> Self {
        self.removes = removes;
        self.operation_metrics.extend(metrics);
        self.counts = TaskCounts::of(
            self.operation,
            &self.operation_metrics,
            !self.removes.is_empty(),
        );
        self
    }

    /// The `add` rows of the files this part wrote.
    pub(crate) fn adds(&self) -> &[RecordBatch] {
        &self.adds
    }

    /// The one commit of `parts` on `snapshot`, and the sum of their counts.
    pub(crate) fn merge(
        parts: Vec<Self>,
        key: CommitKey,
        read_set: ReadSet,
        snapshot: &SnapshotRef,
    ) -> Result<(StagedCommit, TaskCounts), KrishivError> {
        let all = Self::join(parts)?;
        if all.metadata != metadata_of(snapshot)? {
            return Err(internal(
                "a prepared Delta commit was written against other table metadata",
            ));
        }
        let CommitKey::Batch { write_id, user_key } = key;
        let staged = StagedCommit {
            table: all.table,
            write_id,
            idempotency_key: user_key,
            ingest_marks: krishiv_exec::planner::IngestMarks::default(),
            operation: all.operation,
            operation_parameters: all.operation_parameters,
            operation_metrics: all.operation_metrics,
            adds: all.adds,
            removes: all.removes,
            dv_updates: all.dv_updates,
            dv_descriptors: all.dv_descriptors,
            read_set,
            user_metadata: all.user_metadata,
            sink: None,
            actions: TableActions {
                cdc: all.cdc,
                ..TableActions::default()
            },
        };
        Ok((staged, all.counts))
    }

    fn append(&mut self, part: Self) -> Result<(), KrishivError> {
        if self.table != part.table
            || self.metadata != part.metadata
            || self.operation != part.operation
            || self.operation_parameters != part.operation_parameters
            || self.user_metadata != part.user_metadata
        {
            return Err(internal(
                "the prepared parts of one Delta commit are of different writes",
            ));
        }
        self.operation_metrics = sum_metrics(&self.operation_metrics, &part.operation_metrics);
        self.counts = self.counts.plus(part.counts);
        self.adds.extend(part.adds);
        self.removes.extend(part.removes);
        self.dv_updates.extend(part.dv_updates);
        for (path, descriptor) in part.dv_descriptors {
            if self.dv_descriptors.insert(path, descriptor).is_some() {
                return Err(internal(
                    "two prepared parts of one Delta commit give one file a deletion vector",
                ));
            }
        }
        self.cdc.extend(part.cdc);
        self.files.extend(part.files);
        self.recovered |= part.recovered;
        Ok(())
    }

    /// Two parts that change one file would each lose the other's change, and a file added twice
    /// is counted twice (the same part given twice).
    fn check_files_once(&self) -> Result<(), KrishivError> {
        let mut seen = HashSet::new();
        for rows in self.removes.iter().chain(&self.dv_updates) {
            for file in remove_actions(rows)? {
                if !seen.insert(file.path) {
                    return Err(internal(
                        "two prepared parts of one Delta commit change the same file",
                    ));
                }
            }
        }
        let mut added = HashSet::new();
        for batch in &self.adds {
            let paths = batch
                .column_by_name("path")
                .ok_or_else(|| internal("a prepared Delta commit's add rows have no path"))?;
            for path in strings(paths)? {
                if !added.insert(path) {
                    return Err(internal(
                        "two prepared parts of one Delta commit add the same file",
                    ));
                }
            }
        }
        Ok(())
    }

    /// The part as bytes another process can read. Once they are handed on, the part itself must
    /// not be committed or aborted here too: this value still counts as fresh, and its files
    /// would be deleted under the other process's commit.
    #[cfg_attr(not(test), expect(dead_code, reason = "for the Delta streaming sink"))]
    pub(crate) fn to_bytes(&self) -> Result<Vec<u8>, KrishivError> {
        let mut blobs = Vec::new();
        let mut write = |batch: &RecordBatch| -> Result<usize, KrishivError> {
            let start = blobs.len();
            let mut w = StreamWriter::try_new(&mut blobs, batch.schema_ref()).map_err(encoding)?;
            w.write(batch).map_err(encoding)?;
            w.finish().map_err(encoding)?;
            drop(w);
            Ok(blobs.len() - start)
        };
        let adds = self.adds.iter().map(&mut write).collect::<Result<_, _>>()?;
        let mut selected = |rows: &[StagedRemoves]| {
            rows.iter()
                .map(|r| {
                    if r.selection.len() != r.scan_rows.num_rows() {
                        return Err(encoding("a selection is not as long as its rows"));
                    }
                    Ok(Selected {
                        length: write(&r.scan_rows)?,
                        selection: r.selection.clone(),
                    })
                })
                .collect::<Result<Vec<_>, KrishivError>>()
        };
        let header = Header {
            table: self.table.clone(),
            metadata: self.metadata.clone(),
            operation: operation_name(self.operation)?.to_owned(),
            operation_parameters: self.operation_parameters.clone(),
            operation_metrics: self.operation_metrics.clone(),
            adds,
            removes: selected(&self.removes)?,
            dv_updates: selected(&self.dv_updates)?,
            dv_descriptors: self
                .dv_descriptors
                .iter()
                .map(|(path, d)| (path.clone(), descriptor_json(d)))
                .collect(),
            cdc: self.cdc.iter().map(Cdc::from).collect(),
            user_metadata: self.user_metadata.clone(),
            files: self.files.iter().map(ToString::to_string).collect(),
            counts: self.counts,
        };
        let header = serde_json::to_vec(&header).map_err(encoding)?;
        let mut out = Vec::with_capacity(PREFIX + header.len() + blobs.len() + CHECKSUM);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&(header.len() as u64).to_le_bytes());
        out.extend_from_slice(&header);
        out.extend_from_slice(&blobs);
        out.extend_from_slice(&crc32c(&out).to_le_bytes());
        Ok(out)
    }

    /// Reads what [`Self::to_bytes`] wrote.
    #[cfg_attr(not(test), expect(dead_code, reason = "for the Delta streaming sink"))]
    pub(crate) fn from_bytes(bytes: &[u8]) -> Result<Self, KrishivError> {
        let mut rest = bytes;
        if take(&mut rest, MAGIC.len())? != MAGIC {
            return Err(corrupt("it does not start with its magic"));
        }
        let version = u32::from_le_bytes(array(take(&mut rest, 4)?)?);
        match version {
            FORMAT_VERSION => {}
            0 => return Err(corrupt("its format version is 0")),
            newer => {
                return Err(KrishivUnsupportedFeature {
                    feature: format!(
                        "a prepared Delta commit of format version {newer} (this build reads up \
                         to {FORMAT_VERSION})"
                    ),
                }
                .into());
            }
        }
        // After the version, which says that the last bytes are a checksum.
        let (body, stored) = rest
            .split_last_chunk::<CHECKSUM>()
            .ok_or_else(|| corrupt("it is cut short"))?;
        rest = body;
        let (summed, _) = bytes.split_at(bytes.len() - CHECKSUM);
        if crc32c(summed) != u32::from_le_bytes(*stored) {
            return Err(corrupt(
                "it is cut short or damaged (its checksum does not match)",
            ));
        }
        let length = u64::from_le_bytes(array(take(&mut rest, 8)?)?);
        let length = usize::try_from(length).map_err(corrupt)?;
        let header: Header = serde_json::from_slice(take(&mut rest, length)?).map_err(corrupt)?;
        let adds = header
            .adds
            .iter()
            .map(|n| read_batch(take(&mut rest, *n)?))
            .collect::<Result<_, _>>()?;
        let mut selected = |rows: Vec<Selected>| {
            rows.into_iter()
                .map(|r| {
                    let scan_rows = read_batch(take(&mut rest, r.length)?)?;
                    if r.selection.len() != scan_rows.num_rows() {
                        return Err(corrupt("a selection is not as long as its rows"));
                    }
                    Ok(StagedRemoves {
                        scan_rows,
                        selection: r.selection,
                    })
                })
                .collect::<Result<Vec<_>, KrishivError>>()
        };
        let removes = selected(header.removes)?;
        let dv_updates = selected(header.dv_updates)?;
        if !rest.is_empty() {
            return Err(corrupt("bytes follow its last batch"));
        }
        Ok(Self {
            table: header.table,
            metadata: header.metadata,
            operation: operation_named(&header.operation)?,
            operation_parameters: header.operation_parameters,
            operation_metrics: header.operation_metrics,
            adds,
            removes,
            dv_updates,
            dv_descriptors: header
                .dv_descriptors
                .into_iter()
                .map(|(path, d)| Ok((path, serde_json::from_value(d).map_err(corrupt)?)))
                .collect::<Result<_, KrishivError>>()?,
            cdc: header.cdc.into_iter().map(CdcFile::from).collect(),
            user_metadata: header.user_metadata,
            files: header
                .files
                .iter()
                .map(|p| Path::parse(p).map_err(corrupt))
                .collect::<Result<_, _>>()?,
            counts: header.counts,
            recovered: true,
        })
    }
}

/// The JSON header. The module's "Encoding" says when a new field needs a new [`FORMAT_VERSION`].
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Header {
    table: String,
    metadata: Value,
    operation: String,
    operation_parameters: Pairs,
    operation_metrics: Pairs,
    /// The byte length of each batch.
    adds: Vec<usize>,
    removes: Vec<Selected>,
    dv_updates: Vec<Selected>,
    dv_descriptors: BTreeMap<String, Value>,
    cdc: Vec<Cdc>,
    user_metadata: Option<String>,
    files: Vec<String>,
    #[serde(default)]
    counts: TaskCounts,
}

#[derive(Serialize, Deserialize)]
struct Selected {
    length: usize,
    selection: Vec<bool>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Cdc {
    path: String,
    partition_values: BTreeMap<String, Option<String>>,
    size: i64,
    tags: BTreeMap<String, String>,
}

impl From<&CdcFile> for Cdc {
    fn from(f: &CdcFile) -> Self {
        Self {
            path: f.path.clone(),
            partition_values: f.partition_values.clone().into_iter().collect(),
            size: f.size,
            tags: f.tags.clone(),
        }
    }
}

impl From<Cdc> for CdcFile {
    fn from(f: Cdc) -> Self {
        Self {
            path: f.path,
            partition_values: f.partition_values.into_iter().collect(),
            size: f.size,
            tags: f.tags,
        }
    }
}

/// The descriptor with the log's field names, which the kernel's `Deserialize` reads.
fn descriptor_json(d: &DeletionVectorDescriptor) -> Value {
    json!({
        "storageType": d.storage_type.to_string(),
        "pathOrInlineDv": d.path_or_inline_dv,
        "offset": d.offset,
        "sizeInBytes": d.size_in_bytes,
        "cardinality": d.cardinality,
    })
}

fn metadata_of(snapshot: &SnapshotRef) -> Result<Value, KrishivError> {
    serde_json::to_value(snapshot.table_configuration().metadata()).map_err(encoding)
}

fn operation_name(operation: CommitOperation) -> Result<&'static str, KrishivError> {
    match operation {
        CommitOperation::Write => Ok("WRITE"),
        CommitOperation::Delete => Ok("DELETE"),
        CommitOperation::Update => Ok("UPDATE"),
        CommitOperation::Merge => Ok("MERGE"),
        _ => Err(internal("only a data write can be a prepared Delta commit")),
    }
}

fn operation_named(name: &str) -> Result<CommitOperation, KrishivError> {
    match name {
        "WRITE" => Ok(CommitOperation::Write),
        "DELETE" => Ok(CommitOperation::Delete),
        "UPDATE" => Ok(CommitOperation::Update),
        "MERGE" => Ok(CommitOperation::Merge),
        _ => Err(corrupt("its operation is unknown")),
    }
}

fn metric<'a>(metrics: &'a Pairs, name: &str) -> Option<&'a str> {
    let (_, value) = metrics.iter().find(|(n, _)| n == name)?;
    value.as_deref()
}

fn number(text: &str) -> Option<u64> {
    text.parse().ok()
}

/// The metrics both parts have: counts summed, times (the parts run side by side) the longest.
/// One that a part lacks, or that is not a whole number, is unknown for the commit and left out:
/// the commitInfo of several parts may hold fewer metrics than that of one.
fn sum_metrics(a: &Pairs, b: &Pairs) -> Pairs {
    a.iter()
        .filter_map(|(name, value)| {
            let (x, y) = (number(value.as_deref()?)?, number(metric(b, name)?)?);
            let n = if name.ends_with("TimeMs") {
                x.max(y)
            } else {
                x.checked_add(y)?
            };
            Some((name.clone(), Some(n.to_string())))
        })
        .collect()
}

/// The next `n` bytes of `rest`.
fn take<'a>(rest: &mut &'a [u8], n: usize) -> Result<&'a [u8], KrishivError> {
    let (head, tail) = rest
        .split_at_checked(n)
        .ok_or_else(|| corrupt("it is cut short"))?;
    *rest = tail;
    Ok(head)
}

fn array<const N: usize>(bytes: &[u8]) -> Result<[u8; N], KrishivError> {
    bytes.try_into().map_err(corrupt)
}

fn read_batch(bytes: &[u8]) -> Result<RecordBatch, KrishivError> {
    let mut batches = StreamReader::try_new(bytes, None).map_err(corrupt)?;
    let batch = batches
        .next()
        .ok_or_else(|| corrupt("a batch is missing"))?
        .map_err(corrupt)?;
    if batches.next().is_some() {
        return Err(corrupt("a stream holds more than one batch"));
    }
    Ok(batch)
}

fn corrupt(why: impl std::fmt::Display) -> KrishivError {
    KrishivPreparedCommitCorrupt {
        reason: why.to_string(),
    }
    .into()
}

fn encoding(why: impl std::fmt::Display) -> KrishivError {
    internal(&format!("a prepared Delta commit cannot be written: {why}"))
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

#[cfg(test)]
pub(crate) mod tests;
