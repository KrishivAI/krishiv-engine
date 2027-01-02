// SPDX-License-Identifier: Apache-2.0
//! `rewrite_manifests` (design P3-T027 PR-36e §4.2), as Spark's `RewriteManifestsSparkAction`
//! and Java's `BaseRewriteManifests` (apache-iceberg 1.12.0): the current snapshot's manifests of
//! one partition spec, data and delete manifests apart, rewritten into
//! `ceil(total length / commit.manifest.target-size-bytes)` manifests and committed as one
//! `replace` snapshot through `commit.rs`'s loop.
//!
//! - **Which manifests.** Of the current snapshot, those of the chosen spec (`spec_id`, else
//!   the default spec), per content. A content whose target is one manifest and that has one
//!   matching manifest is left alone; with nothing to rewrite no request is sent and the result
//!   is `0, 0`.
//! - **Entries.** The live entries (`ADDED`/`EXISTING`) of the matching manifests, written as
//!   `EXISTING` with their snapshot ids and explicit sequence numbers (and on v3 their resolved
//!   `first_row_id`), as `merge.rs` copies them. Every entry is held to cluster it and charged
//!   to the procedure's pool (consumer `iceberg-rewrite-manifests`); past the pool the call is
//!   refused with the memory error (no external sort, design §4.2 F9).
//! - **Clustering.** Unpartitioned: the entries in manifest order, split into `target` even
//!   groups. Partitioned: sorted by the partition tuple (or the `sort_by` fields of it) and split
//!   into `target` ranges at even quantiles, a range never splitting equal keys. Java's split is a
//!   Spark range repartition over sampled boundaries, so **which entries share a manifest is a
//!   documented divergence**; what the table reads never differs, and the counts match whenever
//!   the target is one manifest. Each range rolls to a new manifest at 1.2 × the target size
//!   (Java's `RollingManifestWriter`, checked every 250 entries), the size **estimated** from the
//!   replaced manifests' bytes per entry rather than measured (a divergence in where a roll falls).
//! - **Validation.** Before the commit, the active file counts of the new manifests must equal
//!   the replaced ones' (Java's `validateFilesCounts`; `INTERNAL_ERROR`: only a Krishiv bug can
//!   break it). On every attempt each replaced manifest must still be in the base
//!   (`append.rs` `rewritten_list`, Java's "Deleted manifest %s could not be found in the latest
//!   snapshot %d", `KRISHIV_ICEBERG_COMMIT_CONFLICT`); manifests a concurrent append added are
//!   kept. A failure before the loop deletes the manifests written; the loop's §7.4 rules apply
//!   after.
//! - **Memory.** Each held entry is charged by [`entry_bytes`]: its maps, bounds, partition
//!   tuple and lists, sized as hashbrown lays them out. `read_copies` parses one whole manifest
//!   before its entries are charged, so one manifest's entries are held uncharged at a time,
//!   bounded by `max_metadata_bytes`.
//! - **Cancellation (design §6.5).** Dropping the call before the commit loop starts deletes the
//!   manifests written so far (a [`Written`] guard, in a task on the caller's runtime); once the
//!   loop has started, its cancellation rules hold (`commit.rs`: an unknown outcome keeps them).

use std::cmp::Ordering;
use std::sync::Arc;

use iceberg::io::FileIO;
use iceberg::spec::{
    Datum, FormatVersion, Literal, ManifestContentType, ManifestFile, ManifestStatus,
    PartitionSpec, PrimitiveLiteral, TableMetadata,
};
use krishiv_common::error::{InternalError, KrishivError, KrishivIcebergProcedureArgument};

use super::super::append::{NewManifests, WriteIds, metadata_dir};
use super::super::commit::{CommitClock, CommitContext, CommitTable, commit_append};
use super::super::manifest_read::MetadataReader;
use super::super::merge::{CopiedEntry, MergeConfig, manifest_writer, read_copies};
use super::super::rolling::{ROWS_DIVISOR, divide};
use super::super::sink::{Written, random_uuid, snapshot_id};
use super::super::storage::from_iceberg;
use super::expire::Charge;

/// The procedure's arguments after binding.
#[derive(Debug, Clone, Default)]
pub(crate) struct RewriteManifestsArgs {
    /// `spec_id`: the spec whose manifests are rewritten; the default spec when `None`.
    pub(crate) spec_id: Option<i64>,
    /// `sort_by`: the partition fields the entries are clustered by; every field when `None`.
    pub(crate) sort_by: Option<Vec<String>>,
}

/// The result row: `rewritten_manifests_count`, `added_manifests_count`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ManifestsRewritten {
    /// Manifests replaced.
    pub(crate) rewritten: usize,
    /// Manifests written.
    pub(crate) added: usize,
}

/// Java's `RollingManifestWriter` target: 1.2 × the manifest target size.
const ROLL_FACTOR: f64 = 1.2;

fn argument(message: String) -> KrishivError {
    KrishivIcebergProcedureArgument { message }.into()
}

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// Java's `PartitionSpec.toString`: `[`, then per field a new line, two spaces and
/// `<field id>: <name>: <transform>(<source id>)`, a new line when any, `]`.
fn spec_text(spec: &PartitionSpec) -> String {
    let mut s = String::from("[");
    for f in spec.fields() {
        s.push_str(&format!(
            "\n  {}: {}: {}({})",
            f.field_id, f.name, f.transform, f.source_id
        ));
    }
    if !spec.fields().is_empty() {
        s.push('\n');
    }
    s.push(']');
    s
}

/// The spec the call rewrites and the positions of its fields entries are clustered by.
///
/// # Errors
/// Java's texts (`KRISHIV_ICEBERG_PROCEDURE_ARGUMENT`): an unknown `spec_id`, an empty
/// `sort_by`, a `sort_by` name the spec lacks.
pub(crate) fn check(
    meta: &TableMetadata,
    args: &RewriteManifestsArgs,
) -> Result<(Arc<PartitionSpec>, Vec<usize>), KrishivError> {
    let spec = match args.spec_id {
        Some(id) => i32::try_from(id)
            .ok()
            .and_then(|id| meta.partition_spec_by_id(id))
            .cloned()
            .ok_or_else(|| argument(format!("Invalid spec id {id}")))?,
        None => Arc::clone(meta.default_partition_spec()),
    };
    let fields = spec.fields();
    let positions = match &args.sort_by {
        None => (0..fields.len()).collect(),
        Some(names) if names.is_empty() => {
            return Err(argument(
                "sort_by must not be empty when provided".to_owned(),
            ));
        }
        Some(names) => {
            let missing: Vec<&str> = names
                .iter()
                .filter(|n| !fields.iter().any(|f| &f.name == *n))
                .map(String::as_str)
                .collect();
            if !missing.is_empty() {
                return Err(argument(format!(
                    "Cannot set manifest sorting because specified field(s) [{}] were not found \
                     in current partition spec {}. Spec ID {}",
                    missing.join(", "),
                    spec_text(&spec),
                    spec.spec_id()
                )));
            }
            names
                .iter()
                .filter_map(|n| fields.iter().position(|f| &f.name == n))
                .collect()
        }
    };
    Ok((spec, positions))
}

/// Java's `hasFileCounts` precondition (added, existing and deleted counts present; a
/// `ValidationException`) and the active file count of `manifests`.
fn active_files(manifests: &[ManifestFile]) -> Result<u64, KrishivError> {
    let mut n = 0_u64;
    for m in manifests {
        let (Some(added), Some(existing), Some(_)) = (
            m.added_files_count,
            m.existing_files_count,
            m.deleted_files_count,
        ) else {
            return Err(argument(format!(
                "No file counts in manifest: {}",
                m.manifest_path
            )));
        };
        n = n
            .saturating_add(u64::from(added))
            .saturating_add(u64::from(existing));
    }
    Ok(n)
}

/// The clustering key of `e`: its partition values at `positions`.
fn key(e: &CopiedEntry, positions: &[usize]) -> Vec<Option<PrimitiveLiteral>> {
    let partition = e.file.partition();
    positions
        .iter()
        .map(|&i| {
            partition
                .iter()
                .nth(i)
                .flatten()
                .and_then(iceberg::spec::Literal::as_primitive_literal)
        })
        .collect()
}

/// Nulls first, then by value (iceberg-rust's literal order; floats ordered totally).
fn compare(a: &[Option<PrimitiveLiteral>], b: &[Option<PrimitiveLiteral>]) -> Ordering {
    for (x, y) in a.iter().zip(b) {
        let o = match (x, y) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            (Some(x), Some(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
        };
        if o != Ordering::Equal {
            return o;
        }
    }
    Ordering::Equal
}

/// `entries` in `target` groups (module docs): in order when `positions` is empty, else sorted
/// by key and cut at even quantiles moved forward past equal keys.
pub(crate) fn cluster(
    entries: Vec<CopiedEntry>,
    positions: &[usize],
    target: usize,
) -> Vec<Vec<CopiedEntry>> {
    let target = target.max(1);
    if positions.is_empty() {
        return divide(entries, target)
            .into_iter()
            .filter(|g| !g.is_empty())
            .collect();
    }
    let mut keyed: Vec<(Vec<Option<PrimitiveLiteral>>, CopiedEntry)> = entries
        .into_iter()
        .map(|e| (key(&e, positions), e))
        .collect();
    keyed.sort_by(|a, b| compare(&a.0, &b.0));
    let n = keyed.len();
    let size = n.div_ceil(target).max(1);
    let mut groups = Vec::with_capacity(target.min(n));
    let mut current: Vec<CopiedEntry> = Vec::with_capacity(size);
    let mut previous: Option<Vec<Option<PrimitiveLiteral>>> = None;
    for (k, e) in keyed {
        let full = current.len() >= size;
        let same = previous
            .as_ref()
            .is_some_and(|p| compare(p, &k) == Ordering::Equal);
        if full && !same && groups.len() + 1 < target {
            groups.push(std::mem::take(&mut current));
        }
        current.push(e);
        previous = Some(k);
    }
    if !current.is_empty() {
        groups.push(current);
    }
    groups
}

/// The heap bytes a hash map of `len` entries of `slot` bytes holds: hashbrown's buckets (a
/// power of two, at most 7/8 full), each a slot and one control byte, plus one group of control
/// bytes. A map grown one insert at a time holds at most twice this.
pub(crate) fn map_bytes(len: usize, slot: usize) -> usize {
    if len == 0 {
        return 0;
    }
    len.saturating_mul(8)
        .div_ceil(7)
        .next_power_of_two()
        .saturating_mul(slot.saturating_add(1))
        .saturating_add(16)
}

/// The heap bytes of a primitive value beyond its inline size.
fn literal_heap(l: &PrimitiveLiteral) -> usize {
    match l {
        PrimitiveLiteral::String(s) => s.len(),
        PrimitiveLiteral::Binary(b) => b.len(),
        _ => 0,
    }
}

/// The memory one held entry is charged: the entry itself, its path, the four count maps, the
/// two bound maps with their values' heap bytes, the partition tuple, split offsets, equality
/// ids and key metadata.
pub(crate) fn entry_bytes(e: &CopiedEntry) -> usize {
    let f = &e.file;
    let counts = [
        f.column_sizes().len(),
        f.value_counts().len(),
        f.null_value_counts().len(),
        f.nan_value_counts().len(),
    ]
    .into_iter()
    .map(|n| map_bytes(n, size_of::<(i32, u64)>()))
    .fold(0_usize, usize::saturating_add);
    let bound_slot = size_of::<(i32, Datum)>();
    let bounds = map_bytes(f.lower_bounds().len(), bound_slot)
        .saturating_add(map_bytes(f.upper_bounds().len(), bound_slot))
        .saturating_add(
            f.lower_bounds()
                .values()
                .chain(f.upper_bounds().values())
                .map(|d| literal_heap(d.literal()))
                .sum(),
        );
    let partition = f.partition();
    let partition = partition
        .fields()
        .len()
        .saturating_mul(size_of::<Option<Literal>>())
        .saturating_add(
            partition
                .iter()
                .flatten()
                .map(|l| match l {
                    Literal::Primitive(p) => literal_heap(p),
                    _ => 0,
                })
                .sum(),
        );
    let lists = f.split_offsets().map_or(0, <[i64]>::len) * size_of::<i64>()
        + f.equality_ids().map_or(0, |v| v.len()) * size_of::<i32>()
        + f.key_metadata().map_or(0, <[u8]>::len);
    size_of::<CopiedEntry>()
        .saturating_add(f.file_path().len())
        .saturating_add(counts)
        .saturating_add(bounds)
        .saturating_add(partition)
        .saturating_add(lists)
}

/// Where the rewrite writes: the table, names and the manifests written so far (deleted on a
/// failure, or when the call is dropped, until the commit loop owns them).
struct Writing<'a> {
    io: &'a FileIO,
    meta: &'a TableMetadata,
    snapshot_id: i64,
    prefix: String,
    next: usize,
    written: Written,
}

impl Writing<'_> {
    /// One group's manifests of `content` for spec `spec_id`, rolled at `roll_entries`.
    async fn write_group(
        &mut self,
        spec_id: i32,
        content: ManifestContentType,
        group: Vec<CopiedEntry>,
        roll_entries: usize,
    ) -> Result<Vec<ManifestFile>, KrishivError> {
        let mut out = Vec::new();
        let mut rest = group;
        while !rest.is_empty() {
            let take = roll_entries.min(rest.len());
            let tail = rest.split_off(take);
            let path = format!("{}{}.avro", self.prefix, self.next);
            self.next += 1;
            self.written.manifests.push(path.clone());
            let mut writer = manifest_writer(
                self.io,
                &path,
                self.meta,
                self.snapshot_id,
                spec_id,
                content,
            )?;
            for e in rest {
                let data = e.explicit_data(&path)?;
                let file = e.explicit_file(&path)?;
                writer
                    .add_existing_file(e.file, e.snapshot_id, data, Some(file))
                    .map_err(from_iceberg)?;
            }
            out.push(writer.write_manifest_file().await.map_err(from_iceberg)?);
            rest = tail;
        }
        Ok(out)
    }
}

/// The number of entries a manifest holds before it rolls: the first multiple of 250 whose
/// estimated length reaches 1.2 × `target_bytes`, at `bytes_per_entry` (module docs).
pub(crate) fn roll_entries(target_bytes: i64, bytes_per_entry: f64) -> usize {
    if bytes_per_entry <= 0.0 {
        return usize::MAX;
    }
    #[expect(
        clippy::cast_precision_loss,
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "an estimate of a count, clamped to at least one roll interval"
    )]
    let entries = ((target_bytes as f64) * ROLL_FACTOR / bytes_per_entry).ceil() as usize;
    entries
        .div_ceil(ROWS_DIVISOR)
        .max(1)
        .saturating_mul(ROWS_DIVISOR)
}

/// Runs `rewrite_manifests` on `table` (module docs).
///
/// # Errors
/// [`check`]'s texts; "No file counts in manifest: %s"; the memory error past the pool;
/// `INTERNAL_ERROR` when the active file counts differ; the commit loop's errors
/// (`KRISHIV_ICEBERG_COMMIT_CONFLICT` when a replaced manifest left the table); read and write
/// failures.
pub(crate) async fn rewrite_manifests(
    table: &dyn CommitTable,
    files: MetadataReader<'_>,
    clock: &dyn CommitClock,
    args: &RewriteManifestsArgs,
    memory: Option<&Arc<dyn krishiv_memory::MemoryPool>>,
) -> Result<ManifestsRewritten, KrishivError> {
    let MetadataReader {
        io,
        max_bytes: max_metadata_bytes,
        ..
    } = files;
    let meta = table.load(true).await?;
    let (spec, positions) = check(&meta, args)?;
    let Some(current) = meta.current_snapshot() else {
        return Ok(ManifestsRewritten::default());
    };
    let version = meta.format_version();
    let target_bytes = MergeConfig::from_properties(meta.properties())?
        .target_size_bytes
        .max(1);
    let manifests = files.manifests(&meta, current).await?;
    let snapshot_id = snapshot_id(&meta);
    let commit_uuid = random_uuid();
    let mut writing = Writing {
        io,
        meta: &meta,
        snapshot_id,
        prefix: format!("{}/{commit_uuid}-m", metadata_dir(&meta)),
        next: 0,
        written: Written::on_current_runtime(io.clone()),
    };
    let planned = plan_and_write(
        &mut writing,
        &meta,
        &manifests,
        &spec,
        &positions,
        target_bytes,
        version,
        max_metadata_bytes,
        memory,
    )
    .await;
    let (replaced, added) = match planned {
        Ok(p) => p,
        Err(e) => {
            writing.written.delete().await;
            return Err(e);
        }
    };
    // From here the commit loop owns the manifests (§7.4 cleanup; an unknown outcome keeps them).
    writing.written.armed = false;
    if replaced.is_empty() {
        return Ok(ManifestsRewritten::default());
    }
    let result = ManifestsRewritten {
        rewritten: replaced.len(),
        added: added.len(),
    };
    let write_id = random_uuid();
    let mut new = NewManifests::rewrite(snapshot_id, commit_uuid, added, replaced);
    new.keys = files.keys.cloned();
    commit_append(
        table,
        CommitContext {
            io,
            clock,
            max_metadata_bytes,
        },
        &meta,
        &mut new,
        WriteIds {
            branch: "main",
            write_id: &write_id,
            query_id: None,
            idempotency_key: None,
            extra: &[],
        },
    )
    .await?;
    Ok(result)
}

/// The replaced manifests' paths and the written manifests, data then deletes.
#[expect(
    clippy::too_many_arguments,
    reason = "the rewrite's inputs, read once by the caller"
)]
async fn plan_and_write(
    w: &mut Writing<'_>,
    meta: &TableMetadata,
    manifests: &[ManifestFile],
    spec: &PartitionSpec,
    positions: &[usize],
    target_bytes: i64,
    version: FormatVersion,
    max_metadata_bytes: u64,
    memory: Option<&Arc<dyn krishiv_memory::MemoryPool>>,
) -> Result<(Vec<String>, Vec<ManifestFile>), KrishivError> {
    let mut charge = Charge::new(memory, "iceberg-rewrite-manifests");
    let mut replaced = Vec::new();
    let mut added = Vec::new();
    for content in [ManifestContentType::Data, ManifestContentType::Deletes] {
        let matching: Vec<ManifestFile> = manifests
            .iter()
            .filter(|m| m.content == content && m.partition_spec_id == spec.spec_id())
            .cloned()
            .collect();
        if matching.is_empty() {
            continue;
        }
        let old_active = active_files(&matching)?;
        let total: i64 = matching
            .iter()
            .map(|m| m.manifest_length.max(0))
            .fold(0_i64, i64::saturating_add);
        let target = usize::try_from(
            total.div_euclid(target_bytes) + i64::from(total.rem_euclid(target_bytes) != 0),
        )
        .unwrap_or(usize::MAX)
        .max(1);
        if target == 1 && matching.len() == 1 {
            continue;
        }
        let mut entries = Vec::new();
        for m in &matching {
            let live: Vec<CopiedEntry> = read_copies(w.io, meta, m, version, max_metadata_bytes)
                .await?
                .into_iter()
                .filter(|e| e.status != ManifestStatus::Deleted)
                .collect();
            charge.bytes(live.iter().map(entry_bytes).sum()).await?;
            entries.extend(live);
        }
        #[expect(
            clippy::cast_precision_loss,
            reason = "an estimate of the encoded bytes per entry"
        )]
        let per_entry = total as f64 / entries.len().max(1) as f64;
        let roll = roll_entries(target_bytes, per_entry);
        let mut written = Vec::new();
        // Java's `spec.isUnpartitioned()`: no fields, or only `void` ones.
        let positions = if spec.is_unpartitioned() {
            &[][..]
        } else {
            positions
        };
        for group in cluster(entries, positions, target) {
            written.extend(w.write_group(spec.spec_id(), content, group, roll).await?);
        }
        let new_active = active_files(&written)?;
        if new_active != old_active {
            return Err(internal(format!(
                "Replaced and created manifests must have the same number of active files: \
                 {new_active} (new), {old_active} (old)"
            )));
        }
        replaced.extend(matching.into_iter().map(|m| m.manifest_path));
        added.extend(written);
    }
    Ok((replaced, added))
}
