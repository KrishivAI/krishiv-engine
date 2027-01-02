// SPDX-License-Identifier: Apache-2.0
//! `cherrypick_snapshot` and `publish_changes`, as Java's `CherryPickOperation` and `WapUtil`
//! (apache-iceberg 1.12.0): the changes of a snapshot that is not on `main` are put on `main`.
//!
//! - **Fast-forward.** When the picked snapshot's parent is `main`'s current snapshot (or both
//!   are absent), `main` moves to the picked snapshot and no snapshot is added (`refs.rs`).
//! - **Copy.** Otherwise an append's added data files, or a dynamic overwrite's added and removed
//!   ones, are committed as a new snapshot through `commit.rs`'s loop, with `source-snapshot-id`
//!   and, for a staged write, `published-wap-id` in its summary. Any other operation is refused.
//! - **Checks.** [`Pick::check`] runs on the base and again on every rebase (`validate.rs`): the
//!   snapshot must still be in the table, it or a copy of it must not be on `main` already, its
//!   WAP id must not be published, and a dynamic overwrite's partitions must have no file added
//!   since its parent. A request without an answer is sent again only after a load that
//!   still shows the snapshot.
//!
//! The picked snapshot's data files stay referenced by that snapshot, so a failed copy must never
//! delete them: they are not handed to the loop as files of this write.
//!
//! Divergence: when `main` moves during a copy so that a fast-forward became possible, a copy is
//! still made. The rows are the same.
//!
//! [`publish`] also refuses a WAP id of several snapshots, on every metadata it reads: the one it
//! takes the snapshot from, and the one each request is built on. A second snapshot staged after
//! the last of these is not seen, by a copy or by a fast-forward: no requirement of a commit can
//! name a WAP id. Bringing that one to `main` later is refused as published already, within the
//! limit below.
//!
//! The same goes for an expiry of the picked snapshot after the last load: a request asserts only
//! where `main` is, so a copy then names files the expiry may have deleted.
//!
//! A limit, in Java too (`WapUtil.isWapIdPublished`, `lookupAncestorBySourceSnapshot`): the checks
//! look at the snapshots of `main` the table still holds. A copy leaves the picked snapshot where it
//! is, so once the copy has expired and the picked snapshot has not, a repeated call is not noticed.
//!
//! A snapshot that is neither an append nor a dynamic overwrite (a `DELETE`, `UPDATE` or `MERGE`)
//! only moves `main` forward, and its WAP id is not looked up first, as in `CherryPickOperation`.

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;

use iceberg::io::FileIO;
use iceberg::spec::{
    DataFile, Literal, ManifestContentType, ManifestStatus, Operation, PrimitiveLiteral,
    PrimitiveType, Snapshot, TableMetadata, Type,
};
use krishiv_common::error::KrishivError;

use super::refs::{RefChange, ancestors, change_refs, refused};
use crate::iceberg_v0::append::{WAP_ID_PROP as WAP_ID, WriteIds, write_new_manifests};
use crate::iceberg_v0::commit::{CommitContext, CommitTable, commit_validated};
use crate::iceberg_v0::filter::{PartitionKey, Removals, partition_key};
use crate::iceberg_v0::manifest_avro;
use crate::iceberg_v0::manifest_read::read_manifest;
use crate::iceberg_v0::scan::{content_file, partition_specs, read_manifest_files};
use crate::iceberg_v0::sink::{random_uuid, snapshot_id};
use crate::iceberg_v0::storage::from_iceberg;
use crate::iceberg_v0::validate::Validation;

const PUBLISHED_WAP_ID: &str = "published-wap-id";
const SOURCE_SNAPSHOT_ID: &str = "source-snapshot-id";
const REPLACE_PARTITIONS: &str = "replace-partitions";
/// What an encrypted manifest stops here.
const ENCRYPTED: &str = "a cherry-pick of an Iceberg snapshot with encrypted manifests";

/// A snapshot being copied to `main`: what its checks need on every base.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Pick {
    snapshot_id: i64,
    parent: Option<i64>,
    wap_id: Option<String>,
    /// The snapshot was named by its WAP id, which no other may carry.
    by_wap_id: bool,
    /// The partitions a dynamic overwrite replaced; `None` for an append.
    replaced: Option<HashSet<PartitionKey>>,
}

impl Pick {
    /// The picked snapshot is still in `m`: once it expired, its files may be deleted.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` when it is not.
    pub(crate) fn check_held(&self, m: &TableMetadata) -> Result<(), KrishivError> {
        held(m, self.snapshot_id).map(|_| ())
    }

    /// [`Self::check_held`], then Java's `CherryPickOperation.validate` on `m`.
    ///
    /// # Errors
    /// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` with Java's text; read failures.
    pub(crate) async fn check(
        &self,
        io: &FileIO,
        m: &TableMetadata,
        max_bytes: u64,
    ) -> Result<(), KrishivError> {
        let id = self.snapshot_id;
        self.check_held(m)?;
        if self.by_wap_id
            && let Some(wap_id) = &self.wap_id
        {
            staged_as(m, wap_id)?;
        }
        let main = ancestors(m, m.current_snapshot_id());
        if main.contains(&id) {
            return refused(format!(
                "Cannot cherrypick snapshot {id}: already an ancestor"
            ));
        }
        let source = id.to_string();
        let copy = main
            .iter()
            .find(|a| property(m, **a, SOURCE_SNAPSHOT_ID) == Some(source.as_str()));
        if let Some(copy) = copy {
            return refused(format!(
                "Cannot cherrypick snapshot {id}: already picked to create ancestor {copy}"
            ));
        }
        if let Some(replaced) = &self.replaced {
            self.check_replaced(io, m, &main, replaced, max_bytes)
                .await?;
        }
        check_wap(m, &main, self.wap_id.as_deref())
    }

    /// Java's `validateReplacedPartitions`: no snapshot of `main` since the picked one's parent
    /// added a file to a partition it replaced.
    async fn check_replaced(
        &self,
        io: &FileIO,
        m: &TableMetadata,
        main: &[i64],
        replaced: &HashSet<PartitionKey>,
        max_bytes: u64,
    ) -> Result<(), KrishivError> {
        if main.is_empty() {
            return Ok(());
        }
        if let Some(parent) = self.parent
            && !main.contains(&parent)
        {
            return refused(format!(
                "Cannot cherry-pick overwrite, based on non-ancestor of the current state: {parent}"
            ));
        }
        for id in main.iter().take_while(|id| Some(**id) != self.parent) {
            let Some(s) = m.snapshot_by_id(*id) else {
                continue;
            };
            let changes = changed_files(io, m, s, max_bytes).await?;
            for ((spec_id, file), key) in changes.added.iter().zip(keys(m, &changes.added)) {
                if key.is_some_and(|k| replaced.contains(&k)) {
                    return refused(format!(
                        "Cannot cherry-pick replace partitions with changed partition: {}",
                        partition_text(m, *spec_id, file)
                    ));
                }
            }
        }
        Ok(())
    }
}

/// The snapshot `id` of `m`.
fn held(m: &TableMetadata, id: i64) -> Result<&Arc<Snapshot>, KrishivError> {
    match m.snapshot_by_id(id) {
        Some(s) => Ok(s),
        None => refused(format!("Cannot cherry-pick unknown snapshot ID: {id}")),
    }
}

/// `key` of the summary of snapshot `id`.
fn property<'a>(m: &'a TableMetadata, id: i64, key: &str) -> Option<&'a str> {
    m.snapshot_by_id(id)?
        .summary()
        .additional_properties
        .get(key)
        .map(String::as_str)
}

/// Java's `WapUtil.validateWapPublish`: no snapshot of `main` was staged or published as `wap_id`.
fn check_wap(m: &TableMetadata, main: &[i64], wap_id: Option<&str>) -> Result<(), KrishivError> {
    let Some(wap) = wap_id.filter(|w| !w.is_empty()) else {
        return Ok(());
    };
    let published = main.iter().any(|id| {
        [WAP_ID, PUBLISHED_WAP_ID]
            .iter()
            .any(|key| property(m, *id, key) == Some(wap))
    });
    if published {
        return refused(format!(
            "Duplicate request to cherry pick wap id that was published already: {wap}"
        ));
    }
    Ok(())
}

/// The data files a snapshot added and removed, each with its spec id.
#[derive(Default)]
struct Changes {
    added: Vec<(i32, DataFile)>,
    removed: Vec<(i32, DataFile)>,
}

/// Java's `SnapshotChanges` for data files: the `ADDED` and `DELETED` entries of the data
/// manifests `s` itself wrote.
async fn changed_files(
    io: &FileIO,
    m: &TableMetadata,
    s: &Snapshot,
    max_bytes: u64,
) -> Result<Changes, KrishivError> {
    let mut out = Changes::default();
    let list =
        read_manifest_files(io, s.manifest_list(), m.format_version() as u8, max_bytes).await?;
    for f in list {
        if f.content != ManifestContentType::Data || f.added_snapshot_id != s.snapshot_id() {
            continue;
        }
        let bytes = read_manifest(io, &f, ENCRYPTED, max_bytes).await?;
        let (entries, _) = manifest_avro::parse_avro(&bytes)
            .map_err(from_iceberg)?
            .into_parts();
        for e in entries {
            let to = match e.status() {
                ManifestStatus::Added => &mut out.added,
                ManifestStatus::Deleted => &mut out.removed,
                ManifestStatus::Existing => continue,
            };
            to.push((f.partition_spec_id, e.data_file().clone()));
        }
    }
    Ok(out)
}

/// The partition of each of `files`; `None` for one that does not fit its spec.
fn keys(m: &TableMetadata, files: &[(i32, DataFile)]) -> Vec<Option<PartitionKey>> {
    let schema = m.current_schema();
    let specs = partition_specs(m, schema);
    files
        .iter()
        .map(|(spec_id, f)| partition_key(&specs, *spec_id, &content_file(f, *spec_id).partition))
        .collect()
}

/// A file's partition as Java's `PartitionData.toString` prints it: the stored values, so a
/// `days` partition is a day number.
fn partition_text(m: &TableMetadata, spec_id: i32, file: &DataFile) -> String {
    let spec = m.partition_spec_by_id(spec_id);
    let types = spec.and_then(|s| s.partition_type(m.current_schema()).ok());
    let parts: Vec<String> = file
        .partition()
        .iter()
        .enumerate()
        .map(|(i, value)| {
            let name = spec
                .and_then(|s| s.fields().get(i))
                .map_or("?", |f| f.name.as_str());
            let ty = types
                .as_ref()
                .and_then(|t| t.fields().get(i))
                .and_then(|f| match f.field_type.as_ref() {
                    Type::Primitive(p) => Some(p),
                    _ => None,
                });
            format!("{name}={}", value_text(value, ty))
        })
        .collect();
    format!("PartitionData{{{}}}", parts.join(", "))
}

fn value_text(value: Option<&Literal>, ty: Option<&PrimitiveType>) -> String {
    let Some(Literal::Primitive(p)) = value else {
        return "null".to_owned();
    };
    match p {
        PrimitiveLiteral::Boolean(v) => v.to_string(),
        PrimitiveLiteral::Int(v) => v.to_string(),
        PrimitiveLiteral::Long(v) => v.to_string(),
        PrimitiveLiteral::Float(v) => format!("{:?}", v.0),
        PrimitiveLiteral::Double(v) => format!("{:?}", v.0),
        PrimitiveLiteral::String(v) => v.clone(),
        PrimitiveLiteral::Int128(v) => {
            let scale = match ty {
                Some(PrimitiveType::Decimal { scale, .. }) => *scale as usize,
                _ => 0,
            };
            decimal_text(*v, scale)
        }
        PrimitiveLiteral::UInt128(v) => {
            let hex = format!("{v:032x}");
            let part = |from: usize, to: usize| hex.get(from..to).unwrap_or_default().to_owned();
            [
                part(0, 8),
                part(8, 12),
                part(12, 16),
                part(16, 20),
                part(20, 32),
            ]
            .join("-")
        }
        other => format!("{other:?}"),
    }
}

/// `unscaled` with `scale` digits after the point.
fn decimal_text(unscaled: i128, scale: usize) -> String {
    let sign = if unscaled < 0 { "-" } else { "" };
    let digits = format!("{:0>width$}", unscaled.unsigned_abs(), width = scale + 1);
    let (whole, fraction) = digits.split_at(digits.len() - scale);
    if scale == 0 {
        format!("{sign}{whole}")
    } else {
        format!("{sign}{whole}.{fraction}")
    }
}

/// The snapshot of `m` staged as `wap_id`, if any.
///
/// # Errors
/// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` when several are: Java's text, then their ids.
pub(super) fn staged_as(m: &TableMetadata, wap_id: &str) -> Result<Option<i64>, KrishivError> {
    let mut staged: Vec<i64> = m
        .snapshots()
        .map(|s| s.snapshot_id())
        .filter(|id| property(m, *id, WAP_ID) == Some(wap_id))
        .collect();
    staged.sort_unstable();
    if staged.len() > 1 {
        let ids: Vec<String> = staged.iter().map(i64::to_string).collect();
        return refused(format!(
            "Cannot apply non-unique WAP ID. Found multiple snapshots with WAP ID '{wap_id}': \
             {}. Expire all but one of them (expire_snapshots with snapshot_ids) and call the \
             procedure again",
            ids.join(", ")
        ));
    }
    Ok(staged.first().copied())
}

/// `publish_changes(table, wap_id)`: [`pick`] of the snapshot staged as `wap_id`. Several are
/// refused as in Java, also two runs of one write (one idempotency key) that both staged theirs:
/// picking one would leave the other staged, and a later call could add the same rows again.
///
/// # Errors
/// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` when no snapshot has the id, or several do (Java's text,
/// then their ids); as [`pick`].
pub(crate) async fn publish(
    table: &dyn CommitTable,
    cx: CommitContext<'_>,
    wap_id: &str,
) -> Result<(i64, i64), KrishivError> {
    let meta = table.load(true).await?;
    let Some(id) = staged_as(&meta, wap_id)? else {
        return refused(format!("Cannot apply unknown WAP ID '{wap_id}'"));
    };
    pick_from(table, cx, meta, id, true).await
}

/// `cherrypick_snapshot(table, snapshot_id)`: the picked snapshot and `main`'s after it.
///
/// # Errors
/// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` with Java's text when the snapshot cannot be picked;
/// the commit loops' errors; read and write failures.
pub(crate) async fn pick(
    table: &dyn CommitTable,
    cx: CommitContext<'_>,
    id: i64,
) -> Result<(i64, i64), KrishivError> {
    let meta = table.load(true).await?;
    pick_from(table, cx, meta, id, false).await
}

/// [`pick`] from the metadata `meta`; `by_wap_id` as in [`Pick`].
async fn pick_from(
    table: &dyn CommitTable,
    cx: CommitContext<'_>,
    mut meta: TableMetadata,
    id: i64,
    by_wap_id: bool,
) -> Result<(i64, i64), KrishivError> {
    let picked = Arc::clone(held(&meta, id)?);
    let main = ancestors(&meta, meta.current_snapshot_id());
    let summary = picked.summary();
    let overwrite = summary.operation == Operation::Overwrite
        && summary
            .additional_properties
            .get(REPLACE_PARTITIONS)
            .is_some_and(|v| v.eq_ignore_ascii_case("true"));
    let copies = summary.operation == Operation::Append || overwrite;
    let parent = picked.parent_snapshot_id();
    let wap_id = property(&meta, id, WAP_ID).map(str::to_owned);
    if overwrite && parent.is_some_and(|p| !main.contains(&p)) {
        return refused(format!(
            "Cannot cherry-pick overwrite not based on an ancestor of the current state: {id}"
        ));
    }
    if copies {
        check_wap(&meta, &main, wap_id.as_deref())?;
    }
    if meta.current_snapshot_id() == parent {
        let change = RefChange::CherryPick {
            snapshot_id: id,
            wap_id: wap_id.clone().filter(|_| by_wap_id),
        };
        let moved = change_refs(table, cx, &change).await?;
        if moved.after == Some(id) {
            return Ok((id, id));
        }
        // `main` moved first: go on from where it is now.
        meta = table.load(true).await?;
        held(&meta, id)?;
    }
    if !copies {
        return refused(format!(
            "Cannot cherry-pick snapshot {id}: not append, dynamic overwrite, or fast-forward"
        ));
    }

    let changes = changed_files(cx.io, &meta, &picked, cx.max_metadata_bytes).await?;
    let pick = Pick {
        snapshot_id: id,
        parent,
        wap_id,
        by_wap_id,
        replaced: overwrite.then(|| keys(&meta, &changes.added).into_iter().flatten().collect()),
    };
    pick.check(cx.io, &meta, cx.max_metadata_bytes).await?;
    let removed: BTreeSet<String> = changes
        .removed
        .iter()
        .map(|(_, f)| f.file_path().to_owned())
        .collect();
    if !removed.is_empty() {
        check_live(cx, &meta, &removed).await?;
    }
    let current = copy(table, cx, &meta, pick, changes.added, removed).await?;
    Ok((id, current))
}

/// Java's `failMissingDeletePaths`: every one of `paths` is a live data file of `main`.
async fn check_live(
    cx: CommitContext<'_>,
    m: &TableMetadata,
    paths: &BTreeSet<String>,
) -> Result<(), KrishivError> {
    let mut missing = paths.clone();
    if let Some(s) = m.current_snapshot() {
        let max = cx.max_metadata_bytes;
        let version = m.format_version() as u8;
        for f in read_manifest_files(cx.io, s.manifest_list(), version, max).await? {
            if missing.is_empty() {
                break;
            }
            if f.content != ManifestContentType::Data {
                continue;
            }
            let bytes = read_manifest(cx.io, &f, ENCRYPTED, max).await?;
            let (entries, _) = manifest_avro::parse_avro(&bytes)
                .map_err(from_iceberg)?
                .into_parts();
            for e in entries {
                if e.status() != ManifestStatus::Deleted {
                    missing.remove(e.data_file().file_path());
                }
            }
        }
    }
    if missing.is_empty() {
        return Ok(());
    }
    let missing: Vec<String> = missing.into_iter().collect();
    refused(format!(
        "Missing required files to delete: {}",
        missing.join(",")
    ))
}

/// Commits the copy; returns the id of `main`'s snapshot after it.
async fn copy(
    table: &dyn CommitTable,
    cx: CommitContext<'_>,
    meta: &TableMetadata,
    pick: Pick,
    added: Vec<(i32, DataFile)>,
    removed: BTreeSet<String>,
) -> Result<i64, KrishivError> {
    let mut extra = vec![(SOURCE_SNAPSHOT_ID, pick.snapshot_id.to_string())];
    if let Some(wap) = pick.wap_id.as_ref().filter(|w| !w.is_empty()) {
        extra.push((PUBLISHED_WAP_ID, wap.clone()));
    }
    let new_id = snapshot_id(meta);
    let mut written = Vec::new();
    let made = write_new_manifests(cx.io, meta, added, new_id, &random_uuid(), &mut written).await;
    let mut new = match made {
        Ok(new) => new,
        Err(e) => {
            for path in &written {
                // Best effort: an orphan manifest is harmless, the first error is the answer.
                let _ = cx.io.delete(path).await;
            }
            return Err(e);
        }
    };
    // The files belong to the picked snapshot: a failed commit must not delete them.
    new.data_files.clear();
    if pick.replaced.is_some() {
        new.removals = Some(Removals {
            data_files: removed,
            replace_partitions: true,
            picked: true,
            ..Removals::default()
        });
    }
    let validation = Validation {
        cherry_pick: Some(pick),
        ..Validation::none()
    };
    let write_id = random_uuid();
    let ids = WriteIds {
        branch: "main",
        write_id: &write_id,
        query_id: None,
        idempotency_key: None,
        staged: None,
        extra: &extra,
    };
    let done = commit_validated(table, cx, meta, &mut new, ids, &validation).await?;
    // Another writer's commit may already be on top of the copy.
    Ok(done.current_snapshot_id().unwrap_or(new_id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals_keep_their_scale() {
        assert_eq!(decimal_text(12345, 2), "123.45");
        assert_eq!(decimal_text(-5, 2), "-0.05");
        assert_eq!(decimal_text(0, 3), "0.000");
        assert_eq!(decimal_text(-7, 0), "-7");
    }

    #[test]
    fn partition_values_print_as_java_prints_them() {
        let text = |p: PrimitiveLiteral| value_text(Some(&Literal::Primitive(p)), None);
        assert_eq!(value_text(None, None), "null");
        assert_eq!(text(PrimitiveLiteral::Boolean(true)), "true");
        assert_eq!(text(PrimitiveLiteral::Int(-3)), "-3");
        assert_eq!(text(PrimitiveLiteral::Long(1 << 40)), "1099511627776");
        assert_eq!(text(PrimitiveLiteral::Double(1.0.into())), "1.0");
        assert_eq!(text(PrimitiveLiteral::String("a b".to_owned())), "a b");
        assert_eq!(
            text(PrimitiveLiteral::UInt128(
                0x0011_2233_4455_6677_8899_aabb_ccdd_eeff
            )),
            "00112233-4455-6677-8899-aabbccddeeff"
        );
        let decimal = PrimitiveType::Decimal {
            precision: 9,
            scale: 2,
        };
        assert_eq!(
            value_text(
                Some(&Literal::Primitive(PrimitiveLiteral::Int128(150))),
                Some(&decimal)
            ),
            "1.50"
        );
    }
}
