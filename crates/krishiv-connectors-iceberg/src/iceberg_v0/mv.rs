// SPDX-License-Identifier: Apache-2.0
//! The MV table calls on an Iceberg table (design `0.4-M3-lake-mvs.md` §3.1, ADR 0018 item 6):
//! [`IcebergMvTable`] implements krishiv-exec's [`MvTable`].
//!
//! `check(since)` loads the metadata once, with every snapshot (REST `snapshots=all`), and
//! runs [`check_metadata`] over it, in the design's order: (1) the table UUID against the
//! catalog entry's table id (another is `TableReplaced` at the head, the UUID compared without
//! case); (2) the snapshot `since` names is still in the snapshot list (else `HistoryExpired`);
//! (3) it is an ancestor of the ref's head (else `ModifiedExternally` at the head: a rollback,
//! `set_current_snapshot`, a replaced branch or a cherry-pick moved the head); (4) the head
//! metadata, which no snapshot records: the current schema against the schema of the newest own
//! snapshot after `since` (else `since`'s), each read by the snapshot's `schema-id`, by field
//! id, name, order, type and `required` at every nesting level, docs ignored ([`schema_change`]:
//! a field made required is a `NOT NULL` constraint, any other difference `Schema`); then the
//! row-level modes `write.delete.mode` and `write.merge.mode`, which must be `merge-on-read`
//! (an absent mode is Java's copy-on-write: `Property`). A schema or constraint change names
//! the first foreign snapshot after the comparison base that carries the current schema id
//! (and its Krishiv mark), else the head with no writer; a property change is always the head
//! with no writer. (5) The walk of the head's ancestors after `since`, oldest first: the MV's
//! own snapshots (summary mark) and `replace` snapshots (compactions) are clean; the first other
//! `append`, `overwrite` or `delete` is `ModifiedExternally`, naming the mark it carries.
//!
//! `newest_own_commit` walks the ref's ancestry from the head for the newest snapshot carrying
//! the mark; its tags are the summary's `krishiv.*` entries.

use std::collections::HashSet;
use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use iceberg::spec::{NestedFieldRef, Operation, Snapshot, StructType, TableMetadata, Type};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::mv_table::{
    ConstraintChange, ICEBERG_REWIND, MetadataChange, MvTable, OwnCommit, RewindMark, SinkMark,
    TableCheck, TableVersion,
};

use super::commit::CommitTable;
use super::mv_sink::MvWriter;
use super::scan::snapshot_refs;
use super::table::IcebergTable;

/// The value §2.4 sets for each row-level mode of an MV table.
pub(super) const MERGE_ON_READ: &str = "merge-on-read";

/// The row-level mode properties §2.4 keeps, in the order a change is reported.
pub(super) const ROW_LEVEL_MODES: [&str; 2] = ["write.delete.mode", "write.merge.mode"];

/// The branch a v1 table without refs has.
const MAIN: &str = "main";

/// The prefix of the summary entries Krishiv writes.
const KRISHIV_PREFIX: &str = "krishiv.";

/// The MV table calls on one Iceberg table at one ref.
#[derive(Clone)]
#[expect(
    missing_debug_implementations,
    reason = "the commit endpoint is a trait object without Debug"
)]
pub struct IcebergMvTable {
    pub(super) committer: Arc<dyn CommitTable>,
    pub(super) ref_name: String,
    /// The write path: `None` for the check-only calls of [`IcebergTable::mv_table`].
    pub(super) writer: Option<MvWriter>,
}

impl IcebergTable {
    /// The MV table calls on this table's `ref_name` (the MV's branch, `main` unless one is
    /// named), or `None` when the table has no commit endpoint (a read-only catalog table).
    #[must_use]
    pub fn mv_table(&self, ref_name: &str) -> Option<IcebergMvTable> {
        self.committer.clone().map(|committer| IcebergMvTable {
            committer,
            ref_name: ref_name.to_owned(),
            writer: None,
        })
    }
}

impl IcebergMvTable {
    #[cfg(test)]
    pub(crate) fn new(committer: Arc<dyn CommitTable>, ref_name: &str) -> Self {
        Self {
            committer,
            ref_name: ref_name.to_owned(),
            writer: None,
        }
    }

    async fn run_check(
        &self,
        since: TableVersion,
        own: &SinkMark,
        table_id: &str,
    ) -> Result<TableCheck, KrishivError> {
        let TableVersion::Iceberg {
            ref_name,
            snapshot_id,
            ..
        } = &since
        else {
            return Err(internal(format!(
                "the MV check of the Iceberg table {} was given {since:?}",
                self.committer.name()
            )));
        };
        if *ref_name != self.ref_name {
            return Err(internal(format!(
                "the MV check of the Iceberg table {} at ref `{}` was given ref `{ref_name}`",
                self.committer.name(),
                self.ref_name
            )));
        }
        let Some(since) = *snapshot_id else {
            return Err(internal(format!(
                "the MV check of the Iceberg table {} was given no snapshot",
                self.committer.name()
            )));
        };
        let metadata = self.committer.load(true).await?;
        check_metadata(&metadata, &self.ref_name, since, own, table_id)
    }

    async fn run_newest_own(&self, own: &SinkMark) -> Result<Option<OwnCommit>, KrishivError> {
        let metadata = self.committer.load(true).await?;
        newest_own(&metadata, &self.ref_name, own)
    }
}

impl MvTable for IcebergMvTable {
    fn check<'a>(
        &'a self,
        since: TableVersion,
        own: &'a SinkMark,
        table_id: &'a str,
    ) -> BoxFuture<'a, Result<TableCheck, KrishivError>> {
        self.run_check(since, own, table_id).boxed()
    }

    fn newest_own_commit<'a>(
        &'a self,
        own: &'a SinkMark,
    ) -> BoxFuture<'a, Result<Option<OwnCommit>, KrishivError>> {
        self.run_newest_own(own).boxed()
    }

    fn newest_rewind_commit<'a>(
        &'a self,
        mark: &'a RewindMark,
    ) -> BoxFuture<'a, Result<Option<OwnCommit>, KrishivError>> {
        async move {
            let metadata = self.committer.load(true).await?;
            newest_rewind(&metadata, &self.ref_name, mark)
        }
        .boxed()
    }
}

/// The snapshot id `ref_name` points at, read from the metadata's serialisation
/// (iceberg-rust's `snapshot_for_ref` panics on a dangling ref; `scan.rs`); `main` of
/// metadata without refs (v1) is the current snapshot, as Java's parser makes it.
///
/// # Errors
/// As [`snapshot_refs`].
pub(super) fn head_id(
    metadata: &TableMetadata,
    ref_name: &str,
) -> Result<Option<i64>, KrishivError> {
    let refs = snapshot_refs(metadata)?;
    Ok(match refs.get(ref_name) {
        Some(r) => Some(r.snapshot_id),
        None if ref_name == MAIN && refs.is_empty() => metadata.current_snapshot_id(),
        None => None,
    })
}

/// The table version of `metadata` at a ref whose head is `head`.
pub(super) fn version_at(
    metadata: &TableMetadata,
    ref_name: &str,
    head: Option<i64>,
) -> TableVersion {
    TableVersion::Iceberg {
        table_uuid: metadata.uuid().to_string(),
        ref_name: ref_name.to_owned(),
        snapshot_id: head,
    }
}

/// The version naming `snapshot_id` at `ref_name`.
fn at(metadata: &TableMetadata, ref_name: &str, snapshot_id: i64) -> TableVersion {
    version_at(metadata, ref_name, Some(snapshot_id))
}

/// The mark a snapshot's summary carries, if any.
fn mark_of(snapshot: &Snapshot) -> Option<(SinkMark, u64)> {
    let props = &snapshot.summary().additional_properties;
    SinkMark::from_iceberg_summary(|k| props.get(k).map(String::as_str))
}

/// Whether `snapshot` carries `own`.
fn is_own(snapshot: &Snapshot, own: &SinkMark) -> bool {
    mark_of(snapshot).is_some_and(|(m, _)| m == *own)
}

/// The writer to name for a foreign snapshot: its mark, when another Krishiv sink wrote it.
fn writer_of(snapshot: &Snapshot) -> Option<SinkMark> {
    mark_of(snapshot).map(|(m, _)| m)
}

/// The head's ancestors back to (not including) `since`, oldest first; `None` when `since` is
/// not an ancestor of the head (or the ref has no head). The walk stops at a parent that is not
/// in the snapshot list and never visits a snapshot twice.
fn ancestors_after(
    metadata: &TableMetadata,
    head: Option<i64>,
    since: i64,
) -> Option<Vec<&Snapshot>> {
    let mut chain = Vec::new();
    let mut seen = HashSet::new();
    let mut next = head.and_then(|h| metadata.snapshot_by_id(h));
    while let Some(s) = next {
        if s.snapshot_id() == since {
            chain.reverse();
            return Some(chain);
        }
        if !seen.insert(s.snapshot_id()) {
            return None;
        }
        chain.push(s.as_ref());
        next = s
            .parent_snapshot_id()
            .and_then(|p| metadata.snapshot_by_id(p));
    }
    None
}

/// The check of `metadata` (design §3.1's order; module doc).
///
/// # Errors
/// `INTERNAL_ERROR` when the refs cannot be read or the comparison base names a schema id
/// the metadata does not hold.
pub(crate) fn check_metadata(
    metadata: &TableMetadata,
    ref_name: &str,
    since: i64,
    own: &SinkMark,
    table_id: &str,
) -> Result<TableCheck, KrishivError> {
    let head_snapshot = head_id(metadata, ref_name)?;
    let head = version_at(metadata, ref_name, head_snapshot);
    if !metadata
        .uuid()
        .to_string()
        .eq_ignore_ascii_case(table_id.trim())
    {
        return Ok(TableCheck::MetadataChanged {
            version: head.clone(),
            head,
            change: MetadataChange::TableReplaced,
            writer: None,
        });
    }
    let Some(base) = metadata.snapshot_by_id(since) else {
        return Ok(TableCheck::HistoryExpired { head });
    };
    let Some(after) = ancestors_after(metadata, head_snapshot, since) else {
        return Ok(TableCheck::ModifiedExternally {
            version: head.clone(),
            head,
            writer: None,
        });
    };
    if let Some(found) = head_metadata(metadata, ref_name, base, &after, own, &head)? {
        return Ok(found);
    }
    for s in &after {
        if is_own(s, own) || s.summary().operation == Operation::Replace {
            continue;
        }
        return Ok(TableCheck::ModifiedExternally {
            head,
            version: at(metadata, ref_name, s.snapshot_id()),
            writer: writer_of(s),
        });
    }
    Ok(TableCheck::Clean { head })
}

/// Step (4): the head's schema and row-level modes against the comparison base.
fn head_metadata(
    metadata: &TableMetadata,
    ref_name: &str,
    since: &Snapshot,
    after: &[&Snapshot],
    own: &SinkMark,
    head: &TableVersion,
) -> Result<Option<TableCheck>, KrishivError> {
    let base_at = after
        .iter()
        .rposition(|s| is_own(s, own))
        .map_or(0, |i| i + 1);
    let base = base_at
        .checked_sub(1)
        .and_then(|i| after.get(i).copied())
        .unwrap_or(since);
    let base_schema = match base.schema_id() {
        Some(id) => metadata.schema_by_id(id).ok_or_else(|| {
            internal(format!(
                "Iceberg snapshot {} names schema {id}, which the table metadata does not hold",
                base.snapshot_id()
            ))
        })?,
        None => {
            return Ok(Some(TableCheck::MetadataChanged {
                head: head.clone(),
                version: head.clone(),
                change: MetadataChange::Unrecognized {
                    what: format!("snapshot {} records no schema id", base.snapshot_id()),
                },
                writer: None,
            }));
        }
    };
    let current = metadata.current_schema();
    if let Some(change) = schema_change(base_schema.as_struct(), current.as_struct()) {
        let current_id = metadata.current_schema_id();
        let arrived = after
            .get(base_at..)
            .unwrap_or_default()
            .iter()
            .find(|s| !is_own(s, own) && s.schema_id() == Some(current_id));
        let (version, writer) = match arrived {
            Some(s) => (at(metadata, ref_name, s.snapshot_id()), writer_of(s)),
            None => (head.clone(), None),
        };
        return Ok(Some(TableCheck::MetadataChanged {
            head: head.clone(),
            version,
            change,
            writer,
        }));
    }
    let props = metadata.properties();
    for key in ROW_LEVEL_MODES {
        if props.get(key).map(String::as_str) != Some(MERGE_ON_READ) {
            return Ok(Some(TableCheck::MetadataChanged {
                head: head.clone(),
                version: head.clone(),
                change: MetadataChange::Property {
                    key: key.to_owned(),
                },
                writer: None,
            }));
        }
    }
    Ok(None)
}

/// How `current` differs from `base`, by field id, name, order, type and `required` at every
/// nesting level (docs and defaults ignored): a field of `base` that `current` makes required
/// is a `NOT NULL` constraint (the strictest change, reported first); any other difference is
/// `Schema`; `None` when they are the same.
pub(crate) fn schema_change(base: &StructType, current: &StructType) -> Option<MetadataChange> {
    if let Some(column) = made_required(base.fields(), current.fields(), "") {
        return Some(MetadataChange::Constraint(ConstraintChange::NotNull {
            column,
        }));
    }
    (!same_fields(base.fields(), current.fields())).then_some(MetadataChange::Schema)
}

fn same_fields(a: &[NestedFieldRef], b: &[NestedFieldRef]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| same_field(x, y))
}

fn same_field(a: &NestedFieldRef, b: &NestedFieldRef) -> bool {
    a.id == b.id
        && a.name == b.name
        && a.required == b.required
        && same_type(&a.field_type, &b.field_type)
}

fn same_type(a: &Type, b: &Type) -> bool {
    match (a, b) {
        (Type::Struct(x), Type::Struct(y)) => same_fields(x.fields(), y.fields()),
        (Type::List(x), Type::List(y)) => same_field(&x.element_field, &y.element_field),
        (Type::Map(x), Type::Map(y)) => {
            same_field(&x.key_field, &y.key_field) && same_field(&x.value_field, &y.value_field)
        }
        (Type::Primitive(x), Type::Primitive(y)) => x == y,
        (Type::Variant(_), Type::Variant(_)) => true,
        _ => false,
    }
}

/// The dotted name (in `current`) of the first field, matched by id at the same nesting,
/// that is optional in `base` and required in `current`.
fn made_required(
    base: &[NestedFieldRef],
    current: &[NestedFieldRef],
    prefix: &str,
) -> Option<String> {
    for c in current {
        let Some(b) = base.iter().find(|b| b.id == c.id) else {
            continue;
        };
        let name = if prefix.is_empty() {
            c.name.clone()
        } else {
            format!("{prefix}.{}", c.name)
        };
        if c.required && !b.required {
            return Some(name);
        }
        let nested = match (&*b.field_type, &*c.field_type) {
            (Type::Struct(x), Type::Struct(y)) => made_required(x.fields(), y.fields(), &name),
            (Type::List(x), Type::List(y)) => made_required(
                std::slice::from_ref(&x.element_field),
                std::slice::from_ref(&y.element_field),
                &name,
            ),
            (Type::Map(x), Type::Map(y)) => made_required(
                &[Arc::clone(&x.key_field), Arc::clone(&x.value_field)],
                &[Arc::clone(&y.key_field), Arc::clone(&y.value_field)],
                &name,
            ),
            _ => None,
        };
        if nested.is_some() {
            return nested;
        }
    }
    None
}

/// The newest snapshot in `ref_name`'s ancestry carrying `own`.
///
/// # Errors
/// As [`snapshot_refs`].
pub(crate) fn newest_own(
    metadata: &TableMetadata,
    ref_name: &str,
    own: &SinkMark,
) -> Result<Option<OwnCommit>, KrishivError> {
    newest_marked(metadata, ref_name, |s| {
        mark_of(s).and_then(|(mark, epoch)| (mark == *own).then_some(epoch))
    })
}

/// The newest snapshot in `ref_name`'s ancestry that is the restore `mark` names: its summary
/// carries the mark under [`ICEBERG_REWIND`]. A restore carries no sink mark, so [`newest_own`]
/// never answers it.
///
/// # Errors
/// As [`snapshot_refs`].
pub(crate) fn newest_rewind(
    metadata: &TableMetadata,
    ref_name: &str,
    mark: &RewindMark,
) -> Result<Option<OwnCommit>, KrishivError> {
    let text = mark.to_string();
    newest_marked(metadata, ref_name, |s| {
        (s.summary().additional_properties.get(ICEBERG_REWIND) == Some(&text)).then(|| mark.epoch())
    })
}

/// The newest snapshot in `ref_name`'s ancestry that `epoch_of` answers, as a commit of the epoch
/// it answers with.
fn newest_marked(
    metadata: &TableMetadata,
    ref_name: &str,
    epoch_of: impl Fn(&Snapshot) -> Option<u64>,
) -> Result<Option<OwnCommit>, KrishivError> {
    let mut seen = HashSet::new();
    let mut next = head_id(metadata, ref_name)?.and_then(|h| metadata.snapshot_by_id(h));
    while let Some(s) = next {
        if !seen.insert(s.snapshot_id()) {
            return Ok(None);
        }
        if let Some(epoch) = epoch_of(s) {
            let mut tags: Vec<(String, String)> = s
                .summary()
                .additional_properties
                .iter()
                .filter(|(k, _)| k.starts_with(KRISHIV_PREFIX))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            tags.sort();
            return Ok(Some(
                OwnCommit::new(at(metadata, ref_name, s.snapshot_id()), epoch, tags)
                    .with_table_id(metadata.uuid().to_string()),
            ));
        }
        next = s
            .parent_snapshot_id()
            .and_then(|p| metadata.snapshot_by_id(p));
    }
    Ok(None)
}

pub(super) fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}
