// SPDX-License-Identifier: Apache-2.0
//! Branch and tag changes of an Iceberg table, and the procedures that move `main` or a branch
//! (design 0.4-iceberg-branches-tags §3 and §5, PR-I2): a change is one commit of
//! `set-snapshot-ref` / `remove-snapshot-ref` updates, and no data or metadata file is written or
//! deleted, with one exception.
//!
//! The exception is `CREATE BRANCH` on a table without a snapshot: Iceberg
//! (`SnapshotManager.createBranch(name)`) commits an empty append to the new branch, and `main`
//! stays without one ([`Op::CreateOnEmpty`]; goldens, group `empty`). That append has a manifest
//! list, written per attempt and deleted when the attempt is known not to have applied.
//!
//! A statement is turned into an [`Op`] once, against the table as first loaded ([`resolve`]), as
//! Iceberg's Spark commands do: which snapshot an omitted `AS OF VERSION` means, and whether
//! `IF [NOT] EXISTS` or `OR REPLACE` applies, do not change on a retry. A conflict reloads the
//! table and applies the same [`Op`] to the new metadata ([`apply`]), so the loser of a race on one
//! name gets `Ref <name> already exists` (PR-I0 goldens, group `race`). An answer that does not
//! say whether the commit applied is not looked up: the error says so, as Java rethrows
//! `CommitStateUnknownException`.

use std::collections::HashMap;

use iceberg::io::FileIO;
use iceberg::spec::{SnapshotReference, SnapshotRetention, TableMetadata};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{
    InternalError, KrishivCatalogTableUnsupported, KrishivError, KrishivIcebergProcedureArgument,
    KrishivIcebergRefsCommitFailed, KrishivIcebergRefsCommitStateUnknown,
};

use super::super::append::{NewManifests, WriteIds, prepare_attempt, write_new_manifests};
use super::super::commit::{Budget, CommitContext, CommitOutcome, CommitTable, refused_error};
use super::super::scan::snapshot_refs;
use super::super::sink::{random_uuid, snapshot_id};
use super::super::storage::delete_or_warn;
use super::cherrypick::staged_as;

/// The branch every table has (Java's `SnapshotRef.MAIN_BRANCH`).
const MAIN: &str = "main";

/// What a ref is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RefKind {
    /// A branch.
    Branch,
    /// A tag.
    Tag,
}

/// The retention clauses of `CREATE`/`REPLACE`: a field given replaces the ref's, one left out
/// keeps it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Retention {
    /// `RETAIN <n> <unit>`.
    pub(crate) max_ref_age_ms: Option<i64>,
    /// `WITH SNAPSHOT RETENTION <n> SNAPSHOTS` (branches).
    pub(crate) min_snapshots_to_keep: Option<i32>,
    /// `WITH SNAPSHOT RETENTION .. <n> <unit>` (branches).
    pub(crate) max_snapshot_age_ms: Option<i64>,
}

/// How a `CREATE`/`REPLACE` treats a ref that exists or does not.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CreateMode {
    /// `CREATE`.
    Create,
    /// `CREATE .. IF NOT EXISTS`.
    IfNotExists,
    /// `REPLACE`.
    Replace,
    /// `CREATE OR REPLACE`.
    CreateOrReplace,
}

/// One statement or procedure call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RefChange {
    /// `ALTER TABLE t CREATE|REPLACE BRANCH|TAG`.
    Put {
        kind: RefKind,
        name: String,
        mode: CreateMode,
        /// `AS OF VERSION`; `None` is `main`'s snapshot.
        snapshot_id: Option<i64>,
        retention: Retention,
    },
    /// `ALTER TABLE t DROP BRANCH|TAG`.
    Drop {
        kind: RefKind,
        name: String,
        if_exists: bool,
    },
    /// `fast_forward(table, branch, to)`.
    FastForward { branch: String, to: String },
    /// `set_current_snapshot(table, snapshot_id)`.
    SetCurrent { snapshot_id: i64 },
    /// `set_current_snapshot(table, ref => ..)`.
    SetCurrentRef { name: String },
    /// `rollback_to_snapshot(table, snapshot_id)`.
    RollbackTo { snapshot_id: i64 },
    /// `rollback_to_timestamp(table, timestamp)`.
    RollbackToTime { timestamp_ms: i64 },
    /// A cherry-pick's fast-forward: `main` moves to the snapshot while the snapshot's parent is
    /// `main`'s current one (or both are absent), else nothing changes. With `wap_id`, refused
    /// when several snapshots are staged as it.
    CherryPick {
        snapshot_id: i64,
        wap_id: Option<String>,
    },
}

/// A [`RefChange`] with everything that is decided once, before the first commit.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Op {
    Create(RefKind, String, i64, Retention),
    /// `CREATE BRANCH` while the table has no snapshot: an empty append to the new branch.
    CreateOnEmpty(String, Retention),
    Replace(RefKind, String, i64, Retention),
    Remove(RefKind, String),
    FastForward(String, String),
    SetCurrent(i64),
    Rollback(i64),
    CherryPick(i64, Option<String>),
}

impl Op {
    /// The ref it changes.
    fn target(&self) -> &str {
        match self {
            Self::Create(_, name, ..)
            | Self::CreateOnEmpty(name, _)
            | Self::Replace(_, name, ..)
            | Self::Remove(_, name) => name,
            Self::FastForward(branch, _) => branch,
            Self::SetCurrent(_) | Self::Rollback(_) | Self::CherryPick(..) => MAIN,
        }
    }
}

/// Where the changed ref pointed before and points now, for the procedures' rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Moved {
    /// The ref's snapshot in the table as first loaded; `None` when there was no such ref.
    pub(crate) before: Option<i64>,
    /// The ref's snapshot now; `None` when it was dropped or does not exist.
    pub(crate) after: Option<i64>,
}

type Refs = HashMap<String, SnapshotReference>;

/// Iceberg's own text (`Preconditions` and `ValidationException` alike).
pub(super) fn refused<T>(message: String) -> Result<T, KrishivError> {
    Err(KrishivIcebergProcedureArgument { message }.into())
}

fn kind_of(r: &SnapshotReference) -> RefKind {
    if r.is_branch() {
        RefKind::Branch
    } else {
        RefKind::Tag
    }
}

/// The ref `name`, which must exist and be a `kind` (`UpdateSnapshotReferencesOperation`).
fn expect_ref<'r>(
    refs: &'r Refs,
    kind: RefKind,
    name: &str,
) -> Result<&'r SnapshotReference, KrishivError> {
    let Some(r) = refs.get(name) else {
        return refused(match kind {
            RefKind::Branch => format!("Branch does not exist: {name}"),
            RefKind::Tag => format!("Tag does not exist: {name}"),
        });
    };
    match (kind, kind_of(r)) {
        (RefKind::Branch, RefKind::Tag) => refused(format!("Ref {name} is a tag not a branch")),
        (RefKind::Tag, RefKind::Branch) => refused(format!("Ref {name} is a branch not a tag")),
        _ => Ok(r),
    }
}

/// `from` with the given clauses, checked as `SnapshotRef.Builder` does.
fn with_retention(
    from: &SnapshotRetention,
    given: Retention,
) -> Result<SnapshotRetention, KrishivError> {
    if given.min_snapshots_to_keep.is_some_and(|n| n <= 0) {
        return refused("Min snapshots to keep must be greater than 0".to_owned());
    }
    if given.max_snapshot_age_ms.is_some_and(|n| n <= 0) {
        return refused("Max snapshot age must be greater than 0 ms".to_owned());
    }
    if given.max_ref_age_ms.is_some_and(|n| n <= 0) {
        return refused("Max reference age must be greater than 0".to_owned());
    }
    Ok(match *from {
        SnapshotRetention::Branch {
            min_snapshots_to_keep,
            max_snapshot_age_ms,
            max_ref_age_ms,
        } => SnapshotRetention::Branch {
            min_snapshots_to_keep: given.min_snapshots_to_keep.or(min_snapshots_to_keep),
            max_snapshot_age_ms: given.max_snapshot_age_ms.or(max_snapshot_age_ms),
            max_ref_age_ms: given.max_ref_age_ms.or(max_ref_age_ms),
        },
        SnapshotRetention::Tag { max_ref_age_ms } => SnapshotRetention::Tag {
            max_ref_age_ms: given.max_ref_age_ms.or(max_ref_age_ms),
        },
    })
}

/// The snapshot ids from `from` back to the first ancestor the metadata still has, `from` first.
/// A parent chain that repeats (broken metadata) ends at the repeat.
pub(super) fn ancestors(meta: &TableMetadata, from: Option<i64>) -> Vec<i64> {
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::new();
    let mut at = from.and_then(|id| meta.snapshot_by_id(id));
    while let Some(s) = at {
        if !seen.insert(s.snapshot_id()) {
            break;
        }
        out.push(s.snapshot_id());
        at = s.parent_snapshot_id().and_then(|p| meta.snapshot_by_id(p));
    }
    out
}

/// `ancestors_of(table, snapshot_id)`: `(snapshot_id, timestamp in ms)`, newest first.
///
/// # Errors
/// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` for a snapshot the table does not have.
pub(crate) fn ancestors_of(
    meta: &TableMetadata,
    snapshot_id: Option<i64>,
) -> Result<Vec<(i64, i64)>, KrishivError> {
    // Java's id for a table without a snapshot.
    let from = snapshot_id.or(meta.current_snapshot_id()).unwrap_or(-1);
    if meta.snapshot_by_id(from).is_none() {
        return refused(format!("Cannot find snapshot: {from}"));
    }
    Ok(ancestors(meta, Some(from))
        .into_iter()
        .filter_map(|id| meta.snapshot_by_id(id).map(|s| (id, s.timestamp_ms())))
        .collect())
}

/// `change` against the table as first loaded; `None` when it has nothing to do.
fn resolve(
    table: &str,
    meta: &TableMetadata,
    refs: &Refs,
    change: &RefChange,
) -> Result<Option<Op>, KrishivError> {
    Ok(Some(match change {
        RefChange::Put {
            kind,
            name,
            mode,
            snapshot_id,
            retention,
        } => {
            let exists = refs.contains_key(name);
            if exists && *mode == CreateMode::IfNotExists {
                return Ok(None);
            }
            let replace =
                *mode == CreateMode::Replace || (*mode == CreateMode::CreateOrReplace && exists);
            let Some(id) = snapshot_id.or(meta.current_snapshot_id()) else {
                return match kind {
                    RefKind::Tag => refused(format!(
                        "Cannot complete create or replace tag operation on {table}, main has no \
                         snapshot"
                    )),
                    RefKind::Branch if replace => refused(format!(
                        "Cannot complete replace branch operation on {table}, main has no snapshot"
                    )),
                    RefKind::Branch => Ok(Some(Op::CreateOnEmpty(name.clone(), *retention))),
                };
            };
            if replace {
                Op::Replace(*kind, name.clone(), id, *retention)
            } else {
                Op::Create(*kind, name.clone(), id, *retention)
            }
        }
        RefChange::Drop {
            kind,
            name,
            if_exists,
        } => {
            if *if_exists && !refs.contains_key(name) {
                return Ok(None);
            }
            Op::Remove(*kind, name.clone())
        }
        RefChange::FastForward { branch, to } => Op::FastForward(branch.clone(), to.clone()),
        RefChange::SetCurrent { snapshot_id } => Op::SetCurrent(*snapshot_id),
        RefChange::SetCurrentRef { name } => match refs.get(name) {
            Some(r) => Op::SetCurrent(r.snapshot_id),
            None => {
                return refused(format!("Cannot find matching snapshot ID for ref {name}"));
            }
        },
        RefChange::RollbackTo { snapshot_id } => Op::Rollback(*snapshot_id),
        RefChange::CherryPick {
            snapshot_id,
            wap_id,
        } => Op::CherryPick(*snapshot_id, wap_id.clone()),
        RefChange::RollbackToTime { timestamp_ms } => {
            // The newest ancestor of `main` strictly older than the time (Java's
            // `findLatestAncestorOlderThan`); of equal times the one nearest the head.
            let mut best: Option<(i64, i64)> = None;
            for id in ancestors(meta, meta.current_snapshot_id()) {
                let Some(at) = meta.snapshot_by_id(id).map(|s| s.timestamp_ms()) else {
                    continue;
                };
                if at < *timestamp_ms && best.is_none_or(|(_, newest)| at > newest) {
                    best = Some((id, at));
                }
            }
            match best {
                Some((id, _)) => Op::Rollback(id),
                None => {
                    return refused(format!(
                        "Cannot roll back, no valid snapshot older than: {timestamp_ms}"
                    ));
                }
            }
        }
    }))
}

/// The retention of the new ref `name`, which must not exist.
fn new_ref(
    refs: &Refs,
    kind: RefKind,
    name: &str,
    given: Retention,
) -> Result<SnapshotRetention, KrishivError> {
    if refs.contains_key(name) {
        return refused(format!("Ref {name} already exists"));
    }
    let from = match kind {
        RefKind::Branch => SnapshotRetention::branch(None, None, None),
        RefKind::Tag => SnapshotRetention::Tag {
            max_ref_age_ms: None,
        },
    };
    with_retention(&from, given)
}

/// The ref `op` leaves in `meta`: `Some(None)` removes it, `None` changes nothing.
/// Not for [`Op::CreateOnEmpty`], whose snapshot does not exist yet ([`EmptyAppend`]).
fn apply(
    meta: &TableMetadata,
    refs: &Refs,
    op: &Op,
) -> Result<Option<Option<SnapshotReference>>, KrishivError> {
    let known = |name: &str, id: i64| -> Result<(), KrishivError> {
        if meta.snapshot_by_id(id).is_none() {
            return refused(format!("Cannot set {name} to unknown snapshot: {id}"));
        }
        Ok(())
    };
    // `main` at `id`, its retention kept.
    let main_at = |id: i64| {
        let retention = refs.get(MAIN).map_or_else(
            || SnapshotRetention::branch(None, None, None),
            |r| r.retention.clone(),
        );
        SnapshotReference::new(id, retention)
    };
    let new = match op {
        Op::Create(kind, name, id, given) => {
            let retention = new_ref(refs, *kind, name, *given)?;
            known(name, *id)?;
            SnapshotReference::new(*id, retention)
        }
        Op::CreateOnEmpty(name, _) => {
            return Err(InternalError {
                message: format!("branch {name} has no snapshot to point at"),
            }
            .into());
        }
        Op::Replace(kind, name, id, given) => {
            let old = expect_ref(refs, *kind, name)?;
            let retention = with_retention(&old.retention, *given)?;
            known(name, *id)?;
            SnapshotReference::new(*id, retention)
        }
        Op::Remove(kind, name) => {
            if *kind == RefKind::Branch && name == MAIN {
                return refused("Cannot remove main branch".to_owned());
            }
            expect_ref(refs, *kind, name)?;
            return Ok(Some(None));
        }
        Op::FastForward(branch, to) => {
            let Some(to_ref) = refs.get(to) else {
                return refused(format!("Ref does not exist: {to}"));
            };
            if refs.contains_key(branch) {
                let from = expect_ref(refs, RefKind::Branch, branch)?;
                if !ancestors(meta, Some(to_ref.snapshot_id)).contains(&from.snapshot_id) {
                    return refused(format!(
                        "Cannot fast-forward: {branch} is not an ancestor of {to}"
                    ));
                }
                SnapshotReference::new(to_ref.snapshot_id, from.retention.clone())
            } else {
                SnapshotReference::new(
                    to_ref.snapshot_id,
                    SnapshotRetention::branch(None, None, None),
                )
            }
        }
        Op::SetCurrent(id) | Op::Rollback(id) => {
            if meta.snapshot_by_id(*id).is_none() {
                return refused(format!("Cannot roll back to unknown snapshot id: {id}"));
            }
            if matches!(op, Op::Rollback(_))
                && !ancestors(meta, meta.current_snapshot_id()).contains(id)
            {
                return refused(format!(
                    "Cannot roll back to snapshot, not an ancestor of the current state: {id}"
                ));
            }
            main_at(*id)
        }
        Op::CherryPick(id, wap_id) => {
            if let Some(wap_id) = wap_id {
                staged_as(meta, wap_id)?;
            }
            let Some(picked) = meta.snapshot_by_id(*id) else {
                return refused(format!("Cannot cherry-pick unknown snapshot ID: {id}"));
            };
            if picked.parent_snapshot_id() != meta.current_snapshot_id() {
                return Ok(None);
            }
            main_at(*id)
        }
    };
    Ok((refs.get(op.target()) != Some(&new)).then_some(Some(new)))
}

/// The commit of one ref: the ref is asserted as `refs` has it (absent included), so any move of
/// it in between conflicts. A commit on another ref does not.
fn request(
    meta: &TableMetadata,
    refs: &Refs,
    name: &str,
    new: Option<SnapshotReference>,
) -> (Vec<TableRequirement>, Vec<TableUpdate>) {
    let update = match new {
        Some(reference) => TableUpdate::SetSnapshotRef {
            ref_name: name.to_owned(),
            reference,
        },
        None => TableUpdate::RemoveSnapshotRef {
            ref_name: name.to_owned(),
        },
    };
    (
        vec![
            TableRequirement::UuidMatch { uuid: meta.uuid() },
            TableRequirement::RefSnapshotIdMatch {
                r#ref: name.to_owned(),
                snapshot_id: refs.get(name).map(|r| r.snapshot_id),
            },
        ],
        vec![update],
    )
}

/// The empty append of [`Op::CreateOnEmpty`].
struct EmptyAppend {
    new: NewManifests,
    /// The manifest list of every attempt.
    lists: Vec<String>,
}

impl EmptyAppend {
    async fn start(io: &FileIO, meta: &TableMetadata) -> Result<Self, KrishivError> {
        // No files, so no manifest is written.
        let new = write_new_manifests(
            io,
            meta,
            Vec::new(),
            snapshot_id(meta),
            &random_uuid(),
            &mut Vec::new(),
        )
        .await?;
        Ok(Self {
            new,
            lists: Vec::new(),
        })
    }

    /// The next attempt on `meta`: the request that adds the snapshot and creates the branch with
    /// its retention. When `main` got a snapshot in between, the branch starts from it
    /// ([`prepare_attempt`]'s rule for a branch that does not exist yet).
    async fn request(
        &mut self,
        cx: CommitContext<'_>,
        meta: &TableMetadata,
        refs: &Refs,
        name: &str,
        given: Retention,
    ) -> Result<(Vec<TableRequirement>, Vec<TableUpdate>), KrishivError> {
        let retention = new_ref(refs, RefKind::Branch, name, given)?;
        let write_id = self.new.commit_uuid.clone();
        let mut attempt = prepare_attempt(
            cx.io,
            meta,
            &mut self.new,
            WriteIds {
                branch: name,
                write_id: &write_id,
                query_id: None,
                idempotency_key: None,
                staged: None,
                extra: &[],
            },
            cx.clock.now_ms(),
            cx.max_metadata_bytes,
        )
        .await?;
        self.lists.push(attempt.snapshot.manifest_list().to_owned());
        for u in &mut attempt.updates {
            if let TableUpdate::SetSnapshotRef { reference, .. } = u {
                reference.retention = retention.clone();
            }
        }
        Ok((attempt.requirements, attempt.updates))
    }

    /// Deletes the lists of attempts that did not apply: all but the one `meta` names. A failed
    /// delete leaves an orphan, never a wrong table.
    async fn clean(&self, io: &FileIO, meta: Option<&TableMetadata>) {
        let kept = meta
            .and_then(|m| m.snapshot_by_id(self.new.snapshot_id))
            .map(|s| s.manifest_list());
        for list in self.lists.iter().filter(|l| Some(l.as_str()) != kept) {
            delete_or_warn(io, list).await;
        }
    }
}

/// Runs `change` on `table` and commits it, retrying conflicts within the table's
/// `commit.retry.*` budget (module docs). A change that leaves the ref as it is commits nothing.
///
/// # Errors
/// `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT` with Iceberg's text for a change the table refuses;
/// `KRISHIV_ICEBERG_REFS_COMMIT_FAILED` when every request conflicted and the budget ran out;
/// `KRISHIV_ICEBERG_REFS_COMMIT_STATE_UNKNOWN` when an answer does not say; a failed load;
/// `KRISHIV_CATALOG_TABLE_UNSUPPORTED` when another table took the name between two attempts.
///
/// # Cancellation
/// Dropped during a commit request, the change may still land; nothing is left behind but the
/// manifest list of a `CREATE BRANCH` on a table without a snapshot.
pub(crate) async fn change_refs(
    table: &dyn CommitTable,
    cx: CommitContext<'_>,
    change: &RefChange,
) -> Result<Moved, KrishivError> {
    let meta = table.load(true).await?;
    let refs = snapshot_refs(&meta)?;
    let Some(op) = resolve(&table.name(), &meta, &refs, change)? else {
        return Ok(Moved {
            before: None,
            after: None,
        });
    };
    let mut empty = match &op {
        Op::CreateOnEmpty(..) => Some(EmptyAppend::start(cx.io, &meta).await?),
        _ => None,
    };
    let mut unresolved = false;
    let done = commit_op(table, cx, &op, meta, refs, empty.as_mut(), &mut unresolved).await;
    if let Some(empty) = &empty
        && !unresolved
    {
        empty
            .clean(cx.io, done.as_ref().ok().and_then(|(_, m)| m.as_ref()))
            .await;
    }
    done.map(|(moved, _)| moved)
}

/// The commit loop of [`change_refs`]: where the ref was and is, and the table's metadata after a
/// commit. `unresolved` is true on return when a request may have applied, or may still.
async fn commit_op(
    table: &dyn CommitTable,
    cx: CommitContext<'_>,
    op: &Op,
    mut meta: TableMetadata,
    mut refs: Refs,
    mut empty: Option<&mut EmptyAppend>,
    unresolved: &mut bool,
) -> Result<(Moved, Option<TableMetadata>), KrishivError> {
    let started = cx.clock.now_ms();
    let name = table.name();
    let uuid = meta.uuid();
    let at = |refs: &Refs| refs.get(op.target()).map(|r| r.snapshot_id);
    let before = at(&refs);
    let budget = Budget::from_properties(meta.properties())?;
    let mut attempts = 0_u32;
    loop {
        let (after, requirements, updates) = match (op, &mut empty) {
            (Op::CreateOnEmpty(branch, given), Some(empty)) => {
                let (requirements, updates) =
                    empty.request(cx, &meta, &refs, branch, *given).await?;
                (Some(empty.new.snapshot_id), requirements, updates)
            }
            _ => {
                let Some(new) = apply(&meta, &refs, op)? else {
                    let after = at(&refs);
                    return Ok((Moved { before, after }, None));
                };
                let after = new.as_ref().map(|r| r.snapshot_id);
                let (requirements, updates) = request(&meta, &refs, op.target(), new);
                (after, requirements, updates)
            }
        };
        attempts = attempts.saturating_add(1);
        match table.commit(requirements, updates).await {
            CommitOutcome::Committed(m) => return Ok((Moved { before, after }, Some(*m))),
            CommitOutcome::Conflict { .. } => {}
            CommitOutcome::Unknown(reason) => {
                *unresolved = true;
                return Err(KrishivIcebergRefsCommitStateUnknown {
                    r#ref: op.target().to_owned(),
                    table: name,
                    reason,
                }
                .into());
            }
            CommitOutcome::Refused { class, status } => {
                // A copy of the request may have landed before the refusal: the append's files
                // may go only once the table was read without its snapshot.
                if let Some(empty) = &empty {
                    *unresolved = true;
                    let read = table.load(true).await.map_err(|e| {
                        KrishivError::from(KrishivIcebergRefsCommitStateUnknown {
                            r#ref: op.target().to_owned(),
                            table: name.clone(),
                            reason: format!(
                                "the catalog refused the change with {class} (HTTP {status}), and \
                                 the table could not be read to see whether a copy of the request \
                                 had landed: {e}"
                            ),
                        })
                    })?;
                    // Another table under the name says nothing about this one, which may
                    // hold the snapshot under its new name.
                    if read.uuid() != uuid {
                        return Err(KrishivIcebergRefsCommitStateUnknown {
                            r#ref: op.target().to_owned(),
                            table: name,
                            reason: format!(
                                "the catalog refused the change with {class} (HTTP {status}), and \
                                 another table had taken the name when the table was read"
                            ),
                        }
                        .into());
                    }
                    *unresolved = false;
                    if read.snapshot_by_id(empty.new.snapshot_id).is_some() {
                        return Ok((Moved { before, after }, Some(read)));
                    }
                }
                return Err(refused_error(table.name(), class, status));
            }
            CommitOutcome::Failed(e) => return Err(e),
        }
        // A conflict may answer a duplicate of a request that applied: until the table is read,
        // the append's files must stay.
        *unresolved = true;
        let elapsed = u64::try_from(cx.clock.now_ms().saturating_sub(started)).unwrap_or(0);
        let exhausted = attempts > budget.num_retries || elapsed > budget.total_ms;
        if !exhausted {
            cx.clock.sleep(budget.retry.wait(attempts, cx.clock)).await;
        }
        if !exhausted || empty.is_some() {
            meta = table.load(true).await?;
            // `unresolved` stays set: the replaced table may hold the append under its new name.
            if meta.uuid() != uuid {
                let (catalog, relation) = name.split_once('.').unwrap_or(("", name.as_str()));
                return Err(KrishivCatalogTableUnsupported {
                    catalog: catalog.to_owned(),
                    relation_name: relation.to_owned(),
                    feature: "a table replaced by another while its refs were changed".to_owned(),
                }
                .into());
            }
            if let Some(empty) = &empty
                && meta.snapshot_by_id(empty.new.snapshot_id).is_some()
            {
                *unresolved = false;
                return Ok((Moved { before, after }, Some(meta)));
            }
        }
        *unresolved = false;
        if exhausted {
            return Err(KrishivIcebergRefsCommitFailed {
                r#ref: op.target().to_owned(),
                table: name,
                attempts: attempts.to_string(),
            }
            .into());
        }
        refs = snapshot_refs(&meta)?;
    }
}
