// SPDX-License-Identifier: Apache-2.0

//! What a statement read and wrote, gathered while it is analyzed, authorized and planned, for its `finished`
//! event: the securables its checks asked about and which version of which table each read came from.

use std::sync::{Arc, Mutex, PoisonError};

use krishiv_exec::planner::TableIdentity;
use krishiv_plan::analyzer::{Privilege, Securable, SecurableUse};

use super::SecurableRef;

/// What a `system.queries` row's query used, for its `finished` event.
#[derive(Debug, Clone, Default)]
pub(crate) struct RowUses {
    pub(crate) reads: Arc<[SecurableRef]>,
    pub(crate) writes: Arc<[SecurableRef]>,
    /// The target of the row's file write, whose commit comes after the row's end.
    pub(crate) files: Option<super::Wrote>,
}

impl RowUses {
    /// The heap these hold, counted in the query history's byte budget with the rest of the row.
    pub(crate) fn heap_bytes(&self) -> usize {
        let files = match &self.files {
            Some(super::Wrote::Table(name)) => name.len(),
            Some(super::Wrote::Path) | None => 0,
        };
        self.reads
            .iter()
            .chain(self.writes.iter())
            .map(securable_bytes)
            .sum::<usize>()
            + files
    }
}

/// One securable of a row's reads or writes: its slot, its strings and its column names.
fn securable_bytes(r: &SecurableRef) -> usize {
    // Every field is named, so a new one cannot be left out of the count.
    let SecurableRef {
        kind,
        name,
        privilege,
        columns,
        catalog,
        schema,
        table,
        format,
        table_uuid,
        snapshot_id,
        reference,
        outcome,
        location,
    } = r;
    let optional = [
        catalog,
        schema,
        table,
        format,
        table_uuid,
        snapshot_id,
        reference,
        outcome,
        location,
    ];
    size_of::<SecurableRef>()
        + kind.len()
        + name.len()
        + privilege.len()
        + columns
            .iter()
            .map(|c| size_of::<String>() + c.len())
            .sum::<usize>()
        + optional
            .into_iter()
            .map(|s| s.as_ref().map_or(0, String::len))
            .sum::<usize>()
}

/// The table a planned scan of a securable reads, and at which version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ReadIdentity {
    /// The securable's kind and name, as [`SecurableRef`] spells them.
    kind: String,
    name: String,
    table: TableIdentity,
}

impl ReadIdentity {
    pub(crate) fn new(securable: &Securable, table: TableIdentity) -> Self {
        let r = SecurableRef::new(securable, Privilege::Select, Vec::new());
        Self {
            kind: r.kind,
            name: r.name,
            table,
        }
    }
}

#[derive(Debug, Clone, Default)]
struct Uses {
    /// The reads of the analysis, each securable once, without identities.
    reads: Vec<SecurableRef>,
    writes: Vec<SecurableRef>,
    /// What the scans of the last planning read.
    identities: Vec<ReadIdentity>,
    /// What a row-level statement read of its target, before its commit.
    target: Option<TableIdentity>,
    /// A commit the statement made itself, outside any query ([`StatementUses::note_committed`]).
    committed: Option<super::Written>,
}

/// What a statement's checks asked, gathered while it is analyzed and authorized: the reads of its analysis,
/// the targets of its write checks, and the identities its planning found for the reads. Shared by the clones of
/// one analysis' `QueryEnv`; a fresh analysis (a re-analysis, a derived frame's first) starts from
/// [`Self::carrying_writes`], so a query's `reads` are those of the analysis it runs, never another frame's or an
/// analysis that never ran.
#[derive(Debug, Default)]
pub(crate) struct StatementUses {
    inner: Mutex<Uses>,
}

impl StatementUses {
    /// Adds the `SELECT` uses of an analysis (its other checks, `Usage` on a secret, `Manage` on the
    /// cluster, are not reads), merging the columns of a securable already listed.
    pub(crate) fn note_reads(&self, used: &[SecurableUse]) {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        for u in used.iter().filter(|u| u.privilege == Privilege::Select) {
            let columns = u.columns.iter().cloned().collect();
            merge(
                &mut inner.reads,
                &SecurableRef::new(&u.securable, u.privilege, columns),
            );
        }
    }

    /// Records the version of the target a row-level statement read; the snapshot lists it as a read of the
    /// table it modifies.
    pub(crate) fn note_target_read(&self, table: Option<TableIdentity>) {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .target = table;
    }

    /// Keeps what the scans of a planning read. It replaces an earlier planning's: a frame that runs twice
    /// lists the version its last run read, not both.
    pub(crate) fn set_identities(&self, identities: Vec<ReadIdentity>) {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .identities = identities;
    }

    /// The identities the last planning found.
    pub(crate) fn identities(&self) -> Vec<ReadIdentity> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .identities
            .clone()
    }

    /// A fresh list holding this one's write targets and commit and no reads: what a new analysis of the statement
    /// starts from.
    pub(crate) fn carrying_writes(&self) -> Self {
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        Self {
            inner: Mutex::new(Uses {
                writes: inner.writes.clone(),
                committed: inner.committed.clone(),
                ..Uses::default()
            }),
        }
    }

    /// Whether a write by path is listed.
    pub(crate) fn writes_a_path(&self) -> bool {
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        inner.writes.iter().any(|r| r.kind == "path")
    }

    /// A copy that also lists `securable` as written: a write of one frame is not listed by the frame's
    /// next action.
    pub(crate) fn with_write(&self, securable: &Securable, privilege: Privilege) -> Self {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let copy = Self {
            inner: Mutex::new(inner),
        };
        copy.note_write(securable, privilege);
        copy
    }

    /// Adds a target the statement's write checks asked about.
    pub(crate) fn note_write(&self, securable: &Securable, privilege: Privilege) {
        let r = SecurableRef::new(securable, privilege, Vec::new());
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if !inner.writes.contains(&r) {
            inner.writes.push(r);
        }
    }

    /// Records a commit the statement made itself (a procedure's), which no query's metrics carry:
    /// every later snapshot shows it on the written table.
    pub(crate) fn note_committed(&self, written: super::Written) {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .committed = Some(written);
    }

    /// Whether a commit was made outside any query, so no query's row names it yet.
    pub(crate) fn has_committed(&self) -> bool {
        self.committed().is_some()
    }

    fn committed(&self) -> Option<super::Written> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .committed
            .clone()
    }

    /// What was gathered so far here and in `statement` (the command this query runs for, whose checks
    /// were made under another env), each securable once per version read.
    pub(crate) fn snapshot_with(&self, statement: &Self) -> RowUses {
        let mine = self.snapshot();
        let theirs = statement.snapshot();
        let target = self.target().or_else(|| statement.target());
        let join = |a: &[SecurableRef], b: &[SecurableRef]| -> Arc<[SecurableRef]> {
            // Those with an identity first: one without stands for every version the others name.
            let (known, plain): (Vec<_>, Vec<_>) =
                a.iter().chain(b).partition(|r| r.format.is_some());
            let mut all = Vec::with_capacity(known.len() + plain.len());
            for r in known.into_iter().chain(plain) {
                merge(&mut all, r);
            }
            all.into()
        };
        let writes = join(&mine.writes, &theirs.writes);
        let mut reads = join(&mine.reads, &theirs.reads).to_vec();
        if let Some(target) = &target {
            read_targets(&mut reads, &writes, target);
        }
        let mut used = RowUses {
            reads: reads.into(),
            writes,
            files: None,
        };
        if let Some(written) = self.committed().or_else(|| statement.committed()) {
            used.wrote(&written);
        }
        used
    }

    /// The table a row-level statement changes, at the version it read.
    pub(crate) fn target(&self) -> Option<TableIdentity> {
        self.inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .target
            .clone()
    }

    /// What was gathered so far: a read of a table at two versions is two entries with the same columns.
    pub(crate) fn snapshot(&self) -> RowUses {
        let inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut reads = Vec::with_capacity(inner.reads.len());
        for r in &inner.reads {
            let first = reads.len();
            for i in inner
                .identities
                .iter()
                .filter(|i| i.kind == r.kind && i.name == r.name)
            {
                let r = identified(r, &i.table);
                if !reads.iter().skip(first).any(|x| same_version(x, &r)) {
                    reads.push(r);
                }
            }
            if reads.len() == first {
                reads.push(r.clone());
            }
        }
        if let Some(target) = &inner.target {
            read_targets(&mut reads, &inner.writes, target);
        }
        let mut used = RowUses {
            reads: reads.into(),
            writes: inner.writes.clone().into(),
            files: None,
        };
        if let Some(written) = &inner.committed {
            used.wrote(written);
        }
        used
    }
}

/// Adds to `reads` the version `target` of each table the statement modifies.
fn read_targets(reads: &mut Vec<SecurableRef>, writes: &[SecurableRef], target: &TableIdentity) {
    for w in writes
        .iter()
        .filter(|w| w.privilege == Privilege::Modify.to_string())
    {
        let read = SecurableRef {
            privilege: Privilege::Select.to_string(),
            columns: Vec::new(),
            outcome: None,
            ..identified(w, target)
        };
        merge(reads, &read);
    }
}

/// `r` with the identity of `table`.
fn identified(r: &SecurableRef, table: &TableIdentity) -> SecurableRef {
    SecurableRef {
        format: table.format.clone(),
        table_uuid: table.table_uuid.clone(),
        snapshot_id: table.snapshot_id.clone(),
        reference: table.reference.clone(),
        location: table.location.clone(),
        ..r.clone()
    }
}

fn same_version(a: &SecurableRef, b: &SecurableRef) -> bool {
    a.table_uuid == b.table_uuid && a.snapshot_id == b.snapshot_id && a.reference == b.reference
}

/// Adds `r` to `all`, or its columns to the entry of the same securable, privilege and version; to every
/// version listed if `r` has no identity. Entries with an identity are merged before those without.
fn merge(all: &mut Vec<SecurableRef>, r: &SecurableRef) {
    let mut found = false;
    for x in all
        .iter_mut()
        .filter(|x| x.kind == r.kind && x.name == r.name && x.privilege == r.privilege)
    {
        if r.format.is_some() && !same_version(x, r) {
            continue;
        }
        found = true;
        for c in &r.columns {
            if !x.columns.contains(c) {
                x.columns.push(c.clone());
            }
        }
    }
    if !found {
        all.push(r.clone());
    }
}

#[cfg(test)]
mod tests;
