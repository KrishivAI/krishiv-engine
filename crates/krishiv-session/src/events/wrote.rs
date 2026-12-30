// SPDX-License-Identifier: Apache-2.0
//! What a query's write did, put on the entries of the `finished` event's `writes` (B2 §4.3): the
//! version it committed, or that it committed none.
//!
//! An Iceberg or Delta write commits inside its query, so the row's end knows it. A file write commits
//! after its query ended: its entries say `pending` first, and a second event says how it went.

use krishiv_exec::planner::{TableVersion, TableWriteOutcome};

use super::{RowUses, SecurableRef};

/// A write landed.
pub(crate) const COMMITTED: &str = "committed";
/// An earlier attempt with the same key had landed: nothing was written again.
pub(crate) const DEDUPLICATED: &str = "deduplicated";
/// There was nothing to commit.
pub(crate) const SKIPPED: &str = "skipped";
/// The query ended and its files are not committed yet.
pub(crate) const PENDING: &str = "pending";

/// The securable a write went to, as far as the write knows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Wrote {
    /// The table of this quoted name, with or without its catalog.
    Table(String),
    /// The path the statement names.
    Path,
}

impl Wrote {
    /// The target of a table write, from the name its request carries: a Delta table named by its path
    /// (``delta.`/p` ``) was checked as a path.
    pub(crate) fn of_request(name: &str) -> Self {
        if name
            .get(..7)
            .is_some_and(|p| p.eq_ignore_ascii_case("delta.`"))
        {
            Self::Path
        } else {
            Self::Table(name.to_owned())
        }
    }

    fn names(&self, r: &SecurableRef) -> bool {
        match self {
            Self::Path => r.kind == "path",
            // A quoted part doubles its backticks, so a suffix that starts at a dot is whole parts.
            Self::Table(name) => {
                matches!(r.kind.as_str(), "table" | "view")
                    && r.name
                        .len()
                        .checked_sub(name.len())
                        .and_then(|at| Some((r.name.get(..at)?, r.name.get(at..)?)))
                        .is_some_and(|(before, same)| {
                            same.eq_ignore_ascii_case(name)
                                && (before.is_empty() || before.ends_with('.'))
                        })
            }
        }
    }
}

/// What a table's sink reported.
#[derive(Debug, Clone)]
pub(crate) struct Written {
    pub(crate) target: Wrote,
    pub(crate) outcome: TableWriteOutcome,
    /// The table's id when the outcome's version does not carry it (Delta).
    pub(crate) table_uuid: Option<String>,
    /// Where the table is, when its catalog knows it.
    pub(crate) location: Option<String>,
}

impl RowUses {
    /// Applies `change` to every entry of the securable `target` names (one per privilege). A target that
    /// fits two securables changes none: the event then says nothing rather than something wrong.
    fn change(&mut self, target: &Wrote, change: impl Fn(&mut SecurableRef)) {
        // A row-level statement on ``delta.`/p` `` was checked as a table of that name, not as a path.
        let as_table =
            matches!(target, Wrote::Path) && !self.writes.iter().any(|r| r.kind == "path");
        let names = |r: &SecurableRef| {
            if as_table {
                r.kind == "table" && r.name.contains(".`delta`.`")
            } else {
                target.names(r)
            }
        };
        let mut named = self.writes.iter().filter(|r| names(r));
        let Some(first) = named.next() else {
            return;
        };
        if named.any(|r| r.kind != first.kind || r.name != first.name) {
            return;
        }
        let mut writes = self.writes.to_vec();
        for r in writes.iter_mut().filter(|r| names(r)) {
            change(r);
        }
        self.writes = writes.into();
    }

    /// Gives the written table the directory its files go to, when its
    /// reference carries no location of its own.
    pub(crate) fn files_location(&mut self, target: &Wrote, location: &str) {
        if matches!(target, Wrote::Table(_)) {
            self.change(target, |r| {
                if r.location.is_none() {
                    r.location = Some(location.to_owned());
                }
            });
        }
    }

    /// Records what a table's sink reported.
    pub(crate) fn wrote(&mut self, written: &Written) {
        let (outcome, version) = match &written.outcome {
            TableWriteOutcome::Committed { version, .. } => (COMMITTED, version),
            TableWriteOutcome::Deduplicated { version } => (DEDUPLICATED, version),
            TableWriteOutcome::Skipped { base, .. } => (SKIPPED, base),
            // One this build does not know: nothing is said of it.
            _ => return,
        };
        self.change(&written.target, |r| {
            r.outcome = Some(outcome.to_owned());
            r.location.clone_from(&written.location);
            match version {
                TableVersion::Iceberg {
                    table_uuid,
                    ref_name,
                    snapshot_id,
                } => {
                    r.format = Some("iceberg".to_owned());
                    r.table_uuid = Some(table_uuid.clone());
                    r.reference = Some(ref_name.clone());
                    r.snapshot_id = snapshot_id.map(|id| id.to_string());
                }
                TableVersion::Delta { version } => {
                    r.format = Some("delta".to_owned());
                    r.table_uuid.clone_from(&written.table_uuid);
                    // The version that holds an earlier attempt's change can be later than the one that
                    // made it, so it is not named.
                    r.snapshot_id = (outcome != DEDUPLICATED).then(|| version.to_string());
                }
                // No table before the write, and none after.
                _ => {}
            }
        });
    }

    /// The query ended well and its files wait for their commit.
    pub(crate) fn files_pending(&mut self) {
        if let Some(target) = self.files.clone() {
            self.change(&target, |r| r.outcome = Some(PENDING.to_owned()));
        }
    }

    /// The outcome of a write of files; `None` when the write failed, which its row's state says.
    pub(crate) fn files_settled(&mut self, target: &Wrote, outcome: Option<&str>) {
        self.files = None;
        self.change(target, |r| r.outcome = outcome.map(str::to_owned));
    }

    /// Whether a write still waits for its commit.
    pub(crate) fn is_pending(&self) -> bool {
        self.writes
            .iter()
            .any(|r| r.outcome.as_deref() == Some(PENDING))
    }
}

#[cfg(test)]
mod tests;
