// SPDX-License-Identifier: Apache-2.0
//! The row of `krishiv_sink_marks` that makes a group commit happen once: what it holds, and what
//! a commit does after it has locked and read it. No I/O here; `stream/group.rs` runs the SQL.

use std::fmt;

/// The version of the mark table's rows. A row of another version is refused, never ignored.
pub const FORMAT: i16 = 1;

/// The name of the mark table when the query names none; it is in the target table's schema.
pub const DEFAULT_TABLE: &str = "krishiv_sink_marks";

/// The columns of a mark table with their types, as `format_type` prints them.
pub const COLUMNS: [(&str, &str); 10] = [
    ("scope", "text"),
    ("sink_id", "text"),
    ("format", "smallint"),
    ("query_id", "uuid"),
    ("target_oid", "oid"),
    ("target_name", "text"),
    ("epoch", "bigint"),
    ("writer", "text"),
    ("token", "bigint"),
    ("committed_at", "timestamp with time zone"),
];

/// Columns that may be NULL: nothing is committed, or no writer or token is known yet.
const NULLABLE: [&str; 4] = ["epoch", "writer", "token", "committed_at"];

/// The statement that creates the mark table; `table` is quoted already.
#[must_use]
pub fn create_text(table: &str) -> String {
    let columns: Vec<String> = COLUMNS
        .iter()
        .map(|(name, kind)| {
            let null = if NULLABLE.contains(name) {
                ""
            } else {
                " NOT NULL"
            };
            format!("{name} {kind}{null}")
        })
        .collect();
    format!(
        "CREATE TABLE IF NOT EXISTS {table} ({}, PRIMARY KEY (scope, sink_id))",
        columns.join(", ")
    )
}

/// The statement an administrator runs so that `user`, quoted already, can use the mark table.
#[must_use]
pub fn grant_text(table: &str, user: &str) -> String {
    format!("GRANT SELECT, INSERT, UPDATE ON {table} TO {user}")
}

/// Which row a sink owns, and what it writes into it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Owner {
    /// The pipeline's id, else the query's.
    pub scope: String,
    /// The sink's name in the query.
    pub sink_id: String,
    /// The query's id as a UUID in its lower-case text form.
    pub query_id: String,
    /// The object id of the target table.
    pub target_oid: u32,
    /// The target's quoted name, for people who read the row.
    pub target_name: String,
    /// The text form of the run that commits.
    pub writer: String,
    /// The writer token of the pipeline, when there is one.
    pub token: Option<i64>,
}

/// A mark row as read under its lock.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mark {
    /// The version of the row.
    pub format: i16,
    /// The query that wrote it.
    pub query_id: String,
    /// The table it was written for.
    pub target_oid: u32,
    /// The last commit group stored, none before the first.
    pub epoch: Option<i64>,
    /// The run that wrote it.
    pub writer: Option<String>,
    /// Its fencing token.
    pub token: Option<i64>,
    /// Whether the row was missing and this transaction made it.
    pub made: bool,
}

impl Mark {
    /// Whether the row no longer says what the query of `ours` committed, and who replaced it. Every
    /// start of a query makes the row before its first epoch, so a missing one was removed.
    fn replaced(&self, ours: &Owner) -> Option<Replaced> {
        if self.made {
            Some(Replaced::Missing)
        } else if self.query_id == ours.query_id {
            None
        } else {
            Some(Replaced::By(self.query_id.clone()))
        }
    }
}

/// What is in the place of a query's mark.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Replaced {
    /// The row of this other query of the scope.
    By(String),
    /// Nothing.
    Missing,
}

impl fmt::Display for Replaced {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::By(query) => write!(f, "now belongs to query {query}"),
            Self::Missing => f.write_str("is missing"),
        }
    }
}

/// Whether the run that a mark names may be followed by the committing run.
pub trait Lineage: Send + Sync {
    /// Whether `stored`, the text form of a run, is the committing run or one that it took over
    /// from, at a generation it knows of.
    fn follows(&self, stored: &str) -> bool;
}

/// What the user chose for a mark that is lost while rows wait to be committed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnLostMark {
    /// Stop the query.
    #[default]
    Fail,
    /// Go on without the rows of the recovered group.
    Skip,
    /// Write the rows of the recovered group again.
    Commit,
}

/// What the staged rows of a group say about the mark that they were staged for. The greatest of
/// its rows' answers is the group's: one transaction writes them all.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum StagedFor {
    /// The mark that the commit reads.
    Here,
    /// The rows up to this epoch do not say, in an older format. A mark that holds the epoch has
    /// them stored; one below it says nothing, as it may be a copy from before they were stored.
    Unsaid(i64),
    /// Another one, which alone says whether the rows are stored.
    Elsewhere,
}

/// The group that a commit is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Group {
    /// The group's epoch.
    pub epoch: i64,
    /// The newest epoch known to be committed before it; `None` when nothing is known.
    pub committed_through: Option<i64>,
    /// Whether an earlier run may have tried to commit it.
    pub recovered: bool,
    /// Whether any recovered group holds rows.
    pub recovered_has_rows: bool,
    /// Which mark its rows were staged for.
    pub staged_for: StagedFor,
}

/// What a commit does after it has read the mark.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// The group is in the table already.
    Done,
    /// Write the rows of the epochs above `above` (all of them for `None`), then the mark.
    Apply {
        /// The epoch the mark row still holds.
        above: Option<i64>,
    },
    /// Write the mark only.
    MarkOnly,
}

/// Why a commit is refused. None of them goes away with a retry.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Refusal {
    /// A newer version of Krishiv wrote the row.
    #[error("the mark row has format {found}; this version reads format {FORMAT}")]
    Format {
        /// The row's format.
        found: i16,
    },
    /// Another run owns the row.
    #[error("the newest commit is by the run {stored}, which this run did not take over from")]
    Writer {
        /// The writer the row names.
        stored: String,
    },
    /// A newer writer holds the pipeline.
    #[error("the writer token {stored} in the mark row is not older than this query's")]
    Token {
        /// The token the row holds.
        stored: i64,
    },
    /// The mark does not hold a commit that is known to have happened.
    #[error("the mark holds {stored:?}, but epoch {expected} was committed")]
    Lost {
        /// The row's epoch.
        stored: Option<i64>,
        /// The epoch the checkpoint says is committed.
        expected: i64,
    },
    /// Nothing shows that the rows that wait were staged for this mark.
    #[error("nothing in the mark table shows that the staged rows were meant for this table")]
    Unproven,
    /// The mark that says whether the rows that wait are stored is gone.
    #[error("the mark row {found}, so nothing shows whether the rows of epoch {epoch} are stored")]
    Replaced {
        /// What is there now.
        found: Replaced,
        /// The newest epoch whose rows wait.
        epoch: i64,
    },
}

/// The rows that wait when a run claims the mark row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Waiting {
    /// The newest epoch of all that are not known to be committed, whichever mark they were staged
    /// for: the row may be that mark's under another address.
    pub newest: Option<i64>,
    /// The newest epoch of those that do not say which mark they were staged for, and that only a
    /// row which holds it can answer for.
    pub unsaid: Option<i64>,
}

/// What a claim stores as the epoch: that of `Some`, which leaves the rows up to it out for ever;
/// `None` keeps the epoch of a row that is this query's already.
///
/// A row that another query took over, or that is missing, is judged here and never again: the claim
/// makes it look like the row of a query that committed nothing yet.
///
/// # Errors
/// When [`admit`] refuses the row, or nothing shows whether the waiting rows are stored and `on_lost`
/// is [`OnLostMark::Fail`]. The row must then stay as it is, so that the next start is refused too.
pub fn claim(
    mark: &Mark,
    ours: &Owner,
    lineage: &dyn Lineage,
    waiting: Waiting,
    on_lost: OnLostMark,
) -> Result<Option<i64>, Refusal> {
    admit(mark, ours, lineage)?;
    if waiting.unsaid.is_some() && epoch_of(mark, ours) < waiting.unsaid {
        return Err(Refusal::Unproven);
    }
    let (Some(found), Some(epoch)) = (mark.replaced(ours), waiting.newest) else {
        return Ok(None);
    };
    match on_lost {
        OnLostMark::Fail => Err(Refusal::Replaced { found, epoch }),
        OnLostMark::Skip => Ok(Some(epoch)),
        OnLostMark::Commit => Ok(None),
    }
}

/// Whether `ours` may write the row that holds `mark`: the rules of a claim, and the first ones
/// of a commit.
///
/// # Errors
/// When the row is of another format, run or newer token.
pub fn admit(mark: &Mark, ours: &Owner, lineage: &dyn Lineage) -> Result<(), Refusal> {
    if mark.format != FORMAT {
        return Err(Refusal::Format { found: mark.format });
    }
    let same_query = mark.query_id == ours.query_id;
    if let Some(stored) = mark.token {
        // A query without a token must not write where tokens are in use.
        let refused = ours
            .token
            .is_none_or(|token| stored > token || (stored == token && !same_query));
        if refused {
            return Err(Refusal::Token { stored });
        }
    }
    // Another query takes the row over by a higher token only. The writer it finds is then of the
    // query that it replaces, in no lineage of its own.
    let takes_over = !same_query && ours.token > mark.token;
    match &mark.writer {
        Some(stored) if !takes_over && !lineage.follows(stored) => Err(Refusal::Writer {
            stored: stored.clone(),
        }),
        _ => Ok(()),
    }
}

/// The epoch the mark holds for this query and this table.
#[must_use]
pub fn epoch_of(mark: &Mark, ours: &Owner) -> Option<i64> {
    mark.epoch
        .filter(|_| mark.query_id == ours.query_id && mark.target_oid == ours.target_oid)
}

/// What the commit of `group` does with the locked row `mark`.
///
/// # Errors
/// When [`admit`] refuses the row, it is lost and `on_lost` is [`OnLostMark::Fail`], or the rows may
/// belong to another mark and `on_lost` does not settle that.
pub fn decide(
    mark: &Mark,
    ours: &Owner,
    lineage: &dyn Lineage,
    group: Group,
    on_lost: OnLostMark,
) -> Result<Step, Refusal> {
    admit(mark, ours, lineage)?;
    let stored = epoch_of(mark, ours);
    if stored >= Some(group.epoch) {
        return Ok(Step::Done);
    }
    let apply = Step::Apply { above: stored };
    let proven = match group.staged_for {
        StagedFor::Here => true,
        // Those rows are stored then, and `apply` leaves them out.
        StagedFor::Unsaid(epoch) => stored >= Some(epoch),
        StagedFor::Elsewhere => false,
    };
    match on_lost {
        // This mark cannot say that the rows are stored, whatever it holds below the group.
        OnLostMark::Skip if !proven => return Ok(Step::MarkOnly),
        OnLostMark::Fail if !proven => return Err(Refusal::Unproven),
        _ => {}
    }
    // A fresh group was never tried, so its rows are not in the table whatever the mark says.
    if !group.recovered || !group.recovered_has_rows {
        return Ok(apply);
    }
    let lost = group
        .committed_through
        .filter(|through| stored < Some(*through))
        .map(|expected| Refusal::Lost { stored, expected });
    // A start can commit a group before it claims the row.
    let replaced = || {
        let epoch = group.epoch;
        mark.replaced(ours)
            .map(|found| Refusal::Replaced { found, epoch })
    };
    let Some(refusal) = lost.or_else(replaced) else {
        return Ok(apply);
    };
    match on_lost {
        OnLostMark::Fail => Err(refusal),
        OnLostMark::Skip => Ok(Step::MarkOnly),
        OnLostMark::Commit => Ok(apply),
    }
}

#[cfg(test)]
#[path = "mark_tests.rs"]
mod tests;
