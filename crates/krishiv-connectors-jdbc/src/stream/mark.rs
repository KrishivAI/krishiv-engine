// SPDX-License-Identifier: Apache-2.0
//! The row of `krishiv_sink_marks` that makes a group commit happen once: what it holds, and what
//! a commit does after it has locked and read it. No I/O here; `stream/group.rs` runs the SQL.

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
    /// Whether the transaction that reads the row wrote it, because the sink had none.
    pub made: bool,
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

/// What the staged rows of a group say about the mark that they were staged for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StagedFor {
    /// The mark that the commit reads.
    Here,
    /// Another one, which alone says whether the rows are stored.
    Elsewhere,
    /// Nothing: an older format does not hold it.
    Unsaid,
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

/// Whether the sink had this row before, for this query and this table. A run makes the row before its
/// first epoch, so without it the rows that wait were staged for another mark.
#[must_use]
pub fn known(mark: &Mark, ours: &Owner) -> bool {
    !mark.made && mark.query_id == ours.query_id && mark.target_oid == ours.target_oid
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
    match (group.staged_for, on_lost) {
        // This mark cannot say that the rows are stored, whatever it holds below the group.
        (StagedFor::Elsewhere, OnLostMark::Skip) => return Ok(Step::MarkOnly),
        (StagedFor::Elsewhere, OnLostMark::Fail) => return Err(Refusal::Unproven),
        // With an epoch known to be committed, the mark is a lost one below.
        (StagedFor::Unsaid, OnLostMark::Fail | OnLostMark::Skip)
            if group.committed_through.is_none() && !known(mark, ours) =>
        {
            return Err(Refusal::Unproven);
        }
        _ => {}
    }
    let Some(expected) = group
        .committed_through
        .filter(|through| stored < Some(*through))
    else {
        return Ok(apply);
    };
    // A fresh group was never tried, so its rows are not in the table whatever the mark says.
    if !group.recovered || !group.recovered_has_rows {
        return Ok(apply);
    }
    match on_lost {
        OnLostMark::Fail => Err(Refusal::Lost { stored, expected }),
        OnLostMark::Skip => Ok(Step::MarkOnly),
        OnLostMark::Commit => Ok(apply),
    }
}

#[cfg(test)]
#[path = "mark_tests.rs"]
mod tests;
