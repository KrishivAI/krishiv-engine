// SPDX-License-Identifier: Apache-2.0
//! The position a stream leaves in its target's commits, and what a start makes of the target's
//! history (design `0.4-postgres-cdc.md`, decision 9 and section 4a).
//!
//! Each commit of a stream carries one property, [`PROPERTY`]: which source the rows came from, how
//! they were read, and how far. A start walks the history of the table's head back to the newest such
//! commit. The table is the only witness: a table that was restored to an earlier state says so
//! itself, while the engine's checkpoint would not notice.
//!
//! The history is that of the head's **content**: on Iceberg the parents of the current snapshot, on
//! Delta the versions before, except that a restore leads to the version it restored. That rule is
//! the [`History`]'s; this module knows no table format.

use std::collections::HashSet;
use std::fmt;
use std::future::Future;

use krishiv_common::error::{KrishivError, KrishivIngestHistoryGap, KrishivIngestTargetNotEmpty};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// The commit property that holds a [`Position`]: a snapshot summary key on Iceberg, a key of the
/// commit info on Delta.
pub const PROPERTY: &str = "krishiv.position";

const FORMAT_VERSION: u16 = 1;

/// What a stream reads. Not the stream's own id: a stream that is dropped and made again goes on
/// where the first one ended.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SourceKey {
    /// The id of the connection.
    pub connection: String,
    /// The object read through it, for example `public.orders`.
    pub object: String,
}

impl SourceKey {
    /// The name of the tag that keeps this source's last commit on an Iceberg table: `krishiv_cdc_`
    /// and the first 16 hex digits of the SHA-256 of the connection, a NUL byte and the object. The
    /// platform and the table's snapshot expiry look for the name, so it never changes.
    #[must_use]
    pub fn iceberg_tag(&self) -> String {
        let hash = Sha256::new()
            .chain_update(&self.connection)
            .chain_update([0])
            .chain_update(&self.object)
            .finalize();
        hash.iter()
            .take(8)
            .fold("krishiv_cdc_".to_owned(), |name, byte| {
                format!("{name}{byte:02x}")
            })
    }
}

impl fmt::Display for SourceKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "`{}` of connection `{}`", self.object, self.connection)
    }
}

/// How a stream reads its source. A position of one kind means nothing to a stream of another.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "lowercase")]
pub enum Kind {
    /// Batch runs, each from the highest cursor value of the one before.
    Incremental {
        /// The cursor columns, in order.
        cursor: Vec<String>,
    },
    /// The change log of a database.
    Cdc,
    /// Pushed or streamed rows.
    Stream,
}

/// How far a stream has come with one commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Position {
    /// The source.
    pub source: SourceKey,
    /// How it is read.
    pub kind: Kind,
    /// The position in the source's own text form: a log position, a cursor value, an offset.
    pub at: String,
    /// The engine checkpoint the commit belongs to, where there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<u64>,
}

#[derive(Deserialize)]
struct Version {
    v: u16,
}

#[derive(Serialize)]
struct Versioned<'a> {
    v: u16,
    #[serde(flatten)]
    position: &'a Position,
}

/// A value of [`PROPERTY`] that cannot be used.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PositionError {
    /// A newer Krishiv wrote it.
    #[error("it has format version {0}, and this version of Krishiv reads up to {FORMAT_VERSION}")]
    Newer(u16),
    /// It is not a position. The value itself is left out: a cursor value is the customer's data.
    #[error("it is not a position")]
    Damaged,
}

impl Position {
    /// The value of [`PROPERTY`] for the commit.
    ///
    /// # Errors
    /// Never for a position in memory; the serializer's signature has an error.
    pub fn encode(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(&Versioned {
            v: FORMAT_VERSION,
            position: self,
        })
    }

    /// Reads a value of [`PROPERTY`].
    ///
    /// # Errors
    /// [`PositionError`] when a newer version wrote it, or it is damaged.
    pub fn decode(value: &str) -> Result<Self, PositionError> {
        // The version first: a newer body may not have today's fields.
        let version: Version = serde_json::from_str(value).map_err(|_| PositionError::Damaged)?;
        match version.v {
            FORMAT_VERSION => serde_json::from_str(value).map_err(|_| PositionError::Damaged),
            0 => Err(PositionError::Damaged),
            newer => Err(PositionError::Newer(newer)),
        }
    }
}

/// Where the content of a commit comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Parent {
    /// The commit it is built on: the one before, or the one it restored.
    Commit(String),
    /// Nothing: it is the table's first.
    First,
    /// It cannot be told, for example a restore that does not name its version.
    Unknown,
}

/// One commit of a target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Commit {
    /// The value of [`PROPERTY`], if it has one.
    pub position: Option<String>,
    /// What it is built on.
    pub parent: Parent,
}

/// The commits of a target table.
pub trait History {
    /// Reads the commit `id`, or `None` when the table no longer has it (it expired) or it cannot be
    /// understood. A failure of the storage or catalog is an error, never `None`: `None` makes the
    /// caller ask for a new copy.
    fn commit(&self, id: &str)
    -> impl Future<Output = Result<Option<Commit>, KrishivError>> + Send;
}

/// The newest position of a stream in a history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Found {
    /// The commit that has it.
    pub commit: String,
    /// The position.
    pub position: Position,
}

/// How a start reads the target.
#[derive(Debug, Clone, Copy)]
pub struct Target<'a> {
    /// The table's name, for errors.
    pub table: &'a str,
    /// The current commit; `None` for a table without any.
    pub head: Option<&'a str>,
    /// Whether the table has rows.
    pub has_rows: bool,
}

/// What the engine checkpoint knows of a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Recorded<'a> {
    /// The stream keeps no checkpoint: a batch run, which goes by the target alone.
    NotKept,
    /// The checkpoint has no entry for the source, or one of another creation of the slot. The
    /// source may have been out of the publication, and those changes were never sent.
    Missing,
    /// It has an entry, with the last commit the stream is known to have made, if any.
    Entry {
        /// The commit's id.
        last: Option<&'a str>,
    },
}

/// What a stream does first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Start {
    /// Nothing of the source is in the target: the first load.
    FirstLoad,
    /// Go on from this position. A database's log must still reach back to it, which the slot's
    /// record checks when the position is reported to it.
    Resume(Found),
}

/// Why a stream cannot start in its target.
#[derive(Debug, thiserror::Error)]
pub enum StartError {
    /// The table has rows and no position of this source and kind.
    #[error("table `{table}` has rows and no position of {origin}")]
    NotEmpty {
        /// The target.
        table: String,
        /// The source.
        origin: SourceKey,
    },
    /// The table or the checkpoint does not continue where the other ends.
    #[error("table `{table}` does not go on from {origin}: {gap}")]
    Gap {
        /// The target.
        table: String,
        /// The source.
        origin: SourceKey,
        /// What is missing.
        gap: Gap,
    },
    /// The history could not be read.
    #[error(transparent)]
    History(#[from] KrishivError),
}

/// What is missing between a target and a stream.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Gap {
    /// The stream's last commit is not under the table's head: the table was restored.
    #[error(
        "its last commit {0} is not in the table's history, so the table was restored to an earlier state"
    )]
    Restored(String),
    /// The history ends before the stream's last commit.
    #[error(
        "the table's history cannot be read back to the stream's last commit {last}: it ends at commit {at}"
    )]
    Cut {
        /// The commit looked for.
        last: String,
        /// The commit that is gone or cannot be understood.
        at: String,
    },
    /// The table has a position, but the checkpoint does not know the source.
    #[error("the table has a position, but the stream's checkpoint has no entry for this source")]
    NoEntry,
    /// A commit has a position that this version cannot read.
    #[error("the position in commit {commit} cannot be read: {source}")]
    Unreadable {
        /// The commit.
        commit: String,
        /// Why.
        source: PositionError,
    },
}

impl From<StartError> for KrishivError {
    fn from(error: StartError) -> Self {
        match error {
            StartError::NotEmpty { table, origin } => KrishivIngestTargetNotEmpty {
                table,
                source: origin.to_string(),
            }
            .into(),
            StartError::Gap { table, origin, gap } => KrishivIngestHistoryGap {
                source: origin.to_string(),
                table,
                reason: gap.to_string(),
            }
            .into(),
            StartError::History(error) => error,
        }
    }
}

/// Decides how a stream of `source` and `kind` starts in `target`.
///
/// The newest position of the source **and** kind counts; one of another kind is passed over, as if
/// it were not there. When the checkpoint knows the stream's last commit, that commit must be in the
/// history too. The search stops as soon as both are found, so it costs the commits made since.
///
/// A position that cannot be read stops the start instead of being passed over: it may be this
/// stream's newest, and going on from the one before would load rows twice.
///
/// # Errors
/// [`StartError`]; all but [`StartError::History`] need a new copy of the table.
pub async fn start<H: History + Sync>(
    history: &H,
    target: Target<'_>,
    source: &SourceKey,
    kind: &Kind,
    recorded: Recorded<'_>,
) -> Result<Start, StartError> {
    let gap = |gap| StartError::Gap {
        table: target.table.to_owned(),
        origin: source.clone(),
        gap,
    };
    let mut last = match recorded {
        Recorded::Entry { last } => last,
        Recorded::NotKept | Recorded::Missing => None,
    };
    let mut found: Option<Found> = None;
    let mut cut = None;
    let mut seen = HashSet::new();
    let mut next = target.head.map(str::to_owned);
    while let Some(id) = next.take() {
        // A restore that names a later version would lead round in a circle.
        let commit = if seen.insert(id.clone()) {
            history.commit(&id).await?
        } else {
            None
        };
        let Some(commit) = commit else {
            cut = Some(id);
            break;
        };
        if last == Some(id.as_str()) {
            last = None;
        }
        if let (None, Some(value)) = (&found, &commit.position) {
            let position = Position::decode(value).map_err(|source| {
                gap(Gap::Unreadable {
                    commit: id.clone(),
                    source,
                })
            })?;
            if position.source == *source && position.kind == *kind {
                found = Some(Found {
                    commit: id.clone(),
                    position,
                });
            }
        }
        if found.is_some() && last.is_none() {
            break;
        }
        match commit.parent {
            Parent::Commit(parent) => next = Some(parent),
            Parent::First => {}
            Parent::Unknown => cut = Some(id),
        }
    }
    if let Some(last) = last.map(str::to_owned) {
        return Err(gap(match cut {
            Some(at) => Gap::Cut { last, at },
            None => Gap::Restored(last),
        }));
    }
    match found {
        Some(_) if recorded == Recorded::Missing => Err(gap(Gap::NoEntry)),
        Some(found) => Ok(Start::Resume(found)),
        None if target.has_rows => Err(StartError::NotEmpty {
            table: target.table.to_owned(),
            origin: source.clone(),
        }),
        None => Ok(Start::FirstLoad),
    }
}

#[cfg(test)]
#[path = "position_tests.rs"]
mod tests;
