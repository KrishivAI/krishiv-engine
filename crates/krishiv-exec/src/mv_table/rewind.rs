// SPDX-License-Identifier: Apache-2.0

//! The restore commit of `REWIND PIPELINE` (M4 rewind §3): one member table brought back to the
//! version an earlier epoch recorded, as a normal commit on top of its head. History is never
//! rewritten: the versions between the target and the head stay readable.

use std::fmt;

use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;

use super::{OwnCommit, TableCheck, TableVersion};
use crate::Result;
use crate::error::internal;

/// The Iceberg snapshot summary key a restore's mark is written under. It is a key of its own:
/// a restore never reads as a refresh's commit, whose mark a later refresh looks up by epoch.
pub const ICEBERG_REWIND: &str = "krishiv.rewind";

const PREFIX: &str = "rewind";

/// What a restore commit does for its rewind.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RewindAttempt {
    /// Brings the member back to the target epoch's version.
    Restore,
    /// `ABORT`: brings the member back to the version it had before the rewind.
    Abort,
}

impl RewindAttempt {
    fn number(self) -> u8 {
        match self {
            Self::Restore => 1,
            Self::Abort => 2,
        }
    }
}

/// The mark of a restore commit: `rewind:<epoch>:<attempt>:<member>`.
///
/// It never parses as a [`super::SinkMark`], and a sink's mark never parses as one of these.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RewindMark {
    epoch: u64,
    attempt: RewindAttempt,
    member: String,
}

impl RewindMark {
    /// The mark of `member`'s restore in the rewind that makes pipeline epoch `epoch`. `member`
    /// is the member's stable sink id, not its name.
    ///
    /// # Errors
    /// An internal error when `member` is not 1 to 64 letters, digits, `_` or `-`.
    pub fn new(epoch: u64, attempt: RewindAttempt, member: impl Into<String>) -> Result<Self> {
        let member = member.into();
        let named = (1..=64).contains(&member.len())
            && member
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'));
        if !named {
            return Err(internal(format!("invalid rewind mark: member {member:?}")));
        }
        Ok(Self {
            epoch,
            attempt,
            member,
        })
    }

    /// The pipeline epoch the rewind makes (not the epoch it goes back to).
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Whether this is the restore or its abort.
    #[must_use]
    pub fn attempt(&self) -> RewindAttempt {
        self.attempt
    }

    /// The member's stable sink id.
    #[must_use]
    pub fn member(&self) -> &str {
        &self.member
    }

    /// Reads the text form back; `None` for any other text, also one this type would write
    /// differently (`rewind:07:1:a`).
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        let mut parts = text.splitn(4, ':');
        if parts.next()? != PREFIX {
            return None;
        }
        let epoch = parts.next()?.parse().ok()?;
        let attempt = match parts.next()? {
            "1" => RewindAttempt::Restore,
            "2" => RewindAttempt::Abort,
            _ => return None,
        };
        let mark = Self::new(epoch, attempt, parts.next()?).ok()?;
        (mark.to_string() == text).then_some(mark)
    }
}

impl fmt::Display for RewindMark {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (epoch, attempt) = (self.epoch, self.attempt.number());
        write!(f, "{PREFIX}:{epoch}:{attempt}:{}", self.member)
    }
}

/// One member's restore, as the rewind's plan recorded it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreRequest {
    /// The commit's mark.
    pub mark: RewindMark,
    /// The table's id when the plan was made.
    pub table_id: String,
    /// The version the plan read as the head. The commit lands on it or not at all.
    pub head: TableVersion,
    /// The version whose rows and metadata the table gets back.
    pub target: TableVersion,
}

/// What became of a restore.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum RestoreOutcome {
    /// Committed as `version`.
    Committed {
        /// The restore's version.
        version: TableVersion,
    },
    /// An earlier try of this restore already landed, as `version`.
    NoOp {
        /// That commit's version.
        version: TableVersion,
    },
    /// The head already has the target's files and metadata: nothing was committed.
    Unchanged {
        /// The head, which stays the member's version.
        version: TableVersion,
    },
    /// Another commit landed after the planned head: nothing was committed, and the rewind
    /// has to be planned again.
    HeadMoved {
        /// The head found.
        head: TableVersion,
    },
    /// The table is not the one the plan read (replaced): nothing was committed.
    NotClean(TableCheck),
}

fn refused<'a, T: Send + 'a>() -> BoxFuture<'a, Result<T>> {
    let e: KrishivError = krishiv_common::error::KrishivUnsupportedFeature {
        feature: "REWIND PIPELINE on this table format".to_owned(),
    }
    .into();
    Box::pin(async move { Err(e) })
}

/// The default of [`super::MvTable::newest_rewind_commit`].
pub(super) fn no_lookup<'a>() -> BoxFuture<'a, Result<Option<OwnCommit>>> {
    refused()
}

/// The default of [`super::MvSink::restore`].
pub(super) fn no_restore<'a>() -> BoxFuture<'a, Result<RestoreOutcome>> {
    refused()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mv_table::SinkMark;

    #[test]
    fn a_rewind_mark_reads_back() {
        for attempt in [RewindAttempt::Restore, RewindAttempt::Abort] {
            let mark = RewindMark::new(42, attempt, "orders_by-day").unwrap();
            assert_eq!(RewindMark::parse(&mark.to_string()), Some(mark));
        }
        let mark = RewindMark::new(42, RewindAttempt::Restore, "a").unwrap();
        assert_eq!(mark.to_string(), "rewind:42:1:a");
    }

    #[test]
    fn a_member_outside_the_sink_id_rule_is_refused() {
        for member in ["", "a:b", "a/b", "a b", "é", &"x".repeat(65)] {
            assert!(RewindMark::new(1, RewindAttempt::Restore, member).is_err());
        }
    }

    #[test]
    fn other_texts_are_not_rewind_marks() {
        for text in [
            "",
            "rewind",
            "rewind:1:1",
            "rewind:1:1:",
            "rewind:01:1:a",
            "rewind:+1:1:a",
            "rewind:1:3:a",
            "rewind:1:1:a:b",
            "refresh:1:1:a",
        ] {
            assert_eq!(RewindMark::parse(text), None, "{text}");
        }
    }

    #[test]
    fn rewind_and_sink_marks_do_not_mix() {
        let sink = SinkMark::new("6f1c1d0e-0b5e-4f0a-9a3c-2f1b7c9d8e10", "a").unwrap();
        assert_eq!(RewindMark::parse(&sink.delta_app_id()), None);
        let rewind = RewindMark::new(1, RewindAttempt::Restore, "a").unwrap();
        assert!(SinkMark::from_delta_app_id(&rewind.to_string()).is_none());
    }
}
