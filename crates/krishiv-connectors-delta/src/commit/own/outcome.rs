// SPDX-License-Identifier: Apache-2.0
//! How a commit call that found no commit of its own ends (design §4): whether its commit may
//! still land, and whether the data files it would have referenced may be deleted.
//!
//! The commit loop tells [`Puts`] of every put it sends, of what became of it, and of the
//! versions it searched for this write's commit. [`Puts::fail`] turns that into a [`Failed`].

use krishiv_common::error::{KrishivDeltaCommitStateUnknown, KrishivError};

use super::Sent;
use crate::commit::actions::OnIct;

/// What the caller wants done with the staged files of a commit that did not land.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::commit) enum OnConflict {
    /// Hand them back: the caller commits them again, or aborts the write.
    Keep,
    /// Delete them, where this call can prove that no commit references them.
    Delete,
}

/// Who builds and puts a commit file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::commit) enum Path {
    /// The own path, which can send the same bytes again.
    Own,
    /// The kernel's transaction, which cannot.
    Kernel,
}

impl Path {
    /// What this path does with a commit that turns in-commit timestamps on.
    pub(in crate::commit) fn on_ict(self) -> OnIct {
        match self {
            Self::Own => OnIct::Enable,
            Self::Kernel => OnIct::Refuse,
        }
    }
}

/// How a failed call left its commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::commit) enum End {
    /// No put of this call landed, and none still can.
    NotLanded {
        /// The staged files are to be deleted; otherwise they go back to the caller.
        delete: bool,
    },
    /// A put of this call may be in the log, now or later. The files stay.
    Unknown,
}

/// A commit call that returns no version.
#[derive(Debug)]
pub(in crate::commit) struct Failed {
    pub(in crate::commit) error: KrishivError,
    pub(in crate::commit) end: End,
}

/// A put with no definite answer yet.
#[derive(Clone, Copy, Debug)]
struct Open {
    version: u64,
    path: Path,
    /// It went to one above a tip this call read from the store.
    above_tip: bool,
}

/// The puts of one commit call.
///
/// An earlier call for the same files may have ended with a put still on its way. That call saw
/// the version below its put, so a tip listed later is no lower, and one above that tip is at or
/// past the put. Once this call knows whose commit is there, the earlier put can no longer land,
/// and a search up to there says whether it did. Only then may the files be deleted.
#[derive(Debug)]
pub(in crate::commit) struct Puts {
    read_version: u64,
    open: Option<Open>,
    /// A lost put above a listed tip whose version is not searched yet.
    lost_at: Option<u64>,
    /// No commit of an earlier call can reference the files.
    proven: bool,
    kernel_unclear: bool,
}

impl Puts {
    /// `read_version` is the version the statement read.
    pub(in crate::commit) fn new(read_version: u64) -> Self {
        Self {
            read_version,
            open: None,
            lost_at: None,
            proven: false,
            kernel_unclear: false,
        }
    }

    /// A put of `version` is about to be sent, for the first time or again.
    ///
    /// `listed_tip` is the table's newest version as this call read it from the store. It is
    /// none before the call has listed the log, and when a round stopped before the log's end.
    pub(in crate::commit) fn sending(&mut self, version: u64, listed_tip: Option<u64>, path: Path) {
        // An open put stays the one to settle: the call cannot end better than it.
        if self.open.is_none() {
            // The statement's own version is no listing, even when the numbers agree.
            let above_tip = version != self.read_version.saturating_add(1)
                && listed_tip.and_then(|tip| tip.checked_add(1)) == Some(version);
            self.open = Some(Open {
                version,
                path,
                above_tip,
            });
        }
    }

    /// What became of the put of `version`. An error means that nothing was ever sent.
    pub(in crate::commit) fn answered(&mut self, version: u64, sent: Result<&Sent, &KrishivError>) {
        let Some(open) = self.open.filter(|open| open.version == version) else {
            return;
        };
        match sent {
            Ok(Sent::Unresolved(_)) => self.unclear(version),
            Ok(Sent::Lost) => {
                self.open = None;
                if open.above_tip {
                    self.lost_at = Some(version);
                }
            }
            Ok(Sent::Landed { .. }) | Err(_) => self.open = None,
        }
    }

    /// The put of `version` has no clear answer: it stays open.
    pub(in crate::commit) fn unclear(&mut self, version: u64) {
        self.kernel_unclear |= self
            .open
            .is_some_and(|open| open.version == version && open.path == Path::Kernel);
    }

    /// Every version from the one after the statement's up to `through` was read, and none is
    /// this write's commit.
    pub(in crate::commit) fn searched(&mut self, through: u64) {
        self.proven |= self.lost_at.is_some_and(|lost| lost <= through);
    }

    /// The call ends with `error`, without a commit of its own.
    pub(in crate::commit) fn fail(
        &self,
        error: KrishivError,
        table: &str,
        write_id: &str,
        on_conflict: OnConflict,
    ) -> Failed {
        if let Some(open) = self.open {
            let error = KrishivDeltaCommitStateUnknown {
                write_id: write_id.to_owned(),
                table: table.to_owned(),
                version: open.version.to_string(),
                reason: error.to_string(),
            };
            return Failed {
                error: error.into(),
                end: End::Unknown,
            };
        }
        let delete = on_conflict == OnConflict::Delete && self.proven && !self.kernel_unclear;
        Failed {
            error,
            end: End::NotLanded { delete },
        }
    }
}
