// SPDX-License-Identifier: Apache-2.0
//! What a streaming sink does with a group commit when its mark says less than it should
//! (commit protocol §7.2, "Lost mark"). [`GroupCommit::decide`] is the one rule of the file,
//! Delta and Iceberg sinks. It reads nothing: the sink passes the mark that its table holds,
//! after it has checked the mark's writer (`SinkLineage::admit`).

use krishiv_common::error::{KrishivError, KrishivStreamCommitMarkLost};

use super::SinkMark;

/// The sink option `onLostCommitMark`: what a restart does with the recovered groups when the
/// table no longer says whether they landed. It counts for the groups of that start only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OnLostMark {
    /// Fail the query and commit nothing.
    #[default]
    Fail,
    /// Commit the files that the table does not hold.
    Commit,
    /// Drop the files; only the mark is committed.
    Skip,
}

/// What a sink knows about the group it is asked to commit, besides the group's files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupCommit {
    /// The group: the epoch its commit records.
    pub group: u64,
    /// The newest group whose mark the table must hold; a lower bound. `None`: nothing is known,
    /// so no mark counts as lost.
    pub committed_through: Option<u64>,
    /// Whether the group is committed by a recovery.
    pub recovered: bool,
    /// Whether any group that this recovery commits to the sink has file actions.
    pub recovered_set_has_files: bool,
    /// The mark that an earlier group of this recovery found lost. The mark that group wrote
    /// hides the loss from the groups after it. `None`: no group found it lost.
    pub lost_before: Option<u64>,
}

/// What the commit of a group does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupAction {
    /// The group is in the table already: nothing.
    Replay,
    /// The group has no files and the mark is in place: nothing.
    SkipEmpty,
    /// Commit all files and the mark.
    CommitAll,
    /// Commit the files that the table does not hold, and the mark in any case.
    CommitUnseen,
    /// Commit the mark alone.
    MarkOnly,
    /// Commit nothing and fail with [`mark_lost`].
    Fail {
        /// The group of the mark in the table.
        stored: Option<u64>,
        /// The group it should at least be.
        expected: u64,
    },
}

impl GroupCommit {
    /// The action for this group when the table's mark is `stored`. `empty`: the group has no
    /// file actions. (A complete-mode sink overwrites also without rows: it passes `false`.)
    ///
    /// Every recovered group leaves out files that the table holds, not only when its mark is
    /// lost: the first recovered group writes the mark again, and after a crash there the next
    /// start no longer sees that it was lost.
    #[must_use]
    pub fn decide(&self, stored: Option<u64>, on_lost: OnLostMark, empty: bool) -> GroupAction {
        if stored >= Some(self.group) {
            return GroupAction::Replay;
        }
        // `None < Some(_)`: an absent mark is below every expected one.
        let lost = self
            .committed_through
            .filter(|c| stored < Some(*c))
            .or(self.lost_before.filter(|_| self.recovered));
        if !self.recovered {
            return if empty && lost.is_none() {
                GroupAction::SkipEmpty
            } else {
                GroupAction::CommitAll
            };
        }
        match lost {
            None if empty => GroupAction::SkipEmpty,
            Some(expected) if self.recovered_set_has_files || !empty => match on_lost {
                OnLostMark::Fail => GroupAction::Fail { stored, expected },
                OnLostMark::Skip => GroupAction::MarkOnly,
                OnLostMark::Commit => GroupAction::CommitUnseen,
            },
            _ => GroupAction::CommitUnseen,
        }
    }
}

/// The error of [`GroupAction::Fail`]: `KRISHIV_STREAM_COMMIT_MARK_LOST`. Permanent: only the
/// sink option `onLostCommitMark` gets past it.
#[must_use]
pub fn mark_lost(
    mark: &SinkMark,
    table: &str,
    group: u64,
    stored: Option<u64>,
    expected: u64,
) -> KrishivError {
    KrishivError::from(KrishivStreamCommitMarkLost {
        table: table.to_owned(),
        query_id: mark.query_id().to_owned(),
        sink_id: mark.sink_id().to_owned(),
        group: group.to_string(),
        stored: stored.map_or_else(|| "none".to_owned(), |s| s.to_string()),
        expected: expected.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::GroupAction::{CommitAll, CommitUnseen, Fail, MarkOnly, Replay, SkipEmpty};
    use super::*;

    const POLICIES: [OnLostMark; 3] = [OnLostMark::Fail, OnLostMark::Commit, OnLostMark::Skip];

    fn fresh(group: u64, committed_through: Option<u64>) -> GroupCommit {
        GroupCommit {
            group,
            committed_through,
            recovered: false,
            recovered_set_has_files: false,
            lost_before: None,
        }
    }

    fn recovered(group: u64, committed_through: Option<u64>, files: bool) -> GroupCommit {
        GroupCommit {
            recovered: true,
            recovered_set_has_files: files,
            lost_before: None,
            ..fresh(group, committed_through)
        }
    }

    #[test]
    fn a_mark_at_or_above_the_group_is_a_replay() {
        for key in [fresh(5, Some(4)), recovered(5, Some(4), true)] {
            for stored in [5, 6] {
                assert_eq!(key.decide(Some(stored), OnLostMark::Fail, false), Replay);
            }
        }
    }

    #[test]
    fn an_unknown_expectation_is_not_a_lost_mark() {
        for on_lost in POLICIES {
            let key = recovered(5, None, true);
            assert_eq!(key.decide(None, on_lost, false), CommitUnseen);
            assert_eq!(key.decide(None, on_lost, true), SkipEmpty);
            assert_eq!(fresh(5, None).decide(None, on_lost, true), SkipEmpty);
        }
    }

    #[test]
    fn a_fresh_group_commits_and_writes_a_lost_mark_again() {
        for on_lost in POLICIES {
            let key = fresh(5, Some(4));
            assert_eq!(key.decide(Some(4), on_lost, false), CommitAll);
            assert_eq!(key.decide(Some(4), on_lost, true), SkipEmpty);
            for stored in [None, Some(3)] {
                assert_eq!(key.decide(stored, on_lost, false), CommitAll);
                assert_eq!(key.decide(stored, on_lost, true), CommitAll);
            }
        }
    }

    #[test]
    fn a_recovered_group_with_a_lost_mark_follows_the_option() {
        let key = recovered(5, Some(4), true);
        // An empty group too: its commit would hide the loss from the next one.
        for empty in [false, true] {
            for stored in [None, Some(3)] {
                let fail = Fail {
                    stored,
                    expected: 4,
                };
                assert_eq!(key.decide(stored, OnLostMark::Fail, empty), fail);
                assert_eq!(key.decide(stored, OnLostMark::Skip, empty), MarkOnly);
                assert_eq!(key.decide(stored, OnLostMark::Commit, empty), CommitUnseen);
            }
        }
    }

    #[test]
    fn a_recovered_set_without_files_needs_no_option() {
        for on_lost in POLICIES {
            let key = recovered(5, Some(4), false);
            assert_eq!(key.decide(None, on_lost, true), CommitUnseen);
        }
    }

    #[test]
    fn after_a_crash_behind_the_first_group_the_second_leaves_out_landed_files() {
        for on_lost in POLICIES {
            // Group 5 wrote the mark again; group 6 is recovered by the next start.
            let key = recovered(6, Some(5), true);
            assert_eq!(key.decide(Some(5), on_lost, false), CommitUnseen);
        }
    }

    #[test]
    fn the_error_names_the_marks() {
        let mark = SinkMark::new("6f9619ff-8b86-4011-b42d-00c04fc964ff", "s1").unwrap();
        let text = mark_lost(&mark, "db.t", 5, None, 4).to_string();
        assert!(text.contains("KRISHIV_STREAM_COMMIT_MARK_LOST"), "{text}");
        for part in [
            "db.t",
            "s1",
            "6f9619ff",
            "group 5",
            "none",
            "onLostCommitMark",
        ] {
            assert!(text.contains(part), "{part}: {text}");
        }
    }

    #[test]
    fn a_mark_found_lost_holds_for_the_later_groups_of_a_recovery() {
        // The first group wrote its own mark, 5, so the table no longer shows the loss.
        let later = GroupCommit {
            lost_before: Some(4),
            recovered: true,
            recovered_set_has_files: true,
            ..fresh(6, Some(5))
        };
        assert_eq!(later.decide(Some(5), OnLostMark::Skip, false), MarkOnly);
        assert_eq!(
            later.decide(Some(5), OnLostMark::Commit, false),
            CommitUnseen
        );
    }
}
