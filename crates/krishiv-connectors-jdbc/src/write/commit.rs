// SPDX-License-Identifier: Apache-2.0
//! Whether a `COMMIT` that gave an error is known to have failed (design 0.4 jdbc §2).

/// What an error during `COMMIT` says about the transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitResult {
    /// The server refused it: no row was kept.
    RolledBack,
    /// The rows may be there. It is never retried, for that could write them twice.
    Unknown,
}

/// Judges an error of `COMMIT` by the server's SQLSTATE; nothing when the server gave no answer.
///
/// An answer means a rollback, except when it tells of a connection or a server that is going away:
/// those can arrive after the commit was recorded.
#[must_use]
pub fn judge(sqlstate: Option<&str>) -> CommitResult {
    match sqlstate {
        // Connection exceptions; completion unknown; shutdown, crash and "cannot connect now";
        // system and internal errors, which a crash on the way out can give.
        Some(state)
            if state != "40003"
                && !["08", "58", "XX"]
                    .iter()
                    .any(|class| state.starts_with(class))
                && !(state.starts_with("57P")) =>
        {
            CommitResult::RolledBack
        }
        _ => CommitResult::Unknown,
    }
}

#[cfg(test)]
#[path = "commit_tests.rs"]
mod tests;
