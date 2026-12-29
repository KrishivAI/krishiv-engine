// SPDX-License-Identifier: Apache-2.0
//! Where a replication stream may be cut: the positions that can be stored, planned and confirmed.
//!
//! A position is a **boundary** when the stream itself delivered it: the end of a received commit, or the
//! log end of a keepalive that arrived with no transaction open. Any other position, such as the server's
//! flushed LSN or a boundary plus some bytes, can lie inside a commit record, and a slot confirmed there
//! loses that transaction without an error.

use super::Lsn;
use super::pgoutput::Message;

/// The stream broke the order its positions depend on. Nothing after it can be trusted; read again from the
/// confirmed position.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum OrderError {
    /// A transaction started inside another one.
    #[error("the transaction committing at {next} starts before the one at {open} is complete")]
    Nested {
        /// Commit record of the open transaction.
        open: Lsn,
        /// Commit record of the one that started.
        next: Lsn,
    },
    /// A change, or a commit, came with no transaction open.
    #[error("a change or commit after {after} belongs to no transaction")]
    Outside {
        /// The last boundary.
        after: Lsn,
    },
    /// The commit is not the one its transaction announced.
    #[error("the transaction announced its commit at {begun}, and it came at {commit}..{end}")]
    OtherCommit {
        /// Commit record in the begin message.
        begun: Lsn,
        /// Commit record in the commit message.
        commit: Lsn,
        /// End in the commit message.
        end: Lsn,
    },
    /// A transaction commits before a position that was already passed.
    #[error("a transaction commits at {commit}, before {after}, which was already passed")]
    Backwards {
        /// The last boundary.
        after: Lsn,
        /// Commit record of the transaction.
        commit: Lsn,
    },
}

/// What a message means for the segment being written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Step {
    /// The message belongs to the segment that ends at some later boundary.
    Continue,
    /// End the segment at this boundary first; the message is the first of the next one.
    CutBefore(Lsn),
    /// The transaction is complete, and its end is the new last boundary.
    Boundary(Lsn),
}

/// Follows one stream and knows its last boundary and where the segment in hand should end.
#[derive(Debug)]
pub struct Boundaries {
    from: Lsn,
    last: Lsn,
    open: Option<Lsn>,
    max_bytes: u64,
}

impl Boundaries {
    /// Follows a stream started at the boundary `from`, with segments of at most `max_bytes` of log.
    ///
    /// A transaction that alone is larger gets a segment of its own.
    #[must_use]
    pub fn new(from: Lsn, max_bytes: u64) -> Self {
        Self {
            from,
            last: from,
            open: None,
            max_bytes,
        }
    }

    /// Where the segment in hand starts.
    #[must_use]
    pub fn from(&self) -> Lsn {
        self.from
    }

    /// The last boundary.
    #[must_use]
    pub fn last(&self) -> Lsn {
        self.last
    }

    /// Whether a transaction has started and is not complete.
    #[must_use]
    pub fn in_transaction(&self) -> bool {
        self.open.is_some()
    }

    /// Takes the next message.
    ///
    /// The size limit is decided at the begin message, which already says where the commit record is, so a
    /// segment never has to give back rows.
    ///
    /// # Errors
    /// The message cannot follow the ones before it.
    pub fn message(&mut self, message: &Message) -> Result<Step, OrderError> {
        match *message {
            Message::Begin { commit, .. } => {
                if let Some(open) = self.open {
                    return Err(OrderError::Nested { open, next: commit });
                }
                if commit < self.last {
                    return Err(OrderError::Backwards {
                        after: self.last,
                        commit,
                    });
                }
                self.open = Some(commit);
                let size = commit.0.saturating_sub(self.from.0);
                if size >= self.max_bytes && self.last > self.from {
                    return Ok(Step::CutBefore(self.cut()));
                }
                Ok(Step::Continue)
            }
            Message::Commit { commit, end, .. } => {
                let Some(begun) = self.open else {
                    return Err(OrderError::Outside { after: self.last });
                };
                if begun != commit || end <= commit {
                    return Err(OrderError::OtherCommit { begun, commit, end });
                }
                self.open = None;
                self.last = end;
                Ok(Step::Boundary(end))
            }
            // These describe tables and carry no rows, so they need no transaction.
            Message::Relation(_) | Message::Type { .. } => Ok(Step::Continue),
            Message::Origin { .. }
            | Message::Insert { .. }
            | Message::Update { .. }
            | Message::Delete { .. }
            | Message::Truncate { .. } => {
                if self.open.is_none() {
                    return Err(OrderError::Outside { after: self.last });
                }
                Ok(Step::Continue)
            }
        }
    }

    /// Takes a keepalive's log end. Returns it when it is a new boundary, which is how an idle publication
    /// moves on.
    ///
    /// It is none while a transaction is open, and the server may also repeat a position from before the
    /// last commit.
    pub fn keepalive(&mut self, server_end: Lsn) -> Option<Lsn> {
        if self.open.is_some() || server_end <= self.last {
            return None;
        }
        self.last = server_end;
        Some(server_end)
    }

    /// Ends the segment at the last boundary, for example because the reader waited long enough or a table
    /// changed its schema, and returns that boundary. What is open belongs to the next segment.
    pub fn cut(&mut self) -> Lsn {
        self.from = self.last;
        self.last
    }
}

#[cfg(test)]
#[path = "boundary_tests.rs"]
mod tests;
