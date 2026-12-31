// SPDX-License-Identifier: Apache-2.0
//! [`MetaStore`]: the fenced log that holds the records.

use std::future::Future;

use bytes::Bytes;

use super::{BatchId, MemberId, Record};

/// A leader's number. A higher one replaces every lower one.
pub type Term = u64;

/// The place of a batch in the log. It counts batches, not records, and the
/// first one is 1.
pub type Index = u64;

/// Why a store refused a call, or that nobody knows what became of it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    /// A newer leader exists. It ends the caller's leadership.
    #[error("a newer leader exists")]
    Deposed,
    /// Another batch is at this index, or a snapshot covers it. It does not
    /// say who leads, but it ends the caller's leadership too.
    #[error("another batch is at this index of the log")]
    Conflict,
    /// The call may have been carried out, may still be, or may never be.
    #[error("the store did not confirm the call: {0}")]
    Unknown(String),
    /// The log no longer goes back this far: start from
    /// [`MetaStore::snapshot`].
    #[error("the log before index {first} is only in the snapshot")]
    Purged {
        /// The first index that can be read.
        first: Index,
    },
    /// The store cannot go on, for example because its state refused a batch.
    #[error("the metadata store stopped: {0}")]
    Failed(String),
}

/// The result of a store call.
pub type StoreResult<T> = Result<T, StoreError>;

/// Records that are saved together or not at all.
#[derive(Debug, Clone, PartialEq)]
pub struct Batch {
    /// Made once, and kept when the batch is sent again.
    pub id: BatchId,
    /// The records, in the order in which they are applied.
    pub records: Vec<Record>,
}

/// What a won campaign gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Leadership {
    /// The new term.
    pub term: Term,
    /// The index of the next append.
    pub next: Index,
}

/// The state that a store keeps for its snapshots: a copy of its own, fed
/// with every batch that the store accepts. The leader's own state cannot
/// serve, since it can be older than what the store has accepted, and a
/// snapshot whose state and position differ loses batches at the next start.
pub trait Replica: Send + 'static {
    /// Takes the next batch.
    ///
    /// # Errors
    /// A message when the batch does not fit the state. The store then stops:
    /// a leader checks its records before it saves them.
    fn apply(&mut self, batch: &Batch) -> Result<(), String>;

    /// The state as it is now. The returned function writes it out later,
    /// while more batches are applied.
    fn freeze(&self) -> Box<dyn FnOnce() -> Bytes + Send>;

    /// Replaces the state with what [`Self::freeze`] wrote.
    ///
    /// # Errors
    /// A message when the bytes cannot be read.
    fn restore(&mut self, state: Bytes) -> Result<(), String>;
}

/// A fenced log. A leader campaigns for a term and appends batches at the
/// next index. Once a newer term exists, every append of an older one is
/// refused.
///
/// Rules for the caller:
/// - A [`MemberId`] belongs to one start of one process, so a coordinator
///   that was started again is not taken for its earlier self.
/// - At most one append is in flight.
/// - After [`StoreError::Unknown`] from [`Self::append`] the caller sends the
///   same batch, with the same id, to the same index until it gets another
///   answer. It never sends the records to another index and never acts as if
///   the append had failed.
/// - [`StoreError::Deposed`] and [`StoreError::Conflict`] end the leadership.
///   When they answer a batch that was sent before, they say nothing about
///   the first try: read the log before telling a client anything.
pub trait MetaStore: Send + Sync {
    /// Starts a new term for `me`.
    ///
    /// Once it has returned, no batch of an older term is accepted any more,
    /// and [`Self::read`] gives every batch that was ever acknowledged. A
    /// store may use an index of its own for that, so a leader's indexes can
    /// have gaps; `read` then leaves the entry out or gives a batch without
    /// records.
    ///
    /// [`StoreError::Unknown`] may have raised the term: campaign again, and
    /// never go on with the old term.
    fn campaign(&self, me: MemberId) -> impl Future<Output = StoreResult<Leadership>> + Send;

    /// Saves `batch` at `at`. If the same batch is there already, that is a
    /// success and nothing is saved twice.
    fn append(
        &self,
        term: Term,
        at: Index,
        batch: &Batch,
    ) -> impl Future<Output = StoreResult<()>> + Send;

    /// The batches from `from` on, about `max_bytes` of them, but at least
    /// one if there is one. [`StoreError::Purged`] when `from` is only in the
    /// snapshot.
    fn read(
        &self,
        from: Index,
        max_bytes: usize,
    ) -> impl Future<Output = StoreResult<Vec<(Index, Batch)>>> + Send;

    /// Whether `term` still leads, asked of a quorum, and the last index that
    /// was accepted. A lease that is renewed on a timer does not answer this.
    fn confirm(&self, term: Term) -> impl Future<Output = StoreResult<Index>> + Send;

    /// Who leads, as far as this member knows.
    fn leader(&self) -> impl Future<Output = StoreResult<Option<(MemberId, Term)>>> + Send;

    /// Makes a snapshot of the store's own [`Replica`] and returns the last
    /// index in it once it is on disk. The log up to there may then be
    /// deleted.
    fn make_snapshot(&self) -> impl Future<Output = StoreResult<Index>> + Send;

    /// The newest snapshot and the last index in it.
    fn snapshot(&self) -> impl Future<Output = StoreResult<Option<(Index, Bytes)>>> + Send;
}
