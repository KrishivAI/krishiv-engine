// SPDX-License-Identifier: Apache-2.0
//! The coordinator's write lane (S2 R12): at most one checkpoint write (record, cut, manifest,
//! commit marker) in flight, the rest queued in the order they were pushed, each kind in epoch
//! order. The coordinator polls [`WriteLane::next`] beside its event input, so a slow write
//! delays the next write only, never an event or a barrier request.
//!
//! On the first failure (a write's own, or one the coordinator reports through
//! [`WriteLane::fail`]) no new write starts and the queued ones are dropped; the write in flight
//! still finishes, and [`WriteLane::is_quiet`] says when the generation may change. The lane
//! keeps its in-flight write in itself, so dropping a [`WriteLane::next`] future (the other arm
//! of a `select` won) loses nothing.

use std::collections::{BTreeMap, VecDeque};

use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_types::stream::EpochId;

use super::store::{CheckpointStore, CreateOutcome, create};

/// What a checkpoint write is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum WriteKind {
    /// An epoch record (R1, R2).
    Record,
    /// A continuous epoch's cut file (R10).
    Cut,
    /// A checkpoint manifest (`Durable`).
    Manifest,
    /// A commit marker (`Committed`).
    Commit,
}

/// One create the lane runs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Write {
    /// The epoch it belongs to.
    pub epoch: EpochId,
    /// What it is.
    pub kind: WriteKind,
    /// Its path under the checkpoint root.
    pub path: String,
    /// Its bytes (with this generation's writer in the header, R13).
    pub bytes: Vec<u8>,
}

/// A finished write.
#[derive(Debug)]
pub struct WriteDone {
    /// The epoch it belonged to.
    pub epoch: EpochId,
    /// What it was.
    pub kind: WriteKind,
    /// The create's outcome; anything but [`CreateOutcome::Created`] failed the lane.
    pub outcome: CreateOutcome,
}

impl WriteDone {
    /// Whether the file is ours and landed.
    #[must_use]
    pub const fn created(&self) -> bool {
        matches!(self.outcome, CreateOutcome::Created)
    }
}

/// See the module docs.
pub struct WriteLane<'s> {
    store: &'s dyn CheckpointStore,
    queue: VecDeque<Write>,
    in_flight: Option<(EpochId, WriteKind, BoxFuture<'s, CreateOutcome>)>,
    last_pushed: BTreeMap<WriteKind, EpochId>,
    failed: bool,
}

impl std::fmt::Debug for WriteLane<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteLane")
            .field("queued", &self.queue.len())
            .field(
                "in_flight",
                &self.in_flight.as_ref().map(|(e, k, _)| (*e, *k)),
            )
            .field("failed", &self.failed)
            .finish_non_exhaustive()
    }
}

impl<'s> WriteLane<'s> {
    /// An empty lane writing through `store`.
    #[must_use]
    pub fn new(store: &'s dyn CheckpointStore) -> Self {
        Self {
            store,
            queue: VecDeque::new(),
            in_flight: None,
            last_pushed: BTreeMap::new(),
            failed: false,
        }
    }

    /// Queues `write` behind the others.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` after a failure (the coordinator starts no new write) or when `write`'s
    /// epoch is not above the last pushed write of its kind.
    pub fn push(&mut self, write: Write) -> Result<(), KrishivError> {
        if self.failed {
            return Err(InternalError {
                message: format!(
                    "a {:?} write of epoch {} was pushed after the write lane failed",
                    write.kind, write.epoch.0
                ),
            }
            .into());
        }
        if let Some(last) = self.last_pushed.get(&write.kind)
            && write.epoch <= *last
        {
            return Err(InternalError {
                message: format!(
                    "a {:?} write of epoch {} follows one of epoch {}",
                    write.kind, write.epoch.0, last.0
                ),
            }
            .into());
        }
        self.last_pushed.insert(write.kind, write.epoch);
        self.queue.push_back(write);
        Ok(())
    }

    /// Stops the lane (R12: another failure was seen): the queued writes are dropped, the one in
    /// flight finishes. Returns how many were dropped.
    pub fn fail(&mut self) -> usize {
        self.failed = true;
        let dropped = self.queue.len();
        self.queue.clear();
        dropped
    }

    /// Whether the lane failed.
    #[must_use]
    pub const fn failed(&self) -> bool {
        self.failed
    }

    /// Whether no write is in flight or queued.
    #[must_use]
    pub fn is_quiet(&self) -> bool {
        self.in_flight.is_none() && self.queue.is_empty()
    }

    /// Whether a write is in flight.
    #[must_use]
    pub const fn in_flight(&self) -> Option<(EpochId, WriteKind)> {
        match &self.in_flight {
            Some((epoch, kind, _)) => Some((*epoch, *kind)),
            None => None,
        }
    }

    /// The next finished write. Starts the head of the queue when none is in flight; pending for
    /// ever when the lane is quiet (so it can sit in a `select`). A write that did not create its
    /// file fails the lane. Cancel safe.
    pub async fn next(&mut self) -> WriteDone {
        if self.in_flight.is_none() {
            match self.queue.pop_front() {
                Some(write) => {
                    let store = self.store;
                    let fut: BoxFuture<'s, CreateOutcome> =
                        Box::pin(async move { create(store, &write.path, &write.bytes).await });
                    self.in_flight = Some((write.epoch, write.kind, fut));
                }
                None => return std::future::pending().await,
            }
        }
        if let Some((epoch, kind, fut)) = self.in_flight.as_mut() {
            let (epoch, kind) = (*epoch, *kind);
            let outcome = fut.await;
            self.in_flight = None;
            let done = WriteDone {
                epoch,
                kind,
                outcome,
            };
            if !done.created() {
                self.fail();
            }
            return done;
        }
        std::future::pending().await
    }
}

#[cfg(test)]
mod tests;
