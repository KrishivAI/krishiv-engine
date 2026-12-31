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
//!
//! A checkpoint is three steps of one write: its state is sealed
//! ([`CheckpointWriter::seal`]), the sealed snapshots go into its manifest, and its log entry is
//! encoded and created. All else in the manifest is fixed when the checkpoint is pushed: the
//! lane reads nothing of the loop, which may be epochs ahead by then.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;

use futures::future::BoxFuture;
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_state::StateSnapshot;
use krishiv_types::stream::EpochId;

use super::io::CheckpointWriter;
use super::store::{CheckpointStore, CreateOutcome, create};
use crate::checkpoint_file::WriterId;
use crate::log_entry::{EntryBody, EntryHeader, encode_entry};
use crate::manifest::Manifest;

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

/// A checkpoint the lane seals and then creates; see the module docs.
pub struct CheckpointWrite<'s> {
    /// The path of its log entry.
    pub path: String,
    /// The entry's header.
    pub header: EntryHeader,
    /// Its manifest, with the snapshots the tasks acked.
    pub manifest: Box<Manifest>,
    /// This generation's writer.
    pub writer: WriterId,
    /// Seals its state.
    pub sealer: &'s dyn CheckpointWriter,
}

impl fmt::Debug for CheckpointWrite<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CheckpointWrite")
            .field("path", &self.path)
            .field("epoch", &self.manifest.epoch)
            .finish_non_exhaustive()
    }
}

/// The snapshots the newest seal changed: what a task acked, to what the seal made of it.
type Sealed = HashMap<StateSnapshot, StateSnapshot>;

impl CheckpointWrite<'_> {
    /// Seals the state and gives the entry's bytes. `before` is of the checkpoint before this one: a
    /// task that has ended is named with its last ack in every later checkpoint, and once sealed
    /// that goes on as the sealed snapshot.
    async fn seal(self, before: &Sealed) -> Result<(String, Vec<u8>, Sealed), KrishivError> {
        let Self {
            path,
            header,
            mut manifest,
            writer,
            sealer,
        } = self;
        let epoch = manifest.epoch;
        let acked: Vec<StateSnapshot> = manifest.state.values().flatten().cloned().collect();
        let given = acked
            .iter()
            .map(|s| before.get(s).unwrap_or(s).clone())
            .collect();
        let sealed = sealer.seal(epoch, given).await?;
        let fits = sealed.len() == acked.len()
            && (acked.iter().zip(&sealed))
                .all(|(a, s)| a.namespace == s.namespace && a.groups == s.groups);
        if !fits {
            return Err(InternalError {
                message: format!(
                    "the seal of epoch {} did not return the {} snapshots it was given",
                    epoch.0,
                    acked.len()
                ),
            }
            .into());
        }
        for (slot, s) in manifest.state.values_mut().flatten().zip(&sealed) {
            slot.clone_from(s);
        }
        let bytes = encode_entry(&header, &EntryBody::Checkpoint(manifest), writer).map_err(
            |e| -> KrishivError {
                InternalError {
                    message: format!("epoch {} checkpoint: {e}", epoch.0),
                }
                .into()
            },
        )?;
        let changed = acked.into_iter().zip(sealed).filter(|(a, s)| a != s);
        Ok((path, bytes, changed.collect()))
    }
}

/// What waits in the lane.
enum Queued<'s> {
    File(Write),
    Checkpoint(CheckpointWrite<'s>),
}

/// What an in-flight write leaves.
struct Landed {
    outcome: CreateOutcome,
    /// The lane's [`Sealed`] from now on.
    sealed: Sealed,
}

struct InFlight<'s> {
    epoch: EpochId,
    kind: WriteKind,
    write: BoxFuture<'s, Landed>,
}

/// A finished write.
#[derive(Debug)]
pub struct WriteDone {
    /// The epoch it belonged to.
    pub epoch: EpochId,
    /// What it was.
    pub kind: WriteKind,
    /// The create's outcome; anything but [`CreateOutcome::Created`] failed the lane. A checkpoint
    /// whose seal failed was not created and is [`CreateOutcome::Unknown`] with the seal's error.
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
    queue: VecDeque<Queued<'s>>,
    in_flight: Option<InFlight<'s>>,
    sealed: Sealed,
    last_pushed: BTreeMap<WriteKind, EpochId>,
    failed: bool,
}

impl std::fmt::Debug for WriteLane<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriteLane")
            .field("queued", &self.queue.len())
            .field(
                "in_flight",
                &self.in_flight.as_ref().map(|w| (w.epoch, w.kind)),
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
            sealed: Sealed::new(),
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
        self.admit(write.epoch, write.kind)?;
        self.queue.push_back(Queued::File(write));
        Ok(())
    }

    /// Queues `checkpoint` behind the others; it is a [`WriteKind::Manifest`] write.
    ///
    /// # Errors
    /// As [`WriteLane::push`].
    pub fn push_checkpoint(&mut self, checkpoint: CheckpointWrite<'s>) -> Result<(), KrishivError> {
        self.admit(checkpoint.manifest.epoch, WriteKind::Manifest)?;
        self.queue.push_back(Queued::Checkpoint(checkpoint));
        Ok(())
    }

    fn admit(&mut self, epoch: EpochId, kind: WriteKind) -> Result<(), KrishivError> {
        if self.failed {
            return Err(InternalError {
                message: format!(
                    "a {kind:?} write of epoch {} was pushed after the write lane failed",
                    epoch.0
                ),
            }
            .into());
        }
        if let Some(last) = self.last_pushed.get(&kind)
            && epoch <= *last
        {
            return Err(InternalError {
                message: format!(
                    "a {kind:?} write of epoch {} follows one of epoch {}",
                    epoch.0, last.0
                ),
            }
            .into());
        }
        self.last_pushed.insert(kind, epoch);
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
            Some(w) => Some((w.epoch, w.kind)),
            None => None,
        }
    }

    /// The next finished write. Starts the head of the queue when none is in flight; pending for
    /// ever when the lane is quiet (so it can sit in a `select`). A write that did not create its
    /// file fails the lane, as does a seal that fails. Cancel safe.
    pub async fn next(&mut self) -> WriteDone {
        if self.in_flight.is_none() {
            let Some(queued) = self.queue.pop_front() else {
                return std::future::pending().await;
            };
            self.in_flight = Some(self.start(queued));
        }
        let Some(in_flight) = self.in_flight.as_mut() else {
            return std::future::pending().await;
        };
        let (epoch, kind) = (in_flight.epoch, in_flight.kind);
        let landed = in_flight.write.as_mut().await;
        self.in_flight = None;
        self.sealed = landed.sealed;
        let done = WriteDone {
            epoch,
            kind,
            outcome: landed.outcome,
        };
        if !done.created() {
            self.fail();
        }
        done
    }

    fn start(&mut self, queued: Queued<'s>) -> InFlight<'s> {
        let store = self.store;
        let before = std::mem::take(&mut self.sealed);
        match queued {
            Queued::File(write) => InFlight {
                epoch: write.epoch,
                kind: write.kind,
                write: Box::pin(async move {
                    Landed {
                        outcome: create(store, &write.path, &write.bytes).await,
                        sealed: before,
                    }
                }),
            },
            Queued::Checkpoint(checkpoint) => InFlight {
                epoch: checkpoint.manifest.epoch,
                kind: WriteKind::Manifest,
                write: Box::pin(async move {
                    match checkpoint.seal(&before).await {
                        Ok((path, bytes, sealed)) => Landed {
                            outcome: create(store, &path, &bytes).await,
                            sealed,
                        },
                        Err(e) => Landed {
                            outcome: CreateOutcome::Unknown(e),
                            sealed: before,
                        },
                    }
                }),
            },
        }
    }
}

#[cfg(test)]
mod tests;
