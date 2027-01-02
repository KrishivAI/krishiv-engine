// SPDX-License-Identifier: Apache-2.0
//! The state backend interface (S0 §4): a backend opens one handle per (operator, key-group
//! range), which holds every state of the operator, each in its own slot; a handle buffers the writes
//! of the epoch being committed and makes them visible at `commit_epoch`, which returns the
//! [`StateSnapshot`] the checkpoint manifest stores. Internal interfaces (ADR 0026: no stability
//! promise).

use std::fmt;
use std::ops::Range;

use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_common::error::{InternalError, KrishivError, KrishivStateKeyTooLarge};
use krishiv_types::stream::EpochId;

use crate::key::{
    KeyRef, MAX_KEY_BYTES, StateSlot, in_groups, key_group_of, slot_end, slot_of, slot_start,
};
use crate::snapshot::{KeyGroup, Restore, StateNamespace, StateSnapshot};
use crate::verify::{VerifyDepth, VerifyError};

/// Result alias for this crate.
pub type Result<T, E = KrishivError> = std::result::Result<T, E>;

/// The slots a handle opens: those of the operator's states, and those of states the plan no longer
/// has, whose rows the open deletes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StateSlots {
    live: Vec<StateSlot>,
    retired: Vec<StateSlot>,
}

impl StateSlots {
    /// The slots `live`, and `retired` of the states that left the plan.
    #[must_use]
    pub fn new(
        live: impl IntoIterator<Item = StateSlot>,
        retired: impl IntoIterator<Item = StateSlot>,
    ) -> Self {
        Self {
            live: live.into_iter().collect(),
            retired: retired.into_iter().collect(),
        }
    }

    /// The slots a handle may write.
    #[must_use]
    pub fn live(&self) -> &[StateSlot] {
        &self.live
    }

    /// The slots whose rows the open deletes.
    #[must_use]
    pub fn retired(&self) -> &[StateSlot] {
        &self.retired
    }

    /// The live and the retired slots.
    #[cfg(feature = "native")]
    pub(crate) fn all(&self) -> impl Iterator<Item = StateSlot> + '_ {
        self.live.iter().chain(&self.retired).copied()
    }

    /// Refuses a slot named twice: two states would share their keys, or an open would delete a
    /// live state's rows.
    pub(crate) fn check(&self, ns: &StateNamespace) -> Result<()> {
        let mut all: Vec<StateSlot> = self.live.iter().chain(&self.retired).copied().collect();
        all.sort_unstable();
        match all.windows(2).find(|w| w.first() == w.last()) {
            Some(w) => Err(internal(format!("state slot {w:?} of {ns:?} opened twice"))),
            None => Ok(()),
        }
    }

    /// The ranges that hold every row of a retired slot in `groups`, one per key group and slot.
    pub(crate) fn retired_ranges(
        &self,
        groups: Range<u32>,
    ) -> impl Iterator<Item = (Bytes, Bytes)> {
        groups
            .filter_map(KeyGroup::new)
            .flat_map(|g| self.retired.iter().map(move |s| (g, *s)))
            .map(|(g, s)| (slot_start(g, s), slot_end(g, s)))
    }
}

/// A state backend (`Memory` now, `SlateDb` in S6).
pub trait StateBackend: Send + Sync + fmt::Debug {
    /// Opens the state of `ns` for the key groups `groups` (`end <= KEY_GROUPS`): empty when `from`
    /// has no snapshot, else as its snapshots left it, entered at the checkpoint's epoch. This is the only restore path.
    /// `generation` is the query generation of the task that opens it: [`sweep`](Self::sweep) goes
    /// by it. The handle writes only keys of the live `slots`; the rows of the retired ones are
    /// deleted by the first commit.
    ///
    /// A rescale passes several snapshots. They may be of different epochs, none above the
    /// checkpoint's (a handle without changes reports an older one again). They own disjoint key groups and
    /// together cover `groups`; each gives its part of `groups`, and one that owns none of them
    /// is checked but not read. Anything else is an error, never a partly empty state.
    fn open<'a>(
        &'a self,
        ns: &'a StateNamespace,
        generation: u32,
        groups: Range<u32>,
        slots: &'a StateSlots,
        from: Option<Restore<'a>>,
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>>>;

    /// Checks that `snapshot` can be restored, reading as much as `depth` says. It opens no
    /// instance and writes nothing, so it is safe beside a live writer.
    fn verify<'a>(
        &'a self,
        snapshot: &'a StateSnapshot,
        depth: VerifyDepth,
    ) -> BoxFuture<'a, Result<(), VerifyError>>;

    /// Checks every one of `snapshots`, those of one checkpoint, as [`verify`](Self::verify) does and in their order.
    /// A backend whose snapshots share files reads each file once here; the default checks one snapshot after the
    /// other.
    fn verify_all<'a>(
        &'a self,
        snapshots: &'a [StateSnapshot],
        depth: VerifyDepth,
    ) -> BoxFuture<'a, Result<(), VerifyError>> {
        Box::pin(async move {
            for snapshot in snapshots {
                self.verify(snapshot, depth).await?;
            }
            Ok(())
        })
    }

    /// Makes the state of checkpoint `epoch` durable in one step for all handles of the query, and returns the
    /// snapshots the checkpoint names, in the order of `snapshots`. Those are what the checkpoint's tasks returned
    /// from [`StateHandle::commit_epoch`], one for each handle, with the last one of every task that has ended. Call it
    /// once for each checkpoint, in epoch order, and store only what it returns: `open` and `verify` may refuse the
    /// snapshots that went in.
    ///
    /// A backend whose snapshots are durable when `commit_epoch` returns gives them back as they are (the default).
    /// After an error the run must end and go on from the last checkpoint.
    fn seal(
        &self,
        epoch: EpochId,
        snapshots: Vec<StateSnapshot>,
    ) -> BoxFuture<'_, Result<Vec<StateSnapshot>>> {
        let _ = epoch;
        Box::pin(std::future::ready(Ok(snapshots)))
    }

    /// Removes the durable state of generations below `generation` that none of `retained` (the
    /// snapshots of every retained checkpoint) names and nothing named still reads. Call it only once
    /// `generation` has a durable checkpoint, and never when a retained manifest could not be read.
    /// It is safe to repeat; the next call finishes an interrupted one.
    fn sweep<'a>(
        &'a self,
        generation: u32,
        retained: &'a [StateSnapshot],
    ) -> BoxFuture<'a, Result<SweepReport>>;
}

/// What one [`StateBackend::sweep`] did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SweepReport {
    /// Instances removed.
    pub deleted: u64,
    /// Instances kept because a newer one still reads their files.
    pub pinned: u64,
    /// Files left in the pinned instances.
    pub files_left: u64,
    /// Single files removed, by a backend whose files hold the rows of many handles.
    pub files_deleted: u64,
    /// Single files kept because this process still reads them.
    pub files_pinned: u64,
    /// Instances or single files the sweep failed on; the next sweep tries them again.
    pub failed: u64,
    /// The first failure.
    pub first_failure: Option<String>,
}

/// One open state: reads see committed epochs only; writes are buffered until `commit_epoch`.
pub trait StateHandle: Send + Sync {
    /// The values of `keys` (sorted) committed at or before `at` (never uncommitted writes).
    fn multi_get<'a>(
        &'a self,
        keys: &'a [KeyRef<'a>],
        at: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>>>;

    /// The committed entries with `from <= key < to` at `at`, in key order.
    fn scan_range<'a>(
        &'a self,
        from: KeyRef<'a>,
        to: KeyRef<'a>,
        at: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes)>>;

    /// A write of the epoch being committed; visible only after `commit_epoch`.
    fn put(&mut self, key: Bytes, value: Bytes);

    /// A delete of the epoch being committed.
    fn delete(&mut self, key: Bytes);

    /// Deletes every key in `[from, to)` (eviction below a watermark): a buffered write of the
    /// epoch, visible at `commit_epoch`. The range stays in one slot of one key group: `to` is at
    /// most [`slot_end`].
    fn delete_range(&mut self, from: KeyRef<'_>, to: KeyRef<'_>);

    /// Bytes of buffered writes not yet flushed.
    fn buffered_bytes(&self) -> usize;

    /// Writes buffered writes as uncommitted backend objects and releases their memory;
    /// visibility still comes only with `commit_epoch`.
    fn flush(&mut self) -> BoxFuture<'_, Result<()>>;

    /// Commits the epoch's writes. What the snapshot names is durable once [`StateBackend::seal`] has returned it, not
    /// always before. `epoch` is above every epoch this was called for before, and above the epoch of the restored checkpoint.
    ///
    /// Without a write since the last commit (a `delete_range` that found no key is none) it stores nothing
    /// and returns the last snapshot again. The first commit after the open always stores one: the state
    /// must not stay in the instance of an older generation, which a sweep could then never remove.
    fn commit_epoch(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<StateSnapshot>>;

    /// Lets go of this handle's own snapshots that only checkpoints of epochs up to `through` name: those
    /// checkpoints are gone. The newest snapshot at or before `through + 1` stays, because the checkpoint
    /// of a later epoch names it when nothing changed in between.
    ///
    /// It cannot fail, and it may return before the snapshots are gone: a backend removes them in the background,
    /// so that an epoch does not wait. What could not be removed is tried again at the next call, and the
    /// [`sweep`](StateBackend::sweep) of a later generation removes the rest.
    fn release(&mut self, through: EpochId) -> BoxFuture<'_, ()>;

    /// Closes the handle and waits until its background work has stopped. Uncommitted writes are
    /// lost. Dropping a handle closes it too, without waiting.
    fn close(self: Box<Self>) -> BoxFuture<'static, ()> {
        drop(self);
        Box::pin(std::future::ready(()))
    }
}

/// `CANNOT_LOAD_STATE_STORE.UNCATEGORIZED`, caused by `what: why`.
#[cfg(any(feature = "slatedb", feature = "native"))]
pub(crate) fn load_err(what: &str, why: &dyn fmt::Display) -> KrishivError {
    KrishivError::from(krishiv_common::error::CannotLoadStateStoreUncategorized {})
        .with_cause(internal(format!("{what}: {why}")))
}

/// An error followed by the errors that caused it. `SlateDB` shows only the first of them, and that one often says
/// no more than "object store error"; the file and the reason stand further down.
#[cfg(any(feature = "slatedb", feature = "native"))]
pub(crate) struct Causes<'a>(pub(crate) &'a (dyn std::error::Error + 'static));

#[cfg(any(feature = "slatedb", feature = "native"))]
impl fmt::Display for Causes<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut text = self.0.to_string();
        let mut cause = self.0.source();
        while let Some(e) = cause {
            let next = e.to_string();
            // Many errors already end with their cause.
            if !text.contains(&next) {
                text.push_str(": ");
                text.push_str(&next);
            }
            cause = e.source();
        }
        f.write_str(&text)
    }
}

/// `INTERNAL_ERROR`, for a broken engine invariant.
pub(crate) fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// Why a handle refused a write. `put` and `delete` cannot fail (S0 §4), so the refusal is kept
/// and returned by every later `flush` and `commit_epoch`.
#[derive(Debug, Clone)]
pub(crate) enum InvalidWrite {
    /// A key outside the handle's key groups or live slots: an engine bug.
    Misplaced(String),
    /// A key longer than [`MAX_KEY_BYTES`]: the query's key values are too long.
    KeyTooLarge { key_bytes: usize, namespace: String },
}

impl InvalidWrite {
    /// Why `key` cannot be written by the handle of `ns` owning `groups` and `slots`, if it cannot.
    pub(crate) fn check(
        key: &[u8],
        groups: &Range<u32>,
        slots: &StateSlots,
        ns: &StateNamespace,
    ) -> Option<Self> {
        if key.len() > MAX_KEY_BYTES {
            Some(Self::KeyTooLarge {
                key_bytes: key.len(),
                namespace: format!("{ns:?}"),
            })
        } else {
            Self::check_place(key, groups, slots, ns)
        }
    }

    /// Why `key` does not lie in one of `groups` and one of the live `slots`, if it does not.
    fn check_place(
        key: &[u8],
        groups: &Range<u32>,
        slots: &StateSlots,
        ns: &StateNamespace,
    ) -> Option<Self> {
        if !in_groups(key, groups) {
            Some(Self::Misplaced(format!(
                "state write of a key outside key groups {groups:?} of {ns:?}"
            )))
        } else if !slot_of(key).is_some_and(|s| slots.live.contains(&s)) {
            Some(Self::Misplaced(format!(
                "state write of a key in slot {:?}, not one of the open {:?} of {ns:?}",
                slot_of(key),
                slots.live
            )))
        } else {
            None
        }
    }

    /// Why the handle cannot delete `[from, to)`, if it cannot: the range must stay in one live
    /// slot of one of its key groups. An empty range is fine. A bound may be longer than a key: the range that
    /// ends after the longest key ends one byte past [`MAX_KEY_BYTES`]. A store that keeps bounds shortens them.
    pub(crate) fn check_range(
        from: &[u8],
        to: &[u8],
        groups: &Range<u32>,
        slots: &StateSlots,
        ns: &StateNamespace,
    ) -> Option<Self> {
        if from >= to {
            return None;
        }
        let why = match Self::check_place(from, groups, slots, ns) {
            Some(Self::Misplaced(why)) => why,
            Some(other) => return Some(other),
            None => {
                let end = key_group_of(from).zip(slot_of(from));
                if end.is_some_and(|(g, s)| to <= &slot_end(g, s)[..]) {
                    return None;
                }
                format!("it leaves its slot of {ns:?}")
            }
        };
        Some(Self::Misplaced(format!(
            "state range delete [{from:?}, {to:?}): {why}"
        )))
    }

    pub(crate) fn to_error(&self) -> KrishivError {
        match self {
            Self::Misplaced(why) => internal(why.clone()),
            Self::KeyTooLarge {
                key_bytes,
                namespace,
            } => KrishivStateKeyTooLarge {
                key_bytes: key_bytes.to_string(),
                namespace: namespace.clone(),
                max_bytes: MAX_KEY_BYTES.to_string(),
            }
            .into(),
        }
    }
}
