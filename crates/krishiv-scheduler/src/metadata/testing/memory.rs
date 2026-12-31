// SPDX-License-Identifier: Apache-2.0
//! [`MemoryStore`]: the log in memory, for one process.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;

use crate::metadata::{
    Batch, ClusterState, Index, Leadership, MemberId, MetaStore, Replica, StoreError, StoreResult,
    Term,
};

/// A fault built into a [`MemoryStore`], to show that the checks find it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Defect {
    /// It takes appends of a leader that was replaced.
    AcceptsOldTerm,
    /// It confirms some appends that it did not save.
    ForgetsBatches,
    /// It saves a batch again when it is sent again.
    SavesTwice,
    /// It confirms a batch although another one is at the index.
    HidesConflicts,
    /// Its snapshot says that it holds one batch more than it does.
    SnapshotAhead,
}

struct Inner<R> {
    replica: R,
    leader: Option<(MemberId, Term)>,
    term: Term,
    last: Index,
    log: BTreeMap<Index, Batch>,
    snapshot: Option<(Index, Bytes)>,
    gaps: bool,
    defect: Option<Defect>,
    appends: u64,
}

/// A log in memory that follows every rule of [`MetaStore`]. It never answers
/// [`StoreError::Unknown`]; [`super::Faulty`] adds that. A clone is another
/// handle of the same log.
pub struct MemoryStore<R> {
    inner: Arc<Mutex<Inner<R>>>,
}

impl<R> std::fmt::Debug for MemoryStore<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryStore").finish_non_exhaustive()
    }
}

impl<R> Clone for MemoryStore<R> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<R: Replica> MemoryStore<R> {
    /// An empty log over an empty state. With `gaps` every campaign uses an
    /// index of its own, as a Raft store does.
    #[must_use]
    pub fn new(replica: R, gaps: bool, defect: Option<Defect>) -> Self {
        Self {
            inner: Arc::new(Mutex::new(Inner {
                replica,
                leader: None,
                term: 0,
                last: 0,
                log: BTreeMap::new(),
                snapshot: None,
                gaps,
                defect,
                appends: 0,
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner<R>> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Starts the store again with `empty` as its state: that is filled from
    /// the snapshot and the log after it.
    ///
    /// # Errors
    /// The state refuses the snapshot or a batch of the log.
    pub fn restart(&self, empty: R) -> StoreResult<()> {
        let mut inner = self.lock();
        let mut replica = empty;
        if let Some((_, bytes)) = &inner.snapshot {
            replica.restore(bytes.clone()).map_err(StoreError::Failed)?;
        }
        for batch in inner.log.values() {
            replica.apply(batch).map_err(StoreError::Failed)?;
        }
        inner.replica = replica;
        Ok(())
    }
}

impl<R: Replica> Inner<R> {
    fn append(&mut self, term: Term, at: Index, batch: &Batch) -> StoreResult<()> {
        self.appends += 1;
        let next = self.last + 1;
        if term != self.term && self.defect != Some(Defect::AcceptsOldTerm) {
            return Err(StoreError::Deposed);
        }
        if self.defect == Some(Defect::ForgetsBatches) && self.appends.is_multiple_of(7) {
            return Ok(());
        }
        let known = self.log.get(&at).map(|b| b.id == batch.id);
        let at = match (known, self.defect) {
            (Some(true), Some(Defect::SavesTwice)) => next,
            (Some(true), _) | (Some(false), Some(Defect::HidesConflicts)) => return Ok(()),
            _ => at,
        };
        if at != next {
            return Err(StoreError::Conflict);
        }
        // A real store cannot know that its defect sends a batch twice.
        if self.defect != Some(Defect::SavesTwice) {
            self.replica.apply(batch).map_err(StoreError::Failed)?;
        }
        self.log.insert(at, batch.clone());
        self.last = at;
        Ok(())
    }
}

impl<R: Replica> MetaStore for MemoryStore<R> {
    async fn campaign(&self, me: MemberId) -> StoreResult<Leadership> {
        let mut inner = self.lock();
        inner.term += 1;
        inner.leader = Some((me, inner.term));
        if inner.gaps {
            inner.last += 1;
        }
        Ok(Leadership {
            term: inner.term,
            next: inner.last + 1,
        })
    }

    async fn append(&self, term: Term, at: Index, batch: &Batch) -> StoreResult<()> {
        self.lock().append(term, at, batch)
    }

    async fn read(&self, from: Index, max_bytes: usize) -> StoreResult<Vec<(Index, Batch)>> {
        let inner = self.lock();
        let first = inner.snapshot.as_ref().map_or(1, |(last, _)| last + 1);
        if from < first {
            return Err(StoreError::Purged { first });
        }
        // The batches have no stored form here, so each record counts as 100
        // bytes.
        let mut left = max_bytes;
        let mut found = Vec::new();
        for (at, batch) in inner.log.range(from..) {
            let size = batch.records.len() * 100;
            if size > left && !found.is_empty() {
                break;
            }
            left = left.saturating_sub(size);
            found.push((*at, batch.clone()));
        }
        Ok(found)
    }

    async fn confirm(&self, term: Term) -> StoreResult<Index> {
        let inner = self.lock();
        if term == inner.term {
            Ok(inner.last)
        } else {
            Err(StoreError::Deposed)
        }
    }

    async fn leader(&self) -> StoreResult<Option<(MemberId, Term)>> {
        Ok(self.lock().leader)
    }

    async fn make_snapshot(&self) -> StoreResult<Index> {
        let mut inner = self.lock();
        let bytes = inner.replica.freeze()();
        let last = inner.last + u64::from(inner.defect == Some(Defect::SnapshotAhead));
        inner.snapshot = Some((last, bytes));
        inner.log = inner.log.split_off(&(last + 1));
        Ok(inner.last)
    }

    async fn snapshot(&self) -> StoreResult<Option<(Index, Bytes)>> {
        Ok(self.lock().snapshot.clone())
    }
}

/// A [`Replica`] that is a [`ClusterState`]. Its frozen states stay in
/// memory, and the bytes only say which one is meant: they are no stored
/// format.
#[derive(Debug, Clone, Default)]
pub struct StateReplica {
    state: ClusterState,
    frozen: Arc<Mutex<Vec<ClusterState>>>,
}

impl StateReplica {
    /// An empty state that can read the snapshots of this one.
    #[must_use]
    pub fn empty(&self) -> Self {
        Self {
            state: ClusterState::default(),
            frozen: Arc::clone(&self.frozen),
        }
    }

    /// The state of a snapshot.
    #[must_use]
    pub fn read(&self, bytes: &[u8]) -> Option<ClusterState> {
        let number = usize::try_from(u64::from_le_bytes(bytes.try_into().ok()?)).ok()?;
        let frozen = self.frozen.lock().unwrap_or_else(PoisonError::into_inner);
        frozen.get(number).cloned()
    }
}

impl Replica for StateReplica {
    fn apply(&mut self, batch: &Batch) -> Result<(), String> {
        for record in &batch.records {
            self.state.apply(record).map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    fn freeze(&self) -> Box<dyn FnOnce() -> Bytes + Send> {
        let (state, frozen) = (self.state.clone(), Arc::clone(&self.frozen));
        Box::new(move || {
            let mut frozen = frozen.lock().unwrap_or_else(PoisonError::into_inner);
            frozen.push(state);
            Bytes::copy_from_slice(&(frozen.len() as u64 - 1).to_le_bytes())
        })
    }

    fn restore(&mut self, state: Bytes) -> Result<(), String> {
        self.state = self.read(&state).ok_or("the snapshot is not known")?;
        Ok(())
    }
}
