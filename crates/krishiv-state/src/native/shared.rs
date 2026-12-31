// SPDX-License-Identifier: Apache-2.0
//! The one store that all handles of a query in this process share: who has an open handle, what each has written and
//! no manifest holds yet, and the version that reads start from (`docs/own-store.md`, section 3).
//!
//! Locks are taken in this order and never held across an await, except the first two: `sealing`, `spilling`,
//! `inner`, the state of one record, the budget.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use bytes::Bytes;
use krishiv_common::error::{CannotWriteStateStoreCannotCommit, KrishivError};
use krishiv_memory::Reservation;
use krishiv_types::stream::{EpochId, QueryId};
use tokio::sync::watch;

use super::buffer::{OpenBuffer, Run, cuts_of};
use super::files::StateFiles;
use super::handle::{self, ManifestRef, Target};
use super::manifest::StoreDir;
use super::types::{DataFiles, FileEntry, LAST_PART, NextName, Stamp, Version};
use super::version::sort_files;
use crate::backend::{Result, StateSlots, internal};
use crate::snapshot::{StateNamespace, StateSnapshot};

/// The committed epochs a handle can still read.
pub(crate) const READ_EPOCHS: usize = 4;
/// The epochs of one handle that may wait for their seal.
const MAX_WAITING: usize = 2;
/// Memory of a file entry, about.
pub(crate) const ENTRY_BYTES: usize = 512;
/// The step in which memory over the budget is asked from the pool.
const EXCESS_STEP: usize = 1 << 20;

/// Locks a mutex; a panic of another holder leaves nothing half done that a later error would not report.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// `CANNOT_WRITE_STATE_STORE.CANNOT_COMMIT`, caused by `what: why`.
pub(crate) fn write_err(what: &str, why: &dyn std::fmt::Display) -> KrishivError {
    KrishivError::from(CannotWriteStateStoreCannotCommit {
        provider_class: handle::NATIVE_BACKEND.to_owned(),
    })
    .with_cause(internal(format!("shared state store, {what}: {why}")))
}

/// The memory of all writes that wait for their manifest, and of the file entries.
#[derive(Debug)]
pub(crate) struct Budget {
    /// What the store reserved when it opened, without the share for building files.
    limit: usize,
    used: AtomicUsize,
    /// What is used over the limit, asked from the pool as it comes.
    excess: Mutex<Reservation>,
    /// Holds the budget itself until the store is gone.
    _base: Reservation,
}

impl Budget {
    /// `base` holds `limit` bytes and the share for building files; `excess` is an empty reservation.
    pub(crate) fn new(limit: usize, base: Reservation, excess: Reservation) -> Self {
        Self {
            limit,
            used: AtomicUsize::new(0),
            excess: Mutex::new(excess),
            _base: base,
        }
    }

    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    pub(crate) fn used(&self) -> usize {
        self.used.load(Ordering::Relaxed)
    }

    /// Counts `bytes`, which are in memory already.
    ///
    /// # Errors
    /// The pool's, if they do not fit in the budget and the pool refuses the rest. They stay counted.
    pub(crate) fn charge(&self, bytes: usize) -> Result<()> {
        let used = self.used.fetch_add(bytes, Ordering::Relaxed) + bytes;
        if used <= self.limit {
            return Ok(());
        }
        let mut excess = lock(&self.excess);
        let over = self.used().saturating_sub(self.limit);
        let missing = over.saturating_sub(excess.size());
        if missing > 0 {
            excess.try_grow(missing.next_multiple_of(EXCESS_STEP))?;
        }
        Ok(())
    }

    pub(crate) fn release(&self, bytes: usize) {
        let before = self.used.fetch_sub(bytes, Ordering::Relaxed);
        if before > self.limit {
            let mut excess = lock(&self.excess);
            let over = self.used().saturating_sub(self.limit);
            let spare = excess.size().saturating_sub(over);
            excess.shrink(spare);
        }
    }
}

/// Rows of one or more handles that went to storage before their epoch was sealed.
#[derive(Debug)]
pub(crate) struct Spill {
    pub(crate) part: u32,
    pub(crate) files: Vec<FileEntry>,
    /// The handles with rows in the files. One that never commits them has none that count.
    pub(crate) owners: Vec<u64>,
}

/// One piece of a handle's unsealed writes.
#[derive(Debug, Clone)]
pub(crate) enum Held {
    /// In memory.
    Memory(Arc<Run>),
    /// The rows in files, the range deletes still in memory.
    Spilled { spill: Arc<Spill>, ranges: Arc<Run> },
}

impl Held {
    pub(crate) fn bytes(&self) -> usize {
        match self {
            Self::Memory(run) | Self::Spilled { ranges: run, .. } => run.bytes,
        }
    }
}

/// What a handle committed for one epoch, until a seal takes it.
#[derive(Debug)]
pub(crate) struct Layer {
    pub(crate) epoch: EpochId,
    /// Newest first. In memory only before the first spilled one.
    pub(crate) held: Vec<Held>,
    /// A seal is storing it.
    pub(crate) sealing: bool,
}

/// What a read at one epoch sees: runs in memory (newest first), all newer than what `version` holds.
#[derive(Debug, Clone)]
pub(crate) struct View {
    pub(crate) epoch: EpochId,
    pub(crate) runs: Vec<Arc<Run>>,
    pub(crate) version: Arc<Version>,
}

/// The writes and views of one handle.
#[derive(Debug, Default)]
pub(crate) struct RecordState {
    /// Writes since the last commit or spill.
    pub(crate) open: OpenBuffer,
    /// Spilled writes since the last commit, newest first.
    pub(crate) open_held: Vec<Held>,
    /// Committed and not sealed, oldest first.
    pub(crate) layers: Vec<Layer>,
    pub(crate) committed: Option<EpochId>,
    /// Newest first, at most [`READ_EPOCHS`].
    pub(crate) views: VecDeque<View>,
    /// Set once an older epoch than those in `views` was readable.
    pub(crate) forgot: bool,
    /// The snapshot that the last seal gave this handle.
    pub(crate) sealed: Option<StateSnapshot>,
    /// Bytes written since the last flush.
    pub(crate) buffered: usize,
    /// The first write that was refused; no later flush or commit succeeds.
    pub(crate) refused: Option<KrishivError>,
    pub(crate) closed: bool,
}

impl RecordState {
    /// What a read at `epoch` sees once everything the handle committed up to there lies over `base`.
    fn view(&self, epoch: EpochId, base: &Arc<Version>) -> View {
        let mut runs = Vec::new();
        let mut files: Vec<Arc<FileEntry>> = Vec::new();
        let mut cuts = Vec::new();
        for layer in self.layers.iter().rev().filter(|l| l.epoch <= epoch) {
            for held in &layer.held {
                match held {
                    Held::Memory(run) => {
                        if !run.is_empty() {
                            runs.push(Arc::clone(run));
                        }
                    }
                    Held::Spilled { spill, ranges } => {
                        let at = Stamp {
                            epoch: layer.epoch,
                            part: spill.part,
                        };
                        files.extend(
                            spill
                                .files
                                .iter()
                                .map(|f| Arc::new(FileEntry { at, ..f.clone() })),
                        );
                        cuts.extend(cuts_of(&ranges.ranges, at));
                    }
                }
            }
        }
        let version = if files.is_empty() && cuts.is_empty() {
            Arc::clone(base)
        } else {
            files.extend(base.files.iter().cloned());
            sort_files(&mut files);
            cuts.extend(base.cuts.iter().cloned());
            Arc::new(Version {
                epoch: base.epoch,
                files,
                cuts: Arc::from(cuts),
            })
        };
        View {
            epoch,
            runs,
            version,
        }
    }

    /// Builds the views of unsealed epochs again after a spill moved some of their rows.
    pub(crate) fn refresh(&mut self, base: &Arc<Version>, sealed: Option<EpochId>) {
        let epochs: Vec<EpochId> = self.views.iter().map(|v| v.epoch).collect();
        for (i, epoch) in epochs.into_iter().enumerate() {
            if sealed.is_none_or(|s| epoch > s) {
                let view = self.view(epoch, base);
                if let Some(slot) = self.views.get_mut(i) {
                    *slot = view;
                }
            }
        }
    }

    /// Moves the views onto `base`, the state of epoch `sealed`, which holds the writes of the epochs `taken`.
    pub(crate) fn rebase(&mut self, base: &Arc<Version>, sealed: EpochId, taken: &[EpochId]) {
        self.refresh(base, sealed.0.checked_sub(1).map(EpochId));
        for view in self.views.iter_mut().filter(|v| v.epoch < sealed) {
            // A write between the two epochs makes them different states; the view then keeps what it had.
            if taken.iter().all(|t| *t <= view.epoch) {
                view.runs = Vec::new();
                view.version = Arc::clone(base);
            }
        }
    }

    /// What a spill could move out of memory now.
    pub(crate) fn movable_bytes(&self) -> usize {
        let layers = if self.layers.iter().any(|l| l.sealing) {
            &[][..]
        } else {
            &self.layers[..]
        };
        let runs = layers.iter().flat_map(|l| &l.held);
        self.open.bytes()
            + runs
                .map(|h| match h {
                    Held::Memory(run) => run.bytes,
                    Held::Spilled { .. } => 0,
                })
                .sum::<usize>()
    }

    /// The memory of everything that no seal has stored.
    pub(crate) fn unsealed_bytes(&self) -> usize {
        self.open.bytes()
            + (self.open_held.iter())
                .chain(self.layers.iter().flat_map(|l| &l.held))
                .map(Held::bytes)
                .sum::<usize>()
    }
}

/// One handle, as the store knows it. It outlives the handle as long as a checkpoint may still name its snapshot.
#[derive(Debug)]
pub(crate) struct Record {
    pub(crate) id: u64,
    pub(crate) ns: StateNamespace,
    pub(crate) groups: Range<u32>,
    pub(crate) slots: StateSlots,
    pub(crate) state: Mutex<RecordState>,
}

/// What only a seal changes, and the list of handles.
#[derive(Debug)]
pub(crate) struct Inner {
    pub(crate) records: BTreeMap<u64, Arc<Record>>,
    /// The state of the last manifest.
    pub(crate) base: Arc<Version>,
    /// The last epoch a seal ended for, also without a manifest.
    pub(crate) sealed: Option<EpochId>,
    /// The last manifest this store wrote.
    pub(crate) manifest: Option<ManifestRef>,
}

/// The store. See the module.
#[derive(Debug)]
pub(crate) struct Shared {
    pub(crate) query: QueryId,
    pub(crate) dir: StoreDir,
    pub(crate) files: Arc<dyn StateFiles>,
    pub(crate) data: Arc<dyn DataFiles>,
    pub(crate) budget: Budget,
    pub(crate) next_file: Arc<AtomicU64>,
    next_part: AtomicU32,
    next_id: AtomicU64,
    broken: OnceLock<KrishivError>,
    /// One seal at a time.
    pub(crate) sealing: tokio::sync::Mutex<()>,
    /// One spill at a time, and none while a seal picks what it takes.
    pub(crate) spilling: tokio::sync::Mutex<()>,
    pub(crate) inner: Mutex<Inner>,
    /// Goes up when a seal or a spill ends or the store breaks.
    changed: watch::Sender<u64>,
}

impl Shared {
    /// An empty store that writes into `dir`.
    pub(crate) fn new(
        query: QueryId,
        dir: StoreDir,
        files: Arc<dyn StateFiles>,
        data: Arc<dyn DataFiles>,
        budget: Budget,
    ) -> Self {
        Self {
            query,
            dir,
            files,
            data,
            budget,
            next_file: Arc::new(AtomicU64::new(0)),
            next_part: AtomicU32::new(0),
            next_id: AtomicU64::new(0),
            broken: OnceLock::new(),
            sealing: tokio::sync::Mutex::new(()),
            spilling: tokio::sync::Mutex::new(()),
            inner: Mutex::new(Inner {
                records: BTreeMap::new(),
                base: Arc::new(Version {
                    epoch: EpochId(0),
                    files: Vec::new(),
                    cuts: Arc::from([]),
                }),
                sealed: None,
                manifest: None,
            }),
            changed: watch::Sender::new(0),
        }
    }

    /// Gives the names of this store's data files.
    pub(crate) fn names(&self) -> NextName {
        let (dir, next) = (self.dir, Arc::clone(&self.next_file));
        Arc::new(move || dir.data_file(next.fetch_add(1, Ordering::Relaxed)))
    }

    /// The number of the next spill, above that of every spill before.
    pub(crate) fn next_part(&self) -> Result<u32> {
        let part = self.next_part.fetch_add(1, Ordering::Relaxed);
        if part >= LAST_PART / 2 {
            return Err(internal("too many spills of one state store".to_owned()));
        }
        Ok(part)
    }

    /// The error that broke the store, if one did.
    pub(crate) fn check(&self) -> Result<()> {
        self.broken.get().map_or(Ok(()), |e| Err(e.clone()))
    }

    /// Keeps `e` as the answer to every later call: what is durable and what is not is no longer known.
    pub(crate) fn fail(&self, e: KrishivError) -> KrishivError {
        let first = self.broken.get_or_init(|| e).clone();
        self.announce();
        first
    }

    /// Wakes the commits that wait for a seal or a spill.
    pub(crate) fn announce(&self) {
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    /// Adds an empty handle.
    pub(crate) fn add(
        &self,
        ns: &StateNamespace,
        groups: Range<u32>,
        slots: &StateSlots,
    ) -> Result<Arc<Record>> {
        self.check()?;
        if ns.query != self.query {
            return Err(internal(format!(
                "state of {ns:?} in the store of query {:?}",
                self.query
            )));
        }
        slots.check(ns)?;
        let mut inner = lock(&self.inner);
        for other in inner.records.values() {
            let meets = other.groups.start < groups.end && groups.start < other.groups.end;
            if meets && !lock(&other.state).closed {
                let shared = slots.live().iter().find(|s| other.slots.live().contains(s));
                if other.ns == *ns || shared.is_some() {
                    return Err(internal(format!(
                        "state {ns:?} key groups {groups:?} slot {shared:?}: {:?} has key groups {:?} open",
                        other.ns, other.groups
                    )));
                }
            }
        }
        let record = Arc::new(Record {
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
            ns: ns.clone(),
            groups,
            slots: slots.clone(),
            state: Mutex::default(),
        });
        inner.records.insert(record.id, Arc::clone(&record));
        Ok(record)
    }

    /// Hands the open writes of `record` over as those of `epoch`.
    pub(crate) async fn commit(&self, record: &Record, epoch: EpochId) -> Result<StateSnapshot> {
        let mut changed = self.changed.subscribe();
        loop {
            changed.borrow_and_update();
            self.check()?;
            if let Some(snapshot) = self.try_commit(record, epoch)? {
                return Ok(snapshot);
            }
            if changed.changed().await.is_err() {
                return Err(internal("the state store is gone".to_owned()));
            }
        }
    }

    /// `None` if it has to wait for a seal or a spill.
    fn try_commit(&self, record: &Record, epoch: EpochId) -> Result<Option<StateSnapshot>> {
        let inner = lock(&self.inner);
        let mut state = lock(&record.state);
        if let Some(e) = &state.refused {
            return Err(e.clone());
        }
        if let Some(last) = state.committed.max(inner.sealed).filter(|l| epoch <= *l) {
            return Err(internal(format!(
                "state commit of epoch {} after epoch {}",
                epoch.0, last.0
            )));
        }
        // Rows in memory may lie only over spilled ones, never below. So spilled writes wait until no older layer is in
        // memory: until the running spill, or the seal of that layer, has ended.
        let below = |l: &Layer| l.held.iter().any(|h| matches!(h, Held::Memory(_)));
        let order = !state.open_held.is_empty() && state.layers.iter().any(below);
        if order || state.layers.len() >= MAX_WAITING {
            return Ok(None);
        }
        let mut held = Vec::with_capacity(1 + state.open_held.len());
        if !state.open.is_empty() {
            held.push(Held::Memory(Arc::new(state.open.take())));
        }
        held.append(&mut state.open_held);
        state.layers.push(Layer {
            epoch,
            held,
            sealing: false,
        });
        state.committed = Some(epoch);
        state.buffered = 0;
        let view = state.view(epoch, &inner.base);
        state.views.push_front(view);
        if state.views.len() > READ_EPOCHS {
            state.views.truncate(READ_EPOCHS);
            state.forgot = true;
        }
        Ok(Some(handle::snapshot(
            &record.ns,
            &record.groups,
            epoch,
            &Target::Provisional {
                store: self.dir.uuid,
                id: record.id,
            },
        )))
    }

    /// Ends `record`'s handle: what it did not commit is lost, what it committed still goes into the next seal.
    pub(crate) fn close(&self, record: &Record) {
        let mut inner = lock(&self.inner);
        let mut state = lock(&record.state);
        let before = state.unsealed_bytes();
        state.closed = true;
        state.open = OpenBuffer::default();
        state.open_held = Vec::new();
        state.views = VecDeque::new();
        self.budget.release(before - state.unsealed_bytes());
        if state.layers.is_empty() && state.sealed.is_none() {
            inner.records.remove(&record.id);
        }
    }

    /// The view that a read of `record` at `at` uses; `None` where nothing was committed yet.
    pub(crate) fn view(&self, record: &Record, at: EpochId) -> Result<Option<View>> {
        self.check()?;
        let state = lock(&record.state);
        match state.views.iter().find(|v| v.epoch <= at) {
            Some(view) => Ok(Some(view.clone())),
            None if state.forgot => Err(crate::backend::load_err(
                &format!("state {:?}", record.ns),
                &format!("epoch {} is no longer readable", at.0),
            )),
            None => Ok(None),
        }
    }

    /// Counts the entries of `files` instead of those of `before`.
    pub(crate) fn count_entries(&self, before: usize, files: usize) -> Result<()> {
        self.budget.release(before * ENTRY_BYTES);
        self.budget.charge(files * ENTRY_BYTES)
    }
}

/// The rows of `runs` in key order. Their handles own different keys, so none comes twice.
pub(crate) fn sorted_rows<'a>(
    runs: impl Iterator<Item = &'a Arc<Run>> + Clone,
) -> Vec<(Bytes, Option<Bytes>)> {
    let mut rows = Vec::with_capacity(runs.clone().map(|r| r.rows.len()).sum());
    runs.for_each(|r| rows.extend(r.rows.iter().cloned()));
    // A stable sort finds the sorted runs and merges them.
    rows.sort_by(|(a, _), (b, _)| a.cmp(b));
    rows
}
