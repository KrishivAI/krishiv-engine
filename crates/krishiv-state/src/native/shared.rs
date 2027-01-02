// SPDX-License-Identifier: Apache-2.0
//! The one store that all handles of a query in this process share: who has an open handle, what each has written and
//! no manifest holds yet, and the version that reads start from (`docs/own-store.md`, section 3).
//!
//! Locks are taken in this order and never held across an await, except the first two: `sealing`, `spilling`,
//! `inner`, the state of one record, the budget.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};

use bytes::Bytes;
use krishiv_common::error::{CannotWriteStateStoreCannotCommit, KrishivError};
use krishiv_memory::Reservation;
use krishiv_types::stream::{EpochId, QueryId};
use tokio::sync::watch;

use super::buffer::{OpenBuffer, Run, cut_bytes};
use super::compact::Merges;
use super::files::{StateFiles, StoreError};
use super::handle::{self, Target};
use super::manifest::{MAX_FILES, StoreDir};
use super::release::{InUse, Released};
use super::restore::{Part, inherit};
use super::types::{Cut, DataFiles, FileEntry, LAST_PART, NextName, Row, Stamp, Version};
use super::version::sort_files;
use crate::backend::{Result, StateSlots, internal};
use crate::key::{KEY_HEAD_BYTES, StateSlot};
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

/// `CANNOT_WRITE_STATE_STORE.CANNOT_COMMIT`, caused by `what: why`, and that by the error of the storage with its own
/// causes, so that a full disk is named.
pub(crate) fn write_err(what: &str, why: &StoreError) -> KrishivError {
    let mut cause = internal(format!("shared state store, {what}: {why}"));
    if let StoreError::Store(e) = why {
        cause = cause.with_cause(e.clone());
    }
    KrishivError::from(CannotWriteStateStoreCannotCommit {
        provider_class: handle::NATIVE_BACKEND.to_owned(),
    })
    .with_cause(cause)
}

/// The memory of all writes that wait for their manifest, and of the file entries.
#[derive(Debug)]
pub(crate) struct Budget {
    /// What the store reserved when it opened, without the share for building files.
    limit: usize,
    /// The use that counts as full: `limit`, or less in tests, so that small writes spill.
    full_at: usize,
    used: AtomicUsize,
    /// What is used over the limit, asked from the pool as it comes.
    excess: Mutex<Reservation>,
    /// Holds the budget itself until the store is gone.
    _base: Reservation,
}

impl Budget {
    /// `base` holds `limit` bytes and the share for building files; `excess` is an empty reservation.
    pub(crate) fn new(
        limit: usize,
        full_at: usize,
        base: Reservation,
        excess: Reservation,
    ) -> Self {
        Self {
            limit,
            full_at,
            used: AtomicUsize::new(0),
            excess: Mutex::new(excess),
            _base: base,
        }
    }

    pub(crate) fn full_at(&self) -> usize {
        self.full_at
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

/// Files of this store that wait for their delete.
pub(crate) type Doomed = Arc<Mutex<BTreeSet<Arc<str>>>>;

/// Rows of one or more handles that went to storage before their epoch was sealed. When the last handle lets go of it,
/// the files that no manifest took are given up.
#[derive(Debug)]
pub(crate) struct Spill {
    pub(crate) part: u32,
    pub(crate) files: Vec<FileEntry>,
    /// The handles with rows in the files. One that never commits them has none that count.
    pub(crate) owners: Vec<u64>,
    /// The files that a manifest names, or may name: set before it is written.
    named: Mutex<BTreeSet<Arc<str>>>,
    doomed: Doomed,
}

impl Spill {
    pub(crate) fn new(part: u32, files: Vec<FileEntry>, owners: Vec<u64>, doomed: &Doomed) -> Self {
        Self {
            part,
            files,
            owners,
            named: Mutex::default(),
            doomed: Arc::clone(doomed),
        }
    }

    /// Notes which of its files are in `names`, those of the next manifest.
    pub(crate) fn name(&self, names: &HashSet<&Arc<str>>) {
        let files = self.files.iter().map(|f| &f.name);
        lock(&self.named).extend(files.filter(|n| names.contains(n)).cloned());
    }
}

impl Drop for Spill {
    fn drop(&mut self) {
        let named = lock(&self.named);
        let files = self.files.iter().map(|f| &f.name);
        lock(&self.doomed).extend(files.filter(|n| !named.contains(*n)).cloned());
    }
}

/// One piece of a handle's unsealed writes.
#[derive(Debug, Clone)]
pub(crate) enum Held {
    /// In memory.
    Memory(Arc<Run>),
    /// In files.
    Spilled {
        spill: Arc<Spill>,
        /// Its range deletes, until they move to files as well.
        cuts: Arc<[Cut]>,
    },
}

impl Held {
    pub(crate) fn bytes(&self) -> usize {
        match self {
            Self::Memory(run) => run.bytes,
            Self::Spilled { cuts, .. } => cut_bytes(cuts),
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
    /// The checkpoints up to this one are gone, as far as this handle knows.
    pub(crate) released: Option<EpochId>,
    /// The first write that was refused; no later flush or commit succeeds.
    pub(crate) refused: Option<KrishivError>,
    pub(crate) closed: bool,
}

impl RecordState {
    /// What a read at `epoch` sees once everything the handle committed up to there lies over `base`.
    fn view(&self, epoch: EpochId, base: &Arc<Version>, uses: &InUse) -> View {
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
                    Held::Spilled { spill, cuts: kept } => {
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
                        cuts.extend(kept.iter().map(|c| c.fixed(layer.epoch)));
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
            uses.version(Version {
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
    pub(crate) fn refresh(&mut self, base: &Arc<Version>, sealed: Option<EpochId>, uses: &InUse) {
        let epochs: Vec<EpochId> = self.views.iter().map(|v| v.epoch).collect();
        for (i, epoch) in epochs.into_iter().enumerate() {
            if sealed.is_none_or(|s| epoch > s) {
                let view = self.view(epoch, base, uses);
                if let Some(slot) = self.views.get_mut(i) {
                    *slot = view;
                }
            }
        }
    }

    /// Moves the views onto `base`, the state of epoch `sealed`, which holds the writes of the epochs `taken`.
    pub(crate) fn rebase(
        &mut self,
        base: &Arc<Version>,
        sealed: EpochId,
        taken: &[EpochId],
        uses: &InUse,
    ) {
        self.refresh(base, sealed.0.checked_sub(1).map(EpochId), uses);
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

/// One manifest that a checkpoint may still name.
#[derive(Debug)]
pub(crate) struct Kept {
    pub(crate) epoch: EpochId,
    pub(crate) version: Arc<Version>,
}

impl std::ops::Deref for Kept {
    type Target = Version;

    fn deref(&self) -> &Version {
        &self.version
    }
}

/// What a handle takes over from the checkpoint it starts from.
#[derive(Debug)]
pub(crate) struct Restored {
    pub(crate) epoch: EpochId,
    /// What it reads at that epoch.
    pub(crate) version: Arc<Version>,
    pub(crate) parts: Vec<Part>,
}

impl Record {
    /// Whether a handle of `ns` over `groups` with `slots` would share keys or its place with this one.
    fn meets(&self, ns: &StateNamespace, groups: &Range<u32>, slots: &StateSlots) -> bool {
        self.groups.start < groups.end
            && groups.start < self.groups.end
            && (self.ns == *ns || slots.all().any(|s| self.slots.all().any(|o| o == s)))
    }
}

/// What only a seal changes, and the list of handles.
#[derive(Debug)]
pub(crate) struct Inner {
    pub(crate) records: BTreeMap<u64, Arc<Record>>,
    /// The state of the last manifest, with everything that handles took over since.
    pub(crate) base: Arc<Version>,
    /// What handles took over and `base` does not have yet.
    waiting: Vec<Part>,
    /// What `base` has and a running seal does not.
    since_pick: Vec<Part>,
    /// The names of all files that handles took over, and the versions they came from.
    inherited: HashSet<Arc<str>>,
    sources: Vec<std::sync::Weak<Version>>,
    /// The slots and key groups for which a handle took rows over.
    regions: Vec<(Arc<[StateSlot]>, Range<u32>)>,
    /// The last epoch a seal ended for, also without a manifest.
    pub(crate) sealed: Option<EpochId>,
    /// The manifests this store wrote and has not dropped, oldest first.
    pub(crate) manifests: Vec<Kept>,
    /// How far the open handles have released.
    pub(crate) released: Released,
    pub(crate) merges: Merges,
}

impl Inner {
    /// Whether no handle is open.
    pub(crate) fn all_closed(&self) -> bool {
        self.records.values().all(|r| lock(&r.state).closed)
    }

    /// Puts what handles took over into `base`. All at once: every handle of a start opens before the first commit.
    pub(crate) fn take_over(&mut self, uses: &InUse, budget: &Budget) {
        if self.waiting.is_empty() {
            return;
        }
        let base = inherit(&self.base, self.base.epoch, &self.waiting);
        // Refused memory stays counted, so the next write reports it.
        let more = base.files.len().saturating_sub(self.base.files.len());
        let _ = budget.charge(more * ENTRY_BYTES);
        self.base = uses.version(base);
        self.since_pick.append(&mut self.waiting);
    }

    /// The version a seal starts from.
    pub(crate) fn start_seal(&mut self, uses: &InUse, budget: &Budget) -> Arc<Version> {
        self.take_over(uses, budget);
        self.since_pick.clear();
        Arc::clone(&self.base)
    }

    /// Puts `sealed` in the place of `base`, which has grown since the seal took it if handles came meanwhile.
    pub(crate) fn end_seal(
        &mut self,
        sealed: Option<Arc<Version>>,
        started: usize,
        shared: &Shared,
    ) {
        if let Some(sealed) = sealed {
            let grown = self.base.files.len() - started;
            shared.budget.release(grown * ENTRY_BYTES);
            self.base = sealed;
            self.waiting.append(&mut self.since_pick);
        }
        self.take_over(&shared.uses, &shared.budget);
    }
}

/// The store. See the module.
#[derive(Debug)]
pub(crate) struct Shared {
    pub(crate) query: QueryId,
    pub(crate) dir: StoreDir,
    pub(crate) files: Arc<dyn StateFiles>,
    pub(crate) data: Arc<dyn DataFiles>,
    pub(crate) budget: Budget,
    pub(crate) uses: Arc<InUse>,
    pub(crate) next_file: Arc<AtomicU64>,
    next_part: AtomicU32,
    next_id: AtomicU64,
    broken: OnceLock<KrishivError>,
    /// One seal at a time.
    pub(crate) sealing: tokio::sync::Mutex<()>,
    /// One spill at a time, and none while a seal picks what it takes.
    pub(crate) spilling: tokio::sync::Mutex<()>,
    pub(crate) inner: Mutex<Inner>,
    /// Files and manifests to delete once nothing in this process uses them.
    pub(crate) doomed: Doomed,
    /// One task at a time deletes them; `clean` asks it for another round.
    pub(crate) cleaning: tokio::sync::Mutex<()>,
    pub(crate) clean: AtomicBool,
    /// Goes up when a seal, a spill or a merge ends or the store breaks.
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
        uses: Arc<InUse>,
    ) -> Self {
        let empty = Version {
            epoch: EpochId(0),
            files: Vec::new(),
            cuts: Arc::from([]),
        };
        let base = uses.version(empty);
        Self {
            query,
            dir,
            files,
            data,
            budget,
            uses,
            next_file: Arc::new(AtomicU64::new(0)),
            next_part: AtomicU32::new(0),
            next_id: AtomicU64::new(0),
            broken: OnceLock::new(),
            sealing: tokio::sync::Mutex::new(()),
            spilling: tokio::sync::Mutex::new(()),
            inner: Mutex::new(Inner {
                records: BTreeMap::new(),
                base,
                waiting: Vec::new(),
                since_pick: Vec::new(),
                inherited: HashSet::new(),
                sources: Vec::new(),
                regions: Vec::new(),
                sealed: None,
                manifests: Vec::new(),
                released: Released::default(),
                merges: Merges::default(),
            }),
            doomed: Doomed::default(),
            cleaning: tokio::sync::Mutex::new(()),
            clean: AtomicBool::new(false),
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

    /// Sees every [`Shared::announce`] from now on.
    pub(crate) fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    /// Wakes the commits that wait for a seal or a spill, and the seals that wait for a merge.
    pub(crate) fn announce(&self) {
        self.changed.send_modify(|n| *n = n.wrapping_add(1));
    }

    /// Whether a handle that starts from epoch `from` needs a new store, because this one has gone on without it: it
    /// has sealed a later epoch, or has rows of a closed handle in the same place. A running query never does that;
    /// it starts again with a new generation.
    pub(crate) fn outdated(
        &self,
        ns: &StateNamespace,
        groups: &Range<u32>,
        slots: &StateSlots,
        from: Option<EpochId>,
    ) -> bool {
        let inner = lock(&self.inner);
        let mut met = false;
        for other in inner
            .records
            .values()
            .filter(|r| r.meets(ns, groups, slots))
        {
            if !lock(&other.state).closed {
                return false;
            }
            met = true;
        }
        // Rows that an ended handle took over may be of another checkpoint, and a handle without one starts empty.
        met |= (inner.regions.iter()).any(|(taken, g)| {
            g.start < groups.end && groups.start < g.end && slots.all().any(|s| taken.contains(&s))
        });
        met || from.is_some_and(|from| inner.sealed > Some(from))
    }

    /// Adds a handle, empty or with the state `from`.
    pub(crate) fn add(
        &self,
        ns: &StateNamespace,
        groups: Range<u32>,
        slots: &StateSlots,
        from: Option<Restored>,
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
            if other.meets(ns, &groups, slots) && !lock(&other.state).closed {
                return Err(internal(format!(
                    "state {ns:?} key groups {groups:?}: {:?} has key groups {:?} open with slots {:?}",
                    other.ns,
                    other.groups,
                    other.slots.all().collect::<Vec<_>>()
                )));
            }
        }
        let mut state = RecordState::default();
        if let Some(from) = from {
            for part in &from.parts {
                let source = Arc::downgrade(&part.version);
                if !inner.sources.iter().any(|s| s.ptr_eq(&source)) {
                    let names = part.version.files.iter().map(|f| Arc::clone(&f.name));
                    inner.inherited.extend(names);
                    inner.sources.push(source);
                }
            }
            // Refused here, before anything is written.
            let files = inner.inherited.len();
            if files > MAX_FILES {
                return Err(internal(format!(
                    "the checkpoint's state has {files} files, more than the {MAX_FILES} that one store holds"
                )));
            }
            state.committed = Some(from.epoch);
            state.forgot = true;
            state.views.push_front(View {
                epoch: from.epoch,
                runs: Vec::new(),
                version: from.version,
            });
            let regions = from
                .parts
                .iter()
                .map(|p| (Arc::clone(&p.slots), p.groups.clone()));
            inner.regions.extend(regions);
            inner.waiting.extend(from.parts);
        }
        inner.released.opened();
        let record = Arc::new(Record {
            id: self.next_id.fetch_add(1, Ordering::Relaxed),
            ns: ns.clone(),
            groups,
            slots: slots.clone(),
            state: Mutex::new(state),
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
        let mut inner = lock(&self.inner);
        inner.take_over(&self.uses, &self.budget);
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
        let view = state.view(epoch, &inner.base, &self.uses);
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
        if !state.closed {
            inner.released.closed(state.released);
        }
        state.closed = true;
        state.open = OpenBuffer::default();
        state.open_held = Vec::new();
        state.views = VecDeque::new();
        self.budget.release(before - state.unsealed_bytes());
        if state.layers.is_empty() && state.sealed.is_none() {
            inner.records.remove(&record.id);
        }
        drop(state);
        let ended = inner.all_closed();
        if ended {
            inner.merges.stop();
        }
        drop(inner);
        if ended {
            // A seal may wait for one of those merges. It has to start it again.
            self.announce();
        }
    }

    /// Whether no handle is open.
    pub(crate) fn is_idle(&self) -> bool {
        lock(&self.inner).all_closed()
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
///
/// A slot of a key group belongs to one handle, so the rows below one key head are nearly always all in one run. Then
/// ordering these sections is enough, and no two keys of different runs are compared.
pub(crate) fn sorted_rows<'a>(
    runs: impl Iterator<Item = &'a Arc<Run>> + Clone,
) -> Vec<(Bytes, Option<Bytes>)> {
    let mut sections: Vec<(&[u8], &[Row])> = Vec::new();
    for run in runs {
        let mut rest = &run.rows[..];
        while let Some((first, _)) = rest.first() {
            let head = head(first);
            let end = rest.partition_point(|(key, _)| key.starts_with(head));
            let (section, after) = rest.split_at(end.max(1));
            sections.push((head, section));
            rest = after;
        }
    }
    sections.sort_by_key(|(head, _)| *head);
    let shared = (sections.iter().zip(sections.iter().skip(1))).any(|((a, _), (b, _))| a == b);
    let mut rows = Vec::with_capacity(sections.iter().map(|(_, s)| s.len()).sum());
    for (_, section) in sections {
        rows.extend_from_slice(section);
    }
    if shared {
        // Two runs of one handle. A stable sort finds the sorted parts and merges them.
        rows.sort_by(|(a, _), (b, _)| a.cmp(b));
    }
    rows
}

/// Key group and slot of a full key.
fn head(key: &[u8]) -> &[u8] {
    key.get(..KEY_HEAD_BYTES).unwrap_or(key)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn a_failed_write_names_every_cause() {
        let full = internal("no storage space".to_owned());
        let store = internal("the request failed".to_owned()).with_cause(full);
        let e = write_err("epoch 4", &StoreError::Store(store));
        let causes: Vec<_> = e.causes().map(ToString::to_string).collect();
        assert_eq!(causes.len(), 3, "{causes:?}");
        assert!(causes[0].contains("epoch 4"), "{causes:?}");
        assert!(causes[2].contains("no storage space"), "{causes:?}");
    }

    proptest! {
        #[test]
        fn rows_of_many_runs_come_in_key_order(
            rows in proptest::collection::btree_map(
                (0..4u16, 0..3u16, proptest::collection::vec(any::<u8>(), 0..3)),
                0..5usize,
                0..60,
            ),
            // Whether a slot of a key group stays in one run, as with different handles.
            apart in any::<bool>(),
        ) {
            let mut runs: Vec<Run> = (0..5).map(|_| Run::default()).collect();
            let mut expected = Vec::new();
            for ((group, slot, user), run) in rows {
                let mut key = [group.to_be_bytes(), slot.to_be_bytes()].concat();
                key.extend(user);
                let row = (Bytes::from(key), Some(Bytes::from(vec![7; run])));
                let run = if apart { usize::from(group * 3 + slot) % 5 } else { run };
                runs[run].rows.push(row.clone());
                expected.push(row);
            }
            let runs: Vec<_> = runs.into_iter().map(Arc::new).collect();
            prop_assert_eq!(sorted_rows(runs.iter()), expected);
        }
    }
}
