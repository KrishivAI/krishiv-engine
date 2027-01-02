// SPDX-License-Identifier: Apache-2.0
//! The backend and its handles: thin fronts of the one [`Shared`] store.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::future::{self, BoxFuture, FutureExt as _, try_join_all};
use futures::stream::{self, BoxStream, StreamExt as _, TryStreamExt as _};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_memory::{MemoryPool, Reservation};
use krishiv_types::stream::EpochId;
use uuid::Uuid;

use super::budget::Budget as ReadBudget;
use super::buffer::Found;
use super::cache::Cache;
use super::data::Data;
use super::files::{StateFiles, StoreError};
use super::handle::{self, NATIVE_BACKEND, Target};
use super::manifest::StoreDir;
use super::output::OutputLimits;
use super::release::{self, InUse};
use super::restore::{Loads, Part, inherit};
use super::retry::PatientReads;
use super::seal;
use super::shared::{Budget, Record, Restored, Shared, View, lock};
use super::types::{DataFiles, Version};
use super::{spill, sweep};
use crate::backend::{
    InvalidWrite, Result, StateBackend, StateHandle, StateSlots, SweepReport, internal, load_err,
};
use crate::key::{KeyRef, in_groups, slot_end, slot_start};
use crate::snapshot::{KeyGroup, Restore, StateNamespace, StateSnapshot, check_sources, overlap};
use crate::verify::{VerifyDepth, VerifyError};

/// The least memory for waiting writes, so that a file and a manifest always fit.
pub const MIN_WRITE_BUFFER_BYTES: usize = 128 << 20;
/// The part of it kept for files and manifests while they are built.
const BUILD_BYTES: usize = 48 << 20;

/// Settings of a [`NativeBackend`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NativeOptions {
    /// Memory for the writes of all handles that wait for their checkpoint, at least [`MIN_WRITE_BUFFER_BYTES`].
    pub write_buffer_bytes: usize,
    /// The most memory for blocks of files that were read, given back when others need it.
    pub cache_bytes: usize,
}

impl Default for NativeOptions {
    fn default() -> Self {
        Self {
            write_buffer_bytes: 256 << 20,
            cache_bytes: 256 << 20,
        }
    }
}

/// The snapshots that were checked, by manifest. A start checks the snapshots of all handles one after the other,
/// and most name the same manifest; its files are checked for the first one only. The same snapshot a second time is a
/// new check.
type Round = tokio::sync::Mutex<BTreeMap<Arc<str>, BTreeSet<(u32, u32)>>>;

/// The running rounds, one for each depth, so that a long check of every byte holds up no start.
#[derive(Debug, Default)]
struct Checked {
    structure: Round,
    full: Round,
}

/// The shared store as a [`StateBackend`]. One serves one query in one process.
pub struct NativeBackend {
    files: Arc<dyn StateFiles>,
    data: Arc<Data>,
    loads: Arc<Loads>,
    uses: Arc<InUse>,
    checked: Checked,
    pool: Arc<dyn MemoryPool>,
    options: NativeOptions,
    new_uuid: Arc<dyn Fn() -> Uuid + Send + Sync>,
    /// The size of the waiting writes that counts as full, if not the one of the options.
    #[cfg(feature = "test-store")]
    full_at: Option<usize>,
    /// The store of the newest generation, made by its first open.
    store: Mutex<Option<Arc<Shared>>>,
}

impl fmt::Debug for NativeBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NativeBackend")
            .field("files", &self.files)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl NativeBackend {
    /// A backend that keeps its state in `files` and its memory in `pool`.
    ///
    /// # Errors
    /// The pool has not the memory that reads and merges need at least.
    pub fn new(
        files: Arc<dyn StateFiles>,
        pool: Arc<dyn MemoryPool>,
        options: NativeOptions,
    ) -> Result<Self> {
        let files: Arc<dyn StateFiles> = Arc::new(PatientReads(files));
        let cache = Arc::new(Cache::new(Arc::clone(&pool), options.cache_bytes));
        let limits = OutputLimits::default();
        let data = Arc::new(Data::new(
            Arc::clone(&files),
            ReadBudget::new(cache)?,
            limits,
        ));
        let uses = Arc::<InUse>::default();
        let loads = Loads::new(Arc::clone(&files), Arc::clone(&pool), Arc::clone(&uses));
        Ok(Self {
            files,
            data,
            loads: Arc::new(loads),
            uses,
            checked: Checked::default(),
            pool,
            options,
            new_uuid: Arc::new(Uuid::new_v4),
            #[cfg(feature = "test-store")]
            full_at: None,
            store: Mutex::new(None),
        })
    }

    /// Takes the ids of new stores from `new_uuid` (deterministic simulation). An id must never repeat under one root.
    #[must_use]
    pub fn with_store_ids(mut self, ids: impl Fn() -> u128 + Send + Sync + 'static) -> Self {
        self.new_uuid = Arc::new(move || Uuid::from_u128(ids()));
        self
    }

    /// Lets `bytes` of waiting writes count as a full buffer, so that a test spills without many rows.
    #[cfg(feature = "test-store")]
    #[must_use]
    pub fn with_full_buffer_at(mut self, bytes: usize) -> Self {
        self.full_at = Some(bytes);
        self
    }

    /// What the reads of all stores of this backend came to so far, by name: for each kind of part (`open` is footer
    /// and index, then `filter`, `block`, `cuts`), how many parts were `cached`, `joined` to a read of another and
    /// `requested`, and the `requests` and `bytes` of it, such as `block_joined`. Those of merges start with `merge_`.
    #[cfg(feature = "test-store")]
    #[must_use]
    pub fn read_counts(&self) -> Vec<(String, u64)> {
        self.data.read_counts()
    }

    /// The store of `generation`, a new one if the last is older or `outdated`.
    fn store(
        &self,
        ns: &StateNamespace,
        generation: u32,
        outdated: impl FnOnce(&Shared) -> bool,
    ) -> Result<Arc<Shared>> {
        let mut store = lock(&self.store);
        match &*store {
            Some(s) if s.dir.generation == generation => {
                if !outdated(s) {
                    return Ok(Arc::clone(s));
                }
            }
            Some(s) if s.dir.generation > generation => {
                return Err(internal(format!(
                    "state of generation {generation} opened after generation {}",
                    s.dir.generation
                )));
            }
            _ => {}
        }
        let bytes = self.options.write_buffer_bytes;
        if bytes < MIN_WRITE_BUFFER_BYTES {
            return Err(internal(format!(
                "a write buffer of {bytes} bytes is below the {MIN_WRITE_BUFFER_BYTES} that the state store needs"
            )));
        }
        let reservation = |name| {
            let id = self.pool.register(name, None);
            Reservation::new(Arc::clone(&self.pool), id)
        };
        let mut base = reservation("state store write buffer");
        base.try_grow(bytes)?;
        let excess = reservation("state store write buffer excess");
        let limit = bytes - BUILD_BYTES;
        #[cfg(feature = "test-store")]
        let full_at = self.full_at.unwrap_or(limit);
        #[cfg(not(feature = "test-store"))]
        let full_at = limit;
        let dir = StoreDir {
            generation,
            uuid: (self.new_uuid)(),
        };
        let new = Arc::new(Shared::new(
            ns.query,
            dir,
            Arc::clone(&self.files),
            Arc::<Data>::clone(&self.data),
            Budget::new(limit, full_at, base, excess),
            Arc::clone(&self.uses),
        ));
        self.uses.add_store(&new);
        *store = Some(Arc::clone(&new));
        Ok(new)
    }

    /// What a handle over `groups` with `slots` takes over from the checkpoint `from`.
    async fn restore(
        &self,
        ns: &StateNamespace,
        groups: &Range<u32>,
        slots: &StateSlots,
        from: Restore<'_>,
    ) -> Result<Restored> {
        let fail = |why: &dyn fmt::Display| Err(load_err(&format!("state {ns:?}"), why));
        let mut named = Vec::with_capacity(from.snapshots.len());
        for s in from.snapshots {
            let target = handle::target(s).map_err(read_err)?;
            if s.namespace != *ns {
                return fail(&format!("snapshot of another state, {:?}", s.namespace));
            }
            match target {
                Target::Sealed(at) => named.push((s, at)),
                Target::Provisional { .. } => return fail(&NEVER_SEALED),
            }
        }
        let sources: Vec<_> = (from.snapshots.iter())
            .map(|s| (s.epoch, s.groups.clone()))
            .collect();
        if let Err(why) = check_sources(groups, from.epoch, &sources) {
            return fail(&why);
        }
        // The rows of a retired slot can be read until the first commit, whose cuts then hide them.
        let every: Arc<[_]> = slots.all().collect();
        let parts = (named.iter())
            .map(|(s, at)| (s, at, overlap(groups, &s.groups)))
            .filter(|(_, _, groups)| !groups.is_empty())
            .map(|(s, at, groups)| {
                let slots = Arc::clone(&every);
                async move {
                    let loaded = self.loads.get(at).await.map_err(read_err)?;
                    if loaded.query != ns.query || loaded.version.epoch != s.epoch {
                        return Err(load_err(
                            &at.name,
                            &format!(
                                "it is of query {:?} and epoch {}, the snapshot of epoch {}",
                                loaded.query, loaded.version.epoch.0, s.epoch.0
                            ),
                        ));
                    }
                    let version = Arc::clone(&loaded.version);
                    Ok(Part {
                        version,
                        slots,
                        groups,
                    })
                }
            });
        let parts = try_join_all(parts).await?;
        let version = match &parts[..] {
            // It reads only its own part of a version anyway, so all handles share the one that was read.
            [first, rest @ ..] if rest.iter().all(|p| Arc::ptr_eq(&p.version, &first.version)) => {
                Arc::clone(&first.version)
            }
            _ => {
                let none = Version {
                    epoch: from.epoch,
                    files: Vec::new(),
                    cuts: Arc::from([]),
                };
                self.uses.version(inherit(&none, from.epoch, &parts))
            }
        };
        Ok(Restored {
            epoch: from.epoch,
            version,
            parts,
        })
    }

    async fn check(&self, snapshot: &StateSnapshot, depth: VerifyDepth) -> Result<(), VerifyError> {
        let Target::Sealed(at) = handle::target(snapshot)? else {
            let what = format!("state {:?}", snapshot.namespace);
            return Err(VerifyError::Store(load_err(&what, &NEVER_SEALED)));
        };
        let mut round = match depth {
            VerifyDepth::Structure => &self.checked.structure,
            VerifyDepth::Full => &self.checked.full,
        }
        .lock()
        .await;
        let id = (snapshot.namespace.operator.0, snapshot.groups.start);
        let fresh = round.get_mut(&at.name).is_some_and(|ids| ids.insert(id));
        let loaded = if fresh {
            self.loads.get(&at).await?
        } else {
            round.remove(&at.name);
            self.loads.read(&at).await?
        };
        if loaded.query != snapshot.namespace.query || loaded.version.epoch != snapshot.epoch {
            return Err(VerifyError::Damaged {
                file: at.name.to_string(),
                cause: "it is not the manifest of the snapshot's query and epoch".to_owned(),
            });
        }
        if fresh {
            return Ok(());
        }
        let names = loaded.version.files.iter().map(|f| Arc::clone(&f.name));
        let _pinned = self.uses.pins.pin(names.chain([Arc::clone(&at.name)]));
        self.data
            .verify(loaded.version.files.iter().cloned(), depth)
            .await?;
        round.insert(Arc::clone(&at.name), BTreeSet::from([id]));
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn shared(&self) -> Option<Arc<Shared>> {
        lock(&self.store).clone()
    }
}

impl StateBackend for NativeBackend {
    fn open<'a>(
        &'a self,
        ns: &'a StateNamespace,
        generation: u32,
        groups: Range<u32>,
        slots: &'a StateSlots,
        from: Option<Restore<'a>>,
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>>> {
        async move {
            if groups.start > groups.end || groups.end > KEY_GROUPS {
                return Err(internal(format!("invalid key-group range {groups:?}")));
            }
            let restored = match from {
                Some(from) => Some(self.restore(ns, &groups, slots, from).await?),
                None => None,
            };
            let epoch = restored.as_ref().map(|r| r.epoch);
            let shared = self.store(ns, generation, |s| s.outdated(ns, &groups, slots, epoch))?;
            let record = shared.add(ns, groups.clone(), slots, restored)?;
            Ok(Box::new(NativeHandle {
                shared,
                record,
                retire: epoch.is_some(),
            }) as Box<dyn StateHandle>)
        }
        .boxed()
    }

    fn verify<'a>(
        &'a self,
        snapshot: &'a StateSnapshot,
        depth: VerifyDepth,
    ) -> BoxFuture<'a, Result<(), VerifyError>> {
        self.check(snapshot, depth).boxed()
    }

    fn seal(
        &self,
        epoch: EpochId,
        snapshots: Vec<StateSnapshot>,
    ) -> BoxFuture<'_, Result<Vec<StateSnapshot>>> {
        let store = lock(&self.store).clone();
        async move {
            match store {
                Some(shared) => seal::seal(&shared, epoch, &snapshots).await,
                None if snapshots.is_empty() => Ok(snapshots),
                None => Err(internal(format!(
                    "seal of epoch {} without an open `{NATIVE_BACKEND}` state",
                    epoch.0
                ))),
            }
        }
        .boxed()
    }

    fn sweep<'a>(
        &'a self,
        generation: u32,
        retained: &'a [StateSnapshot],
    ) -> BoxFuture<'a, Result<SweepReport>> {
        async move {
            sweep::sweep(&*self.files, &self.loads, &self.uses, generation, retained)
                .await
                .map_err(read_err)
        }
        .boxed()
    }
}

const NEVER_SEALED: &str = "its snapshot was never sealed";

/// `e` as the error of a read.
fn read_err(e: StoreError) -> krishiv_common::error::KrishivError {
    match e {
        StoreError::Store(e) => e,
        e => load_err("shared state store", &e),
    }
}

/// One open state. All it has is in the shared store, under its record.
struct NativeHandle {
    shared: Arc<Shared>,
    record: Arc<Record>,
    /// Whether the first flush or commit still has the rows of the retired slots to delete. There is a range for each key
    /// group and slot, so the open does not put them into the write buffer.
    retire: bool,
}

impl Drop for NativeHandle {
    fn drop(&mut self) {
        self.shared.close(&self.record);
    }
}

impl NativeHandle {
    /// Applies a write that costs `buffered` bytes, unless `refused` says why not.
    fn write(
        &self,
        refused: Option<InvalidWrite>,
        buffered: usize,
        apply: impl FnOnce(&mut super::buffer::OpenBuffer),
    ) {
        let mut state = lock(&self.record.state);
        if state.refused.is_some() {
            return;
        }
        if let Some(why) = refused {
            state.refused = Some(why.to_error());
            return;
        }
        let before = state.open.bytes();
        apply(&mut state.open);
        let after = state.open.bytes();
        state.buffered += buffered;
        if after < before {
            self.shared.budget.release(before - after);
        } else if let Err(e) = self.shared.budget.charge(after - before) {
            state.refused = Some(e);
        }
    }

    /// Deletes the rows of the retired slots, once. No live state writes to these slots, so it does not matter that
    /// other writes are in the buffer already.
    fn retire(&mut self) {
        if std::mem::take(&mut self.retire) {
            let record = &self.record;
            self.write(None, 0, |b| {
                for (from, to) in record.slots.retired_ranges(record.groups.clone()) {
                    b.delete_range(&from, &to);
                }
            });
        }
    }

    fn check_key(&self, key: &[u8]) -> Option<InvalidWrite> {
        InvalidWrite::check(
            key,
            &self.record.groups,
            &self.record.slots,
            &self.record.ns,
        )
    }

    async fn get(&self, keys: &[KeyRef<'_>], at: EpochId) -> Result<Vec<Option<Bytes>>> {
        if let Some(k) = keys.iter().find(|k| !in_groups(k.0, &self.record.groups)) {
            return Err(internal(format!(
                "state read of key {:?} outside key groups {:?}",
                k.0, self.record.groups
            )));
        }
        let mut out = vec![None; keys.len()];
        let Some(view) = self.shared.view(&self.record, at)? else {
            return Ok(out);
        };
        let mut open = Vec::new();
        let mut asked = Vec::new();
        for (key, value) in keys.iter().zip(&mut out) {
            let found = (view.runs.iter())
                .map(|r| r.find(key.0))
                .find(|f| *f != Found::Nothing);
            match found {
                Some(Found::Value(v)) => *value = Some(v),
                Some(_) => {}
                None => {
                    asked.push(key.0);
                    open.push(value);
                }
            }
        }
        if !asked.is_empty() && !view.version.files.is_empty() {
            let found = (self.shared.data)
                .get(&view.version, &asked)
                .await
                .map_err(read_err)?;
            if found.len() != asked.len() {
                return Err(internal("a state read lost a key".to_owned()));
            }
            open.into_iter().zip(found).for_each(|(o, f)| *o = f);
        }
        Ok(out)
    }

    /// The parts of `[from, to)` in the slots of this handle's key groups, in key order.
    fn pieces(&self, from: Bytes, to: Bytes) -> impl Iterator<Item = Range<Bytes>> + use<> {
        let mut slots: Vec<_> = self.record.slots.all().collect();
        slots.sort_unstable();
        let first = crate::key::key_group_of(&from).map_or(0, |g| u32::from(g.get()));
        let last = crate::key::key_group_of(&to).map_or(KEY_GROUPS, |g| u32::from(g.get()) + 1);
        let groups = self.record.groups.start.max(first)..self.record.groups.end.min(last);
        (groups.filter_map(KeyGroup::new))
            .flat_map(move |g| slots.clone().into_iter().map(move |s| (g, s)))
            .map(move |(g, s)| slot_start(g, s).max(from.clone())..slot_end(g, s).min(to.clone()))
            .filter(|r| r.start < r.end)
    }
}

/// The rows of `view` in `range`, which stays in one slot of one key group.
fn scan_piece<'a>(
    data: &'a dyn DataFiles,
    view: &View,
    range: Range<Bytes>,
) -> BoxStream<'a, Result<(Bytes, Bytes)>> {
    // The newest run that says something about a key decides.
    let mut memory: BTreeMap<Bytes, Option<Bytes>> = BTreeMap::new();
    for (i, run) in view.runs.iter().enumerate() {
        for (key, value) in run.rows_in(&range.start, &range.end) {
            let newer = view.runs.iter().take(i);
            if !memory.contains_key(key) && !newer.into_iter().any(|n| n.hides(key)) {
                memory.insert(key.clone(), value.clone());
            }
        }
    }
    let memory = memory.into_iter();
    if view.version.files.is_empty() {
        let rows = memory.filter_map(|(k, v)| Some(Ok((k, v?))));
        return stream::iter(rows).boxed();
    }
    let runs = view.runs.clone();
    let files = data
        .scan(Arc::clone(&view.version), range)
        .map_err(read_err)
        .try_filter(move |(key, _)| future::ready(!runs.iter().any(|r| r.hides(key))))
        .boxed();
    let state = (files.peekable(), memory.peekable());
    stream::try_unfold(state, |(mut files, mut memory)| async move {
        loop {
            // An error of the files ends the scan before any later row of the memory.
            let file = match std::pin::Pin::new(&mut files).peek().await {
                Some(Err(e)) => return Err(e.clone()),
                Some(Ok((key, _))) => Some(key),
                None => None,
            };
            let from_memory = match (memory.peek(), file) {
                (None, None) => return Ok(None),
                (Some((m, _)), Some(f)) => m <= f,
                (Some(_), None) => true,
                (None, Some(_)) => false,
            };
            if !from_memory {
                let row = files.try_next().await?;
                return Ok(row.map(|row| (row, (files, memory))));
            }
            let same = memory.peek().map(|(m, _)| m) == file;
            if same {
                files.try_next().await?;
            }
            if let Some((key, Some(value))) = memory.next() {
                return Ok(Some(((key, value), (files, memory))));
            }
        }
    })
    .boxed()
}

impl StateHandle for NativeHandle {
    fn multi_get<'a>(
        &'a self,
        keys: &'a [KeyRef<'a>],
        at: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>>> {
        self.get(keys, at).boxed()
    }

    fn scan_range<'a>(
        &'a self,
        from: KeyRef<'a>,
        to: KeyRef<'a>,
        at: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes)>> {
        let view = match self.shared.view(&self.record, at) {
            Ok(Some(view)) => view,
            Ok(None) => return stream::empty().boxed(),
            Err(e) => return stream::iter([Err(e)]).boxed(),
        };
        let (from, to) = (Bytes::copy_from_slice(from.0), Bytes::copy_from_slice(to.0));
        if from >= to {
            return stream::empty().boxed();
        }
        stream::iter(self.pieces(from, to))
            .flat_map(move |piece| scan_piece(&*self.shared.data, &view, piece))
            .boxed()
    }

    fn put(&mut self, key: Bytes, value: Bytes) {
        let bytes = key.len() + value.len();
        self.write(self.check_key(&key), bytes, |b| b.write(key, Some(value)));
    }

    fn delete(&mut self, key: Bytes) {
        let bytes = key.len();
        self.write(self.check_key(&key), bytes, |b| b.write(key, None));
    }

    fn delete_range(&mut self, from: KeyRef<'_>, to: KeyRef<'_>) {
        let r = &self.record;
        let refused = InvalidWrite::check_range(from.0, to.0, &r.groups, &r.slots, &r.ns);
        self.write(refused, from.0.len() + to.0.len(), |b| {
            b.delete_range(from.0, to.0);
        });
    }

    fn buffered_bytes(&self) -> usize {
        lock(&self.record.state).buffered
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        async {
            self.retire();
            {
                let mut state = lock(&self.record.state);
                if let Some(e) = &state.refused {
                    return Err(e.clone());
                }
                state.buffered = 0;
            }
            spill::make_room(&self.shared).await
        }
        .boxed()
    }

    fn commit_epoch(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<StateSnapshot>> {
        self.retire();
        self.shared.commit(&self.record, epoch).boxed()
    }

    fn release(&mut self, through: EpochId) -> BoxFuture<'_, ()> {
        async move { release::release(&self.shared, &self.record, through) }.boxed()
    }
}
