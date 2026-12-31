// SPDX-License-Identifier: Apache-2.0
//! The backend and its handles: thin fronts of the one [`Shared`] store.

use std::collections::BTreeMap;
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use futures::future::{self, BoxFuture, FutureExt as _};
use futures::stream::{self, BoxStream, StreamExt as _, TryStreamExt as _};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_memory::{MemoryPool, Reservation};
use krishiv_types::stream::EpochId;
use uuid::Uuid;

use super::buffer::Found;
use super::cache::Cache;
use super::data::Data;
use super::files::{StateFiles, StoreError};
use super::handle::{self, NATIVE_BACKEND, Target};
use super::manifest::StoreDir;
use super::output::OutputLimits;
use super::seal;
use super::shared::{Budget, Record, Shared, View, lock};
use super::spill;
use super::types::DataFiles;
use crate::backend::{
    InvalidWrite, Result, StateBackend, StateHandle, StateSlots, SweepReport, internal, load_err,
};
use crate::key::{KeyRef, in_groups, slot_end, slot_start};
use crate::snapshot::{KeyGroup, Restore, StateNamespace, StateSnapshot};
use crate::verify::{VerifyDepth, VerifyError};

/// The least memory for waiting writes, so that a file and a manifest always fit.
pub const MIN_WRITE_BUFFER_BYTES: usize = 128 << 20;
/// The part of it kept for files and manifests while they are built.
const BUILD_BYTES: usize = 32 << 20;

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

/// The shared store as a [`StateBackend`]. One serves one query in one process.
pub struct NativeBackend {
    files: Arc<dyn StateFiles>,
    data: Arc<dyn DataFiles>,
    pool: Arc<dyn MemoryPool>,
    options: NativeOptions,
    new_uuid: Arc<dyn Fn() -> Uuid + Send + Sync>,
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
    #[must_use]
    pub fn new(
        files: Arc<dyn StateFiles>,
        pool: Arc<dyn MemoryPool>,
        options: NativeOptions,
    ) -> Self {
        let cache = Arc::new(Cache::new(Arc::clone(&pool), options.cache_bytes));
        let limits = OutputLimits::default();
        let data = Arc::new(Data::new(Arc::clone(&files), cache, limits));
        Self {
            files,
            data,
            pool,
            options,
            new_uuid: Arc::new(Uuid::new_v4),
            store: Mutex::new(None),
        }
    }

    /// Takes the ids of new stores from `new_uuid` (deterministic simulation). An id must never repeat under one root.
    #[must_use]
    pub fn with_store_ids(mut self, new_uuid: Arc<dyn Fn() -> Uuid + Send + Sync>) -> Self {
        self.new_uuid = new_uuid;
        self
    }

    /// The store of `generation`, a new one if the last is older.
    fn store(&self, ns: &StateNamespace, generation: u32) -> Result<Arc<Shared>> {
        let mut store = lock(&self.store);
        match &*store {
            Some(s) if s.dir.generation == generation => return Ok(Arc::clone(s)),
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
        let dir = StoreDir {
            generation,
            uuid: (self.new_uuid)(),
        };
        let new = Arc::new(Shared::new(
            ns.query,
            dir,
            Arc::clone(&self.files),
            Arc::clone(&self.data),
            Budget::new(bytes - BUILD_BYTES, base, excess),
        ));
        *store = Some(Arc::clone(&new));
        Ok(new)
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
        let opened = (|| {
            if groups.start > groups.end || groups.end > KEY_GROUPS {
                return Err(internal(format!("invalid key-group range {groups:?}")));
            }
            if from.is_some() {
                return Err(internal(
                    "the shared state store cannot restore yet".to_owned(),
                ));
            }
            let shared = self.store(ns, generation)?;
            let record = shared.add(ns, groups, slots)?;
            Ok(Box::new(NativeHandle { shared, record }) as Box<dyn StateHandle>)
        })();
        future::ready(opened).boxed()
    }

    fn verify<'a>(
        &'a self,
        snapshot: &'a StateSnapshot,
        _depth: VerifyDepth,
    ) -> BoxFuture<'a, Result<(), VerifyError>> {
        let checked = match handle::target(snapshot) {
            Ok(Target::Provisional { .. }) => Err(VerifyError::Store(load_err(
                &format!("state {:?}", snapshot.namespace),
                &"its snapshot was never sealed",
            ))),
            Ok(Target::Sealed(_)) => Err(VerifyError::Store(internal(
                "the shared state store cannot verify yet".to_owned(),
            ))),
            Err(StoreError::Damaged { file, cause }) => Err(VerifyError::Damaged {
                file: file.to_string(),
                cause,
            }),
            Err(e) => Err(VerifyError::Store(read_err(e))),
        };
        future::ready(checked).boxed()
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
        _generation: u32,
        _retained: &'a [StateSnapshot],
    ) -> BoxFuture<'a, Result<SweepReport>> {
        future::ready(Err(internal(
            "the shared state store cannot sweep yet".to_owned(),
        )))
        .boxed()
    }
}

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

    /// The parts of `[from, to)` in the live slots of this handle's key groups, in key order.
    fn pieces(&self, from: Bytes, to: Bytes) -> impl Iterator<Item = Range<Bytes>> + use<> {
        let mut slots = self.record.slots.live().to_vec();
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
        self.shared.commit(&self.record, epoch).boxed()
    }

    fn release(&mut self, _through: EpochId) -> BoxFuture<'_, ()> {
        future::ready(()).boxed()
    }
}
