// SPDX-License-Identifier: Apache-2.0
//! The `Memory` state backend (S0 §4): versioned entries in process memory, for S1 tests and
//! krishiv-sim. Every committed write is kept with its epoch, so a read at an epoch, and a restore
//! from an older snapshot, see the state as that epoch left it. A snapshot's handle bytes name the
//! epoch and the key groups; they mean something only to the backend instance that wrote them.
//! Old versions are never reclaimed (retention, S0 §5.5, is the durable backends').

mod read;

use std::collections::{BTreeMap, HashMap};
use std::ops::{Bound, Range};
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use futures::future::{self, BoxFuture, FutureExt as _};
use futures::stream::{self, BoxStream, StreamExt as _};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_types::stream::EpochId;

use crate::backend::{
    InvalidWrite, Result, StateBackend, StateHandle, StateSlots, SweepReport, internal,
};
use crate::key::{KeyRef, in_groups};
use crate::snapshot::{Restore, StateNamespace, StateSnapshot, check_sources};
use crate::verify::{VerifyDepth, VerifyError};

/// The backend name a `Memory` snapshot carries.
pub const MEMORY_BACKEND: &str = "memory";

/// The format version of a `Memory` snapshot's handle bytes.
pub const MEMORY_FORMAT_VERSION: u16 = 1;

/// A key's versions, oldest first; `None` is a delete.
type Versions = Vec<(EpochId, Option<Bytes>)>;
type Table = BTreeMap<Bytes, Versions>;
type Store = Arc<Mutex<Shared>>;

/// The tables and the open handles of a backend.
#[derive(Debug, Default)]
struct Shared {
    tables: HashMap<StateNamespace, Table>,
    /// Per namespace, the live handles: open id and key groups. A newer open
    /// of overlapping groups fences the older handle (its reads and commits
    /// fail), as a new writer fences the old one in a durable backend: the
    /// open forgets the versions it did not restore, which the older handle
    /// may still have read or committed over.
    live: HashMap<StateNamespace, Vec<(u64, Range<u32>)>>,
    next_open: u64,
}

/// The in-memory state backend. Clones share one store.
#[derive(Debug, Clone, Default)]
pub struct MemoryBackend {
    store: Store,
}

impl MemoryBackend {
    /// An empty backend.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }
}

fn lock(store: &Store) -> Result<MutexGuard<'_, Shared>> {
    store
        .lock()
        .map_err(|_| internal("memory state store lock poisoned".to_owned()))
}

/// The handle bytes: epoch, groups start, groups end (big-endian).
fn encode_handle(epoch: EpochId, groups: &Range<u32>) -> [u8; 16] {
    let mut h = [0_u8; 16];
    h[..8].copy_from_slice(&epoch.0.to_be_bytes());
    h[8..12].copy_from_slice(&groups.start.to_be_bytes());
    h[12..].copy_from_slice(&groups.end.to_be_bytes());
    h
}

fn decode_handle(h: &[u8]) -> Option<(EpochId, Range<u32>)> {
    let epoch = u64::from_be_bytes(h.get(..8)?.try_into().ok()?);
    let start = u32::from_be_bytes(h.get(8..12)?.try_into().ok()?);
    let end = u32::from_be_bytes(h.get(12..16)?.try_into().ok()?);
    (h.len() == 16).then_some((EpochId(epoch), start..end))
}

/// Checks `s` on its own and returns its epoch.
fn check_snapshot(ns: &StateNamespace, s: &StateSnapshot) -> Result<EpochId> {
    let fail = |why: &str| {
        Err(internal(format!(
            "cannot restore state {ns:?} from snapshot: {why}"
        )))
    };
    if !s.checksum_ok() {
        return fail("checksum mismatch");
    }
    if &*s.backend != MEMORY_BACKEND {
        return fail(&format!(
            "backend `{}` is not `{MEMORY_BACKEND}`",
            s.backend
        ));
    }
    if s.format_version != MEMORY_FORMAT_VERSION {
        return fail(&format!(
            "format version {} is not {MEMORY_FORMAT_VERSION}",
            s.format_version
        ));
    }
    if &s.namespace != ns {
        return fail(&format!("snapshot namespace {:?}", s.namespace));
    }
    let Some((epoch, written)) = decode_handle(&s.handle) else {
        return fail("malformed handle");
    };
    if epoch != s.epoch {
        return fail(&format!(
            "epoch {} is not the {} the handle was written at",
            s.epoch.0, epoch.0
        ));
    }
    if written != s.groups {
        return fail(&format!(
            "key groups {:?} are not the {written:?} the handle was written for",
            s.groups
        ));
    }
    Ok(epoch)
}

impl StateBackend for MemoryBackend {
    fn open<'a>(
        &'a self,
        ns: &'a StateNamespace,
        _generation: u32,
        groups: Range<u32>,
        slots: &'a StateSlots,
        from: Option<Restore<'a>>,
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>>> {
        let opened = (|| {
            if groups.start > groups.end || groups.end > KEY_GROUPS {
                return Err(internal(format!("invalid key-group range {groups:?}")));
            }
            slots.check(ns)?;
            let snapshots = from.map_or(&[][..], |r| r.snapshots);
            let sources = snapshots
                .iter()
                .map(|s| Ok((check_snapshot(ns, s)?, s.groups.clone())))
                .collect::<Result<Vec<_>>>()?;
            let committed = from.map(|r| r.epoch);
            if let Some(epoch) = committed {
                check_sources(&groups, epoch, &sources)
                    .map_err(|why| internal(format!("cannot restore state {ns:?}: {why}")))?;
            }
            let mut store = lock(&self.store)?;
            let id = store.next_open;
            store.next_open += 1;
            let live = store.live.entry(ns.clone()).or_default();
            live.retain(|(_, g)| g.start >= groups.end || groups.start >= g.end);
            live.push((id, groups.clone()));
            let table = store.tables.entry(ns.clone()).or_default();
            // Forget what each source's range wrote after its snapshot (an attempt that never reached
            // the manifest), or everything when starting empty.
            table.retain(|k, versions| {
                if !in_groups(k, &groups) {
                    return true;
                }
                let source = sources.iter().find(|(_, g)| in_groups(k, g));
                versions.retain(|(e, _)| source.is_some_and(|(s, _)| e <= s));
                !versions.is_empty()
            });
            drop(store);
            let handle = MemoryHandle {
                store: Arc::clone(&self.store),
                id,
                ns: ns.clone(),
                groups,
                slots: slots.clone(),
                retire: !snapshots.is_empty(),
                committed,
                stored: None,
                flushed: Vec::new(),
                buffer: Vec::new(),
                buffered: 0,
                invalid: None,
            };
            Ok(Box::new(handle) as Box<dyn StateHandle>)
        })();
        future::ready(opened).boxed()
    }

    /// Checks the handle; the values live in this process and have no files.
    fn verify<'a>(
        &'a self,
        snapshot: &'a StateSnapshot,
        _depth: VerifyDepth,
    ) -> BoxFuture<'a, Result<(), VerifyError>> {
        let checked = check_snapshot(&snapshot.namespace, snapshot);
        future::ready(checked.map(|_| ()).map_err(|e| {
            if snapshot.checksum_ok() {
                VerifyError::Store(e)
            } else {
                VerifyError::Damaged {
                    file: format!("state snapshot of {:?}", snapshot.namespace),
                    cause: e.to_string(),
                }
            }
        }))
        .boxed()
    }

    /// Nothing to do: a restore already drops what its range wrote later, and nothing is durable.
    fn sweep<'a>(
        &'a self,
        _generation: u32,
        _retained: &'a [StateSnapshot],
    ) -> BoxFuture<'a, Result<SweepReport>> {
        future::ready(Ok(SweepReport::default())).boxed()
    }
}

#[derive(Debug)]
enum Op {
    Put(Bytes, Bytes),
    Delete(Bytes),
    DeleteRange(Bytes, Bytes),
}

impl Op {
    fn bytes(&self) -> usize {
        match self {
            Self::Put(a, b) | Self::DeleteRange(a, b) => a.len() + b.len(),
            Self::Delete(a) => a.len(),
        }
    }
}

/// One open `Memory` state.
#[derive(Debug)]
struct MemoryHandle {
    store: Store,
    /// This open, among the namespace's live handles.
    id: u64,
    ns: StateNamespace,
    groups: Range<u32>,
    slots: StateSlots,
    /// Whether the first commit still has the rows of the retired slots to delete.
    retire: bool,
    /// The last epoch `commit_epoch` was called for, or the restored checkpoint's (reads see no later one).
    committed: Option<EpochId>,
    /// The last snapshot this handle stored: an epoch without changes reports it again.
    stored: Option<StateSnapshot>,
    flushed: Vec<Op>,
    buffer: Vec<Op>,
    buffered: usize,
    /// The first write the handle refused; fails every later flush and commit (the buffered
    /// writes can no longer be committed, so a retry must not succeed).
    invalid: Option<InvalidWrite>,
}

/// The value of `versions` visible at `at`.
fn visible(versions: &Versions, at: EpochId) -> Option<&Bytes> {
    versions
        .iter()
        .rev()
        .find(|(e, _)| *e <= at)
        .and_then(|(_, v)| v.as_ref())
}

fn write(table: &mut Table, key: Bytes, epoch: EpochId, value: Option<Bytes>) {
    let versions = table.entry(key).or_default();
    match versions.last_mut() {
        Some((e, v)) if *e == epoch => *v = value,
        _ => versions.push((epoch, value)),
    }
}

/// Deletes what `table` holds in `[from, to)` of `groups`; returns whether there was anything.
fn delete_range(
    table: &mut Table,
    groups: &Range<u32>,
    from: &[u8],
    to: &[u8],
    epoch: EpochId,
) -> bool {
    if from >= to {
        return false;
    }
    let keys: Vec<Bytes> = table
        .range::<[u8], _>((Bound::Included(from), Bound::Excluded(to)))
        .filter(|(k, v)| in_groups(k, groups) && visible(v, epoch).is_some())
        .map(|(k, _)| k.clone())
        .collect();
    let any = !keys.is_empty();
    for k in keys {
        write(table, k, epoch, None);
    }
    any
}

impl MemoryHandle {
    /// The store, locked, once this handle is checked to be live.
    fn live_store(&self) -> Result<MutexGuard<'_, Shared>> {
        let store = lock(&self.store)?;
        let live = store
            .live
            .get(&self.ns)
            .is_some_and(|l| l.iter().any(|(id, _)| *id == self.id));
        if !live {
            return Err(internal(format!(
                "state {:?} key groups {:?}: a newer open of these key groups fenced this handle",
                self.ns, self.groups
            )));
        }
        Ok(store)
    }

    /// The epoch reads see: `at`, capped at the last commit; `None` before the first.
    fn read_epoch(&self, at: EpochId) -> Option<EpochId> {
        self.committed.map(|c| c.min(at))
    }

    fn check_key(&mut self, key: &[u8]) {
        if self.invalid.is_none() {
            self.invalid = InvalidWrite::check(key, &self.groups, &self.slots, &self.ns);
        }
    }

    fn check_range(&mut self, from: &[u8], to: &[u8]) {
        if self.invalid.is_none() {
            self.invalid = InvalidWrite::check_range(from, to, &self.groups, &self.slots, &self.ns);
        }
    }

    fn push(&mut self, op: Op) {
        self.buffered += op.bytes();
        self.buffer.push(op);
    }

    fn get_all(&self, keys: &[KeyRef<'_>], at: EpochId) -> Result<Vec<Option<Bytes>>> {
        if let Some(k) = keys.iter().find(|k| !in_groups(k.0, &self.groups)) {
            return Err(internal(format!(
                "state read of key {:?} outside key groups {:?}",
                k.0, self.groups
            )));
        }
        let store = self.live_store()?;
        let Some(at) = self.read_epoch(at) else {
            return Ok(vec![None; keys.len()]);
        };
        let table = store.tables.get(&self.ns);
        Ok(keys
            .iter()
            .map(|k| {
                table
                    .and_then(|t| t.get(k.0))
                    .and_then(|v| visible(v, at))
                    .cloned()
            })
            .collect())
    }

    fn scan_all(&self, from: &[u8], to: &[u8], at: EpochId) -> Result<Vec<(Bytes, Bytes)>> {
        let store = self.live_store()?;
        let Some(at) = self.read_epoch(at) else {
            return Ok(Vec::new());
        };
        if from >= to {
            return Ok(Vec::new());
        }
        let Some(table) = store.tables.get(&self.ns) else {
            return Ok(Vec::new());
        };
        Ok(table
            .range::<[u8], _>((Bound::Included(from), Bound::Excluded(to)))
            .filter(|(k, _)| in_groups(k, &self.groups))
            .filter_map(|(k, v)| visible(v, at).map(|v| (k.clone(), v.clone())))
            .collect())
    }

    fn commit(&mut self, epoch: EpochId) -> Result<StateSnapshot> {
        if let Some(why) = &self.invalid {
            return Err(why.to_error());
        }
        if self.committed.is_some_and(|c| epoch <= c) {
            return Err(internal(format!(
                "state commit of epoch {} after epoch {:?}",
                epoch.0, self.committed
            )));
        }
        let ops: Vec<Op> = self
            .flushed
            .drain(..)
            .chain(self.buffer.drain(..))
            .collect();
        self.buffered = 0;
        // A fenced handle fails here; its drained writes are never committed.
        let mut store = self.live_store()?;
        let table = store.tables.entry(self.ns.clone()).or_default();
        let mut changed = false;
        if self.retire {
            for (from, to) in self.slots.retired_ranges(self.groups.clone()) {
                changed |= delete_range(table, &self.groups, &from, &to, epoch);
            }
        }
        for op in ops {
            match op {
                Op::Put(k, v) => {
                    changed = true;
                    write(table, k, epoch, Some(v));
                }
                Op::Delete(k) => {
                    changed = true;
                    if table.contains_key(&k) {
                        write(table, k, epoch, None);
                    }
                }
                Op::DeleteRange(from, to) => {
                    changed |= delete_range(table, &self.groups, &from, &to, epoch);
                }
            }
        }
        drop(store);
        self.retire = false;
        self.committed = Some(epoch);
        if !changed && let Some(last) = &self.stored {
            return Ok(last.clone());
        }
        let snapshot = StateSnapshot::new(
            self.ns.clone(),
            self.groups.clone(),
            epoch,
            MEMORY_BACKEND,
            MEMORY_FORMAT_VERSION,
            &encode_handle(epoch, &self.groups),
        );
        self.stored = Some(snapshot.clone());
        Ok(snapshot)
    }
}

impl StateHandle for MemoryHandle {
    fn multi_get<'a>(
        &'a self,
        keys: &'a [KeyRef<'a>],
        at: EpochId,
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>>> {
        future::ready(self.get_all(keys, at)).boxed()
    }

    fn scan_range<'a>(
        &'a self,
        from: KeyRef<'a>,
        to: KeyRef<'a>,
        at: EpochId,
    ) -> BoxStream<'a, Result<(Bytes, Bytes)>> {
        match self.scan_all(from.0, to.0, at) {
            Ok(rows) => stream::iter(rows.into_iter().map(Ok)).boxed(),
            Err(e) => stream::once(future::ready(Err(e))).boxed(),
        }
    }

    fn put(&mut self, key: Bytes, value: Bytes) {
        self.check_key(&key);
        self.push(Op::Put(key, value));
    }

    fn delete(&mut self, key: Bytes) {
        self.check_key(&key);
        self.push(Op::Delete(key));
    }

    fn delete_range(&mut self, from: KeyRef<'_>, to: KeyRef<'_>) {
        self.check_range(from.0, to.0);
        self.push(Op::DeleteRange(
            Bytes::copy_from_slice(from.0),
            Bytes::copy_from_slice(to.0),
        ));
    }

    fn buffered_bytes(&self) -> usize {
        self.buffered
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        if let Some(why) = &self.invalid {
            return future::ready(Err(why.to_error())).boxed();
        }
        self.flushed.append(&mut self.buffer);
        self.buffered = 0;
        future::ready(Ok(())).boxed()
    }

    fn commit_epoch(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<StateSnapshot>> {
        future::ready(self.commit(epoch)).boxed()
    }

    /// Nothing to release: the store holds no checkpoints.
    fn release(&mut self, _through: EpochId) -> BoxFuture<'_, ()> {
        future::ready(()).boxed()
    }
}

impl Drop for MemoryHandle {
    fn drop(&mut self) {
        if let Ok(mut store) = self.store.lock()
            && let Some(live) = store.live.get_mut(&self.ns)
        {
            live.retain(|(id, _)| *id != self.id);
            if live.is_empty() {
                store.live.remove(&self.ns);
            }
        }
    }
}

#[cfg(test)]
mod tests;
