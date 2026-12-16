// SPDX-License-Identifier: Apache-2.0
//! The `Memory` state backend (S0 §4): versioned entries in process memory, for S1 tests and
//! krishiv-sim. Every committed write is kept with its epoch, so a read at an epoch, and a restore
//! from an older snapshot, see the state as that epoch left it. A snapshot's handle bytes name the
//! epoch and the key groups; they mean something only to the backend instance that wrote them.
//! Old versions are never reclaimed (retention, S0 §5.5, is the durable backends').

use std::collections::{BTreeMap, HashMap};
use std::ops::{Bound, Range};
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::Bytes;
use futures::future::{self, BoxFuture, FutureExt as _};
use futures::stream::{self, BoxStream, StreamExt as _};
use krishiv_common::error::{KrishivError, KrishivStateKeyTooLarge};
use krishiv_kernels::hash::routing::KEY_GROUPS;
use krishiv_types::stream::EpochId;

use crate::backend::{Result, StateBackend, StateHandle, internal};
use crate::key::{KeyRef, MAX_KEY_BYTES, key_group_of};
use crate::snapshot::{StateNamespace, StateSnapshot};

/// The backend name a `Memory` snapshot carries.
pub const MEMORY_BACKEND: &str = "memory";

/// The format version of a `Memory` snapshot's handle bytes.
pub const MEMORY_FORMAT_VERSION: u16 = 1;

/// A key's versions, oldest first; `None` is a delete.
type Versions = Vec<(EpochId, Option<Bytes>)>;
type Table = BTreeMap<Bytes, Versions>;
type Store = Arc<Mutex<HashMap<StateNamespace, Table>>>;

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

fn lock(store: &Store) -> Result<MutexGuard<'_, HashMap<StateNamespace, Table>>> {
    store
        .lock()
        .map_err(|_| internal("memory state store lock poisoned".to_owned()))
}

fn in_groups(key: &[u8], groups: &Range<u32>) -> bool {
    key_group_of(key).is_some_and(|g| groups.contains(&u32::from(g.get())))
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

/// Checks `from` and returns its epoch.
fn check_snapshot(ns: &StateNamespace, groups: &Range<u32>, s: &StateSnapshot) -> Result<EpochId> {
    let fail = |why: &str| {
        Err(internal(format!(
            "cannot restore state {ns:?} from snapshot: {why}"
        )))
    };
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
    if !s.checksum_ok() {
        return fail("checksum mismatch");
    }
    if &s.namespace != ns {
        return fail(&format!("snapshot namespace {:?}", s.namespace));
    }
    let Some((epoch, written)) = decode_handle(&s.handle) else {
        return fail("malformed handle");
    };
    if written != s.groups || groups.start < s.groups.start || groups.end > s.groups.end {
        return fail(&format!(
            "key groups {groups:?} not within the snapshot's {:?}",
            s.groups
        ));
    }
    Ok(epoch)
}

impl StateBackend for MemoryBackend {
    fn open<'a>(
        &'a self,
        ns: &'a StateNamespace,
        groups: Range<u32>,
        from: Option<&'a StateSnapshot>,
    ) -> BoxFuture<'a, Result<Box<dyn StateHandle>>> {
        let opened = (|| {
            if groups.start > groups.end || groups.end > KEY_GROUPS {
                return Err(internal(format!("invalid key-group range {groups:?}")));
            }
            let committed = from.map(|s| check_snapshot(ns, &groups, s)).transpose()?;
            let mut store = lock(&self.store)?;
            let table = store.entry(ns.clone()).or_default();
            // Forget what this range wrote after the snapshot (an attempt that never reached the
            // manifest), or everything when starting empty.
            table.retain(|k, versions| {
                if !in_groups(k, &groups) {
                    return true;
                }
                versions.retain(|(e, _)| committed.is_some_and(|c| *e <= c));
                !versions.is_empty()
            });
            drop(store);
            Ok(Box::new(MemoryHandle {
                store: Arc::clone(&self.store),
                ns: ns.clone(),
                groups,
                committed,
                flushed: Vec::new(),
                buffer: Vec::new(),
                buffered: 0,
                invalid: None,
            }) as Box<dyn StateHandle>)
        })();
        future::ready(opened).boxed()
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
    ns: StateNamespace,
    groups: Range<u32>,
    /// The last committed epoch (reads see no later one).
    committed: Option<EpochId>,
    flushed: Vec<Op>,
    buffer: Vec<Op>,
    buffered: usize,
    /// The first write the handle refused; fails every later flush and commit (the buffered
    /// writes can no longer be committed, so a retry must not succeed).
    invalid: Option<InvalidWrite>,
}

/// Why a handle refused a write. `put` and `delete` cannot fail (S0 §4), so the refusal is kept
/// and returned by every later `flush` and `commit_epoch`.
#[derive(Debug, Clone)]
enum InvalidWrite {
    /// A key outside the handle's key groups: an engine bug.
    OutsideGroups(String),
    /// A key longer than [`MAX_KEY_BYTES`]: the query's key values are too long.
    KeyTooLarge { key_bytes: usize, namespace: String },
}

impl InvalidWrite {
    fn to_error(&self) -> KrishivError {
        match self {
            Self::OutsideGroups(why) => internal(why.clone()),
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

impl MemoryHandle {
    /// The epoch reads see: `at`, capped at the last commit; `None` before the first.
    fn read_epoch(&self, at: EpochId) -> Option<EpochId> {
        self.committed.map(|c| c.min(at))
    }

    fn check_key(&mut self, key: &[u8]) {
        if self.invalid.is_some() {
            return;
        }
        if key.len() > MAX_KEY_BYTES {
            self.invalid = Some(InvalidWrite::KeyTooLarge {
                key_bytes: key.len(),
                namespace: format!("{:?}", self.ns),
            });
        } else if !in_groups(key, &self.groups) {
            self.invalid = Some(InvalidWrite::OutsideGroups(format!(
                "state write of a key outside key groups {:?} of {:?}",
                self.groups, self.ns
            )));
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
        let Some(at) = self.read_epoch(at) else {
            return Ok(vec![None; keys.len()]);
        };
        let store = lock(&self.store)?;
        let table = store.get(&self.ns);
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
        let Some(at) = self.read_epoch(at) else {
            return Ok(Vec::new());
        };
        if from >= to {
            return Ok(Vec::new());
        }
        let store = lock(&self.store)?;
        let Some(table) = store.get(&self.ns) else {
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
        let mut store = lock(&self.store)?;
        let table = store.entry(self.ns.clone()).or_default();
        for op in ops {
            match op {
                Op::Put(k, v) => write(table, k, epoch, Some(v)),
                Op::Delete(k) => {
                    if table.contains_key(&k) {
                        write(table, k, epoch, None);
                    }
                }
                Op::DeleteRange(from, to) => {
                    if from >= to {
                        continue;
                    }
                    let keys: Vec<Bytes> = table
                        .range::<[u8], _>((Bound::Included(&from[..]), Bound::Excluded(&to[..])))
                        .filter(|(k, v)| in_groups(k, &self.groups) && visible(v, epoch).is_some())
                        .map(|(k, _)| k.clone())
                        .collect();
                    for k in keys {
                        write(table, k, epoch, None);
                    }
                }
            }
        }
        drop(store);
        self.committed = Some(epoch);
        Ok(StateSnapshot::new(
            self.ns.clone(),
            self.groups.clone(),
            MEMORY_BACKEND,
            MEMORY_FORMAT_VERSION,
            &encode_handle(epoch, &self.groups),
        ))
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
}

#[cfg(test)]
mod tests;
