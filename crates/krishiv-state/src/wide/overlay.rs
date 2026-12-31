// SPDX-License-Identifier: Apache-2.0
//! A handle that reads its own writes (S8 design D4). A [`StateHandle`] reads committed epochs
//! only, and an `EpochOnly` barrier commits nothing, so a wide-key operator that reads a key's rows
//! after writing them in the same epoch must see its own puts, deletes and range deletes. The
//! overlay keeps them until `commit_epoch` and merges them over the committed reads (the latest
//! commit, `EpochId(u64::MAX)`). Every write also goes to the handle at once.
//!
//! With an [`OverlaySpill`] a flush moves the held writes to sorted runs on local disk once there
//! are enough of them (`runs`), so an epoch may write more than memory holds. Reads take
//! the writes in memory first, then the runs from the newest to the oldest, then the epoch's range
//! deletes, then committed state.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound;
use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt as _;
use krishiv_types::stream::EpochId;

use super::ranges::RangeSet;
use super::runs::{Entry, OverlaySpill, Runs};
use crate::backend::{Result, StateHandle};
use crate::key::KeyRef;
use crate::snapshot::StateSnapshot;

/// Reads at the latest committed epoch.
const LATEST: EpochId = EpochId(u64::MAX);

/// A [`StateHandle`] with the epoch's own writes readable.
pub struct Overlay {
    inner: Box<dyn StateHandle>,
    /// Puts (`Some`) and deletes (`None`) since the last commit, the newest per key, that no run
    /// has. Shared only with a spill in progress.
    points: Arc<BTreeMap<Bytes, Option<Bytes>>>,
    /// Bytes of `points` (keys and values).
    points_held: usize,
    /// Range deletes since the last commit.
    ranges: RangeSet,
    /// The writes since the last commit that left memory; `None`: they never do.
    runs: Option<Runs>,
}

impl std::fmt::Debug for Overlay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Overlay")
            .field("points", &self.points.len())
            .field("ranges", &self.ranges.len())
            .field("runs", &self.runs.as_ref().map_or(0, Runs::len))
            .field("held", &self.held_bytes())
            .finish_non_exhaustive()
    }
}

/// One chunk of a scan: the entries and where the next chunk starts (`None`: the range is done).
pub type Chunk = (Vec<(Bytes, Bytes)>, Option<Bytes>);

impl Overlay {
    /// An overlay over `inner`.
    #[must_use]
    pub fn new(inner: Box<dyn StateHandle>) -> Self {
        Self {
            inner,
            points: Arc::default(),
            points_held: 0,
            ranges: RangeSet::default(),
            runs: None,
        }
    }

    /// An overlay over `inner` that spills as `spill` says, if there is one.
    #[must_use]
    pub fn with_spill(inner: Box<dyn StateHandle>, spill: Option<OverlaySpill>) -> Self {
        Self {
            runs: spill.map(Runs::new),
            ..Self::new(inner)
        }
    }

    /// Bytes the overlay holds in memory for reads of the epoch's own writes: the writes
    /// themselves, or the index of the runs they are in.
    #[must_use]
    pub fn held_bytes(&self) -> usize {
        self.points_held + self.ranges.held() + self.runs.as_ref().map_or(0, Runs::held)
    }

    /// How many spill runs the epoch's writes are in now.
    #[must_use]
    pub fn spill_runs(&self) -> usize {
        self.runs.as_ref().map_or(0, Runs::len)
    }

    /// Buffered bytes of the handle ([`StateHandle::buffered_bytes`]).
    #[must_use]
    pub fn buffered_bytes(&self) -> usize {
        self.inner.buffered_bytes()
    }

    /// A put: visible to this overlay's reads now, to the handle's at commit.
    pub fn put(&mut self, key: Bytes, value: Bytes) {
        self.inner.put(key.clone(), value.clone());
        self.set_point(key, Some(value));
    }

    /// A delete.
    pub fn delete(&mut self, key: Bytes) {
        self.inner.delete(key.clone());
        self.set_point(key, None);
    }

    /// Keeps the newest write of `key`; what it replaces no longer counts, its key included.
    fn set_point(&mut self, key: Bytes, value: Option<Bytes>) {
        let key_len = key.len();
        self.points_held += key_len + value.as_ref().map_or(0, Bytes::len);
        if let Some(old) = Arc::make_mut(&mut self.points).insert(key, value) {
            self.points_held -= key_len + old.map_or(0, |v| v.len());
        }
    }

    /// Deletes every key in `[from, to)`: one range delete on the handle.
    pub fn delete_range(&mut self, from: &[u8], to: &[u8]) {
        if from >= to {
            return;
        }
        self.inner.delete_range(KeyRef(from), KeyRef(to));
        let gone: Vec<Bytes> = self
            .points
            .range::<[u8], _>((Bound::Included(from), Bound::Excluded(to)))
            .map(|(k, _)| k.clone())
            .collect();
        if !gone.is_empty() {
            let points = Arc::make_mut(&mut self.points);
            for k in gone {
                if let Some(v) = points.remove(&k) {
                    self.points_held -= k.len() + v.map_or(0, |v| v.len());
                }
            }
        }
        if let Some(runs) = &mut self.runs {
            runs.delete_range(from, to);
        }
        self.ranges.insert(from, to);
    }

    /// The first key at or after `key` that no range delete of this epoch covers.
    #[must_use]
    pub fn skip_deleted<'a>(&'a self, key: &'a [u8]) -> &'a [u8] {
        self.ranges.end_of(key).unwrap_or(key)
    }

    /// The value of `key`: the epoch's own writes over the latest commit.
    ///
    /// # Errors
    /// The handle's read error.
    pub async fn get(&self, key: &[u8]) -> Result<Option<Bytes>> {
        let mut v = self.multi_get(&[key]).await?;
        Ok(v.pop().flatten())
    }

    /// The values of `keys` (sorted), as [`Overlay::get`].
    ///
    /// # Errors
    /// The handle's read error.
    pub async fn multi_get(&self, keys: &[&[u8]]) -> Result<Vec<Option<Bytes>>> {
        let mut out: Vec<Option<Option<Bytes>>> =
            keys.iter().map(|k| self.points.get(*k).cloned()).collect();
        if let Some(runs) = self.runs.as_ref().filter(|r| !r.is_empty()) {
            let ask: Vec<Bytes> = keys
                .iter()
                .zip(&out)
                .filter(|(_, known)| known.is_none())
                .map(|(k, _)| Bytes::copy_from_slice(k))
                .collect();
            if !ask.is_empty() {
                let mut got = runs.get(ask).await?.into_iter();
                for slot in out.iter_mut().filter(|s| s.is_none()) {
                    *slot = got.next().flatten();
                }
            }
        }
        for (k, slot) in keys.iter().zip(&mut out) {
            if slot.is_none() && self.ranges.end_of(k).is_some() {
                *slot = Some(None);
            }
        }
        let ask: Vec<KeyRef<'_>> = keys
            .iter()
            .zip(&out)
            .filter(|(_, known)| known.is_none())
            .map(|(k, _)| KeyRef(k))
            .collect();
        if !ask.is_empty() {
            let mut got = self.inner.multi_get(&ask, LATEST).await?.into_iter();
            for slot in &mut out {
                if slot.is_none() {
                    *slot = Some(got.next().flatten());
                }
            }
        }
        Ok(out.into_iter().map(Option::flatten).collect())
    }

    /// The entries with `from <= key < to`, in key order, up to about `budget` bytes (at least
    /// one entry), and the key the next chunk starts at. Committed entries in a range this epoch
    /// deleted are skipped, not read: scans after an eviction would else read it all again.
    ///
    /// # Errors
    /// The handle's read error.
    pub async fn scan(&self, from: &[u8], to: &[u8], budget: usize) -> Result<Chunk> {
        let mut out = Vec::new();
        if from >= to {
            return Ok((out, None));
        }
        let mut used = 0;
        let mut mine = self
            .points
            .range::<[u8], _>((Bound::Included(from), Bound::Excluded(to)))
            .peekable();
        let mut spilled = Spilled::new(self.runs.as_ref(), from, to, budget);
        let mut next_spilled = spilled.next().await?;
        let start = self.skip_deleted(from).min(to);
        let mut committed = self.inner.scan_range(KeyRef(start), KeyRef(to), LATEST);
        let mut next_committed = committed.next().await.transpose()?;
        loop {
            // The smallest key; on equal keys memory wins over the runs, they over committed state.
            let mine_key = mine.peek().map(|(k, _)| (*k).clone());
            let spilled_key = next_spilled.as_ref().map(|(k, _)| k.clone());
            let own = match (mine_key, spilled_key) {
                (Some(m), Some(s)) => Some((m <= s, m.min(s))),
                (Some(m), None) => Some((true, m)),
                (None, Some(s)) => Some((false, s)),
                (None, None) => None,
            };
            let own = own.filter(|(_, k)| next_committed.as_ref().is_none_or(|(ck, _)| k <= ck));
            let entry = if let Some((in_memory, key)) = own {
                let mut value = None;
                if next_spilled.as_ref().is_some_and(|(k, _)| *k == key) {
                    value = next_spilled.take().and_then(|(_, v)| v);
                    next_spilled = spilled.next().await?;
                }
                if in_memory {
                    value = mine.next().and_then(|(_, v)| v.clone());
                }
                if next_committed.as_ref().is_some_and(|(ck, _)| *ck == key) {
                    next_committed = committed.next().await.transpose()?;
                }
                value.map(|v| (key, v))
            } else {
                let Some((k, v)) = next_committed.take() else {
                    return Ok((out, None));
                };
                if let Some(end) = self.ranges.end_of(&k) {
                    let start = end.min(to);
                    committed = self.inner.scan_range(KeyRef(start), KeyRef(to), LATEST);
                    next_committed = committed.next().await.transpose()?;
                    None
                } else {
                    next_committed = committed.next().await.transpose()?;
                    Some((k, v))
                }
            };
            if let Some((k, v)) = entry {
                if used >= budget && !out.is_empty() {
                    return Ok((out, Some(k)));
                }
                used += k.len() + v.len();
                out.push((k, v));
            }
        }
    }

    /// Flushes the handle ([`StateHandle::flush`]), and moves the held writes to a spill run when
    /// the overlay spills and they reach its run size. Without a spill the overlay keeps them.
    ///
    /// # Errors
    /// The spill's error (the writes stay in memory, and the call can be repeated), or the
    /// handle's flush error.
    pub async fn flush(&mut self) -> Result<()> {
        if let Some(runs) = &mut self.runs
            && runs.wants(self.points_held)
        {
            runs.push(Arc::clone(&self.points)).await?;
            self.points = Arc::default();
            self.points_held = 0;
            runs.compact().await?;
        }
        self.inner.flush().await
    }

    /// Commits the epoch; the overlay empties, since the handle now reads the writes itself.
    ///
    /// # Errors
    /// The handle's commit error (the overlay keeps its entries).
    pub async fn commit_epoch(&mut self, epoch: EpochId) -> Result<StateSnapshot> {
        let snapshot = self.inner.commit_epoch(epoch).await?;
        self.points = Arc::default();
        self.points_held = 0;
        self.ranges.clear();
        if let Some(runs) = &mut self.runs {
            runs.clear();
        }
        Ok(snapshot)
    }

    /// Lets go of the handle's snapshots of epochs up to `through` ([`StateHandle::release`]).
    pub async fn release(&mut self, through: EpochId) {
        self.inner.release(through).await;
    }
}

/// The runs' part of a scan, read chunk by chunk.
struct Spilled<'a> {
    runs: Option<&'a Runs>,
    chunk: VecDeque<Entry>,
    /// Where the next chunk starts; `None`: there is none.
    from: Option<Bytes>,
    to: Bytes,
    budget: usize,
}

impl<'a> Spilled<'a> {
    fn new(runs: Option<&'a Runs>, from: &[u8], to: &[u8], budget: usize) -> Self {
        let runs = runs.filter(|r| !r.is_empty());
        Self {
            from: runs.map(|_| Bytes::copy_from_slice(from)),
            to: runs.map_or_else(Bytes::new, |_| Bytes::copy_from_slice(to)),
            runs,
            chunk: VecDeque::new(),
            budget,
        }
    }

    async fn next(&mut self) -> Result<Option<Entry>> {
        while self.chunk.is_empty() {
            let (Some(runs), Some(from)) = (self.runs, self.from.clone()) else {
                return Ok(None);
            };
            let (chunk, next) = runs.scan(from, self.to.clone(), self.budget).await?;
            self.chunk = chunk.into();
            self.from = next;
        }
        Ok(self.chunk.pop_front())
    }
}
