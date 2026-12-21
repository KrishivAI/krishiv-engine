// SPDX-License-Identifier: Apache-2.0
//! A handle that reads its own writes (S8 design D4). A [`StateHandle`] reads committed epochs
//! only, and an `EpochOnly` barrier commits nothing, so a wide-key operator that reads a key's rows
//! after writing them in the same epoch must see its own puts, deletes and range deletes. The
//! overlay keeps them until `commit_epoch` and merges them over the committed reads (the latest
//! commit, `EpochId(u64::MAX)`). Every write also goes to the handle at once.

use std::collections::BTreeMap;
use std::ops::Bound;

use bytes::Bytes;
use futures::StreamExt as _;
use krishiv_types::stream::EpochId;

use crate::backend::{Result, StateHandle};
use crate::key::KeyRef;
use crate::snapshot::StateSnapshot;

/// Reads at the latest committed epoch.
const LATEST: EpochId = EpochId(u64::MAX);

/// A [`StateHandle`] with the epoch's own writes readable.
pub struct Overlay {
    inner: Box<dyn StateHandle>,
    /// Puts (`Some`) and deletes (`None`) since the last commit, the newest per key.
    points: BTreeMap<Bytes, Option<Bytes>>,
    /// Range deletes since the last commit, merged: disjoint `from -> to` (`to` exclusive).
    ranges: BTreeMap<Bytes, Bytes>,
    /// Bytes the overlay holds (keys and values).
    held: usize,
}

impl std::fmt::Debug for Overlay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Overlay")
            .field("points", &self.points.len())
            .field("ranges", &self.ranges.len())
            .field("held", &self.held)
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
            points: BTreeMap::new(),
            ranges: BTreeMap::new(),
            held: 0,
        }
    }

    /// Bytes the overlay holds for reads of the epoch's own writes.
    #[must_use]
    pub fn held_bytes(&self) -> usize {
        self.held
    }

    /// Buffered bytes of the handle ([`StateHandle::buffered_bytes`]).
    #[must_use]
    pub fn buffered_bytes(&self) -> usize {
        self.inner.buffered_bytes()
    }

    /// A put: visible to this overlay's reads now, to the handle's at commit.
    pub fn put(&mut self, key: Bytes, value: Bytes) {
        self.inner.put(key.clone(), value.clone());
        self.held += key.len() + value.len();
        if let Some(Some(old)) = self.points.insert(key, Some(value)) {
            self.held -= old.len();
        }
    }

    /// A delete.
    pub fn delete(&mut self, key: Bytes) {
        self.inner.delete(key.clone());
        self.held += key.len();
        if let Some(Some(old)) = self.points.insert(key, None) {
            self.held -= old.len();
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
        for k in gone {
            if let Some(v) = self.points.remove(&k) {
                self.held -= k.len() + v.map_or(0, |v| v.len());
            }
        }
        // Merge with every range it touches.
        let mut lo = Bytes::copy_from_slice(from);
        let mut hi = Bytes::copy_from_slice(to);
        let touching: Vec<Bytes> = self
            .ranges
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(to)))
            .rev()
            .take_while(|(_, end)| end.as_ref() >= from)
            .map(|(start, _)| start.clone())
            .collect();
        for start in touching {
            if let Some(end) = self.ranges.remove(&start) {
                self.held -= start.len() + end.len();
                lo = lo.min(start);
                hi = hi.max(end);
            }
        }
        self.held += lo.len() + hi.len();
        self.ranges.insert(lo, hi);
    }

    /// The end of the deleted range `key` is in.
    fn deleted_until(&self, key: &[u8]) -> Option<&[u8]> {
        self.ranges
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
            .next_back()
            .map(|(_, end)| end.as_ref())
            .filter(|end| key < *end)
    }

    /// The first key at or after `key` that no range delete of this epoch covers.
    #[must_use]
    pub fn skip_deleted<'a>(&'a self, key: &'a [u8]) -> &'a [u8] {
        self.deleted_until(key).unwrap_or(key)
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
        let mut out: Vec<Option<Option<Bytes>>> = keys
            .iter()
            .map(|k| match self.points.get(*k) {
                Some(v) => Some(v.clone()),
                None if self.deleted_until(k).is_some() => Some(None),
                None => None,
            })
            .collect();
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
        let start = self.skip_deleted(from).min(to);
        let mut committed = self.inner.scan_range(KeyRef(start), KeyRef(to), LATEST);
        let mut next_committed = committed.next().await.transpose()?;
        loop {
            let take_mine = match (mine.peek(), &next_committed) {
                (None, None) => return Ok((out, None)),
                (Some(_), None) => true,
                (None, Some(_)) => false,
                (Some((mk, _)), Some((ck, _))) => mk.as_ref() <= ck.as_ref(),
            };
            let entry = if take_mine {
                let Some((k, v)) = mine.next() else {
                    return Ok((out, None));
                };
                if next_committed.as_ref().is_some_and(|(ck, _)| ck == k) {
                    next_committed = committed.next().await.transpose()?;
                }
                v.as_ref().map(|v| (k.clone(), v.clone()))
            } else {
                let Some((k, v)) = next_committed.take() else {
                    return Ok((out, None));
                };
                if let Some(end) = self.deleted_until(&k) {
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

    /// Every entry with `from <= key < to`.
    ///
    /// # Errors
    /// The handle's read error.
    pub async fn scan_all(&self, from: &[u8], to: &[u8]) -> Result<Vec<(Bytes, Bytes)>> {
        Ok(self.scan(from, to, usize::MAX).await?.0)
    }

    /// Flushes the handle ([`StateHandle::flush`]); the overlay keeps its entries.
    ///
    /// # Errors
    /// The handle's flush error.
    pub async fn flush(&mut self) -> Result<()> {
        self.inner.flush().await
    }

    /// Commits the epoch; the overlay empties, since the handle now reads the writes itself.
    ///
    /// # Errors
    /// The handle's commit error (the overlay keeps its entries).
    pub async fn commit_epoch(&mut self, epoch: EpochId) -> Result<StateSnapshot> {
        let snapshot = self.inner.commit_epoch(epoch).await?;
        self.points.clear();
        self.ranges.clear();
        self.held = 0;
        Ok(snapshot)
    }
}
