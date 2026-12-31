// SPDX-License-Identifier: Apache-2.0
//! An expiry index (S8 design D5): entries `(key group)(expiry, order-preserving)(rest)` -> empty
//! in a handle of its own, so the entries a bound passed are one scan per key group in expiry
//! order. The per-key index has `rest` = the escaped key; the per-entry TTL index has `rest` = the
//! row key's tail (key, `sort`, `seq`). Taking expired entries removes them; the caller deletes an
//! entry it renews before that.

use std::ops::Range;

use bytes::Bytes;
use krishiv_types::stream::EpochId;

use crate::backend::{Result, StateHandle};
use crate::key::{decode_ordered_i64, encode_window_key, window_bound};
use crate::snapshot::{KeyGroup, StateSnapshot};
use crate::wide::overlay::Overlay;
use crate::wide::runs::OverlaySpill;

/// One entry of an [`ExpiryIndex`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Expired {
    /// Its key group.
    pub group: KeyGroup,
    /// Its expiry, µs.
    pub expiry: i64,
    /// What it names.
    pub rest: Bytes,
}

/// Entries ordered by expiry within each key group.
#[derive(Debug)]
pub struct ExpiryIndex {
    overlay: Overlay,
    groups: Range<u32>,
}

impl ExpiryIndex {
    /// An index over `handle`, which owns the key groups `groups`.
    #[must_use]
    pub fn new(handle: Box<dyn StateHandle>, groups: Range<u32>) -> Self {
        Self::with_spill(handle, groups, None)
    }

    /// [`ExpiryIndex::new`] whose [`flush`](Self::flush) spills the epoch's writes as `spill` says.
    #[must_use]
    pub fn with_spill(
        handle: Box<dyn StateHandle>,
        groups: Range<u32>,
        spill: Option<OverlaySpill>,
    ) -> Self {
        Self {
            overlay: Overlay::with_spill(handle, spill),
            groups,
        }
    }

    /// Adds `(group, expiry, rest)`.
    pub fn put(&mut self, group: KeyGroup, expiry: i64, rest: &[u8]) {
        self.overlay
            .put(encode_window_key(group, expiry, rest), Bytes::new());
    }

    /// Removes `(group, expiry, rest)`.
    pub fn delete(&mut self, group: KeyGroup, expiry: i64, rest: &[u8]) {
        self.overlay.delete(encode_window_key(group, expiry, rest));
    }

    /// Removes and returns up to `limit` entries with `expiry <= bound` (`i64::MAX` never
    /// expires), key group by key group, each in expiry order. They go with one range delete per
    /// key group, which later calls skip, so draining the index in steps reads each entry about
    /// once and not every earlier step's again. The deletes come after the last read: a failed
    /// call removes nothing.
    ///
    /// # Errors
    /// The handle's read error.
    pub async fn take_expired(&mut self, bound: i64, limit: usize) -> Result<Vec<Expired>> {
        let mut out = Vec::new();
        // Per key group: where its index starts, and the first and last entry taken.
        let mut ranges = Vec::new();
        let end = bound.min(i64::MAX - 1) + 1;
        for g in self.groups.clone() {
            if out.len() >= limit {
                break;
            }
            let Some(group) = KeyGroup::new(g) else {
                break;
            };
            let from = encode_window_key(group, i64::MIN, &[]);
            let to = window_bound(group, end);
            let mut at = from.clone();
            let mut taken: Option<(Bytes, Bytes)> = None;
            'group: loop {
                let (chunk, next) = self.overlay.scan(&at, &to, 64 * 1024).await?;
                for (k, _) in chunk {
                    if out.len() >= limit {
                        break 'group;
                    }
                    let first = taken.take().map_or_else(|| k.clone(), |(first, _)| first);
                    taken = Some((first, k.clone()));
                    let Some(e) = k.get(2..10) else {
                        continue;
                    };
                    let mut b = [0; 8];
                    b.copy_from_slice(e);
                    out.push(Expired {
                        group,
                        expiry: decode_ordered_i64(b),
                        rest: k.slice(10..),
                    });
                }
                match next {
                    Some(n) => at = n,
                    None => break,
                }
            }
            if let Some((first, last)) = taken {
                ranges.push((from, first, last));
            }
        }
        for (from, first, last) in ranges {
            // From the end of the range earlier calls deleted, so that the two become one; from
            // `first` when an entry was put back before that.
            let start = Bytes::copy_from_slice(self.overlay.skip_deleted(&from).min(&first));
            let mut end = last.to_vec();
            end.push(0);
            self.overlay.delete_range(&start, &end);
        }
        Ok(out)
    }

    /// Bytes held for reads of the epoch's own writes and buffered in the handle.
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        self.overlay.held_bytes() + self.overlay.buffered_bytes()
    }

    /// Flushes the handle's buffered writes and, with an [`OverlaySpill`], moves the epoch's
    /// writes to local disk.
    ///
    /// # Errors
    /// As [`Overlay::flush`].
    pub async fn flush(&mut self) -> Result<()> {
        self.overlay.flush().await
    }

    /// Commits the epoch.
    ///
    /// # Errors
    /// The handle's commit error.
    pub async fn commit_epoch(&mut self, epoch: EpochId) -> Result<StateSnapshot> {
        self.overlay.commit_epoch(epoch).await
    }

    /// As [`Overlay::release`].
    pub async fn release(&mut self, through: EpochId) {
        self.overlay.release(through).await;
    }
}
