// SPDX-License-Identifier: Apache-2.0
//! An expiry index (S8 design D5): entries `(key group)(slot)(expiry, order-preserving)(rest)` ->
//! empty in a slot of its own, so the entries a bound passed are one scan per key group in expiry
//! order. The per-key index has `rest` = the escaped key; the per-entry TTL index has `rest` = the
//! row key's tail (key, `sort`, `seq`). Taking expired entries removes them; the caller deletes an
//! entry it renews before that.

use std::ops::Range;

use bytes::Bytes;

use crate::backend::{Result, StateHandle};
use crate::key::{KEY_HEAD_BYTES, StateSlot, decode_ordered_i64, encode_window_key, window_bound};
use crate::snapshot::KeyGroup;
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

/// Where an entry's `rest` starts.
const REST: usize = KEY_HEAD_BYTES + 8;

/// Entries ordered by expiry within each key group.
#[derive(Debug)]
pub struct ExpiryIndex {
    overlay: Overlay,
    slot: StateSlot,
    groups: Range<u32>,
}

impl ExpiryIndex {
    /// The index in `slot` of a handle that owns the key groups `groups`.
    #[must_use]
    pub fn new(slot: StateSlot, groups: Range<u32>) -> Self {
        Self::with_spill(slot, groups, None)
    }

    /// [`ExpiryIndex::new`] whose [`spill`](Self::spill) spills the epoch's writes as `spill` says.
    #[must_use]
    pub fn with_spill(slot: StateSlot, groups: Range<u32>, spill: Option<OverlaySpill>) -> Self {
        Self {
            overlay: Overlay::with_spill(spill),
            slot,
            groups,
        }
    }

    /// Adds `(group, expiry, rest)`.
    pub fn put(&mut self, handle: &mut dyn StateHandle, group: KeyGroup, expiry: i64, rest: &[u8]) {
        self.overlay.put(
            handle,
            encode_window_key(group, self.slot, expiry, rest),
            Bytes::new(),
        );
    }

    /// Removes `(group, expiry, rest)`.
    pub fn delete(
        &mut self,
        handle: &mut dyn StateHandle,
        group: KeyGroup,
        expiry: i64,
        rest: &[u8],
    ) {
        self.overlay
            .delete(handle, encode_window_key(group, self.slot, expiry, rest));
    }

    /// Removes and returns up to `limit` entries with `expiry <= bound` (`i64::MAX` never
    /// expires), key group by key group, each in expiry order. They go with one range delete per
    /// key group, which later calls skip, so draining the index in steps reads each entry about
    /// once and not every earlier step's again. The deletes come after the last read: a failed
    /// call removes nothing.
    ///
    /// # Errors
    /// The handle's read error.
    pub async fn take_expired(
        &mut self,
        handle: &mut dyn StateHandle,
        bound: i64,
        limit: usize,
    ) -> Result<Vec<Expired>> {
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
            let from = encode_window_key(group, self.slot, i64::MIN, &[]);
            let to = window_bound(group, self.slot, end);
            let mut at = from.clone();
            let mut taken: Option<(Bytes, Bytes)> = None;
            'group: loop {
                let (chunk, next) = self.overlay.scan(handle, &at, &to, 64 * 1024).await?;
                for (k, _) in chunk {
                    if out.len() >= limit {
                        break 'group;
                    }
                    let first = taken.take().map_or_else(|| k.clone(), |(first, _)| first);
                    taken = Some((first, k.clone()));
                    let Some(e) = k.get(KEY_HEAD_BYTES..REST) else {
                        continue;
                    };
                    let mut b = [0; 8];
                    b.copy_from_slice(e);
                    out.push(Expired {
                        group,
                        expiry: decode_ordered_i64(b),
                        rest: k.slice(REST..),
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
            self.overlay.delete_range(handle, &start, &end);
        }
        Ok(out)
    }

    /// Bytes held for reads of the epoch's own writes (the handle counts its own buffer).
    #[must_use]
    pub fn memory_bytes(&self) -> usize {
        self.overlay.held_bytes()
    }

    /// Moves the epoch's writes to local disk, with an [`OverlaySpill`].
    ///
    /// # Errors
    /// As [`Overlay::spill`].
    pub async fn spill(&mut self) -> Result<()> {
        self.overlay.spill().await
    }

    /// The handle committed the epoch ([`Overlay::committed`]).
    pub fn committed(&mut self) {
        self.overlay.committed();
    }
}
