// SPDX-License-Identifier: Apache-2.0
//! An expiry index (S8 design D5): entries `(key group)(expiry, order-preserving)(rest)` -> empty
//! in a handle of its own, so the entries a bound passed are one scan per key group in expiry
//! order. The per-key index has `rest` = the escaped key; the per-entry TTL index has `rest` = the
//! row key's tail (key, `sort`, `seq`). The caller deletes an entry when it renews or evicts it.

use std::ops::Range;

use bytes::Bytes;
use krishiv_types::stream::EpochId;

use crate::backend::{Result, StateHandle};
use crate::key::{decode_ordered_i64, encode_window_key, window_bound};
use crate::snapshot::{KeyGroup, StateSnapshot};
use crate::wide::overlay::Overlay;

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
        Self {
            overlay: Overlay::new(handle),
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

    /// Up to `limit` entries with `expiry <= bound` (`i64::MAX` never expires), key group by key
    /// group, each in expiry order.
    ///
    /// # Errors
    /// The handle's read error.
    pub async fn expired(&self, bound: i64, limit: usize) -> Result<Vec<Expired>> {
        let mut out = Vec::new();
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
            let mut at = from;
            loop {
                let (chunk, next) = self.overlay.scan(&at, &to, 64 * 1024).await?;
                for (k, _) in chunk {
                    if out.len() >= limit {
                        return Ok(out);
                    }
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
        }
        Ok(out)
    }

    /// Commits the epoch.
    ///
    /// # Errors
    /// The handle's commit error.
    pub async fn commit_epoch(&mut self, epoch: EpochId) -> Result<StateSnapshot> {
        self.overlay.commit_epoch(epoch).await
    }
}
