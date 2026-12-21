// SPDX-License-Identifier: Apache-2.0
//! The writes of a join side since its last checkpoint (S13 D3), and reads of committed state seen through them.
//!
//! A state handle shows committed epochs only, and a join commits at checkpoint barriers only. Rows of the epochs in
//! between live here, so a probe finds them, and reach the handle in one go at the checkpoint.

use std::collections::BTreeMap;
use std::ops::Bound;

use bytes::Bytes;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::{self, BoxStream};
use krishiv_exec::Result;
use krishiv_state::StateHandle;
use krishiv_state::key::KeyRef;
use krishiv_types::stream::EpochId;

/// What one entry costs beyond its key and value: two `Bytes` and its share of a tree node.
const ENTRY_OVERHEAD: usize = 96;

/// Uncommitted writes of one namespace: a point is a put (`Some`) or a delete (`None`), and wins over a range delete
/// of its key, because a range delete drops the points it covers when it is made.
#[derive(Debug, Default)]
pub struct Overlay {
    points: BTreeMap<Bytes, Option<Bytes>>,
    /// Deleted ranges, start to end (exclusive), disjoint and not touching.
    ranges: BTreeMap<Bytes, Bytes>,
    held: usize,
}

/// Where a read looks, `from <= key < to`.
#[derive(Debug, Clone, Copy)]
pub struct Span<'a> {
    /// The first key.
    pub from: &'a [u8],
    /// The key after the last.
    pub to: &'a [u8],
    /// Committed entries below this key are evicted already and are not scanned for. It does not limit the overlay,
    /// which may hold an on-time row below it.
    pub committed_from: &'a [u8],
}

/// One slice of a read.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Chunk {
    /// Live entries in key order.
    pub entries: Vec<(Bytes, Bytes)>,
    /// The first live key left unread, or `None` when the span is done.
    pub next: Option<Bytes>,
}

fn cost(key: &Bytes, value: Option<&Bytes>) -> usize {
    ENTRY_OVERHEAD + key.len() + value.map_or(0, Bytes::len)
}

impl Overlay {
    /// What one write adds to [`held_bytes`](Self::held_bytes), at most.
    #[must_use]
    pub fn entry_bytes(key: &Bytes, value: &Bytes) -> usize {
        cost(key, Some(value))
    }

    /// The bytes held, to charge to the task's reservation.
    #[must_use]
    pub fn held_bytes(&self) -> usize {
        self.held
    }

    /// Whether nothing waits for the next checkpoint.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.points.is_empty() && self.ranges.is_empty()
    }

    /// Writes `value` at `key`.
    pub fn put(&mut self, key: Bytes, value: Bytes) {
        self.set(key, Some(value));
    }

    /// Deletes `key`, which may be committed.
    pub fn delete(&mut self, key: Bytes) {
        self.set(key, None);
    }

    /// Drops a write that was never committed, leaving no delete behind.
    pub fn forget(&mut self, key: &[u8]) {
        if let Some((key, value)) = self.points.remove_entry(key) {
            self.held -= cost(&key, value.as_ref());
        }
    }

    /// Deletes every key with `from <= key < to`. A later put in the range stands.
    pub fn delete_range(&mut self, from: Bytes, to: Bytes) {
        if from >= to {
            return;
        }
        let covered: Vec<Bytes> = self
            .points
            .range::<[u8], _>(span(&from, &to))
            .map(|(key, _)| key.clone())
            .collect();
        for key in covered {
            self.forget(&key);
        }
        let (mut start, mut end) = (from, to);
        // Ranges are disjoint, so those that meet the new one are the last ones starting at or before its end.
        while let Some((s, e)) = self
            .ranges
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(&end[..])))
            .next_back()
            .filter(|(_, e)| **e >= start)
            .map(|(s, e)| (s.clone(), e.clone()))
        {
            self.ranges.remove(&s);
            self.held -= cost(&s, Some(&e));
            start = start.min(s);
            end = end.max(e);
        }
        self.held += cost(&start, Some(&end));
        self.ranges.insert(start, end);
    }

    /// Hands every write to `state`, for the caller to commit, and is empty afterwards.
    pub fn drain_into(&mut self, state: &mut dyn StateHandle) {
        // Range deletes first: a point in a deleted range was written after it.
        for (from, to) in std::mem::take(&mut self.ranges) {
            state.delete_range(KeyRef(&from), KeyRef(&to));
        }
        for (key, value) in std::mem::take(&mut self.points) {
            match value {
                Some(value) => state.put(key, value),
                None => state.delete(key),
            }
        }
        self.held = 0;
    }

    /// The live entries of `at_span`: those committed at `at` with this overlay's writes on top.
    ///
    /// Returns at least one entry when there is one. Once the entries reach `budget` bytes the read stops before the
    /// next key that does not start with the last row's key, so a row is never parted from its marker.
    pub fn read<'a>(
        &'a self,
        state: &'a dyn StateHandle,
        at: EpochId,
        at_span: Span<'a>,
        budget: usize,
    ) -> BoxFuture<'a, Result<Chunk>> {
        let Span {
            from,
            to,
            committed_from,
        } = at_span;
        if from >= to {
            return Box::pin(async { Ok(Chunk::default()) });
        }
        // The scan starts here and not in the future: a handle is not `Sync`, so the future must not hold it.
        let start = from.max(committed_from);
        let mut committed: BoxStream<'a, Result<(Bytes, Bytes)>> = if start < to {
            state.scan_range(KeyRef(start), KeyRef(to), at)
        } else {
            stream::empty().boxed()
        };
        Box::pin(async move {
            let mut own = self.points.range::<[u8], _>(span(from, to)).peekable();
            let mut stored = committed.next().await.transpose()?;
            let mut chunk = Chunk::default();
            let mut read = 0;
            let mut row = Bytes::new();
            loop {
                let own_first = match (own.peek(), &stored) {
                    (None, None) => return Ok(chunk),
                    (Some(_), None) => true,
                    (None, Some(_)) => false,
                    (Some((mine, _)), Some((theirs, _))) => *mine <= theirs,
                };
                let entry = if own_first {
                    let point = own.next();
                    if let (Some((mine, _)), Some((theirs, _))) = (point, &stored)
                        && mine == theirs
                    {
                        stored = committed.next().await.transpose()?;
                    }
                    point.and_then(|(key, value)| Some((key.clone(), value.clone()?)))
                } else {
                    let entry = stored.take();
                    stored = committed.next().await.transpose()?;
                    entry.filter(|(key, _)| !self.range_deleted(key))
                };
                let Some((key, value)) = entry else { continue };
                if chunk.entries.is_empty() || !key.starts_with(&row) {
                    if read >= budget && !chunk.entries.is_empty() {
                        chunk.next = Some(key);
                        return Ok(chunk);
                    }
                    row = key.clone();
                }
                read += key.len() + value.len();
                chunk.entries.push((key, value));
            }
        })
    }

    fn set(&mut self, key: Bytes, value: Option<Bytes>) {
        self.forget(&key);
        self.held += cost(&key, value.as_ref());
        self.points.insert(key, value);
    }

    fn range_deleted(&self, key: &[u8]) -> bool {
        self.ranges
            .range::<[u8], _>((Bound::Unbounded, Bound::Included(key)))
            .next_back()
            .is_some_and(|(_, end)| &end[..] > key)
    }
}

fn span<'a>(from: &'a [u8], to: &'a [u8]) -> (Bound<&'a [u8]>, Bound<&'a [u8]>) {
    (Bound::Included(from), Bound::Excluded(to))
}

#[cfg(test)]
mod tests;
