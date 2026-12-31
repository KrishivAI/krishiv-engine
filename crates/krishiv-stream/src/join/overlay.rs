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
/// What a state handle may buffer before an operator has it write the buffer out.
const BUFFERED_BYTES: usize = 1 << 20;

/// Has `state` write its buffered writes out once they pass 1 MiB. A handle cannot refuse a write, so whoever hands it
/// many calls this after each of them; the writes stay invisible until the commit.
///
/// # Errors
/// What [`StateHandle::flush`] returns.
pub async fn flush_when_full(state: &mut dyn StateHandle) -> Result<()> {
    if state.buffered_bytes() >= BUFFERED_BYTES {
        state.flush().await?;
    }
    Ok(())
}

/// Uncommitted writes of one namespace: a put (`Some`) or a delete (`None`) by key.
#[derive(Debug, Default)]
pub struct Overlay {
    points: BTreeMap<Bytes, Option<Bytes>>,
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
    /// Live entries in key order. None, with more to read, when the slice met only deleted ones.
    pub entries: Vec<(Bytes, Bytes)>,
    /// The first key left unread, live or not, or `None` when the span is done.
    pub next: Option<Bytes>,
    /// The bytes of the keys and values read, those of deletes and of the committed entries they hide too.
    pub read: usize,
}

fn cost(key: &Bytes, value: Option<&Bytes>) -> usize {
    ENTRY_OVERHEAD + key.len() + value.map_or(0, Bytes::len)
}

impl Overlay {
    /// What one write adds to [`held_bytes`](Self::held_bytes), less what [`replaced_bytes`](Self::replaced_bytes)
    /// says; a delete costs as much as a write of no value.
    #[must_use]
    pub fn entry_bytes(key: &Bytes, value: &Bytes) -> usize {
        cost(key, Some(value))
    }

    /// What a write at `key` frees: the bytes of the write it replaces.
    #[must_use]
    pub fn replaced_bytes(&self, key: &Bytes) -> usize {
        self.points
            .get(key)
            .map_or(0, |value| cost(key, value.as_ref()))
    }

    /// The bytes held, to charge to the task's reservation.
    #[must_use]
    pub fn held_bytes(&self) -> usize {
        self.held
    }

    /// Whether nothing waits for the next checkpoint.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.points.is_empty()
    }

    /// Writes `value` at `key`.
    pub fn put(&mut self, key: Bytes, value: Bytes) {
        self.set(key, Some(value));
    }

    /// Deletes `key`, which may be committed.
    pub fn delete(&mut self, key: Bytes) {
        self.set(key, None);
    }

    /// The keys with a write waiting.
    #[cfg(test)]
    pub fn keys(&self) -> impl Iterator<Item = &Bytes> {
        self.points.keys()
    }

    /// The write waiting at `key`: `None` when there is none and the committed entry stands, `Some(None)` for a delete.
    #[must_use]
    pub fn get(&self, key: &[u8]) -> Option<Option<&Bytes>> {
        self.points.get(key).map(Option::as_ref)
    }

    /// Drops a write that was never committed, leaving no delete behind.
    pub fn forget(&mut self, key: &[u8]) {
        if let Some((key, value)) = self.points.remove_entry(key) {
            self.held -= cost(&key, value.as_ref());
        }
    }

    /// Drops the writes with `from <= key < to` and returns their keys. Committed entries in the range are the
    /// caller's to delete.
    pub fn forget_range(&mut self, from: &[u8], to: &[u8]) -> Vec<Bytes> {
        if from >= to {
            return Vec::new();
        }
        let covered: Vec<Bytes> = self
            .points
            .range::<[u8], _>(span(from, to))
            .map(|(key, _)| key.clone())
            .collect();
        for key in &covered {
            self.forget(key);
        }
        covered
    }

    /// Hands every write to `state`, for the caller to commit, and is empty afterwards. `state` writes its buffer out
    /// on the way, so the writes are not all in memory a second time.
    ///
    /// # Errors
    /// What [`StateHandle::flush`] returns. The writes are gone then: the attempt must end, and the next one starts
    /// from the last checkpoint.
    pub async fn drain_into(&mut self, state: &mut dyn StateHandle) -> Result<()> {
        self.held = 0;
        for (key, value) in std::mem::take(&mut self.points) {
            match value {
                Some(value) => state.put(key, value),
                None => state.delete(key),
            }
            flush_when_full(state).await?;
        }
        Ok(())
    }

    /// The live entries of `at_span`: those committed at `at` with this overlay's writes on top.
    ///
    /// Reads at least one entry when there is one, live or not. Once it has read `budget` bytes it stops before the
    /// next key that does not start with the last live row's key, so a row is never parted from its marker, and a run
    /// of deleted rows takes several slices as well.
    pub fn read<'a>(
        &'a self,
        state: &'a dyn StateHandle,
        at: EpochId,
        at_span: Span<'a>,
        budget: usize,
    ) -> BoxFuture<'a, Result<Chunk>> {
        self.read_until(state, at, at_span, budget, false)
    }

    /// As [`read`](Self::read), but stops before the row that would pass `budget` with its marker, even when that is the
    /// first entry: several such reads at once stay within the sum of their budgets.
    pub fn read_within<'a>(
        &'a self,
        state: &'a dyn StateHandle,
        at: EpochId,
        at_span: Span<'a>,
        budget: usize,
    ) -> BoxFuture<'a, Result<Chunk>> {
        self.read_until(state, at, at_span, budget, true)
    }

    fn read_until<'a>(
        &'a self,
        state: &'a dyn StateHandle,
        at: EpochId,
        at_span: Span<'a>,
        budget: usize,
        within: bool,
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
            let mut row: Option<Bytes> = None;
            loop {
                let own_first = match (own.peek(), &stored) {
                    (None, None) => return Ok(chunk),
                    (Some(_), None) => true,
                    (None, Some(_)) => false,
                    (Some((mine, _)), Some((theirs, _))) => *mine <= theirs,
                };
                let next = if own_first {
                    own.peek().map(|(key, _)| *key)
                } else {
                    stored.as_ref().map(|(key, _)| key)
                };
                let full = if within {
                    let mine = own.peek().filter(|_| own_first);
                    let mine = mine.map_or(0, |(k, v)| k.len() + v.as_ref().map_or(0, Bytes::len));
                    // Read as well when a write of this overlay hides it.
                    let theirs = stored.as_ref().filter(|(key, _)| Some(key) == next);
                    let theirs = theirs.map_or(0, |(k, v)| k.len() + v.len());
                    let marker = next.map_or(0, |key| key.len() + 1);
                    chunk.read + mine + theirs + marker > budget
                } else {
                    chunk.read >= budget.max(1)
                };
                if full
                    && let Some(next) = next
                    && !row.as_ref().is_some_and(|row| next.starts_with(row))
                {
                    chunk.next = Some(next.clone());
                    return Ok(chunk);
                }
                let entry = if own_first {
                    let point = own.next();
                    if let Some((key, value)) = point {
                        chunk.read += key.len() + value.as_ref().map_or(0, Bytes::len);
                    }
                    if let (Some((mine, _)), Some((theirs, hidden))) = (point, &stored)
                        && mine == theirs
                    {
                        chunk.read += theirs.len() + hidden.len();
                        stored = committed.next().await.transpose()?;
                    }
                    point.and_then(|(key, value)| Some((key.clone(), value.clone()?)))
                } else {
                    let entry = stored.take();
                    if let Some((key, value)) = &entry {
                        chunk.read += key.len() + value.len();
                    }
                    stored = committed.next().await.transpose()?;
                    entry
                };
                let Some((key, value)) = entry else { continue };
                if !row.as_ref().is_some_and(|row| key.starts_with(row)) {
                    row = Some(key.clone());
                }
                chunk.entries.push((key, value));
            }
        })
    }

    fn set(&mut self, key: Bytes, value: Option<Bytes>) {
        self.forget(&key);
        self.held += cost(&key, value.as_ref());
        self.points.insert(key, value);
    }
}

fn span<'a>(from: &'a [u8], to: &'a [u8]) -> (Bound<&'a [u8]>, Bound<&'a [u8]>) {
    (Bound::Included(from), Bound::Excluded(to))
}

#[cfg(test)]
mod tests;
