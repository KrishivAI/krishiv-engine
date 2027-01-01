// SPDX-License-Identifier: Apache-2.0
//! The state of one task: its handle and, in front of it, the writes since the last checkpoint.
//!
//! A handle reads committed epochs only, and a processor must read what it wrote a moment ago, so writes stay in
//! an ordered map until a checkpoint barrier drains them into the handle. A failed call therefore leaves nothing
//! behind: the attempt ends and the next one starts from the last snapshot.

use std::collections::BTreeMap;
use std::ops::Bound;

use bytes::Bytes;
use futures::StreamExt;
use krishiv_exec::Result;
use krishiv_memory::Reservation;
use krishiv_state::{KeyRef, StateHandle, StateSnapshot};
use krishiv_types::stream::EpochId;

use crate::ReleasedThrough;
use crate::join::overlay::flush_when_full;

/// What an entry of the overlay costs besides its bytes.
const ENTRY_OVERHEAD: usize = 96;
/// Reads see everything the handle committed.
const LAST_COMMIT: EpochId = EpochId(u64::MAX);
/// The most bytes of one page of a scan.
const PAGE_BYTES: usize = 1 << 20;
/// The most entries of one page of a scan.
pub(super) const PAGE_ROWS: usize = 1_000;

/// One page of a scan.
#[derive(Debug, Default)]
pub(super) struct Page {
    /// The entries, in key order.
    pub(super) entries: Vec<(Bytes, Bytes)>,
    /// Where the next page starts; `None` at the end of the range. A page may be empty and not the last.
    pub(super) next: Option<Bytes>,
}

/// The state of one task.
pub(super) struct Store {
    handle: Box<dyn StateHandle>,
    /// The writes since the last checkpoint; `None` is a deletion.
    writes: BTreeMap<Bytes, Option<Bytes>>,
    /// The bytes of `writes`, as charged to `memory`.
    held: usize,
    /// What the task holds: the writes here and the buffered input.
    memory: Reservation,
    /// The epoch through which the query's checkpoints are gone.
    released: ReleasedThrough,
}

fn cost(key: &Bytes, value: Option<&Bytes>) -> usize {
    ENTRY_OVERHEAD + key.len() + value.map_or(0, Bytes::len)
}

/// The smallest key after `key`.
fn after(key: &Bytes) -> Bytes {
    let mut next = Vec::with_capacity(key.len() + 1);
    next.extend_from_slice(key);
    next.push(0);
    next.into()
}

impl Store {
    pub(super) fn new(
        handle: Box<dyn StateHandle>,
        memory: Reservation,
        released: ReleasedThrough,
    ) -> Self {
        Self {
            handle,
            writes: BTreeMap::new(),
            held: 0,
            memory,
            released,
        }
    }

    /// The reservation of the task, for its input buffer.
    pub(super) fn memory(&mut self) -> &mut Reservation {
        &mut self.memory
    }

    pub(super) async fn get(&mut self, key: &Bytes) -> Result<Option<Bytes>> {
        if let Some(own) = self.writes.get(key) {
            return Ok(own.clone());
        }
        let keys = [KeyRef(key)];
        let read = self.handle.multi_get(&keys, LAST_COMMIT);
        Ok(read.await?.into_iter().next().flatten())
    }

    pub(super) fn put(&mut self, key: Bytes, value: Bytes) -> Result<()> {
        self.write(key, Some(value))
    }

    pub(super) fn delete(&mut self, key: Bytes) -> Result<()> {
        self.write(key, None)
    }

    fn write(&mut self, key: Bytes, value: Option<Bytes>) -> Result<()> {
        let new = cost(&key, value.as_ref());
        let old = self
            .writes
            .get(&key)
            .map_or(0, |own| cost(&key, own.as_ref()));
        // Grown before the write: a refused one changes nothing.
        if new > old {
            self.memory.try_grow(new - old)?;
        } else {
            self.memory.shrink(old - new);
        }
        self.held = self.held + new - old;
        self.writes.insert(key, value);
        Ok(())
    }

    /// The entries of `[from, to)`, at most `rows` of them and about 1 MiB.
    pub(super) async fn scan(&mut self, from: &Bytes, to: &Bytes, rows: usize) -> Result<Page> {
        if from >= to {
            return Ok(Page::default());
        }
        let rows = rows.max(1);
        let mut committed = Vec::new();
        let mut bytes = 0;
        let mut cut = None;
        {
            let mut stream = self
                .handle
                .scan_range(KeyRef(from), KeyRef(to), LAST_COMMIT);
            while let Some(entry) = stream.next().await {
                let (key, value) = entry?;
                bytes += key.len() + value.len();
                let full = committed.len() + 1 >= rows || bytes >= PAGE_BYTES;
                if full {
                    cut = Some(after(&key));
                }
                committed.push((key, value));
                if full {
                    break;
                }
            }
        }
        // The writes are merged only up to where the handle was read.
        let end = cut.as_ref().unwrap_or(to);
        let mut own = self
            .writes
            .range::<Bytes, _>((Bound::Included(from), Bound::Excluded(end)))
            .peekable();
        let mut committed = committed.into_iter().peekable();
        let mut page = Page::default();
        let mut bytes = 0;
        loop {
            let own_first = match (own.peek(), committed.peek()) {
                (None, None) => break,
                (Some((mine, _)), Some((theirs, _))) => {
                    if *mine == theirs {
                        // An own write replaces the committed value.
                        committed.next();
                        true
                    } else {
                        *mine < theirs
                    }
                }
                (mine, _) => mine.is_some(),
            };
            let entry = if own_first {
                own.next()
                    .and_then(|(key, value)| Some((key.clone(), value.clone()?)))
            } else {
                committed.next()
            };
            let Some((key, value)) = entry else { continue };
            bytes += key.len() + value.len();
            let full = page.entries.len() + 1 >= rows || bytes >= PAGE_BYTES;
            let next = full.then(|| after(&key));
            page.entries.push((key, value));
            if next.is_some() {
                page.next = next;
                return Ok(page);
            }
        }
        page.next = cut;
        Ok(page)
    }

    /// Writes everything to the handle, commits `epoch` and releases the snapshots of departed epochs. The writes
    /// leave this overlay only after the commit: a failed one, which ends the task, loses none of them here.
    pub(super) async fn commit(&mut self, epoch: EpochId) -> Result<StateSnapshot> {
        for (key, value) in &self.writes {
            match value {
                Some(value) => self.handle.put(key.clone(), value.clone()),
                None => self.handle.delete(key.clone()),
            }
            flush_when_full(self.handle.as_mut()).await?;
        }
        let snapshot = self.released.commit(self.handle.as_mut(), epoch).await?;
        self.writes.clear();
        self.memory.shrink(std::mem::take(&mut self.held));
        Ok(snapshot)
    }
}
