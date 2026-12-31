// SPDX-License-Identifier: Apache-2.0
//! Rows in key order when the pool has no memory for all files at once. The files are read one after the other,
//! newest first, and only the lowest keys are kept, as many as fit into a batch. This reads blocks again for each
//! batch, so it is slow; but it needs the same memory for any number of files.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use bytes::Bytes;

use super::budget::{Charge, Stop, refused};
use super::cuts::Sweep;
use super::files::StoreError;
use super::read::Reader;
use super::rows::{At, Bounds, SortedRows, Source, Value, YIELD_BLOCKS};
use super::types::FileEntry;

/// About what the tables take for one row.
const ROW_BYTES: usize = 160;
/// A batch this small is not asked from the pool, so that every read gets on. No row that is in a batch with its value
/// is larger: a value of more than a block stays in its file.
const ALWAYS_BYTES: usize = 128 << 10;

/// The rows of a set of files in key order, batch by batch.
#[derive(Debug)]
pub(super) struct Narrow {
    reader: Reader,
    files: Vec<Arc<FileEntry>>,
    /// From the first key that is not in a batch yet.
    bounds: Bounds,
    ended: bool,
    batch: VecDeque<(Bytes, Value)>,
    charge: Charge,
}

fn bytes_of(key: &Bytes, value: &Value) -> usize {
    let value = match value {
        Value::Small(value) => value.len(),
        Value::Deleted | Value::Large(_) => 0,
    };
    ROW_BYTES + key.len() + value
}

impl Narrow {
    /// Reads the next batch.
    async fn fill(&mut self) -> Result<(), StoreError> {
        self.charge.clear();
        let budget = Arc::clone(self.reader.budget());
        let reserve = budget.narrow().await;
        let end = self.bounds.to.clone();
        let mut batch = BTreeMap::new();
        let filled = self.fold(&mut batch, budget.sizes.batch).await;
        // The first key that did not fit, if one did not.
        let mut rest = std::mem::replace(&mut self.bounds.to, end.clone());
        filled?;
        // A batch that a caller may keep must not take the reserve from the others.
        let mut bytes: usize = batch.iter().map(|(k, v)| bytes_of(k, v)).sum();
        while bytes > ALWAYS_BYTES && batch.len() > 1 && self.charge.grow(bytes).is_err() {
            for _ in 0..batch.len() / 2 {
                if let Some((key, value)) = batch.pop_last() {
                    bytes -= bytes_of(&key, &value);
                    rest = Some(key);
                }
            }
        }
        drop(reserve);
        match rest {
            Some(rest) if Some(&rest) != end.as_ref() => self.bounds.from = rest,
            _ => self.ended = true,
        }
        // Not before this, or a batch cut short would lose its rest.
        self.batch = batch.into_iter().collect();
        Ok(())
    }

    /// Collects the newest rows of the lowest keys, about `max` bytes of them. Ends the bounds at the first key that
    /// it left out.
    async fn fold(
        &mut self,
        batch: &mut BTreeMap<Bytes, Value>,
        max: usize,
    ) -> Result<(), StoreError> {
        // The reserve has room for one file.
        let mut free = Charge::fixed(usize::MAX);
        let (mut bytes, mut loads) = (0, 0usize);
        for entry in &self.files {
            if self.bounds.leaves_out(entry) {
                continue;
            }
            let mut sweep = Sweep::default();
            let mut source = Source::new(Arc::clone(entry), &self.bounds);
            let file = self.reader.open(entry).await?;
            let opened = source.opened(file, &self.bounds, &mut free);
            opened.map_err(|e| refused(&e))?;
            // The end moves down while the batch is full.
            while source.at != At::End
                && !(self.bounds.to.as_ref()).is_some_and(|to| source.key[..] >= to[..])
            {
                match source.at {
                    At::File | At::Block => {
                        let loaded = source.load(&self.reader, &self.bounds, &mut free).await;
                        loaded.map_err(StoreError::from)?;
                        source.start_block(&self.reader, &self.bounds)?;
                        source.advance(&self.bounds)?;
                        loads += 1;
                        if loads.is_multiple_of(YIELD_BLOCKS) {
                            tokio::task::yield_now().await;
                        }
                        continue;
                    }
                    At::Large | At::Row | At::End => {}
                }
                let hidden = batch.contains_key(&source.key[..])
                    || sweep.newest(&self.bounds.cuts, &source.key) > Some(entry.at);
                let key = (!hidden).then(|| Bytes::copy_from_slice(&source.key));
                let value = source.take(&self.bounds)?;
                let Some(key) = key else { continue };
                let value = match value {
                    // The slice would keep its block.
                    Value::Small(value) => Value::Small(Bytes::copy_from_slice(&value)),
                    other => other,
                };
                bytes += bytes_of(&key, &value);
                batch.insert(key, value);
                while bytes > max && batch.len() > 1 {
                    let Some((key, value)) = batch.pop_last() else {
                        break;
                    };
                    bytes -= bytes_of(&key, &value);
                    self.bounds.to = Some(key);
                }
            }
        }
        Ok(())
    }

    async fn next(&mut self) -> Result<Option<(Bytes, Value)>, StoreError> {
        loop {
            if let Some(row) = self.batch.pop_front() {
                return Ok(Some(row));
            }
            if self.ended {
                self.charge.clear();
                return Ok(None);
            }
            self.fill().await?;
        }
    }

    /// Forgets the rows of the batch, which are read again when their turn comes.
    fn give_back(&mut self) {
        if let Some((key, _)) = self.batch.pop_front() {
            self.bounds.from = key;
            self.ended = false;
        }
        self.batch = VecDeque::new();
        self.charge.clear();
    }
}

#[derive(Debug)]
enum State {
    /// All files at once.
    Fast(Box<SortedRows>),
    Narrow(Box<Narrow>),
    /// Only while one becomes the other.
    Ended,
}

/// The rows of a set of files in key order, each key once with its newest row, with as much memory as there is.
#[derive(Debug)]
pub(super) struct Rows {
    reader: Reader,
    state: State,
    /// The key of the last row, if it came from a batch or before the state changed.
    key: Bytes,
    keep: bool,
    memory: Memory,
}

/// What a read charges its memory to.
#[derive(Debug)]
pub(super) struct Memory {
    /// For the large row the caller has.
    pub(super) large: Charge,
    /// Holds what the list of cuts takes.
    #[expect(dead_code, reason = "held until the read ends")]
    pub(super) cuts: Charge,
}

impl Rows {
    /// The rows of `files` (newest first) in `bounds`. What the files take in memory goes to `charge`; if that
    /// refuses, the rows come batch by batch.
    pub(super) async fn new(
        reader: Reader,
        files: Vec<Arc<FileEntry>>,
        bounds: Bounds,
        charge: Charge,
        memory: Memory,
    ) -> Result<Self, StoreError> {
        let keep = bounds.keep;
        let mut fast = SortedRows::new(reader.clone(), files, bounds, charge);
        let started = fast.start().await;
        let mut rows = Self {
            state: State::Fast(Box::new(fast)),
            key: Bytes::new(),
            keep,
            memory,
            reader,
        };
        match started {
            Ok(()) => {}
            Err(Stop::Memory(_)) => rows.shrink(),
            Err(Stop::Store(e)) => return Err(e),
        }
        Ok(rows)
    }

    /// Goes on with as little memory as possible.
    fn shrink(&mut self) {
        self.state = match std::mem::replace(&mut self.state, State::Ended) {
            State::Fast(rows) => {
                self.key = Bytes::copy_from_slice(rows.key());
                let (files, bounds, charge) = rows.into_rest();
                State::Narrow(Box::new(Narrow {
                    reader: self.reader.clone(),
                    files,
                    ended: (bounds.to.as_ref()).is_some_and(|to| bounds.from >= to),
                    bounds,
                    batch: VecDeque::new(),
                    charge,
                }))
            }
            State::Narrow(mut rows) => {
                rows.give_back();
                State::Narrow(rows)
            }
            State::Ended => State::Ended,
        };
    }

    /// The key of the row that [`next`](Self::next) gave.
    pub(super) fn key(&self) -> &[u8] {
        match &self.state {
            State::Fast(rows) => rows.key(),
            State::Narrow(_) | State::Ended => &self.key,
        }
    }

    /// The newest row of the next key. Gives back the memory of the last [`value`](Self::value).
    pub(super) async fn next(&mut self) -> Result<Option<Value>, StoreError> {
        self.memory.large.clear();
        loop {
            match &mut self.state {
                State::Fast(rows) => match rows.next().await {
                    Ok(row) => return Ok(row),
                    Err(Stop::Store(e)) => return Err(e),
                    Err(Stop::Memory(_)) => self.shrink(),
                },
                State::Narrow(rows) => {
                    let row = rows.next().await?;
                    return Ok(row.map(|(key, value)| {
                        self.key = key;
                        value
                    }));
                }
                State::Ended => return Ok(None),
            }
        }
    }

    /// The value of the row that [`next`](Self::next) gave, `None` for a delete mark. A large row is read now, if the
    /// pool has the memory for it.
    pub(super) async fn value(&mut self, value: Value) -> Result<Option<Bytes>, StoreError> {
        let row = match value {
            Value::Deleted => return Ok(None),
            Value::Small(value) => return Ok(Some(value)),
            Value::Large(row) => row,
        };
        if self.memory.large.grow(row.bytes()).is_err() {
            self.shrink();
            self.memory
                .large
                .grow(row.bytes())
                .map_err(|e| refused(&e))?;
        }
        self.reader.large(&row, self.key(), self.keep).await
    }
}

#[cfg(test)]
mod tests;
