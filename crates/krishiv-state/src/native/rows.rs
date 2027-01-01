// SPDX-License-Identifier: Apache-2.0
//! The rows of many files as one sorted run, each key once with its newest row. Scans and merges both read it. What a
//! cut or a valid part hides is left out, and blocks that hold nothing else are not read.
//!
//! A file waits in the heap with the lowest key it can still have. Only when that key is the lowest of all is the
//! file opened or its next block read, so what lies behind the end of a scan is never touched. The value of a large
//! row is not read here at all: the caller gets its place and size.
//!
//! What it holds is charged as it goes. When a charge is refused, the caller goes on with less
//! ([`Narrow`](super::narrow::Narrow)).

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::pin::pin;
use std::sync::Arc;

use bytes::Bytes;
use futures::stream::TryStreamExt;
use krishiv_memory::MemoryError;

use super::budget::{Charge, Stop};
use super::cuts::{CutIndex, Head, Sweep, split};
use super::file::block::BlockCursor;
use super::file::reader::{DataFile, LargeRow};
use super::files::StoreError;
use super::read::{Got, Kind, Reader, Want};
use super::types::{FileEntry, Valid};
use crate::backend::internal;

/// The first read of a file in a scan; each further one is twice as long.
const FIRST_AHEAD: u64 = 32 << 10;
/// The longest read of a file in a scan.
const SCAN_AHEAD: u64 = 256 << 10;
/// What all files of a scan may have read ahead together.
const SCAN_AHEAD_ALL: u64 = 8 << 20;
/// Every read of a file in a merge.
const MERGE_AHEAD: u64 = 512 << 10;
/// What a file that is not open takes, besides its key.
const SOURCE_BYTES: usize = 1 << 10;
/// After this many blocks the task lets others run.
pub(super) const YIELD_BLOCKS: usize = 64;

/// The newest row of a key.
#[derive(Debug, Clone)]
pub(super) enum Value {
    /// A delete mark.
    Deleted,
    /// Its value.
    Small(Bytes),
    /// A value, or a delete mark with a long key, that is not read yet.
    Large(LargeRow),
}

/// What a source stands at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum At {
    /// The file is not open; the key is a lower bound.
    File,
    /// Block `next` is not read; the key is a lower bound.
    Block,
    /// Block `next` is a large row, whose value is not read.
    Large,
    /// A row.
    Row,
    /// Nothing is left.
    End,
}

/// One file.
#[derive(Debug)]
pub(super) struct Source {
    pub(super) entry: Arc<FileEntry>,
    pub(super) at: At,
    pub(super) key: Vec<u8>,
    pub(super) value: Option<Bytes>,
    file: Option<Arc<DataFile>>,
    /// The blocks left, the one at hand not included.
    next: usize,
    end: usize,
    /// Blocks read ahead, with their numbers.
    ahead: VecDeque<(usize, Got)>,
    /// Their stored bytes.
    ahead_bytes: usize,
    /// The bytes the source takes without them.
    own_bytes: usize,
    /// The bytes charged for both.
    held: usize,
    window: u64,
    cursor: Option<BlockCursor>,
    /// Whether the rows of the last head count.
    head: Option<(Head, bool)>,
}

/// What all sources share.
#[derive(Debug)]
pub(super) struct Bounds {
    pub(super) from: Bytes,
    /// `None`: to the last key.
    pub(super) to: Option<Bytes>,
    pub(super) cuts: CutIndex,
    /// Whether the blocks go into the cache, as those of a scan do.
    pub(super) keep: bool,
    max_window: u64,
}

impl Bounds {
    /// Those of a scan of `files` files, whose range lies in one slot of one key group.
    pub(super) fn scan(from: Bytes, to: Bytes, cuts: CutIndex, files: usize) -> Self {
        let share = SCAN_AHEAD_ALL / (files as u64).max(1);
        Self {
            from,
            to: Some(to),
            cuts,
            keep: true,
            max_window: share.min(SCAN_AHEAD),
        }
    }

    /// Those of a merge: all keys.
    pub(super) const fn merge(cuts: CutIndex) -> Self {
        Self {
            from: Bytes::new(),
            to: None,
            cuts,
            keep: false,
            max_window: MERGE_AHEAD,
        }
    }

    fn is_behind(&self, key: &[u8]) -> bool {
        self.to.as_ref().is_some_and(|to| key >= &to[..])
    }

    /// Whether no row of `entry` can be handed out, as far as that can be said without reading.
    pub(super) fn leaves_out(&self, entry: &FileEntry) -> bool {
        entry.rows == 0
            || self.is_behind(&entry.first)
            || entry.last.is_before(&self.from)
            || (self.to.as_ref()).is_some_and(|to| self.cuts.hides(&self.from, to, false, entry.at))
    }
}

/// The rows of a set of files in key order.
#[derive(Debug)]
pub(super) struct SortedRows {
    reader: Reader,
    /// Newest first.
    files: Vec<Arc<FileEntry>>,
    bounds: Bounds,
    charge: Charge,
    sweep: Sweep,
    sources: Vec<Source>,
    /// Numbers of the sources, a heap with the lowest [`before`] at the top.
    heap: Vec<usize>,
    /// The last key that was handed out or found hidden.
    last: Option<Vec<u8>>,
    loads: usize,
}

/// Whether the sources stand in this order. A bound comes before a row of the same key, because the row behind the
/// bound may be newer. Of rows with one key the newest comes first: sources are sorted so.
fn before(sources: &[Source], a: usize, b: usize) -> bool {
    let (Some(x), Some(y)) = (sources.get(a), sources.get(b)) else {
        return false;
    };
    let is_row = |s: &Source| matches!(s.at, At::Row | At::Large);
    (x.key.cmp(&y.key))
        .then_with(|| is_row(x).cmp(&is_row(y)))
        .then_with(|| a.cmp(&b))
        == Ordering::Less
}

impl Source {
    /// The source of `entry`, which starts with short reads if they are to be kept, and else with long ones.
    pub(super) fn new(entry: Arc<FileEntry>, bounds: &Bounds) -> Self {
        let key = entry.first.clone().max(bounds.from.clone()).to_vec();
        Self {
            entry,
            at: At::File,
            own_bytes: SOURCE_BYTES + key.len(),
            key,
            value: None,
            file: None,
            next: 0,
            end: 0,
            ahead: VecDeque::new(),
            ahead_bytes: 0,
            held: 0,
            window: if bounds.keep {
                FIRST_AHEAD
            } else {
                MERGE_AHEAD
            }
            .min(bounds.max_window),
            cursor: None,
            head: None,
        }
    }

    fn set_key(&mut self, key: &[u8]) {
        self.key.clear();
        self.key.extend_from_slice(key);
    }

    /// Charges what the source takes now.
    fn charge(&mut self, charge: &mut Charge) -> Result<(), MemoryError> {
        let needed = self.own_bytes + self.ahead_bytes;
        if needed > self.held {
            charge.grow(needed - self.held)?;
        } else {
            charge.shrink(self.held - needed);
        }
        self.held = needed;
        Ok(())
    }

    /// Gives back what the source no longer takes.
    pub(super) fn settle(&mut self, charge: &mut Charge) {
        let needed = self.own_bytes + self.ahead_bytes;
        if needed < self.held {
            charge.shrink(self.held - needed);
            self.held = needed;
        }
    }

    /// Goes to the first block of `file`, the opened file of the source.
    pub(super) fn opened(
        &mut self,
        file: Arc<DataFile>,
        bounds: &Bounds,
        charge: &mut Charge,
    ) -> Result<(), MemoryError> {
        self.own_bytes = SOURCE_BYTES + file.bytes() + file.walk_bytes();
        self.charge(charge)?;
        let blocks = file.blocks_in(&bounds.from, bounds.to.as_deref());
        (self.next, self.end) = (blocks.start, blocks.end);
        self.file = Some(file);
        self.seek_block(bounds);
        self.settle(charge);
        Ok(())
    }

    /// Takes the block at the front of what was read ahead.
    fn pop_ahead(&mut self) -> Option<(usize, Got)> {
        let (n, got) = self.ahead.pop_front()?;
        let bytes = self.file.as_ref().map_or(0, |f| stored_bytes(f, n));
        self.ahead_bytes = self.ahead_bytes.saturating_sub(bytes);
        Some((n, got))
    }

    /// Nothing is left: only what the entry says stays in memory.
    fn ended(&mut self) {
        self.at = At::End;
        self.file = None;
        self.key = Vec::new();
        self.ahead = VecDeque::new();
        (self.ahead_bytes, self.own_bytes) = (0, 0);
    }

    /// Whether no row of block `n` can be handed out.
    fn skips(&self, file: &DataFile, n: usize, bounds: &Bounds) -> bool {
        let Some(first) = file.first_key(n) else {
            return true;
        };
        if file.is_large(n) && *first < bounds.from {
            return true;
        }
        let (upper, closed) = match file.first_key(n + 1) {
            _ if file.is_large(n) => (first, true),
            Some(next) => (next, false),
            None => (file.last_key(), true),
        };
        let invalid = !matches!(self.entry.valid, Valid::All)
            && split(first)
                .zip(split(upper))
                .is_some_and(|((a, _), (b, _))| a == b && !self.entry.valid.contains(a.0, a.1));
        invalid || bounds.cuts.hides(first, upper, closed, self.entry.at)
    }

    /// Goes to the next block that may have a row to hand out.
    fn seek_block(&mut self, bounds: &Bounds) {
        self.cursor = None;
        self.value = None;
        let Some(file) = self.file.clone() else {
            return self.ended();
        };
        while self.next < self.end && self.skips(&file, self.next, bounds) {
            self.next += 1;
        }
        while self.ahead.front().is_some_and(|(n, _)| *n < self.next) {
            self.pop_ahead();
        }
        let first = file.first_key(self.next);
        let Some(first) = first.filter(|_| self.next < self.end) else {
            return self.ended();
        };
        let large = file.is_large(self.next);
        self.set_key(first.max(&bounds.from));
        self.at = if large { At::Large } else { At::Block };
    }

    /// The blocks to read now, block `next` first.
    fn wanted(&self, reader: &Reader, bounds: &Bounds) -> Vec<Want> {
        let mut wants = Vec::new();
        let Some(file) = &self.file else {
            return wants;
        };
        let mut left = self.window;
        for n in self.next..self.end {
            let Some(at) = file.block_at(n) else { break };
            let bytes = at.end.saturating_sub(at.start);
            if n > self.next {
                if self.skips(file, n, bounds) {
                    continue;
                }
                if bytes > left || file.is_large(n) || reader.kept_block(file, n).is_some() {
                    break;
                }
            }
            left = left.saturating_sub(bytes);
            wants.push(Want {
                id: n,
                file: Arc::clone(file.name()),
                at,
            });
        }
        wants
    }

    /// Puts what was fetched for this source into place.
    fn fetched(&mut self, mut parts: Vec<(usize, Got)>) {
        parts.sort_by_key(|(n, _)| *n);
        self.ahead.extend(parts);
    }

    /// Opens block `next`, which is at the front of what was read ahead.
    pub(super) fn start_block(
        &mut self,
        reader: &Reader,
        bounds: &Bounds,
    ) -> Result<(), StoreError> {
        let (Some(file), Some((n, got))) = (self.file.clone(), self.pop_ahead()) else {
            return Err(internal("a block of state rows was not read".to_owned()).into());
        };
        if n != self.next {
            return Err(
                internal(format!("state file {}: blocks out of order", file.name())).into(),
            );
        }
        let block = reader.block(&file, n, got, bounds.keep)?;
        let from_the_start = file.first_key(n).is_some_and(|first| *first >= bounds.from);
        self.cursor = Some(if from_the_start {
            block.cursor()
        } else {
            block.seek(&bounds.from).map_err(|e| e.of(file.name()))?
        });
        self.next += 1;
        Ok(())
    }

    /// Goes to the next row of the block at hand, or to the next block.
    pub(super) fn advance(&mut self, bounds: &Bounds) -> Result<(), StoreError> {
        while let Some(cursor) = &mut self.cursor {
            let row = cursor.advance().map_err(|e| e.of(&self.entry.name))?;
            let Some((key, value)) = row else { break };
            if bounds.is_behind(key) {
                self.end = self.next;
                break;
            }
            if !matches!(self.entry.valid, Valid::All) {
                let head = split(key).map(|(head, _)| head);
                let counts = match (head, self.head) {
                    (Some(head), Some((last, counts))) if head == last => counts,
                    (Some(head), _) => {
                        let counts = self.entry.valid.contains(head.0, head.1);
                        self.head = Some((head, counts));
                        counts
                    }
                    (None, _) => false,
                };
                if !counts {
                    continue;
                }
            }
            self.key.clear();
            self.key.extend_from_slice(key);
            self.value = value;
            self.at = At::Row;
            return Ok(());
        }
        self.seek_block(bounds);
        Ok(())
    }

    /// Takes the row the source stands at, and goes on behind it.
    pub(super) fn take(&mut self, bounds: &Bounds) -> Result<Value, StoreError> {
        if self.at == At::Large {
            let row = self.file.as_ref().and_then(|f| f.large_row(self.next));
            let row = row.ok_or_else(|| internal("a large state row has no block".to_owned()))?;
            self.next += 1;
            self.seek_block(bounds);
            return Ok(Value::Large(row));
        }
        let value = self.value.take().map_or(Value::Deleted, Value::Small);
        self.advance(bounds)?;
        Ok(value)
    }

    /// Reads on until block `next` is at the front of `ahead`. If the memory for more is refused, it reads only that.
    pub(super) async fn load(
        &mut self,
        reader: &Reader,
        bounds: &Bounds,
        charge: &mut Charge,
    ) -> Result<(), Stop> {
        if self.ahead.front().is_some_and(|(n, _)| *n == self.next) {
            return Ok(());
        }
        self.ahead.clear();
        self.ahead_bytes = 0;
        self.settle(charge);
        let mut wants = self.wanted(reader, bounds);
        self.ahead_bytes = bytes_of(&wants);
        if self.charge(charge).is_err() {
            wants.truncate(1);
            self.ahead_bytes = bytes_of(&wants);
            self.charge(charge)?;
            self.window = self.ahead_bytes as u64;
        }
        let mut parts = Vec::new();
        {
            let mut fetched = pin!(reader.fetch(wants, Kind::Block));
            while let Some(batch) = fetched.try_next().await? {
                parts.extend(batch);
            }
        }
        self.fetched(parts);
        self.window = (self.window * 2).min(bounds.max_window);
        Ok(())
    }
}

fn stored_bytes(file: &DataFile, n: usize) -> usize {
    file.block_at(n)
        .and_then(|at| usize::try_from(at.end.saturating_sub(at.start)).ok())
        .unwrap_or_default()
}

fn bytes_of(wants: &[Want]) -> usize {
    let bytes = wants.iter().map(|w| w.at.end.saturating_sub(w.at.start));
    usize::try_from(bytes.sum::<u64>()).unwrap_or(usize::MAX)
}

impl SortedRows {
    /// The rows of `files` (newest first) in `bounds`. Nothing is read before [`start`](Self::start).
    pub(super) fn new(
        reader: Reader,
        files: Vec<Arc<FileEntry>>,
        bounds: Bounds,
        charge: Charge,
    ) -> Self {
        Self {
            reader,
            files,
            bounds,
            charge,
            sweep: Sweep::default(),
            heap: Vec::new(),
            sources: Vec::new(),
            last: None,
            loads: 0,
        }
    }

    /// Opens what is needed for the first row.
    pub(super) async fn start(&mut self) -> Result<(), Stop> {
        for entry in &self.files {
            if !self.bounds.leaves_out(entry) {
                let mut source = Source::new(Arc::clone(entry), &self.bounds);
                source.charge(&mut self.charge)?;
                self.sources.push(source);
            }
        }
        self.preload().await?;
        self.heap = (0..self.sources.len()).collect();
        for at in (0..self.heap.len() / 2).rev() {
            self.sift_down(at);
        }
        Ok(())
    }

    /// Ends it: the files, the bounds of the rows not handed out yet, and the empty charge.
    pub(super) fn into_rest(self) -> (Vec<Arc<FileEntry>>, Bounds, Charge) {
        let Self {
            files,
            mut bounds,
            mut charge,
            last,
            ..
        } = self;
        charge.clear();
        if let Some(mut last) = last {
            // The lowest key above it.
            last.push(0);
            bounds.from = last.into();
        }
        (files, bounds, charge)
    }

    /// Opens the files that are needed at once and reads their first blocks, all in parallel. The others wait.
    async fn preload(&mut self) -> Result<(), Stop> {
        let Some(lowest) = self.sources.iter().map(|s| s.key.clone()).min() else {
            return Ok(());
        };
        let now: Vec<usize> = (self.sources.iter().enumerate())
            .filter(|(_, source)| source.key == lowest)
            .map(|(n, _)| n)
            .collect();
        let entries: Vec<_> = (now.iter())
            .filter_map(|n| Some((*n, Arc::clone(&self.sources.get(*n)?.entry))))
            .collect();
        {
            let mut files = pin!(self.reader.open_all(entries));
            while let Some((n, file)) = files.try_next().await? {
                if let Some(source) = self.sources.get_mut(n) {
                    source.opened(file, &self.bounds, &mut self.charge)?;
                }
            }
        }

        let mut wants = Vec::new();
        let mut owners = Vec::new();
        let mut left = usize::try_from(SCAN_AHEAD_ALL).unwrap_or(usize::MAX);
        for n in now {
            let Some(source) = self.sources.get_mut(n) else {
                continue;
            };
            if source.at != At::Block {
                continue;
            }
            let own = source.wanted(&self.reader, &self.bounds);
            source.ahead_bytes = bytes_of(&own);
            if source.ahead_bytes > left || source.charge(&mut self.charge).is_err() {
                // It is read when its turn comes.
                source.ahead_bytes = 0;
                continue;
            }
            left -= source.ahead_bytes;
            for want in own {
                let id = owners.len();
                owners.push((n, want.id));
                wants.push(Want { id, ..want });
            }
        }
        let mut parts: Vec<Vec<(usize, Got)>> = Vec::new();
        parts.resize_with(self.sources.len(), Vec::new);
        {
            let mut fetched = pin!(self.reader.fetch(wants, Kind::Block));
            while let Some(batch) = fetched.try_next().await? {
                for (id, got) in batch {
                    let Some((n, block)) = owners.get(id) else {
                        continue;
                    };
                    if let Some(parts) = parts.get_mut(*n) {
                        parts.push((*block, got));
                    }
                }
            }
        }
        for (source, parts) in self.sources.iter_mut().zip(parts) {
            source.fetched(parts);
        }
        Ok(())
    }

    fn sift_down(&mut self, mut at: usize) {
        loop {
            let mut lowest = at;
            for child in [2 * at + 1, 2 * at + 2] {
                if let (Some(c), Some(l)) = (self.heap.get(child), self.heap.get(lowest))
                    && before(&self.sources, *c, *l)
                {
                    lowest = child;
                }
            }
            if lowest == at {
                return;
            }
            self.heap.swap(at, lowest);
            at = lowest;
        }
    }

    /// Restores the heap after the source at the top went on.
    fn top_moved(&mut self) {
        let ended = (self.heap.first())
            .and_then(|n| self.sources.get(*n))
            .is_none_or(|source| source.at == At::End);
        if ended && !self.heap.is_empty() {
            self.heap.swap_remove(0);
        }
        self.sift_down(0);
    }

    /// The key of the row that [`next`](Self::next) gave.
    pub(super) fn key(&self) -> &[u8] {
        self.last.as_deref().unwrap_or_default()
    }

    /// The newest row of the next key.
    pub(super) async fn next(&mut self) -> Result<Option<Value>, Stop> {
        loop {
            let Some(source) = (self.heap.first()).and_then(|n| self.sources.get_mut(*n)) else {
                return Ok(None);
            };
            match source.at {
                At::File => {
                    let file = self.reader.open(&source.entry).await?;
                    source.opened(file, &self.bounds, &mut self.charge)?;
                    self.top_moved();
                    continue;
                }
                At::Block => {
                    let charge = &mut self.charge;
                    source.load(&self.reader, &self.bounds, charge).await?;
                    source.start_block(&self.reader, &self.bounds)?;
                    source.advance(&self.bounds)?;
                    source.settle(charge);
                    self.top_moved();
                    self.loads += 1;
                    if self.loads.is_multiple_of(YIELD_BLOCKS) {
                        tokio::task::yield_now().await;
                    }
                    continue;
                }
                At::Large | At::Row => {}
                At::End => {
                    self.top_moved();
                    continue;
                }
            }
            let older = self.last.as_ref() == Some(&source.key);
            let hidden = older || {
                let last = self.last.get_or_insert_default();
                last.clear();
                last.extend_from_slice(&source.key);
                self.sweep.newest(&self.bounds.cuts, &source.key) > Some(source.entry.at)
            };
            let value = source.take(&self.bounds)?;
            source.settle(&mut self.charge);
            self.top_moved();
            if !hidden {
                return Ok(Some(value));
            }
        }
    }
}
