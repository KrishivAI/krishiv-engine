// SPDX-License-Identifier: Apache-2.0
//! The rows of many files as one sorted run, each key once with its newest row. Scans and merges both read it. What a
//! cut or a valid part hides is left out, and blocks that hold nothing else are not read.
//!
//! A file waits in the heap with the lowest key it can still have. Only when that key is the lowest of all is the
//! file opened or its next block read, so what lies behind the end of a scan is never touched. The value of a large
//! row is read only when the row is handed out.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::pin::pin;
use std::sync::Arc;

use bytes::Bytes;
use futures::stream::TryStreamExt;

use super::cuts::{CutIndex, Head, Sweep, split};
use super::file::block::BlockCursor;
use super::file::reader::DataFile;
use super::files::StoreError;
use super::read::{Got, Reader, Want};
use super::types::{Cut, FileEntry, Valid};
use crate::backend::internal;

/// The first read of a file in a scan; each further one is twice as long.
const FIRST_AHEAD: u64 = 32 << 10;
/// The longest read of a file in a scan.
const SCAN_AHEAD: u64 = 256 << 10;
/// What all files of a scan may have read ahead together.
const SCAN_AHEAD_ALL: u64 = 8 << 20;
/// Every read of a file in a merge.
const MERGE_AHEAD: u64 = 512 << 10;
/// After this many blocks the task lets others run.
const YIELD_BLOCKS: usize = 64;

/// What a source stands at.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum At {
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
struct Source {
    entry: Arc<FileEntry>,
    at: At,
    key: Vec<u8>,
    value: Option<Bytes>,
    file: Option<Arc<DataFile>>,
    /// The blocks left, the one at hand not included.
    next: usize,
    end: usize,
    /// Blocks read ahead, with their numbers.
    ahead: VecDeque<(usize, Got)>,
    window: u64,
    cursor: Option<BlockCursor>,
    /// Whether the rows of the last head count.
    head: Option<(Head, bool)>,
}

/// What all sources share.
#[derive(Debug)]
struct Bounds {
    from: Bytes,
    /// `None`: to the last key.
    to: Option<Bytes>,
    cuts: CutIndex,
    /// Whether the blocks go into the cache, as those of a scan do.
    keep: bool,
    max_window: u64,
}

impl Bounds {
    fn is_behind(&self, key: &[u8]) -> bool {
        self.to.as_ref().is_some_and(|to| key >= &to[..])
    }
}

/// The rows of a set of files in key order.
#[derive(Debug)]
pub(super) struct SortedRows {
    reader: Reader,
    bounds: Bounds,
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
    fn new(entry: Arc<FileEntry>, bounds: &Bounds, window: u64) -> Self {
        let key = entry.first.clone().max(bounds.from.clone()).to_vec();
        Self {
            entry,
            at: At::File,
            key,
            value: None,
            file: None,
            next: 0,
            end: 0,
            ahead: VecDeque::new(),
            window,
            cursor: None,
            head: None,
        }
    }

    fn set_key(&mut self, key: &[u8]) {
        self.key.clear();
        self.key.extend_from_slice(key);
    }

    fn opened(&mut self, file: Arc<DataFile>, bounds: &Bounds) {
        let blocks = match &bounds.to {
            Some(to) => file.blocks_in(&bounds.from, to),
            None => 0..file.blocks(),
        };
        (self.next, self.end) = (blocks.start, blocks.end);
        self.file = Some(file);
        self.seek_block(bounds);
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
        self.at = At::End;
        let Some(file) = self.file.clone() else {
            return;
        };
        while self.next < self.end && self.skips(&file, self.next, bounds) {
            self.next += 1;
        }
        if self.next >= self.end {
            self.ahead.clear();
            return;
        }
        while self.ahead.front().is_some_and(|(n, _)| *n < self.next) {
            self.ahead.pop_front();
        }
        let Some(first) = file.first_key(self.next) else {
            return;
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
    fn start_block(&mut self, reader: &Reader, bounds: &Bounds) -> Result<(), StoreError> {
        let (Some(file), Some((n, got))) = (self.file.clone(), self.ahead.pop_front()) else {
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
    fn advance(&mut self, bounds: &Bounds) -> Result<(), StoreError> {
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

    /// Reads on until block `next` is at the front of `ahead`.
    async fn load(&mut self, reader: &Reader, bounds: &Bounds) -> Result<(), StoreError> {
        if self.ahead.front().is_some_and(|(n, _)| *n == self.next) {
            return Ok(());
        }
        self.ahead.clear();
        let mut parts = Vec::new();
        {
            let mut fetched = pin!(reader.fetch(self.wanted(reader, bounds)));
            while let Some(batch) = fetched.try_next().await? {
                parts.extend(batch);
            }
        }
        self.fetched(parts);
        self.window = (self.window * 2).min(bounds.max_window);
        Ok(())
    }
}

impl SortedRows {
    /// The rows of `files` (newest first) from `from` up to `to`, which lie in one slot of one key group.
    pub(super) async fn scan(
        reader: Reader,
        files: Vec<Arc<FileEntry>>,
        cuts: Vec<Cut>,
        from: Bytes,
        to: Bytes,
    ) -> Result<Self, StoreError> {
        let share = SCAN_AHEAD_ALL / (files.len() as u64).max(1);
        let bounds = Bounds {
            from,
            to: Some(to),
            cuts: CutIndex::new(cuts),
            keep: true,
            max_window: share.min(SCAN_AHEAD),
        };
        Self::start(reader, files, bounds, FIRST_AHEAD).await
    }

    /// All rows of `files` (newest first).
    pub(super) async fn merge(
        reader: Reader,
        files: Vec<Arc<FileEntry>>,
        cuts: Vec<Cut>,
    ) -> Result<Self, StoreError> {
        let bounds = Bounds {
            from: Bytes::new(),
            to: None,
            cuts: CutIndex::new(cuts),
            keep: false,
            max_window: MERGE_AHEAD,
        };
        Self::start(reader, files, bounds, MERGE_AHEAD).await
    }

    async fn start(
        reader: Reader,
        files: Vec<Arc<FileEntry>>,
        bounds: Bounds,
        window: u64,
    ) -> Result<Self, StoreError> {
        let window = window.min(bounds.max_window);
        let mut sources = Vec::new();
        for entry in files {
            let hidden = entry.rows == 0
                || bounds.is_behind(&entry.first)
                || entry.last.is_before(&bounds.from)
                || (bounds.to.as_ref())
                    .is_some_and(|to| bounds.cuts.hides(&bounds.from, to, false, entry.at));
            if !hidden {
                sources.push(Source::new(entry, &bounds, window));
            }
        }
        let mut rows = Self {
            reader,
            bounds,
            sweep: Sweep::default(),
            heap: Vec::new(),
            sources,
            last: None,
            loads: 0,
        };
        rows.preload().await?;
        rows.heap = (0..rows.sources.len()).collect();
        for at in (0..rows.heap.len() / 2).rev() {
            rows.sift_down(at);
        }
        Ok(rows)
    }

    /// Opens the files that are needed at once and reads their first blocks, all in parallel. The others wait.
    async fn preload(&mut self) -> Result<(), StoreError> {
        let Some(lowest) = self.sources.iter().map(|s| s.key.clone()).min() else {
            return Ok(());
        };
        let now: Vec<usize> = (self.sources.iter().enumerate())
            .filter(|(_, source)| source.key == lowest)
            .map(|(n, _)| n)
            .collect();
        let entries = (now.iter())
            .filter_map(|n| Some(Arc::clone(&self.sources.get(*n)?.entry)))
            .collect();
        let files = self.reader.open_all(entries).await?;

        let mut wants = Vec::new();
        let mut owners = Vec::new();
        let mut left = SCAN_AHEAD_ALL;
        for (n, file) in now.into_iter().zip(files) {
            let Some(source) = self.sources.get_mut(n) else {
                continue;
            };
            source.opened(file, &self.bounds);
            if source.at != At::Block {
                continue;
            }
            let own = source.wanted(&self.reader, &self.bounds);
            let bytes = own.iter().map(|w| w.at.end - w.at.start).sum::<u64>();
            if bytes > left {
                continue;
            }
            left -= bytes;
            for want in own {
                let id = owners.len();
                owners.push((n, want.id));
                wants.push(Want { id, ..want });
            }
        }
        let mut parts: Vec<Vec<(usize, Got)>> = Vec::new();
        parts.resize_with(self.sources.len(), Vec::new);
        {
            let mut fetched = pin!(self.reader.fetch(wants));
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

    /// The next key with its newest value, or `None` for a delete mark.
    pub(super) async fn next(&mut self) -> Result<Option<(&[u8], Option<Bytes>)>, StoreError> {
        let value = loop {
            let Some(source) = (self.heap.first()).and_then(|n| self.sources.get_mut(*n)) else {
                return Ok(None);
            };
            match source.at {
                At::File => {
                    let file = self.reader.open(&source.entry).await?;
                    source.opened(file, &self.bounds);
                    self.top_moved();
                    continue;
                }
                At::Block => {
                    source.load(&self.reader, &self.bounds).await?;
                    source.start_block(&self.reader, &self.bounds)?;
                    source.advance(&self.bounds)?;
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
            if source.at == At::Large {
                if hidden {
                    source.next += 1;
                    source.seek_block(&self.bounds);
                    self.top_moved();
                    continue;
                }
                source.load(&self.reader, &self.bounds).await?;
                source.start_block(&self.reader, &self.bounds)?;
                source.advance(&self.bounds)?;
            }
            let value = source.value.take();
            source.advance(&self.bounds)?;
            self.top_moved();
            if !hidden {
                break value;
            }
        };
        Ok(self.last.as_deref().map(|key| (key, value)))
    }
}
