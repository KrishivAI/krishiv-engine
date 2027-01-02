// SPDX-License-Identifier: Apache-2.0
//! Reads of data files: open files, blocks, filter parts and cut pieces, through the cache and with few requests; and
//! the lookup of keys in a version.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::ops::Range;
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};

use bytes::Bytes;
use futures::future::{FutureExt, try_join_all};
use futures::stream::{self, Stream, StreamExt, TryStreamExt};
use krishiv_memory::MemoryError;
use tokio::sync::Semaphore;

use super::budget::{Budget, Charge, Stop};
use super::cache::{Cache, OPEN_FILE, Part};
use super::cuts::{CutIndex, Head, clip, split, stamp};
use super::file::block::Block;
use super::file::filter::key_hash;
use super::file::reader::{self, DataFile, Filter, LargeRow};
use super::files::{StateFiles, StoreError};
use super::narrow::{Memory, Rows};
use super::rows::Bounds;
use super::types::{Cut, FileEntry, Stamp, Version};
use crate::backend::internal;
use crate::key::StateSlot;

mod counts;
mod flight;
pub(super) use counts::Kind;
use counts::{Counts, What};
use flight::Flights;

/// Requests at a time, for all stores of the process. A request holds at most [`JOINED_BYTES`] or one larger part.
const MAX_REQUESTS: usize = 16;
static REQUESTS: Semaphore = Semaphore::const_new(MAX_REQUESTS);
/// Parts closer than this are read with one request.
const GAP_BYTES: u64 = 128 << 10;
/// The most that parts are joined to.
const JOINED_BYTES: u64 = 1 << 20;

/// A part of a file to fetch.
#[derive(Debug)]
pub(super) struct Want {
    /// Names the part in the answer.
    pub(super) id: usize,
    pub(super) file: Arc<str>,
    pub(super) at: Range<u64>,
}

/// A fetched part.
#[derive(Debug)]
pub(super) enum Got {
    /// From the cache.
    Kept(Part),
    /// As stored. Who wants it while somebody has it gets the same one.
    Read(Arc<Bytes>),
}

/// Files whose cuts are read at a time.
const CUT_FILES: usize = 8;

/// What a key takes in the lists of one file of a lookup: its number, its place in the list of a filter part, and the
/// block that may have it. The last two lists can be twice as long as what they hold.
pub(super) const ASK_BYTES: usize = 96;
/// What a filter part takes in a lookup besides its keys.
const FILTER_ASK_BYTES: usize = 192;

/// The place of a filter part, and the keys it is asked for with their blocks.
type FilterAsks = (Range<u64>, Vec<(usize, usize)>);

/// Reads files through the cache.
#[derive(Debug, Clone)]
pub(crate) struct Reader {
    files: Arc<dyn StateFiles>,
    budget: Arc<Budget>,
    /// The files being opened, and the parts being read.
    opening: Arc<Flights<DataFile>>,
    reading: Arc<Flights<Bytes>>,
    counts: Arc<Counts>,
    /// Whether the reads are those of a merge, which are counted apart.
    merge: bool,
}

fn wrong_part(file: &Arc<str>) -> StoreError {
    internal(format!(
        "state file {file}: two parts in one place of the cache"
    ))
    .into()
}

impl Reader {
    pub(crate) fn new(files: Arc<dyn StateFiles>, budget: Arc<Budget>) -> Self {
        Self {
            files,
            budget,
            opening: Arc::default(),
            reading: Arc::default(),
            counts: Arc::default(),
            merge: false,
        }
    }

    /// The same reader for a merge.
    pub(super) fn for_merge(&self) -> Self {
        Self {
            merge: true,
            ..self.clone()
        }
    }

    fn count(&self, kind: Kind, what: What, n: usize) {
        self.counts.add(self.merge, kind, what, n as u64);
    }

    /// The totals of all reads by name: see [`Counts::list`].
    #[cfg(feature = "test-store")]
    pub(super) fn counts(&self) -> Vec<(String, u64)> {
        self.counts.list()
    }

    pub(super) fn cache(&self) -> &Cache {
        self.budget.cache()
    }

    pub(super) const fn budget(&self) -> &Arc<Budget> {
        &self.budget
    }

    pub(crate) fn files(&self) -> &dyn StateFiles {
        &*self.files
    }

    /// The open file of `entry`.
    pub(super) async fn open(&self, entry: &FileEntry) -> Result<Arc<DataFile>, StoreError> {
        match self.cache().get(&entry.name, OPEN_FILE) {
            Some(Part::File(file)) => {
                self.count(Kind::Open, What::Cached, 1);
                return Ok(file);
            }
            Some(_) => return Err(wrong_part(&entry.name)),
            None => {}
        }
        let (mut kept, mut own) = (None, false);
        let place = (Arc::clone(&entry.name), OPEN_FILE..OPEN_FILE);
        let seats = self.opening.board(
            &[place],
            |_| {
                kept = self.cache().get(&entry.name, OPEN_FILE);
                kept.is_some()
            },
            |_| {
                own = true;
                let (reader, entry) = (self.clone(), entry.clone());
                let open = async move {
                    let _permit = permit().await?;
                    let file = reader.load(&entry).await?;
                    let (requests, bytes) = file.opened_with(entry.size);
                    reader.count(Kind::Open, What::Requests, requests);
                    reader.count(Kind::Open, What::Bytes, bytes);
                    Ok(vec![file])
                };
                open.boxed()
            },
        );
        let how = match (own, &kept) {
            (true, _) => What::Requested,
            (false, Some(_)) => What::Cached,
            (false, None) => What::Joined,
        };
        self.count(Kind::Open, how, 1);
        match (seats.into_iter().flatten().next(), kept) {
            (Some(seat), _) => seat.part().await,
            (None, Some(Part::File(file))) => Ok(file),
            (None, _) => Err(wrong_part(&entry.name)),
        }
    }

    /// Opens the file of `entry` from the storage, also when the cache has it. The caller has a permit.
    pub(super) async fn load(&self, entry: &FileEntry) -> Result<Arc<DataFile>, StoreError> {
        let file = Arc::new(DataFile::open(self.files(), entry).await?);
        self.cache()
            .put(&entry.name, OPEN_FILE, Part::File(Arc::clone(&file)));
        Ok(file)
    }

    /// The open files of `entries`, each with the number it came with, in their order. At most 16 are open or being
    /// opened beyond those handed out.
    pub(super) fn open_all(
        &self,
        entries: Vec<(usize, Arc<FileEntry>)>,
    ) -> impl Stream<Item = Result<(usize, Arc<DataFile>), StoreError>> + Send + '_ {
        stream::iter(entries)
            .map(move |(n, entry)| async move { Ok((n, self.open(&entry).await?)) })
            .buffered(MAX_REQUESTS)
    }

    /// The value of a large row with `key`, `None` for a delete mark. The caller has the memory for it. The block goes
    /// into the cache if `keep`.
    pub(super) async fn large(
        &self,
        row: &LargeRow,
        key: &[u8],
        keep: bool,
    ) -> Result<Option<Bytes>, StoreError> {
        let got = match self.cache().get(&row.file, row.at.start) {
            Some(part) => {
                self.count(Kind::Block, What::Cached, 1);
                Some(Got::Kept(part))
            }
            None => {
                let want = Want {
                    id: 0,
                    file: Arc::clone(&row.file),
                    at: row.at.clone(),
                };
                let mut got = self.request(vec![want], Kind::Block).await?;
                got.pop().map(|(_, got)| got)
            }
        };
        let block = match got {
            Some(Got::Kept(Part::Block(block))) => block,
            Some(Got::Read(stored)) => {
                let block = row.open(&stored)?;
                if keep {
                    let part = Part::Block(block.clone());
                    self.cache().put(&row.file, row.at.start, part);
                }
                block
            }
            _ => return Err(wrong_part(&row.file)),
        };
        let value = row.value(&block, key)?;
        Ok(value.map(|v| compact(v, block.bytes())))
    }

    /// The bytes `at` of `file`: a piece of a large row, or pieces of a cut block that follow each other.
    pub(super) async fn piece(
        &self,
        file: &Arc<str>,
        at: Range<u64>,
        kind: Kind,
    ) -> Result<Bytes, StoreError> {
        self.count(kind, What::Requested, 1);
        self.count_request(kind, &at);
        let _permit = permit().await?;
        reader::read(self.files(), file, at).await
    }

    fn count_request(&self, kind: Kind, at: &Range<u64>) {
        let bytes = at.end.saturating_sub(at.start);
        self.count(kind, What::Requests, 1);
        self.counts.add(self.merge, kind, What::Bytes, bytes);
    }

    /// Fetches `wants`, all of one kind and sorted by file and place, in no order: what the cache has first, then request by request.
    pub(super) fn fetch(
        &self,
        wants: Vec<Want>,
        kind: Kind,
    ) -> impl Stream<Item = Result<Vec<(usize, Got)>, StoreError>> + Send + '_ {
        let mut kept = Vec::new();
        let mut requests: Vec<Vec<Want>> = Vec::new();
        for want in wants {
            if let Some(part) = self.cache().get(&want.file, want.at.start) {
                kept.push((want.id, Got::Kept(part)));
                continue;
            }
            match requests.last_mut() {
                Some(request) if joins(request, &want) => request.push(want),
                _ => requests.push(vec![want]),
            }
        }
        self.count(kind, What::Cached, kept.len());
        let requests = stream::iter(requests)
            .map(move |request| self.request(request, kind))
            .buffer_unordered(MAX_REQUESTS);
        stream::iter([Ok(kept)]).chain(requests)
    }

    /// The parts `wants`, which are near each other: from the cache, from requests that are out, and the rest with one
    /// new request.
    async fn request(&self, wants: Vec<Want>, kind: Kind) -> Result<Vec<(usize, Got)>, StoreError> {
        let places: Vec<_> = (wants.iter())
            .map(|want| (Arc::clone(&want.file), want.at.clone()))
            .collect();
        let mut out = Vec::with_capacity(wants.len());
        let mut own = 0;
        let seats = self.reading.board(
            &places,
            |n| {
                let part = (wants.get(n))
                    .and_then(|want| Some((want.id, self.cache().get(&want.file, want.at.start)?)));
                let kept = part.is_some();
                out.extend(part.map(|(id, part)| (id, Got::Kept(part))));
                kept
            },
            |mine| {
                own = mine.len();
                let places = mine.iter().filter_map(|n| places.get(*n)).cloned();
                let places: Vec<_> = places.collect();
                if let (Some((_, first)), Some((_, last))) = (places.first(), places.last()) {
                    self.count_request(kind, &(first.start..last.end));
                }
                read_parts(Arc::clone(&self.files), places).boxed()
            },
        );
        self.count(kind, What::Cached, out.len());
        self.count(kind, What::Requested, own);
        let joined = wants.len().saturating_sub(out.len() + own);
        self.count(kind, What::Joined, joined);
        let seats = (wants.iter().zip(seats)).filter_map(|(want, seat)| Some((want.id, seat?)));
        let read = seats
            .map(|(id, seat)| async move { seat.part().await.map(|part| (id, Got::Read(part))) });
        out.extend(try_join_all(read).await?);
        Ok(out)
    }

    /// The block `n` of `file`, which goes into the cache if `keep`.
    pub(super) fn block(
        &self,
        file: &DataFile,
        n: usize,
        got: Got,
        keep: bool,
    ) -> Result<Block, StoreError> {
        match got {
            Got::Kept(Part::Block(block)) => Ok(block),
            Got::Kept(_) => Err(wrong_part(file.name())),
            Got::Read(stored) => {
                let block = file.block(n, &stored)?;
                if let Some(at) = file.block_at(n).filter(|_| keep) {
                    self.cache()
                        .put(file.name(), at.start, Part::Block(block.clone()));
                }
                Ok(block)
            }
        }
    }

    /// Block `n` of `file` if the cache has it.
    pub(super) fn kept_block(&self, file: &DataFile, n: usize) -> Option<Got> {
        let at = file.block_at(n)?.start;
        self.cache().get(file.name(), at).map(Got::Kept)
    }

    fn filter(&self, file: &DataFile, at: u64, got: Got) -> Result<Filter, StoreError> {
        match got {
            Got::Kept(Part::Filter(filter)) => Ok(filter),
            Got::Kept(_) => Err(wrong_part(file.name())),
            Got::Read(stored) => {
                let filter = file.filter(&stored)?;
                self.cache()
                    .put(file.name(), at, Part::Filter(filter.clone()));
                Ok(filter)
            }
        }
    }

    /// The cuts in the cut blocks of `entries`, limited to the valid part of their file and with fixed stamps, and
    /// what they are charged to. Only pieces whose slots (first and last) and key groups are `wanted` are read, but all
    /// of their cuts come back.
    pub(super) async fn cuts(
        &self,
        entries: Vec<Arc<FileEntry>>,
        wanted: impl Fn((StateSlot, StateSlot), &Range<u32>) -> bool + Send + Sync,
    ) -> Result<(Vec<Cut>, Charge), Stop> {
        let charge = Mutex::new(self.budget.cuts());
        let mut out = Vec::new();
        {
            let (wanted, charge) = (&wanted, &charge);
            let mut files = pin!(
                stream::iter(entries)
                    .map(|entry| async move { self.cuts_of(&entry, wanted, charge).await })
                    .buffered(CUT_FILES)
            );
            while let Some(cuts) = files.try_next().await? {
                out.extend(cuts);
            }
        }
        let charge = charge.into_inner().unwrap_or_else(PoisonError::into_inner);
        Ok((out, charge))
    }

    async fn cuts_of(
        &self,
        entry: &FileEntry,
        wanted: &(impl Fn((StateSlot, StateSlot), &Range<u32>) -> bool + Send + Sync),
        charge: &Mutex<Charge>,
    ) -> Result<Vec<Cut>, Stop> {
        let mut out = Vec::new();
        let file = self.open(entry).await?;
        let places: Vec<_> = file.cuts_at(wanted).collect();
        let wants = places.iter().map(|at| want(0, &file, at.clone()));
        let wants = wants.enumerate().map(|(id, want)| Want { id, ..want });
        let mut parts = pin!(self.fetch(wants.collect(), Kind::Cuts));
        while let Some(batch) = parts.try_next().await? {
            for (id, got) in batch {
                let Some(at) = places.get(id) else { continue };
                let cuts = match got {
                    Got::Kept(Part::Cuts(cuts)) => cuts,
                    Got::Kept(_) => return Err(wrong_part(file.name()).into()),
                    Got::Read(stored) => {
                        let cuts: Arc<[Cut]> = Arc::from(file.raw_cuts(&stored)?);
                        self.cache()
                            .put(file.name(), at.start, Part::Cuts(Arc::clone(&cuts)));
                        cuts
                    }
                };
                for cut in &*cuts {
                    keep(clip(cut, entry), charge, &mut out)?;
                }
            }
        }
        Ok(out)
    }

    /// The values of `keys` in `version`, in the order of `keys`, which may be any and may name a key twice.
    pub(crate) async fn get(
        &self,
        version: &Version,
        keys: &[&[u8]],
    ) -> Result<Vec<Option<Bytes>>, StoreError> {
        if keys.is_sorted() {
            return self.get_sorted(version, keys).await;
        }
        // Everything below searches the keys by halves: out of order, a row would be missed without an error, and a
        // range delete would not hide its rows.
        let (sorted, places) = in_order(keys);
        let found = self.get_sorted(version, &sorted).await?;
        (places.into_iter())
            .map(|at| {
                let value = found.get(at).cloned();
                value.ok_or_else(|| internal("a state read lost a key".to_owned()).into())
            })
            .collect()
    }

    /// [`get`](Self::get) for keys in order.
    async fn get_sorted(
        &self,
        version: &Version,
        keys: &[&[u8]],
    ) -> Result<Vec<Option<Bytes>>, StoreError> {
        let hidden = self.hidden(version, keys).await?;
        let mut asks = Asks {
            keys,
            hidden: &hidden,
            found: vec![None; keys.len()],
        };
        let (mut open, mut values) = (self.budget.charge(), self.budget.charge());
        let looked = self.lookup(&version.files, &mut asks, &mut open, &mut values);
        match looked.await {
            Ok(()) => {}
            Err(Stop::Store(e)) => return Err(e),
            Err(Stop::Memory(_)) => {
                // File by file, which needs the reserve only. The values must have room, though. Those found so far
                // go before their charge does: the wait for the reserve can be long.
                asks.found.fill(None);
                drop((open, values));
                let _reserve = self.budget.narrow().await;
                // The reserve has room for one open file.
                let mut open = Charge::fixed(usize::MAX);
                let mut values = self.budget.must(self.budget.sizes.batch);
                for file in &version.files {
                    let file = std::slice::from_ref(file);
                    self.lookup(file, &mut asks, &mut open, &mut values).await?;
                }
            }
        }
        Ok(asks.found.into_iter().map(Option::flatten).collect())
    }

    /// Looks into `files` (newest first) for the keys that are not found yet. What the open
    /// files take goes to `open_files` until this ends, the values stay charged to `values`.
    async fn lookup(
        &self,
        files: &[Arc<FileEntry>],
        asks: &mut Asks<'_>,
        open_files: &mut Charge,
        values: &mut Charge,
    ) -> Result<(), Stop> {
        let keys = asks.keys;
        let mut places = self.places(files, asks, open_files).await?;
        // Newest file first: an older one is read only for the keys that the newer ones turned out not to have.
        let mut open: Vec<usize> = (0..keys.len()).collect();
        while !open.is_empty() {
            let mut blocks: BTreeMap<Place, (Arc<DataFile>, Vec<usize>)> = BTreeMap::new();
            for i in open.drain(..) {
                let Some((place, file)) = places.get_mut(i).and_then(Vec::pop) else {
                    continue;
                };
                // Its key is known to be the one asked for.
                if let Some(row) = file.large_row(place.1) {
                    values.grow(row.bytes())?;
                    if let (Some(key), Some(out)) = (keys.get(i), asks.found.get_mut(i)) {
                        let value = self.large(&row, key, true).await?;
                        // The value holds its block only if that is less than twice as large.
                        let kept = value.as_ref().map_or(0, |v| v.len().saturating_mul(2));
                        values.shrink(row.bytes().saturating_sub(kept));
                        *out = Some(value);
                    }
                    continue;
                }
                let asked = blocks.entry(place).or_insert_with(|| (file, Vec::new()));
                asked.1.push(i);
            }
            let blocks: Vec<_> = blocks.into_iter().collect();
            let wants = (blocks.iter().enumerate())
                .filter_map(|(id, ((_, n), (file, _)))| Some(want(id, file, file.block_at(*n)?)))
                .collect();
            let mut parts = pin!(self.fetch(wants, Kind::Block));
            while let Some(batch) = parts.try_next().await? {
                for (id, got) in batch {
                    let Some(((_, n), (file, asked))) = blocks.get(id) else {
                        continue;
                    };
                    let block = self.block(file, *n, got, true)?;
                    let mut bytes = 0;
                    for i in asked {
                        let (Some(key), Some(out)) = (keys.get(*i), asks.found.get_mut(*i)) else {
                            continue;
                        };
                        match block.get(key).map_err(|e| e.of(file.name()))? {
                            Some(value) => {
                                let value = value.map(|v| compact(v, block.bytes()));
                                bytes += value.as_ref().map_or(0, Bytes::len);
                                *out = Some(value);
                            }
                            None => open.push(*i),
                        }
                    }
                    values.grow(bytes)?;
                }
            }
        }
        open_files.clear();
        Ok(())
    }

    /// The rows of `version` in `range`, which lies in one slot of one key group.
    pub(super) async fn scan(
        &self,
        version: &Version,
        range: Range<Bytes>,
    ) -> Result<Rows, StoreError> {
        let Some(((group, slot), _)) = split(&range.start) else {
            return Err(internal("a state scan without key group and slot".to_owned()).into());
        };
        let near = |f: &&Arc<FileEntry>| f.valid.contains(group, slot);
        let cut_files = version.files.iter().filter(|f| f.cuts > 0).filter(near);
        let (mut cuts, mut cut_charge) = self
            .cuts(cut_files.cloned().collect(), |slots, groups| {
                (slots.0..=slots.1).contains(&slot) && groups.contains(&group)
            })
            .await?;
        cuts.retain(|cut| cut.slot == slot && cut.groups.contains(&group));
        let whole = (version.cuts.iter()).filter(|c| c.slot == slot && c.groups.contains(&group));
        cuts.extend(whole.cloned());
        cut_charge.clear();
        let bytes = cuts.iter().map(cut_bytes).sum();
        cut_charge.grow(bytes).map_err(Stop::from)?;
        let files: Vec<_> = version.files.iter().filter(near).cloned().collect();
        let bounds = Bounds::scan(range.start, range.end, CutIndex::new(cuts), files.len());
        let memory = Memory {
            large: self.budget.row(),
            cuts: cut_charge,
        };
        Rows::new(self.clone(), files, bounds, self.budget.charge(), memory).await
    }

    /// For each key the newest cut that covers it.
    async fn hidden(
        &self,
        version: &Version,
        keys: &[&[u8]],
    ) -> Result<Vec<Option<Stamp>>, StoreError> {
        let mut heads: Vec<(Head, Range<usize>)> = Vec::new();
        for (i, key) in keys.iter().enumerate() {
            let Some((head, _)) = split(key) else {
                return Err(internal("a state key without key group and slot".to_owned()).into());
            };
            match heads.last_mut() {
                Some((last, range)) if *last == head => range.end = i + 1,
                _ => heads.push((head, i..i + 1)),
            }
        }
        let within = |groups: &Range<u32>| {
            let from = heads.partition_point(|((g, _), _)| *g < groups.start);
            let to = heads.partition_point(|((g, _), _)| *g < groups.end);
            heads.get(from..to).unwrap_or_default()
        };
        let cut_files = version.files.iter().filter(|f| f.cuts > 0);
        let (in_files, _charge) = self
            .cuts(cut_files.cloned().collect(), |slots, groups| {
                (within(groups).iter()).any(|((_, s), _)| (slots.0..=slots.1).contains(s))
            })
            .await?;
        let mut hidden = vec![None; keys.len()];
        for cut in version.cuts.iter().chain(&in_files) {
            let at = Some(stamp(cut));
            for (_, range) in within(&cut.groups).iter().filter(|(h, _)| h.1 == cut.slot) {
                let keys = keys.get(range.clone()).unwrap_or_default();
                let from = keys.partition_point(|k| split(k).is_some_and(|k| k.1 < &cut.from[..]));
                let to = cut.to.as_ref().map_or(keys.len(), |to| {
                    keys.partition_point(|k| split(k).is_some_and(|k| k.1 < &to[..]))
                });
                let covered = range.start + from..range.start + to;
                for newest in hidden.get_mut(covered).unwrap_or_default() {
                    *newest = at.max(*newest);
                }
            }
        }
        Ok(hidden)
    }

    /// For each key that is not found yet the blocks that may have a row of it which is not hidden, the newest file
    /// last. What the open files and the lists of keys take goes to `charge`, that of the lists before they are made:
    /// every file can have one of all keys.
    async fn places(
        &self,
        entries: &[Arc<FileEntry>],
        asks: &Asks<'_>,
        charge: &mut Charge,
    ) -> Result<Vec<Vec<(Place, Arc<DataFile>)>>, Stop> {
        let keys = asks.keys;
        let mut asked: Vec<(Arc<FileEntry>, Vec<usize>)> = Vec::new();
        for entry in entries {
            let from = keys.partition_point(|key| **key < entry.first[..]);
            let behind = keys.partition_point(|key| !entry.last.is_before(key));
            let most = behind.saturating_sub(from);
            charge.grow(most.saturating_mul(ASK_BYTES))?;
            let near = keys.iter().zip(asks.hidden).zip(&asks.found);
            let near = near.enumerate().take(behind).skip(from);
            let asks: Vec<usize> = near
                .filter(|(_, ((key, cut), found))| {
                    found.is_none() && !(**cut > Some(entry.at)) && entry.may_hold(key)
                })
                .map(|(i, _)| i)
                .collect();
            charge.shrink(most.saturating_sub(asks.len()).saturating_mul(ASK_BYTES));
            if !asks.is_empty() {
                asked.push((Arc::clone(entry), asks));
            }
        }
        let mut files = Vec::with_capacity(asked.len());
        {
            let entries = asked.iter().map(|(entry, _)| Arc::clone(entry));
            let mut opened = pin!(self.open_all(entries.enumerate().collect()));
            while let Some((_, file)) = opened.try_next().await? {
                charge.grow(file.bytes())?;
                files.push(file);
            }
        }

        // By the place of the filter part: the part, and the keys with their blocks.
        let mut filters: BTreeMap<(usize, u64), FilterAsks> = BTreeMap::new();
        for (f, ((_, asks), file)) in asked.iter().zip(&files).enumerate() {
            for i in asks {
                let block = keys.get(*i).and_then(|key| {
                    let n = file.block_of(key)?;
                    // The index has the only key of a large row.
                    let other =
                        file.is_large(n) && file.first_key(n).is_none_or(|k| k[..] != **key);
                    (!other).then_some(n)
                });
                let Some((n, at)) = block.and_then(|n| Some((n, file.filter_at(n)?))) else {
                    continue;
                };
                let part = match filters.entry((f, at.start)) {
                    Entry::Occupied(part) => part.into_mut(),
                    Entry::Vacant(place) => {
                        charge.grow(FILTER_ASK_BYTES)?;
                        place.insert((at, Vec::new()))
                    }
                };
                part.1.push((*i, n));
            }
        }
        let filters: Vec<_> = filters.into_iter().collect();
        let wants = (filters.iter().enumerate())
            .filter_map(|(id, ((f, _), (at, _)))| Some(want(id, files.get(*f)?, at.clone())))
            .collect();
        let hashes: Vec<u64> = keys.iter().map(|key| key_hash(key)).collect();
        let mut places = vec![Vec::new(); keys.len()];
        let mut parts = pin!(self.fetch(wants, Kind::Filter));
        while let Some(batch) = parts.try_next().await? {
            for (id, got) in batch {
                let Some(((f, at), (_, asks))) = filters.get(id) else {
                    continue;
                };
                let Some(file) = files.get(*f) else { continue };
                let filter = self.filter(file, *at, got)?;
                for (i, n) in asks {
                    if let (Some(hash), Some(places)) = (hashes.get(*i), places.get_mut(*i))
                        && filter.may_contain(*hash)
                    {
                        places.push(((*f, *n), Arc::clone(file)));
                    }
                }
            }
        }
        for places in &mut places {
            // The files of a version are sorted newest first.
            places.sort_unstable_by_key(|(place, _)| std::cmp::Reverse(*place));
        }
        Ok(places)
    }
}

/// The keys of a lookup (sorted), for each the newest cut that covers it, and what was found: the row of the key, which
/// has a value or is a delete mark.
struct Asks<'a> {
    keys: &'a [&'a [u8]],
    hidden: &'a [Option<Stamp>],
    found: Vec<Option<Option<Bytes>>>,
}

/// `keys` in order, each once, and for each of `keys` its place there.
fn in_order<'a>(keys: &[&'a [u8]]) -> (Vec<&'a [u8]>, Vec<usize>) {
    let mut order: Vec<usize> = (0..keys.len()).collect();
    order.sort_unstable_by_key(|n| keys.get(*n));
    let mut sorted: Vec<&[u8]> = Vec::with_capacity(keys.len());
    let mut places = vec![0; keys.len()];
    for n in order {
        let (Some(key), Some(place)) = (keys.get(n), places.get_mut(n)) else {
            continue;
        };
        if sorted.last() != Some(key) {
            sorted.push(key);
        }
        *place = sorted.len() - 1;
    }
    (sorted, places)
}

/// Adds `cuts` to `out`, each charged before the next one is made.
pub(super) fn keep(
    cuts: impl Iterator<Item = Cut>,
    charge: &Mutex<Charge>,
    out: &mut Vec<Cut>,
) -> Result<(), MemoryError> {
    let mut charge = charge.lock().unwrap_or_else(PoisonError::into_inner);
    for cut in cuts {
        charge.grow(cut_bytes(&cut))?;
        out.push(cut);
    }
    Ok(())
}

/// About what a cut takes in a list and its index.
fn cut_bytes(cut: &Cut) -> usize {
    256 + cut.from.len() + cut.to.as_ref().map_or(0, Bytes::len)
}

/// The number of a file, and of a block in it.
type Place = (usize, usize);

fn want(id: usize, file: &DataFile, at: Range<u64>) -> Want {
    Want {
        id,
        file: Arc::clone(file.name()),
        at,
    }
}

/// Reads `places`, sorted and of one file, with one request.
async fn read_parts(
    files: Arc<dyn StateFiles>,
    places: Vec<flight::Place>,
) -> Result<Vec<Arc<Bytes>>, StoreError> {
    let (Some((file, first)), Some((_, last))) = (places.first(), places.last()) else {
        return Ok(Vec::new());
    };
    let bytes = {
        let _permit = permit().await?;
        reader::read(&*files, file, first.start..last.end).await?
    };
    let alone = places.len() == 1;
    (places.iter())
        .map(|(_, at)| {
            let part = at
                .start
                .checked_sub(first.start)
                .and_then(|from| reader::slice(&bytes, from, at.end.checked_sub(at.start)?));
            let part =
                part.ok_or_else(|| internal(format!("state file {file}: parts out of order")))?;
            // A slice would keep the bytes of the whole request.
            Ok(Arc::new(if alone {
                part
            } else {
                Bytes::copy_from_slice(&part)
            }))
        })
        .collect()
}

/// Waits until a request may go out.
pub(super) async fn permit() -> Result<tokio::sync::SemaphorePermit<'static>, StoreError> {
    let closed = |_| internal("the limit on state reads is closed".to_owned()).into();
    REQUESTS.acquire().await.map_err(closed)
}

fn joins(request: &[Want], next: &Want) -> bool {
    let (Some(first), Some(last)) = (request.first(), request.last()) else {
        return false;
    };
    last.file == next.file
        && (next.at.start.checked_sub(last.at.end)).is_some_and(|gap| gap < GAP_BYTES)
        && next.at.end - first.at.start <= JOINED_BYTES
}

/// `value` without the block of `block` bytes around it, if that is much larger.
fn compact(value: Bytes, block: usize) -> Bytes {
    if value.len() < block / 2 {
        Bytes::copy_from_slice(&value)
    } else {
        value
    }
}

#[cfg(test)]
mod tests;
