// SPDX-License-Identifier: Apache-2.0
//! Reads of data files: open files, blocks, filter parts and cut pieces, through the cache and with few requests; and
//! the lookup of keys in a version.

use std::collections::BTreeMap;
use std::ops::Range;
use std::pin::pin;
use std::sync::Arc;

use bytes::Bytes;
use futures::stream::{self, Stream, StreamExt, TryStreamExt};
use tokio::sync::Semaphore;

use super::cache::{Cache, OPEN_FILE, Part};
use super::cuts::{Head, clip, split, stamp};
use super::file::block::Block;
use super::file::filter::key_hash;
use super::file::reader::{self, DataFile, Filter};
use super::files::{StateFiles, StoreError};
use super::rows::SortedRows;
use super::types::{Cut, FileEntry, Stamp, Version};
use crate::backend::internal;
use crate::key::StateSlot;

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
    /// As stored.
    Read(Bytes),
}

/// The place of a filter part, and the keys it is asked for with their blocks.
type FilterAsks = (Range<u64>, Vec<(usize, usize)>);

/// Reads files through the cache.
#[derive(Debug, Clone)]
pub(crate) struct Reader {
    files: Arc<dyn StateFiles>,
    cache: Arc<Cache>,
}

fn wrong_part(file: &Arc<str>) -> StoreError {
    internal(format!(
        "state file {file}: two parts in one place of the cache"
    ))
    .into()
}

impl Reader {
    pub(crate) fn new(files: Arc<dyn StateFiles>, cache: Arc<Cache>) -> Self {
        Self { files, cache }
    }

    pub(crate) fn files(&self) -> &dyn StateFiles {
        &*self.files
    }

    /// The open file of `entry`.
    pub(super) async fn open(&self, entry: &FileEntry) -> Result<Arc<DataFile>, StoreError> {
        match self.cache.get(&entry.name, OPEN_FILE) {
            Some(Part::File(file)) => return Ok(file),
            Some(_) => return Err(wrong_part(&entry.name)),
            None => {}
        }
        let _permit = permit().await?;
        self.load(entry).await
    }

    /// Opens the file of `entry` from the storage, also when the cache has it. The caller has a permit.
    pub(super) async fn load(&self, entry: &FileEntry) -> Result<Arc<DataFile>, StoreError> {
        let file = Arc::new(DataFile::open(self.files(), entry).await?);
        self.cache
            .put(&entry.name, OPEN_FILE, Part::File(Arc::clone(&file)));
        Ok(file)
    }

    /// The open files of `entries`, in their order.
    pub(super) async fn open_all(
        &self,
        entries: Vec<Arc<FileEntry>>,
    ) -> Result<Vec<Arc<DataFile>>, StoreError> {
        stream::iter(entries)
            .map(|entry| async move { self.open(&entry).await })
            .buffered(MAX_REQUESTS)
            .try_collect()
            .await
    }

    /// Fetches `wants`, sorted by file and place, in no order: what the cache has first, then request by request.
    pub(super) fn fetch(
        &self,
        wants: Vec<Want>,
    ) -> impl Stream<Item = Result<Vec<(usize, Got)>, StoreError>> + Send + '_ {
        let mut kept = Vec::new();
        let mut requests: Vec<Vec<Want>> = Vec::new();
        for want in wants {
            if let Some(part) = self.cache.get(&want.file, want.at.start) {
                kept.push((want.id, Got::Kept(part)));
                continue;
            }
            match requests.last_mut() {
                Some(request) if joins(request, &want) => request.push(want),
                _ => requests.push(vec![want]),
            }
        }
        let requests = stream::iter(requests)
            .map(|request| self.request(request))
            .buffer_unordered(MAX_REQUESTS);
        stream::iter([Ok(kept)]).chain(requests)
    }

    async fn request(&self, wants: Vec<Want>) -> Result<Vec<(usize, Got)>, StoreError> {
        let (Some(first), Some(last)) = (wants.first(), wants.last()) else {
            return Ok(Vec::new());
        };
        let from = first.at.start;
        let bytes = {
            let _permit = permit().await?;
            reader::read(self.files(), &first.file, from..last.at.end).await?
        };
        let alone = wants.len() == 1;
        (wants.iter())
            .map(|want| {
                let part = want.at.start.checked_sub(from).and_then(|at| {
                    reader::slice(&bytes, at, want.at.end.checked_sub(want.at.start)?)
                });
                let part = part.ok_or_else(|| {
                    internal(format!("state file {}: parts out of order", want.file))
                })?;
                // A slice would keep the bytes of the whole request.
                let part = if alone {
                    part
                } else {
                    Bytes::copy_from_slice(&part)
                };
                Ok((want.id, Got::Read(part)))
            })
            .collect()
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
                    self.cache
                        .put(file.name(), at.start, Part::Block(block.clone()));
                }
                Ok(block)
            }
        }
    }

    /// Block `n` of `file` if the cache has it.
    pub(super) fn kept_block(&self, file: &DataFile, n: usize) -> Option<Got> {
        let at = file.block_at(n)?.start;
        self.cache.get(file.name(), at).map(Got::Kept)
    }

    fn filter(&self, file: &DataFile, at: u64, got: Got) -> Result<Filter, StoreError> {
        match got {
            Got::Kept(Part::Filter(filter)) => Ok(filter),
            Got::Kept(_) => Err(wrong_part(file.name())),
            Got::Read(stored) => {
                let filter = file.filter(&stored)?;
                self.cache
                    .put(file.name(), at, Part::Filter(filter.clone()));
                Ok(filter)
            }
        }
    }

    /// The cuts in the cut blocks of `entries`, limited to the valid part of their file and with fixed stamps. Only
    /// pieces whose slots (first and last) and key groups are `wanted` are read, but all of their cuts come back.
    pub(super) async fn cuts(
        &self,
        entries: Vec<Arc<FileEntry>>,
        wanted: impl Fn((StateSlot, StateSlot), &Range<u32>) -> bool + Send + Sync,
    ) -> Result<Vec<Cut>, StoreError> {
        let mut out = Vec::new();
        if entries.is_empty() {
            return Ok(out);
        }
        let files = self.open_all(entries.clone()).await?;
        let mut from = Vec::new();
        let mut wants = Vec::new();
        for (entry, file) in entries.iter().zip(&files) {
            for at in file.cuts_at(&wanted) {
                wants.push(Want {
                    id: from.len(),
                    file: Arc::clone(&entry.name),
                    at: at.clone(),
                });
                from.push((entry, file, at.start));
            }
        }
        let mut parts = pin!(self.fetch(wants));
        while let Some(batch) = parts.try_next().await? {
            for (id, got) in batch {
                let Some((entry, file, at)) = from.get(id) else {
                    continue;
                };
                let cuts = match got {
                    Got::Kept(Part::Cuts(cuts)) => cuts,
                    Got::Kept(_) => return Err(wrong_part(file.name())),
                    Got::Read(stored) => {
                        let cuts: Arc<[Cut]> = Arc::from(file.raw_cuts(&stored)?);
                        self.cache
                            .put(file.name(), *at, Part::Cuts(Arc::clone(&cuts)));
                        cuts
                    }
                };
                for cut in &*cuts {
                    clip(cut, entry, &mut out);
                }
            }
        }
        Ok(out)
    }

    /// The values of `keys` (sorted) in `version`.
    pub(crate) async fn get(
        &self,
        version: &Version,
        keys: &[&[u8]],
    ) -> Result<Vec<Option<Bytes>>, StoreError> {
        let mut found = vec![None; keys.len()];
        let hidden = self.hidden(version, keys).await?;
        let mut places = self.places(version, keys, &hidden).await?;
        // Newest file first: an older one is read only for the keys that the newer ones turned out not to have.
        let mut open: Vec<usize> = (0..keys.len()).collect();
        while !open.is_empty() {
            let mut blocks: BTreeMap<Place, (Arc<DataFile>, Vec<usize>)> = BTreeMap::new();
            for i in open.drain(..) {
                if let Some((place, file)) = places.get_mut(i).and_then(Vec::pop) {
                    blocks
                        .entry(place)
                        .or_insert_with(|| (file, Vec::new()))
                        .1
                        .push(i);
                }
            }
            let blocks: Vec<_> = blocks.into_iter().collect();
            let wants = (blocks.iter().enumerate())
                .filter_map(|(id, ((_, n), (file, _)))| Some(want(id, file, file.block_at(*n)?)))
                .collect();
            let mut parts = pin!(self.fetch(wants));
            while let Some(batch) = parts.try_next().await? {
                for (id, got) in batch {
                    let Some(((_, n), (file, asked))) = blocks.get(id) else {
                        continue;
                    };
                    let block = self.block(file, *n, got, true)?;
                    for i in asked {
                        let (Some(key), Some(out)) = (keys.get(*i), found.get_mut(*i)) else {
                            continue;
                        };
                        match block.get(key).map_err(|e| e.of(file.name()))? {
                            Some(value) => *out = value.map(|v| compact(v, block.bytes())),
                            None => open.push(*i),
                        }
                    }
                }
            }
        }
        Ok(found)
    }

    /// The rows of `version` in `range`, which lies in one slot of one key group.
    pub(super) async fn scan(
        &self,
        version: &Version,
        range: Range<Bytes>,
    ) -> Result<SortedRows, StoreError> {
        let Some(((group, slot), _)) = split(&range.start) else {
            return Err(internal("a state scan without key group and slot".to_owned()).into());
        };
        let near = |f: &&Arc<FileEntry>| f.valid.contains(group, slot);
        let cut_files = version.files.iter().filter(|f| f.cuts > 0).filter(near);
        let mut cuts = self
            .cuts(cut_files.cloned().collect(), |slots, groups| {
                (slots.0..=slots.1).contains(&slot) && groups.contains(&group)
            })
            .await?;
        cuts.extend(version.cuts.iter().cloned());
        cuts.retain(|cut| cut.slot == slot && cut.groups.contains(&group));
        let files = version.files.iter().filter(near).cloned().collect();
        SortedRows::scan(self.clone(), files, cuts, range.start, range.end).await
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
        let in_files = self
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

    /// For each key the blocks that may have a row of it which is not hidden, the newest file last.
    async fn places(
        &self,
        version: &Version,
        keys: &[&[u8]],
        hidden: &[Option<Stamp>],
    ) -> Result<Vec<Vec<(Place, Arc<DataFile>)>>, StoreError> {
        let mut asked: Vec<(Arc<FileEntry>, Vec<usize>)> = Vec::new();
        for entry in &version.files {
            let from = keys.partition_point(|key| **key < entry.first[..]);
            let near = keys.iter().zip(hidden).enumerate().skip(from);
            let asks: Vec<usize> = near
                .take_while(|(_, (key, _))| !entry.last.is_before(key))
                .filter(|(_, (key, cut))| !(**cut > Some(entry.at)) && entry.may_hold(key))
                .map(|(i, _)| i)
                .collect();
            if !asks.is_empty() {
                asked.push((Arc::clone(entry), asks));
            }
        }
        let files = self
            .open_all(asked.iter().map(|(entry, _)| Arc::clone(entry)).collect())
            .await?;

        // By the place of the filter part: the part, and the keys with their blocks.
        let mut filters: BTreeMap<(usize, u64), FilterAsks> = BTreeMap::new();
        for (f, ((_, asks), file)) in asked.iter().zip(&files).enumerate() {
            for i in asks {
                let block = keys.get(*i).and_then(|key| file.block_of(key));
                let Some((n, at)) = block.and_then(|n| Some((n, file.filter_at(n)?))) else {
                    continue;
                };
                let part = filters
                    .entry((f, at.start))
                    .or_insert_with(|| (at, Vec::new()));
                part.1.push((*i, n));
            }
        }
        let filters: Vec<_> = filters.into_iter().collect();
        let wants = (filters.iter().enumerate())
            .filter_map(|(id, ((f, _), (at, _)))| Some(want(id, files.get(*f)?, at.clone())))
            .collect();
        let hashes: Vec<u64> = keys.iter().map(|key| key_hash(key)).collect();
        let mut places = vec![Vec::new(); keys.len()];
        let mut parts = pin!(self.fetch(wants));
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

/// The number of a file, and of a block in it.
type Place = (usize, usize);

fn want(id: usize, file: &DataFile, at: Range<u64>) -> Want {
    Want {
        id,
        file: Arc::clone(file.name()),
        at,
    }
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
