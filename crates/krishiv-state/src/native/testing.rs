// SPDX-License-Identifier: Apache-2.0
//! [`SimpleFiles`]: data files in the plainest form, for tests and measurements of the commit side without the real
//! file format. It applies every rule of [`DataFiles`] by brute force, so it is also what the real one can be compared
//! with. It never merges.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::{Bound, Range};
use std::sync::{Arc, Mutex};

use bytes::{Buf as _, BufMut as _, Bytes, BytesMut};
use futures::future::{BoxFuture, FutureExt as _};
use futures::stream::{self, BoxStream, StreamExt as _, TryStreamExt as _};
use krishiv_common::checksum::crc32c;
use krishiv_types::stream::EpochId;

use super::files::{StateFiles, StoreError};
use super::shared::lock;
use super::types::{
    Cut, CutStamp, DataFiles, FileEntry, Fragment, KeyEnd, MAX_BOUND_BYTES, MergeJob, NextName,
    Row, SlotBounds, Stamp, Valid, Version,
};
use crate::backend::internal;
use crate::key::{KEY_HEAD_BYTES, StateSlot, key_group_of, slot_of};

/// Rows are cut into files of about this size.
const FILE_BYTES: usize = 16 << 20;

/// Data files that hold their rows one after the other.
#[derive(Debug)]
pub struct SimpleFiles {
    files: Arc<dyn StateFiles>,
    /// Everything read so far; files never change.
    read: Mutex<HashMap<Arc<str>, Arc<Fragment>>>,
}

impl SimpleFiles {
    /// Data files in `files`.
    #[must_use]
    pub fn new(files: Arc<dyn StateFiles>) -> Self {
        Self {
            files,
            read: Mutex::default(),
        }
    }

    async fn load(&self, entry: &FileEntry) -> Result<Arc<Fragment>, StoreError> {
        if let Some(there) = lock(&self.read).get(&entry.name) {
            return Ok(Arc::clone(there));
        }
        let bytes = self.files.read(&entry.name, 0..entry.size).await?;
        let part = decode(bytes, entry.footer_crc).ok_or_else(|| StoreError::Damaged {
            file: Arc::clone(&entry.name),
            cause: "its checksum or its rows do not fit".to_owned(),
        })?;
        let part = Arc::new(part);
        lock(&self.read).insert(Arc::clone(&entry.name), Arc::clone(&part));
        Ok(part)
    }

    /// The rows of `version` in `[from, to)`: the newest of each key, unless a cut or a delete mark hides it.
    async fn rows(
        &self,
        version: &Version,
        from: &[u8],
        to: Bound<&[u8]>,
    ) -> Result<BTreeMap<Bytes, Bytes>, StoreError> {
        let mut parts = Vec::with_capacity(version.files.len());
        for entry in &version.files {
            parts.push((entry, self.load(entry).await?));
        }
        let mut cuts: Vec<(Stamp, &Cut)> = Vec::new();
        cuts.extend(
            version
                .cuts
                .iter()
                .map(|c| (c.at.resolve(version.epoch), c)),
        );
        for (entry, part) in &parts {
            let of_file = part.cuts.iter();
            cuts.extend(of_file.map(|c| (c.at.resolve(entry.at.epoch), c)));
        }
        let mut newest: BTreeMap<Bytes, (Stamp, Option<Bytes>)> = BTreeMap::new();
        for (entry, part) in &parts {
            let start = part.rows.partition_point(|(k, _)| &k[..] < from);
            for (key, value) in part.rows.iter().skip(start) {
                let inside = match to {
                    Bound::Included(to) => &key[..] <= to,
                    Bound::Excluded(to) => &key[..] < to,
                    Bound::Unbounded => true,
                };
                if !inside {
                    break;
                }
                let older = newest.get(key).is_some_and(|(at, _)| *at >= entry.at);
                if entry.may_hold(key) && !older {
                    newest.insert(key.clone(), (entry.at, value.clone()));
                }
            }
        }
        newest.retain(|key, (at, _)| !cuts.iter().any(|(cut, c)| cut > at && c.covers(key)));
        Ok((newest.into_iter())
            .filter_map(|(key, (_, value))| Some((key, value?)))
            .collect())
    }
}

fn put(out: &mut BytesMut, bytes: Option<&Bytes>) {
    match bytes {
        Some(b) => {
            out.put_u64(b.len() as u64 + 1);
            out.put_slice(b);
        }
        None => out.put_u64(0),
    }
}

fn encode(rows: &[Row], cuts: &[Cut]) -> Bytes {
    let mut out = BytesMut::new();
    out.put_u64(rows.len() as u64);
    for (key, value) in rows {
        put(&mut out, Some(key));
        put(&mut out, value.as_ref());
    }
    for cut in cuts {
        out.put_u16(cut.slot.0);
        out.put_u32(cut.groups.start);
        out.put_u32(cut.groups.end);
        put(&mut out, Some(&cut.from));
        put(&mut out, cut.to.as_ref());
        match cut.at {
            CutStamp::OfFile { part } => {
                out.put_u8(0);
                out.put_u64(0);
                out.put_u32(part);
            }
            CutStamp::Fixed(at) => {
                out.put_u8(1);
                out.put_u64(at.epoch.0);
                out.put_u32(at.part);
            }
        }
    }
    out.freeze()
}

/// The outer `None` is damage.
fn get(bytes: &mut Bytes) -> Option<Option<Bytes>> {
    let len = usize::try_from(bytes.try_get_u64().ok()?).ok()?;
    match len.checked_sub(1) {
        None => Some(None),
        Some(len) => (len <= bytes.len()).then(|| Some(bytes.split_to(len))),
    }
}

fn decode(mut bytes: Bytes, crc: u32) -> Option<Fragment> {
    if crc32c(&bytes) != crc {
        return None;
    }
    let count = bytes.try_get_u64().ok()?;
    let mut part = Fragment::default();
    for _ in 0..count {
        part.rows.push((get(&mut bytes)??, get(&mut bytes)?));
    }
    while !bytes.is_empty() {
        let slot = StateSlot(bytes.try_get_u16().ok()?);
        let groups = bytes.try_get_u32().ok()?..bytes.try_get_u32().ok()?;
        let (from, to) = (get(&mut bytes)??, get(&mut bytes)?);
        let fixed = bytes.try_get_u8().ok()? == 1;
        let epoch = EpochId(bytes.try_get_u64().ok()?);
        let part_number = bytes.try_get_u32().ok()?;
        part.cuts.push(Cut {
            slot,
            groups,
            from,
            to,
            at: if fixed {
                CutStamp::Fixed(Stamp {
                    epoch,
                    part: part_number,
                })
            } else {
                CutStamp::OfFile { part: part_number }
            },
        });
    }
    Some(part)
}

fn eight(user: &[u8], fill: u8) -> [u8; 8] {
    let mut out = [fill; 8];
    out.iter_mut().zip(user).for_each(|(o, k)| *o = *k);
    out
}

fn entry(name: Arc<str>, at: Stamp, bytes: &Bytes, rows: &[Row], cuts: &[Cut]) -> FileEntry {
    let mut slots: BTreeMap<StateSlot, SlotBounds> = BTreeMap::new();
    for (key, _) in rows {
        let user = key.get(KEY_HEAD_BYTES..).unwrap_or_default();
        let (min, max) = (eight(user, 0), eight(user, 0xff));
        if let Some(slot) = slot_of(key) {
            let bounds = slots.entry(slot).or_insert(SlotBounds {
                from: slot,
                to: slot,
                min,
                max,
            });
            bounds.min = bounds.min.min(min);
            bounds.max = bounds.max.max(max);
        }
    }
    let short = |key: &Bytes| key.slice(..key.len().min(MAX_BOUND_BYTES));
    let last = rows.last().map(|(k, _)| k);
    FileEntry {
        name,
        size: bytes.len() as u64,
        footer_crc: crc32c(bytes),
        at,
        level: 0,
        first: rows.first().map(|(k, _)| short(k)).unwrap_or_default(),
        last: KeyEnd {
            bytes: last.map(short).unwrap_or_default(),
            open: last.is_some_and(|k| k.len() > MAX_BOUND_BYTES),
        },
        rows: rows.len() as u64,
        cuts: u32::try_from(cuts.len()).unwrap_or(u32::MAX),
        slots: slots.into_values().collect(),
        version: 0,
        features: 0,
        largest_block: 0,
        valid: Valid::All,
    }
}

impl DataFiles for SimpleFiles {
    fn write<'a>(
        &'a self,
        at: Stamp,
        part: Fragment,
        names: NextName,
    ) -> BoxFuture<'a, Result<Vec<FileEntry>, StoreError>> {
        async move {
            let mut built = Vec::new();
            let mut rows = &part.rows[..];
            let mut cuts = &part.cuts[..];
            while !rows.is_empty() || !cuts.is_empty() {
                let mut bytes = 0;
                let count = rows
                    .iter()
                    .take_while(|(k, v)| {
                        let fits = bytes < FILE_BYTES;
                        bytes += k.len() + v.as_ref().map_or(0, Bytes::len);
                        fits
                    })
                    .count();
                let (head, rest) = rows.split_at(count);
                let bytes = encode(head, cuts);
                let entry = entry(names(), at, &bytes, head, cuts);
                built.push((entry, bytes));
                rows = rest;
                cuts = &[];
            }
            stream::iter(built.into_iter().map(|(entry, bytes)| async move {
                self.files.create(&entry.name, vec![bytes]).await?;
                Ok::<_, StoreError>(entry)
            }))
            .buffered(4)
            .try_collect()
            .await
        }
        .boxed()
    }

    fn get<'a>(
        &'a self,
        version: &'a Version,
        keys: &'a [&'a [u8]],
    ) -> BoxFuture<'a, Result<Vec<Option<Bytes>>, StoreError>> {
        async move {
            let mut out = Vec::with_capacity(keys.len());
            for key in keys {
                let mut rows = self.rows(version, key, Bound::Included(key)).await?;
                out.push(rows.pop_first().map(|(_, value)| value));
            }
            Ok(out)
        }
        .boxed()
    }

    fn scan(
        &self,
        version: Arc<Version>,
        range: Range<Bytes>,
    ) -> BoxStream<'_, Result<(Bytes, Bytes), StoreError>> {
        let head = |key: &[u8]| key_group_of(key).zip(slot_of(key));
        stream::once(async move {
            let to = Bound::Excluded(&range.end[..]);
            let rows = self.rows(&version, &range.start, to).await?;
            if rows.keys().any(|k| head(k) != head(&range.start)) {
                let e = internal("a state scan left its slot".to_owned());
                return Err(StoreError::from(e));
            }
            Ok(stream::iter(rows.into_iter().map(Ok)))
        })
        .try_flatten()
        .boxed()
    }

    fn pick(&self, _version: &Version, _busy: &HashSet<Arc<str>>) -> Option<MergeJob> {
        None
    }

    fn merge(
        &self,
        _job: MergeJob,
        _names: NextName,
    ) -> BoxFuture<'_, Result<Vec<FileEntry>, StoreError>> {
        futures::future::ready(Err(internal("these files never merge".to_owned()).into())).boxed()
    }
}
