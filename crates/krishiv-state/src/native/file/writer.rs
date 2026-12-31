// SPDX-License-Identifier: Apache-2.0
//! Builds one data file in memory. The file is created with one request that holds all of its bytes,
//! so they are kept in chunks: a file grows without copying what is there already.

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;

use super::block::BlockBuilder;
use super::cuts::CutsBuilder;
use super::index::{BlockAt, CutsAt, FilterAt, Index};
use super::{CURRENT_VERSION, Footer, FormatError, KNOWN_FEATURES, filter, header};
use crate::key::{KEY_HEAD_BYTES, StateSlot, slot_of};
use crate::native::types::{Cut, FileEntry, KeyEnd, MAX_BOUND_BYTES, SlotBounds, Stamp, Valid};

/// The body a block is ended at. A larger row gets a block of its own.
const BLOCK_BYTES: usize = 16 << 10;
/// The bytes of block bodies one filter part is about.
const FILTER_ROWS_BYTES: usize = 64 << 10;
const CHUNK_BYTES: usize = 1 << 20;
/// More slots than this share bounds.
const MAX_SLOT_BOUNDS: usize = 64;
/// About what an index entry of a block takes in memory beside its key.
const INDEX_ENTRY_BYTES: usize = 64;

/// The bytes of a file while it grows.
#[derive(Debug, Default)]
struct Chunks {
    done: Vec<Bytes>,
    open: Vec<u8>,
    len: u64,
}

impl Chunks {
    fn push(&mut self, bytes: Vec<u8>) {
        self.len += bytes.len() as u64;
        if self.open.len() + bytes.len() > CHUNK_BYTES {
            self.end_chunk();
        }
        if bytes.len() >= CHUNK_BYTES / 4 {
            self.end_chunk();
            self.done.push(Bytes::from(bytes));
        } else {
            self.open.extend_from_slice(&bytes);
        }
    }

    fn end_chunk(&mut self) {
        if !self.open.is_empty() {
            self.done.push(Bytes::from(std::mem::take(&mut self.open)));
        }
    }
}

/// A finished file and what its entry says, without a name and an age.
#[derive(Debug)]
pub(crate) struct BuiltFile {
    /// All bytes, in order.
    pub(crate) chunks: Vec<Bytes>,
    size: u64,
    footer_crc: u32,
    first: Bytes,
    last: KeyEnd,
    footer: Footer,
    slots: Arc<[SlotBounds]>,
}

impl BuiltFile {
    /// The entry of the file under `name`.
    pub(crate) fn entry(&self, name: Arc<str>, at: Stamp, level: u8) -> FileEntry {
        FileEntry {
            name,
            size: self.size,
            footer_crc: self.footer_crc,
            at,
            level,
            first: self.first.clone(),
            last: self.last.clone(),
            rows: self.footer.rows,
            cuts: self.footer.cuts,
            slots: Arc::clone(&self.slots),
            version: self.footer.version,
            features: self.footer.features,
            largest_block: self.footer.largest_block,
            valid: Valid::All,
        }
    }
}

/// Collects the rows and cuts of one file.
#[derive(Debug, Default)]
pub(crate) struct FileWriter {
    out: Chunks,
    block: BlockBuilder,
    index: Index,
    /// The filter parts, which follow the last block.
    filters: Vec<(usize, Vec<u8>)>,
    /// The keys of the open filter part, their first block, and the bytes of its finished blocks.
    hashes: Vec<u64>,
    filter_from: usize,
    filter_rows_bytes: usize,
    cuts: CutsBuilder,
    /// Bytes of filter parts and index entries.
    side_bytes: usize,
    rows: u64,
    deletes: u64,
    largest_block: u32,
    last_key: Vec<u8>,
    /// Smallest and largest user key of each slot, by their first eight bytes.
    bounds: BTreeMap<StateSlot, ([u8; 8], [u8; 8])>,
}

impl FileWriter {
    pub(crate) fn new() -> Self {
        let mut writer = Self::default();
        writer.out.push(header());
        writer
    }

    /// Whether nothing was added.
    pub(crate) const fn is_empty(&self) -> bool {
        self.rows == 0 && self.cuts.cuts() == 0
    }

    /// The bytes of finished blocks and the open one.
    pub(crate) fn row_bytes(&self) -> u64 {
        self.out.len + self.block.body_bytes() as u64
    }

    /// The bytes of the index, the filter parts and the cut block, about.
    pub(crate) fn side_bytes(&self) -> usize {
        self.side_bytes + self.cuts.bytes() + 8 * self.hashes.len()
    }

    /// Adds a range delete.
    pub(crate) fn add_cut(&mut self, cut: &Cut) {
        self.cuts.add(cut);
    }

    /// Adds a row; its full key must be above the last one.
    pub(crate) fn add_row(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<(), FormatError> {
        let (Some(slot), Some(user)) = (slot_of(key), key.get(KEY_HEAD_BYTES..)) else {
            return Err(FormatError::Unsorted("a key without key group and slot"));
        };
        if self.rows > 0 && key <= &self.last_key[..] {
            return Err(FormatError::Unsorted("keys that do not ascend"));
        }
        let row = key.len() + value.map_or(0, <[u8]>::len);
        if !self.block.is_empty() && self.block.body_bytes() + row > BLOCK_BYTES {
            self.end_block()?;
        }
        if self.block.is_empty() {
            self.side_bytes += key.len() + INDEX_ENTRY_BYTES;
            self.index.blocks.push(BlockAt {
                first_key: Bytes::copy_from_slice(key),
                at: 0..0,
            });
        }
        self.block.add(key, value)?;
        self.hashes.push(filter::key_hash(key));
        self.rows += 1;
        self.deletes += u64::from(value.is_none());
        self.last_key.clear();
        self.last_key.extend_from_slice(key);

        let (min, max) = (prefix(user, 0x00), prefix(user, 0xFF));
        let bounds = self.bounds.entry(slot).or_insert((min, max));
        *bounds = (bounds.0.min(min), bounds.1.max(max));
        Ok(())
    }

    fn end_block(&mut self) -> Result<(), FormatError> {
        let (stored, body) = self.block.finish()?;
        self.largest_block = self.largest_block.max(body);
        self.filter_rows_bytes += body as usize;
        let from = self.out.len;
        self.out.push(stored);
        if let Some(block) = self.index.blocks.last_mut() {
            block.at = from..self.out.len;
        }
        if self.filter_rows_bytes >= FILTER_ROWS_BYTES {
            self.end_filter();
        }
        Ok(())
    }

    fn end_filter(&mut self) {
        let part = filter::build(&self.hashes);
        self.side_bytes += part.len();
        self.filters.push((self.filter_from, part));
        self.filter_from = self.index.blocks.len();
        self.filter_rows_bytes = 0;
        self.hashes.clear();
    }

    /// The finished file.
    pub(crate) fn finish(mut self) -> Result<BuiltFile, FormatError> {
        if !self.block.is_empty() {
            self.end_block()?;
        }
        if !self.hashes.is_empty() {
            self.end_filter();
        }
        self.index.last_key = Bytes::copy_from_slice(&self.last_key);
        for (first_block, part) in std::mem::take(&mut self.filters) {
            let from = self.out.len;
            self.out.push(part);
            self.index.filters.push(FilterAt {
                first_block,
                at: from..self.out.len,
            });
        }
        let cuts = self.cuts.cuts();
        for piece in std::mem::take(&mut self.cuts).finish() {
            let from = self.out.len;
            self.out.push(piece.stored);
            self.index.cuts.push(CutsAt {
                at: from..self.out.len,
                slots: piece.slots,
                groups: piece.groups,
            });
        }
        let index_at = self.out.len;
        let index = self.index.encode();
        let index_len = u32::try_from(index.len())
            .map_err(|_| FormatError::TooLarge("an index of 4 GiB".into()))?;
        self.out.push(index);
        let footer = Footer {
            index: (index_at, index_len),
            rows: self.rows,
            deletes: self.deletes,
            cuts,
            largest_block: self.largest_block,
            version: CURRENT_VERSION,
            features: KNOWN_FEATURES,
        };
        let mut end = Vec::new();
        let footer_crc = footer.put(&mut end);
        self.out.push(end);
        self.out.end_chunk();

        let first = self.index.blocks.first().map(|b| &b.first_key[..]);
        Ok(BuiltFile {
            size: self.out.len,
            footer_crc,
            first: shortened(first.unwrap_or_default()),
            last: KeyEnd {
                open: self.last_key.len() > MAX_BOUND_BYTES,
                bytes: shortened(&self.last_key),
            },
            slots: slot_bounds(&self.bounds),
            footer,
            chunks: self.out.done,
        })
    }
}

/// The first eight bytes of `user`, filled up with `fill`.
fn prefix(user: &[u8], fill: u8) -> [u8; 8] {
    let mut out = [fill; 8];
    for (o, b) in out.iter_mut().zip(user) {
        *o = *b;
    }
    out
}

fn shortened(key: &[u8]) -> Bytes {
    Bytes::copy_from_slice(key.get(..MAX_BOUND_BYTES).unwrap_or(key))
}

/// The bounds of all slots, neighbours together if there are more than [`MAX_SLOT_BOUNDS`].
fn slot_bounds(bounds: &BTreeMap<StateSlot, ([u8; 8], [u8; 8])>) -> Arc<[SlotBounds]> {
    let each: Vec<SlotBounds> = bounds
        .iter()
        .map(|(slot, (min, max))| SlotBounds {
            from: *slot,
            to: *slot,
            min: *min,
            max: *max,
        })
        .collect();
    let together = each.len().div_ceil(MAX_SLOT_BOUNDS).max(1);
    each.chunks(together)
        .filter_map(|slots| {
            slots.iter().copied().reduce(|a, b| SlotBounds {
                from: a.from,
                to: b.to,
                min: a.min.min(b.min),
                max: a.max.max(b.max),
            })
        })
        .collect()
}
