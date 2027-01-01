// SPDX-License-Identifier: Apache-2.0
//! Builds one data file in memory. The file is created with one request that holds all of its bytes,
//! so they are kept in chunks: a file grows without copying what is there already. Only a merge with very large rows
//! takes its bytes away while it grows ([`FileWriter::part`]).

use std::collections::BTreeMap;
use std::sync::Arc;

use bytes::Bytes;

use super::block::{self, BlockBuilder, MAX_COMPRESSED_BODY};
use super::cuts::CutsBuilder;
use super::index::{BlockAt, CutsAt, FilterAt, Index};
use super::reader::DataFile;
use super::wire::{add_crc, crc_of};
use super::{
    CURRENT_VERSION, Footer, FormatError, KNOWN_FEATURES, MAX_NAME_BYTES, Sums, filter, header,
};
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
    /// All bytes of the file so far, and those of them that were taken away.
    len: u64,
    taken: u64,
}

impl Chunks {
    fn push(&mut self, bytes: impl Into<Bytes>) {
        let bytes = bytes.into();
        self.len += bytes.len() as u64;
        if self.open.len() + bytes.len() > CHUNK_BYTES {
            self.end_chunk();
        }
        if bytes.len() >= CHUNK_BYTES / 4 {
            self.end_chunk();
            self.done.push(bytes);
        } else {
            self.open.extend_from_slice(&bytes);
        }
    }

    fn end_chunk(&mut self) {
        if !self.open.is_empty() {
            self.done.push(Bytes::from(std::mem::take(&mut self.open)));
        }
    }

    /// Takes away the first `bytes` bytes that are left, if there are so many.
    fn part(&mut self, bytes: u64) -> Option<Vec<Bytes>> {
        if self.len - self.taken < bytes {
            return None;
        }
        self.end_chunk();
        self.taken += bytes;
        let (mut left, mut whole) = (bytes, 0);
        for chunk in &self.done {
            match left.checked_sub(chunk.len() as u64) {
                Some(rest) => left = rest,
                None => break,
            }
            whole += 1;
        }
        let mut part: Vec<Bytes> = self.done.drain(..whole).collect();
        if let (Some(chunk), Ok(left)) = (self.done.first_mut(), usize::try_from(left))
            && left > 0
        {
            part.push(chunk.split_to(left));
        }
        Some(part)
    }
}

/// A finished file and what its entry says, without an age.
#[derive(Debug)]
pub(crate) struct BuiltFile {
    /// All bytes that no [`part`](FileWriter::part) took, in order.
    pub(crate) chunks: Vec<Bytes>,
    size: u64,
    footer_crc: u32,
    first: Bytes,
    last: KeyEnd,
    footer: Footer,
    index: Index,
    cut_bytes: u64,
    slots: Arc<[SlotBounds]>,
}

impl BuiltFile {
    /// The file as [`DataFile::open`] would open it, without a request. It takes the index, so this works once.
    pub(crate) fn take_file(&mut self) -> DataFile {
        DataFile::written(self.footer.clone(), std::mem::take(&mut self.index))
    }

    /// The entry of the file.
    pub(crate) fn entry(&self, at: Stamp, level: u8) -> FileEntry {
        FileEntry {
            name: Arc::clone(&self.footer.name),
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
            cuts_applied: None,
            cut_bytes: self.cut_bytes,
        }
    }
}

/// Collects the rows and cuts of one file.
#[derive(Debug, Default)]
pub(crate) struct FileWriter {
    out: Chunks,
    sums: Sums,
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
    /// The index entries among them.
    index_bytes: usize,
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

    /// The bytes of the index entries of blocks, about.
    pub(crate) const fn index_bytes(&self) -> usize {
        self.index_bytes
    }

    /// Adds a range delete.
    pub(crate) fn add_cut(&mut self, cut: &Cut) {
        self.cuts.add(cut);
    }

    /// Takes the first `bytes` bytes of the file that no one took yet, if it has so many. They never change.
    pub(crate) fn part(&mut self, bytes: u64) -> Option<Vec<Bytes>> {
        self.out.part(bytes)
    }

    /// Makes room for a row of `key` in the open block or starts one, and notes all but the value.
    fn start_row(&mut self, key: &[u8], row: usize) -> Result<(), FormatError> {
        let (Some(slot), Some(user)) = (slot_of(key), key.get(KEY_HEAD_BYTES..)) else {
            return Err(FormatError::Unsorted("a key without key group and slot"));
        };
        if self.rows > 0 && key <= &self.last_key[..] {
            return Err(FormatError::Unsorted("keys that do not ascend"));
        }
        if !self.block.is_empty() && self.block.body_bytes() + row > BLOCK_BYTES {
            self.end_block()?;
        }
        if self.block.is_empty() {
            self.index_bytes += key.len() + INDEX_ENTRY_BYTES;
            self.side_bytes += key.len() + INDEX_ENTRY_BYTES;
            self.index.blocks.push(BlockAt {
                first_key: Bytes::copy_from_slice(key),
                large: row > BLOCK_BYTES,
                at: 0..0,
            });
        }
        self.hashes.push(filter::key_hash(key));
        self.rows += 1;
        self.last_key.clear();
        self.last_key.extend_from_slice(key);

        let (min, max) = (prefix(user, 0x00), prefix(user, 0xFF));
        let bounds = self.bounds.entry(slot).or_insert((min, max));
        *bounds = (bounds.0.min(min), bounds.1.max(max));
        Ok(())
    }

    /// Adds a row; its full key must be above the last one. A large value is kept as it is, not copied.
    pub(crate) fn add_row(&mut self, key: &[u8], value: Option<&Bytes>) -> Result<(), FormatError> {
        self.start_row(key, key.len() + value.map_or(0, Bytes::len))?;
        self.deletes += u64::from(value.is_none());
        match value.filter(|v| v.len() > MAX_COMPRESSED_BODY) {
            Some(value) => {
                let (before, behind, body) = block::around(key, value)?;
                let from = self.out.len;
                self.out.push(before);
                self.out.push(value.clone());
                self.sums.blocks = add_crc(self.sums.blocks, &behind);
                self.out.push(behind);
                self.block_added(from, body);
            }
            None => self.block.add(key, value.map(|v| &v[..]))?,
        }
        Ok(())
    }

    /// Starts a row that has a value and a block of its own, whose stored bytes, `stored` of them, follow with
    /// [`copy`](Self::copy). Returns what [`end_copy`](Self::end_copy) asks for.
    pub(crate) fn start_copy(&mut self, key: &[u8], stored: u64) -> Result<u64, FormatError> {
        self.start_row(key, usize::try_from(stored).unwrap_or(usize::MAX))?;
        Ok(self.out.len)
    }

    /// Adds the next stored bytes of the row at hand.
    pub(crate) fn copy(&mut self, piece: Bytes) {
        self.out.push(piece);
    }

    /// Ends the row whose block starts at `from` and has a body of `body` bytes; `last` are its last bytes.
    pub(crate) fn end_copy(&mut self, from: u64, body: u32, last: &[u8]) {
        self.sums.blocks = add_crc(self.sums.blocks, last);
        self.block_added(from, body);
    }

    fn end_block(&mut self) -> Result<(), FormatError> {
        let (stored, body) = self.block.finish()?;
        let from = self.out.len;
        self.sums.blocks = add_crc(self.sums.blocks, &stored);
        self.out.push(stored);
        self.block_added(from, body);
        Ok(())
    }

    /// Notes the block that starts at `from` and is the last of `out`.
    fn block_added(&mut self, from: u64, body: u32) {
        self.largest_block = self.largest_block.max(body);
        self.filter_rows_bytes += body as usize;
        if let Some(block) = self.index.blocks.last_mut() {
            block.at = from..self.out.len;
        }
        if self.filter_rows_bytes >= FILTER_ROWS_BYTES {
            self.end_filter();
        }
    }

    fn end_filter(&mut self) {
        let part = filter::build(&self.hashes);
        self.side_bytes += part.len();
        self.filters.push((self.filter_from, part));
        self.filter_from = self.index.blocks.len();
        self.filter_rows_bytes = 0;
        self.hashes.clear();
    }

    /// The finished file, which holds `name` and can only be used under it.
    pub(crate) fn finish(mut self, name: Arc<str>) -> Result<BuiltFile, FormatError> {
        if name.len() > MAX_NAME_BYTES {
            return Err(FormatError::TooLarge(format!(
                "a name of {} bytes",
                name.len()
            )));
        }
        if !self.block.is_empty() {
            self.end_block()?;
        }
        if !self.hashes.is_empty() {
            self.end_filter();
        }
        self.index.last_key = Bytes::copy_from_slice(&self.last_key);
        for (first_block, part) in std::mem::take(&mut self.filters) {
            let from = self.out.len;
            self.sums.sides = add_crc(self.sums.sides, &part);
            self.out.push(part);
            self.index.filters.push(FilterAt {
                first_block,
                at: from..self.out.len,
            });
        }
        let (cuts, cut_bytes) = (self.cuts.cuts(), self.cuts.charged());
        for piece in std::mem::take(&mut self.cuts).finish() {
            let from = self.out.len;
            self.sums.sides = add_crc(self.sums.sides, &piece.stored);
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
        self.sums.index = crc_of(&index);
        self.out.push(index);
        let footer = Footer {
            name,
            sums: self.sums,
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
            cut_bytes,
            footer_crc,
            first: shortened(first.unwrap_or_default()),
            last: KeyEnd {
                open: self.last_key.len() > MAX_BOUND_BYTES,
                bytes: shortened(&self.last_key),
            },
            slots: slot_bounds(&self.bounds),
            footer,
            index: self.index,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::encode_key;
    use crate::native::file::block::Block;
    use crate::native::file::{HEADER_BYTES, check_header};
    use crate::native::types::{CutStamp, LAST_PART};
    use crate::snapshot::KeyGroup;
    use krishiv_types::stream::EpochId;

    fn key(group: u32, slot: u16, user: &[u8]) -> Bytes {
        encode_key(KeyGroup::new(group).unwrap(), StateSlot(slot), user)
    }

    fn at() -> Stamp {
        Stamp {
            epoch: EpochId(5),
            part: LAST_PART,
        }
    }

    fn whole(built: &BuiltFile) -> Bytes {
        Bytes::from(built.chunks.concat())
    }

    fn part(file: &Bytes, at: &std::ops::Range<u64>) -> Bytes {
        file.slice(usize::try_from(at.start).unwrap()..usize::try_from(at.end).unwrap())
    }

    /// The footer and index of a finished file.
    fn parts(file: &Bytes) -> (Footer, u32, Index) {
        let size = file.len() as u64;
        let (footer, crc) = Footer::read(file, size).unwrap();
        check_header(&file[..HEADER_BYTES], &footer).unwrap();
        let (from, len) = footer.index;
        let index = Index::decode(&part(file, &(from..from + u64::from(len))), from).unwrap();
        (footer, crc, index)
    }

    /// Rows this large are not compressed, so both files have the same layout.
    #[test]
    fn files_of_one_layout_have_the_same_sums_only_with_the_same_bytes() {
        let sums = |byte: u8, user: &[u8]| {
            let mut writer = FileWriter::new();
            let value = Bytes::from(vec![byte; 2 << 20]);
            writer.add_row(&key(1, 1, user), Some(&value)).unwrap();
            let built = writer.finish(Arc::from("a")).unwrap();
            (built.size, built.footer.sums)
        };
        let ((size, a), (same_size, b)) = (sums(7, b"k"), sums(8, b"k"));
        assert_eq!((size, a), sums(7, b"k"));
        assert_eq!((size, a.sides, a.index), (same_size, b.sides, b.index));
        assert_ne!(a.blocks, b.blocks);
        let (same_size, c) = sums(7, b"l");
        assert_eq!(size, same_size);
        assert!(a.blocks != c.blocks && a.sides != c.sides && a.index != c.index);
    }

    #[test]
    fn a_file_holds_its_rows_filters_cuts_and_bounds() {
        let mut writer = FileWriter::new();
        assert!(writer.is_empty());
        let mut rows = Vec::new();
        for group in 0..4u32 {
            for slot in 1..3u16 {
                for i in 0..2_000u32 {
                    let mut user = i.to_be_bytes().to_vec();
                    user.extend_from_slice(b"-the-rest-of-the-key");
                    let value = (i % 9 != 0).then(|| Bytes::from(vec![7u8; i as usize % 60]));
                    rows.push((key(group, slot, &user), value));
                }
            }
        }
        // One row far above the size of a block.
        rows.push((key(5, 1, b"big"), Some(Bytes::from(vec![9u8; 3 << 20]))));
        for (k, v) in &rows {
            writer.add_row(k, v.as_ref()).unwrap();
        }
        let cut = Cut {
            slot: StateSlot(2),
            groups: 1..3,
            from: Bytes::new(),
            to: None,
            at: CutStamp::OfFile { part: 4 },
        };
        writer.add_cut(&cut);
        let built = writer.finish(Arc::from("a")).unwrap();
        let file = whole(&built);
        let entry = built.entry(at(), 0);
        let (footer, crc, index) = parts(&file);
        assert_eq!(built.index, index);
        assert_eq!((entry.size, entry.footer_crc), (file.len() as u64, crc));
        assert_eq!((entry.rows, entry.cuts), (rows.len() as u64, 1));

        let mut back = Vec::new();
        for (n, at) in index.blocks.iter().enumerate() {
            let block = Block::open(&part(&file, &at.at), footer.largest_block).unwrap();
            let filter = &index.filters[index.filter_of(n).unwrap()];
            let bits = part(&file, &filter.at);
            let bits = filter::open(&bits).unwrap();
            let mut cursor = block.cursor();
            let mut first = true;
            while let Some((k, v)) = cursor.advance().unwrap() {
                assert!(!std::mem::take(&mut first) || k == at.first_key);
                assert!(filter::may_contain(bits, filter::key_hash(k)));
                assert_eq!(index.block_of(k), Some(n));
                assert!(entry.may_hold(k));
                back.push((Bytes::copy_from_slice(k), v));
            }
        }
        assert!(back == rows, "the rows differ");
        assert_eq!(
            footer.deletes,
            rows.iter().filter(|r| r.1.is_none()).count() as u64
        );
        assert_eq!(index.last_key, rows.last().unwrap().0);
        assert_eq!(index.cuts.len(), 1);
        assert_eq!(
            super::super::cuts::decode(&part(&file, &index.cuts[0].at)).unwrap(),
            [cut]
        );
        assert_eq!(entry.slots.len(), 2);
        assert_eq!(entry.slots[0].max, *b"big\xff\xff\xff\xff\xff");
        assert_eq!(entry.slots[1].min, *b"\0\0\0\0-the");
    }

    #[test]
    fn a_file_with_only_cuts_and_long_keys_have_bounds() {
        let mut writer = FileWriter::new();
        writer.add_cut(&Cut {
            slot: StateSlot(1),
            groups: 0..9,
            from: Bytes::new(),
            to: None,
            at: CutStamp::OfFile { part: 0 },
        });
        assert!(!writer.is_empty());
        let built = writer.finish(Arc::from("cuts")).unwrap();
        let entry = built.entry(at(), 0);
        assert_eq!((entry.rows, entry.cuts), (0, 1));
        assert!(entry.first.is_empty() && entry.last.bytes.is_empty() && !entry.last.open);
        assert!(parts(&whole(&built)).2.blocks.is_empty());

        let mut writer = FileWriter::new();
        let long = key(3, 1, &[5; 900]);
        writer.add_row(&long, None).unwrap();
        let entry = writer.finish(Arc::from("l")).unwrap().entry(at(), 0);
        assert!(entry.first.len() == MAX_BOUND_BYTES && entry.last.open);
        assert!(entry.may_hold(&long) && !entry.may_hold(&key(3, 1, &[6])));
    }

    #[test]
    fn rows_out_of_order_or_without_a_head_are_refused() {
        let mut writer = FileWriter::new();
        assert!(writer.add_row(b"abc", None).is_err());
        writer.add_row(&key(1, 1, b"b"), None).unwrap();
        for bad in [key(1, 1, b"b"), key(1, 1, b"a"), key(0, 9, b"z")] {
            assert!(matches!(
                writer.add_row(&bad, None),
                Err(FormatError::Unsorted(_))
            ));
        }
    }

    #[test]
    fn more_than_64_slots_share_bounds() {
        let mut writer = FileWriter::new();
        for slot in 0..200u16 {
            writer
                .add_row(&key(0, slot, &slot.to_be_bytes()), None)
                .unwrap();
        }
        let entry = writer.finish(Arc::from("s")).unwrap().entry(at(), 0);
        assert!(entry.slots.len() <= MAX_SLOT_BOUNDS);
        for slot in 0..200u16 {
            let b = entry
                .slots
                .iter()
                .find(|b| (b.from.0..=b.to.0).contains(&slot))
                .unwrap();
            assert!(b.min[..2] <= slot.to_be_bytes()[..] && slot.to_be_bytes()[..] <= b.max[..2]);
        }
    }
}
