// SPDX-License-Identifier: Apache-2.0
//! Opens a data file and decodes its parts. A file does not know its own epoch: that is only in the entry of the
//! manifest, and so is every cut's stamp resolved with it.

use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use krishiv_common::checksum::crc32c_append;

use super::block::{Block, MAX_COMPRESSED_BODY, OneRow, TAIL_OF_ONE};
use super::index::{CutsAt, Index};
use super::wire::{add_crc, crc_of};
use super::{Footer, FormatError, HEADER_BYTES, Sums, TAIL_BYTES, check_header, cuts, filter};
use crate::backend::internal;
use crate::key::StateSlot;
use crate::native::files::{StateFiles, StoreError};
use crate::native::types::{Cut, CutStamp, FileEntry};

/// The first request reads this much from the end: footer and index of most files.
const END_BYTES: u64 = 64 << 10;
/// A check of a whole file reads this much at a time, or one larger block.
pub(crate) const AHEAD_BYTES: u64 = 1 << 20;

impl FormatError {
    /// This error as one about the file `file`.
    pub(crate) fn of(self, file: &Arc<str>) -> StoreError {
        let file = Arc::clone(file);
        match self {
            Self::Damaged { .. } => StoreError::Damaged {
                file,
                cause: self.to_string(),
            },
            Self::Version { version, features } => StoreError::Version {
                file,
                version,
                features,
            },
            Self::Unsorted(_) | Self::TooLarge(_) => {
                internal(format!("state file {file}: {self}")).into()
            }
        }
    }
}

/// An open data file: its footer and its index.
#[derive(Debug)]
pub(crate) struct DataFile {
    name: Arc<str>,
    footer: Footer,
    index: Index,
}

impl DataFile {
    /// Reads and checks the end of the file of `entry`.
    pub(crate) async fn open(
        files: &dyn StateFiles,
        entry: &FileEntry,
    ) -> Result<Self, StoreError> {
        let damaged = |why: &str| FormatError::damaged("the file", why).of(&entry.name);
        let from = entry.size.saturating_sub(END_BYTES);
        let end = read(files, &entry.name, from..entry.size).await?;
        let (footer, crc) = Footer::read(&end, entry.size).map_err(|e| e.of(&entry.name))?;
        // Another file under this name can be intact in itself.
        if crc != entry.footer_crc {
            return Err(damaged("its footer is not the one the manifest names"));
        }
        if footer.name != entry.name {
            return Err(damaged(&format!("it was written as {}", footer.name)));
        }
        let same = footer.rows == entry.rows
            && footer.cuts == entry.cuts
            && footer.largest_block == entry.largest_block
            && footer.version == entry.version
            && footer.features == entry.features;
        if !same {
            return Err(damaged("its footer differs from its manifest entry"));
        }
        let (index_at, len) = footer.index;
        // `Footer::read` has checked that the index ends inside the file.
        let index_range = index_at..index_at.saturating_add(u64::from(len));
        let framed = match index_at.checked_sub(from) {
            Some(at) => slice(&end, at, u64::from(len))
                .ok_or_else(|| damaged("its index lies outside of it"))?,
            None => read(files, &entry.name, index_range).await?,
        };
        if crc_of(&framed) != footer.sums.index {
            return Err(damaged("its index is not the one of its footer"));
        }
        let index = Index::decode(&framed, index_at).map_err(|e| e.of(&entry.name))?;
        if index.blocks.is_empty() != (footer.rows == 0) {
            return Err(damaged("its row count does not match its blocks"));
        }
        // Bounds that are too narrow would make lookups pass the file by.
        let first = index.blocks.first().map(|b| &b.first_key);
        if first
            .is_some_and(|key| key[..] < entry.first[..] || entry.last.is_before(&index.last_key))
        {
            return Err(damaged(
                "it has keys outside the bounds of its manifest entry",
            ));
        }
        Ok(Self {
            name: Arc::clone(&entry.name),
            footer,
            index,
        })
    }

    /// The requests that [`open`](Self::open) makes for this file of `size` bytes, and their bytes.
    pub(crate) fn opened_with(&self, size: u64) -> (usize, usize) {
        let end = size.min(END_BYTES);
        let (index_at, len) = self.footer.index;
        let (requests, bytes) = if index_at < size - end {
            (2, end.saturating_add(u64::from(len)))
        } else {
            (1, end)
        };
        (requests, usize::try_from(bytes).unwrap_or(usize::MAX))
    }

    /// The file that was just written with `footer` and `index`.
    pub(super) fn written(footer: Footer, index: Index) -> Self {
        Self {
            name: Arc::clone(&footer.name),
            footer,
            index,
        }
    }

    /// The name of the file.
    pub(crate) const fn name(&self) -> &Arc<str> {
        &self.name
    }

    /// The memory the open file takes, about.
    pub(crate) fn bytes(&self) -> usize {
        size_of::<Self>() + self.index.bytes()
    }

    /// The number of blocks.
    pub(crate) const fn blocks(&self) -> usize {
        self.index.blocks.len()
    }

    /// The first key of block `n`.
    pub(crate) fn first_key(&self, n: usize) -> Option<&Bytes> {
        self.index.blocks.get(n).map(|b| &b.first_key)
    }

    /// The last key; empty without rows.
    pub(crate) const fn last_key(&self) -> &Bytes {
        &self.index.last_key
    }

    /// The block that has `key` if the file has it.
    pub(crate) fn block_of(&self, key: &[u8]) -> Option<usize> {
        self.index.block_of(key)
    }

    /// The memory that walking the rows takes, about: a block as stored and decoded (each less than twice the block
    /// size, except for a large row) and copies of its longest key.
    pub(crate) fn walk_bytes(&self) -> usize {
        // A key above the block size makes its row a block, whose first key it is.
        let longest = self.index.blocks.iter().map(|b| b.first_key.len()).max();
        (64 << 10) + 3 * longest.unwrap_or_default()
    }

    /// The blocks that may have keys of `[from, to)`, or of all from `from` on.
    pub(crate) fn blocks_in(&self, from: &[u8], to: Option<&[u8]>) -> Range<usize> {
        self.index.blocks_in(from, to)
    }

    /// Where block `n` is.
    pub(crate) fn block_at(&self, n: usize) -> Option<Range<u64>> {
        self.index.blocks.get(n).map(|b| b.at.clone())
    }

    /// Whether block `n` is a single large row, whose key is the block's first key.
    pub(crate) fn is_large(&self, n: usize) -> bool {
        self.index.blocks.get(n).is_some_and(|b| b.large)
    }

    /// Where the filter part of block `n` is.
    pub(crate) fn filter_at(&self, n: usize) -> Option<Range<u64>> {
        let part = self.index.filters.get(self.index.filter_of(n)?)?;
        Some(part.at.clone())
    }

    /// Where all filter parts are.
    pub(crate) fn filters_at(&self) -> impl Iterator<Item = Range<u64>> {
        self.index.filters.iter().map(|part| part.at.clone())
    }

    /// Where the pieces of the cut block are whose slots (first and last) and key groups are `wanted`.
    pub(crate) fn cuts_at(
        &self,
        wanted: impl Fn((StateSlot, StateSlot), &Range<u32>) -> bool,
    ) -> impl Iterator<Item = Range<u64>> {
        (self.index.cuts.iter())
            .filter(move |p: &&CutsAt| wanted(p.slots, &p.groups))
            .map(|p| p.at.clone())
    }

    /// Checks and decodes the stored bytes of block `n`.
    pub(crate) fn block(&self, n: usize, stored: &Bytes) -> Result<Block, StoreError> {
        let of = |e: FormatError| e.of(&self.name);
        let block = Block::open(stored, self.footer.largest_block).map_err(of)?;
        // An intact block in the wrong place would answer for keys it does not have.
        let first = self.index.blocks.get(n).map(|b| &b.first_key[..]);
        let mut cursor = block.cursor();
        let same = cursor.advance().map_err(of)?.map(|(key, _)| key) == first;
        if !same || first.is_none() {
            let why = "its first key is not the one in the index";
            return Err(of(FormatError::damaged("a block", why)));
        }
        if self.is_large(n) && cursor.advance().map_err(of)?.is_some() {
            let why = "it has more than the one row the index says";
            return Err(of(FormatError::damaged("a block", why)));
        }
        Ok(block)
    }

    /// Block `n`, which is a large row, to be read on its own.
    pub(crate) fn large_row(&self, n: usize) -> Option<LargeRow> {
        let block = self.index.blocks.get(n).filter(|b| b.large)?;
        Some(LargeRow {
            file: Arc::clone(&self.name),
            at: block.at.clone(),
            largest: self.footer.largest_block,
        })
    }

    /// Checks the stored bytes of a filter part.
    pub(crate) fn filter(&self, stored: &Bytes) -> Result<Filter, StoreError> {
        let bits = filter::open(stored).map_err(|e| e.of(&self.name))?.len();
        Ok(Filter(stored.slice(..bits)))
    }

    /// Checks and decodes a piece of the cut block, the stamps as stored.
    pub(crate) fn raw_cuts(&self, stored: &Bytes) -> Result<Vec<Cut>, StoreError> {
        Self::cuts_in(&self.name, stored)
    }

    /// Like [`raw_cuts`](Self::raw_cuts), for a piece of the file `name` that is not open any more.
    pub(crate) fn cuts_in(name: &Arc<str>, stored: &Bytes) -> Result<Vec<Cut>, StoreError> {
        cuts::decode(stored).map_err(|e| e.of(name))
    }

    /// Like [`raw_cuts`](Self::raw_cuts), but the cuts get their epoch from `entry`, the file's own.
    pub(crate) fn cuts(&self, entry: &FileEntry, stored: &Bytes) -> Result<Vec<Cut>, StoreError> {
        let mut cuts = self.raw_cuts(stored)?;
        for cut in &mut cuts {
            cut.at = CutStamp::Fixed(cut.at.resolve(entry.at.epoch));
        }
        Ok(cuts)
    }

    /// Reads all of the file and checks every part, the header too, against the footer and the index.
    pub(crate) async fn check(
        &self,
        files: &dyn StateFiles,
        entry: &FileEntry,
    ) -> Result<(), StoreError> {
        let of = |e: FormatError| e.of(&self.name);
        let damaged = |why: &str| of(FormatError::damaged("the file", why));
        let header = read(files, &self.name, 0..HEADER_BYTES as u64).await?;
        check_header(&header, &self.footer).map_err(of)?;
        let mut rows_sum = Sum {
            at: HEADER_BYTES as u64,
            sum: 0,
        };

        // Filter parts and blocks each lie in order, but not next to each other.
        let (index_at, index_len) = self.footer.index;
        let end = index_at.saturating_add(index_len.into());
        let rows_end = self
            .index
            .blocks
            .last()
            .map_or(HEADER_BYTES as u64, |b| b.at.end);
        let mut side_sum = Sum {
            at: rows_end,
            sum: 0,
        };
        let mut blocks = Ahead::new(files, &self.name, rows_end);
        let mut filters = Ahead::new(files, &self.name, end);
        let (mut rows, mut deletes) = (0u64, 0u64);
        let mut last: Vec<u8> = Vec::new();
        let mut open_filter: Option<(Range<u64>, Filter)> = None;
        for (n, at) in self.index.blocks.iter().enumerate() {
            let stored = blocks.read(at.at.clone()).await?;
            rows_sum.add(&at.at, &stored).map_err(of)?;
            let block = self.block(n, &stored)?;
            let part_at = self
                .filter_at(n)
                .ok_or_else(|| damaged("a block has no filter part"))?;
            let filter = match open_filter.take() {
                Some((at, filter)) if at == part_at => filter,
                _ => {
                    let stored = filters.read(part_at.clone()).await?;
                    side_sum.add(&part_at, &stored).map_err(of)?;
                    self.filter(&stored)?
                }
            };
            let mut cursor = block.cursor();
            while let Some((key, value)) = cursor.advance().map_err(of)? {
                if rows > 0 && key <= &last[..] {
                    return Err(damaged("its keys are not in order"));
                }
                if !filter.may_contain(filter::key_hash(key)) {
                    return Err(damaged("a filter part misses a key"));
                }
                last.clear();
                last.extend_from_slice(key);
                rows += 1;
                deletes += u64::from(value.is_none());
            }
            open_filter = Some((part_at, filter));
        }
        let mut cuts = 0;
        for piece in &self.index.cuts {
            let stored = filters.read(piece.at.clone()).await?;
            side_sum.add(&piece.at, &stored).map_err(of)?;
            for cut in self.cuts(entry, &stored)? {
                let inside = (piece.slots.0..=piece.slots.1).contains(&cut.slot)
                    && piece.groups.start <= cut.groups.start
                    && cut.groups.end <= piece.groups.end;
                if !inside {
                    return Err(damaged("a cut lies outside what the index says"));
                }
                cuts += 1;
            }
        }
        // The index too: what `open` decoded may have come from the cache.
        let index_end = end.saturating_sub(4);
        let (mut at, mut index_sum) = (index_at, 0);
        while at < index_end {
            let piece = at..index_end.min(at.saturating_add(AHEAD_BYTES));
            index_sum = crc32c_append(index_sum, &filters.read(piece.clone()).await?);
            at = piece.end;
        }
        let whole = crc_of(&filters.read(index_end..end).await?) == index_sum
            && rows_sum.at == rows_end
            && side_sum.at == index_at;
        let sums = Sums {
            blocks: rows_sum.sum,
            sides: side_sum.sum,
            index: index_sum,
        };
        if !whole || sums != self.footer.sums {
            return Err(damaged(
                "its bytes are not those its footer was written for",
            ));
        }
        let same = rows == self.footer.rows
            && deletes == self.footer.deletes
            && cuts == self.footer.cuts
            && last == self.index.last_key;
        if same {
            Ok(())
        } else {
            Err(damaged("its rows or cuts differ from its footer or index"))
        }
    }
}

/// The longest piece of a row that a merge copies.
pub(crate) const PIECE_BYTES: u64 = 1 << 20;

/// Where a row larger than a block is. It does not keep the file open.
#[derive(Debug, Clone)]
pub(crate) struct LargeRow {
    pub(crate) file: Arc<str>,
    pub(crate) at: Range<u64>,
    largest: u32,
}

impl LargeRow {
    /// The memory that reading it takes: the stored bytes, and the decoded ones if they may be compressed.
    pub(crate) fn bytes(&self) -> usize {
        let of = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
        let stored = of(self.at.end.saturating_sub(self.at.start));
        let decoded = of(self.largest.into()).min(MAX_COMPRESSED_BODY);
        if stored > MAX_COMPRESSED_BODY {
            stored
        } else {
            stored + decoded
        }
    }

    /// Whether it is so large that it is never compressed. A merge copies such a row in pieces.
    pub(crate) fn is_plain(&self) -> bool {
        self.stored() > MAX_COMPRESSED_BODY as u64
    }

    /// The length of its block in the file.
    pub(crate) const fn stored(&self) -> u64 {
        self.at.end.saturating_sub(self.at.start)
    }

    /// Where its pieces are, in order: as many bytes as a merge takes at once.
    pub(crate) fn pieces(&self) -> impl Iterator<Item = Range<u64>> + use<> {
        let end = self.at.end;
        let mut from = self.at.start;
        std::iter::from_fn(move || {
            if from >= end {
                return None;
            }
            // The last piece has the end of the block whole.
            let to = match from.saturating_add(PIECE_BYTES) {
                to if to >= end => end,
                to => to.min(end.saturating_sub(TAIL_OF_ONE as u64)),
            };
            Some(std::mem::replace(&mut from, to)..to)
        })
    }

    /// The check of its pieces.
    pub(crate) const fn copy(&self) -> OneRow {
        OneRow::new(self.stored())
    }

    /// Checks `piece`, the next one of the row, which has `key`.
    pub(crate) fn check_piece(
        &self,
        copy: &mut OneRow,
        piece: &[u8],
        key: &[u8],
    ) -> Result<(), StoreError> {
        copy.piece(piece, key).map_err(|e| e.of(&self.file))
    }

    /// Checks the row after its `last` piece; the length of its body.
    pub(crate) fn check_end(&self, copy: OneRow, last: &[u8]) -> Result<u32, StoreError> {
        copy.finish(last, self.largest)
            .map_err(|e| e.of(&self.file))
    }

    /// Checks and decodes the stored bytes of the row.
    pub(crate) fn open(&self, stored: &Bytes) -> Result<Block, StoreError> {
        Block::open(stored, self.largest).map_err(|e| e.of(&self.file))
    }

    /// The value in `block`, `None` for a delete mark. The row must be its only one and have `key`.
    pub(crate) fn value(&self, block: &Block, key: &[u8]) -> Result<Option<Bytes>, StoreError> {
        let of = |e: FormatError| e.of(&self.file);
        let mut cursor = block.cursor();
        let value = cursor.advance().map_err(of)?;
        let value = value.filter(|(found, _)| *found == key).map(|(_, v)| v);
        match (value, cursor.advance().map_err(of)?) {
            (Some(value), None) => Ok(value),
            _ => {
                let why = "it is not the one row the index says";
                Err(of(FormatError::damaged("a block", why)))
            }
        }
    }
}

/// A checked filter part.
#[derive(Debug, Clone)]
pub(crate) struct Filter(Bytes);

impl Filter {
    /// Whether the key with this [`key_hash`](filter::key_hash) may be among the keys of the part.
    pub(crate) fn may_contain(&self, hash: u64) -> bool {
        filter::may_contain(&self.0, hash)
    }

    /// The memory the part takes.
    pub(crate) const fn bytes(&self) -> usize {
        self.0.len()
    }
}

/// One of the [`Sums`], over parts that follow each other without a gap.
#[derive(Debug)]
struct Sum {
    /// Where the next part starts.
    at: u64,
    sum: u32,
}

impl Sum {
    /// Adds the part at `range`. Its own checksum is checked where it is decoded.
    fn add(&mut self, range: &Range<u64>, stored: &[u8]) -> Result<(), FormatError> {
        if range.start != self.at {
            return Err(FormatError::damaged(
                "the index",
                "it leaves out a part of the file",
            ));
        }
        self.at = range.end;
        self.sum = add_crc(self.sum, stored);
        Ok(())
    }
}

/// Reads parts of a file that lie one behind the other, [`AHEAD_BYTES`] with each request.
struct Ahead<'a> {
    files: &'a dyn StateFiles,
    name: &'a Arc<str>,
    /// Never reads ahead beyond this.
    to: u64,
    /// The bytes read last, and where they are.
    held: (u64, Bytes),
}

impl<'a> Ahead<'a> {
    const fn new(files: &'a dyn StateFiles, name: &'a Arc<str>, to: u64) -> Self {
        Self {
            files,
            name,
            to,
            held: (0, Bytes::new()),
        }
    }

    async fn read(&mut self, range: Range<u64>) -> Result<Bytes, StoreError> {
        let len = range.end.saturating_sub(range.start);
        let held = |held: &(u64, Bytes)| slice(&held.1, range.start.checked_sub(held.0)?, len);
        if let Some(part) = held(&self.held) {
            return Ok(part);
        }
        self.held.1 = Bytes::new();
        let ahead = range.start.saturating_add(AHEAD_BYTES).min(self.to);
        let end = range.end.max(ahead);
        self.held = (
            range.start,
            read(self.files, self.name, range.start..end).await?,
        );
        held(&self.held)
            .ok_or_else(|| FormatError::damaged("the file", "it ends early").of(self.name))
    }
}

/// The bytes `range` of `name`, all of them.
pub(crate) async fn read(
    files: &dyn StateFiles,
    name: &Arc<str>,
    range: Range<u64>,
) -> Result<Bytes, StoreError> {
    let wanted = range.end.saturating_sub(range.start);
    let bytes = files.read(name, range).await?;
    if bytes.len() as u64 == wanted {
        Ok(bytes)
    } else {
        Err(FormatError::damaged("the file", "it ends early").of(name))
    }
}

/// `len` bytes of `bytes` from `at` on.
pub(crate) fn slice(bytes: &Bytes, at: u64, len: u64) -> Option<Bytes> {
    let from = usize::try_from(at).ok()?;
    let to = from.checked_add(usize::try_from(len).ok()?)?;
    (to <= bytes.len()).then(|| bytes.slice(from..to))
}

const _: () = assert!(END_BYTES > TAIL_BYTES as u64);

#[cfg(test)]
mod tests {
    use futures::executor::block_on;
    use krishiv_types::stream::EpochId;

    use super::*;
    use crate::key::encode_key;
    use crate::native::file::writer::FileWriter;
    use crate::native::testing::MemFiles;
    use crate::native::types::Stamp;
    use crate::snapshot::KeyGroup;

    fn key(i: u32) -> Bytes {
        encode_key(
            KeyGroup::new(i / 500).unwrap(),
            StateSlot(2),
            &i.to_be_bytes(),
        )
    }

    fn cut(at: CutStamp) -> Cut {
        Cut {
            slot: StateSlot(2),
            groups: 1..3,
            from: Bytes::from_static(b"a"),
            to: None,
            at,
        }
    }

    /// A file of `rows` rows, every seventh a delete mark, and two cuts.
    fn sample(rows: u32, value: usize) -> (MemFiles, FileEntry) {
        let mut writer = FileWriter::new();
        for i in 0..rows {
            let value = Bytes::from(vec![i.to_le_bytes()[0]; value]);
            let value = (i % 7 != 0).then_some(&value);
            writer.add_row(&key(i), value).unwrap();
        }
        writer.add_cut(&cut(CutStamp::OfFile { part: 3 }));
        writer.add_cut(&cut(CutStamp::Fixed(Stamp {
            epoch: EpochId(1),
            part: 9,
        })));
        let built = writer.finish(Arc::from("f")).unwrap();
        let at = Stamp {
            epoch: EpochId(40),
            part: 3,
        };
        let files = MemFiles::default();
        files.put("f", Bytes::from(built.chunks.concat()));
        (files, built.entry(at, 0))
    }

    /// Such an index is intact, and its offsets fit too.
    #[test]
    fn a_file_with_the_index_of_another_does_not_open() {
        let build = |user: &[u8]| {
            let key = encode_key(KeyGroup::new(1).unwrap(), StateSlot(2), user);
            let mut writer = FileWriter::new();
            writer
                .add_row(&key, Some(&Bytes::from_static(b"v")))
                .unwrap();
            let built = writer.finish(Arc::from("f")).unwrap();
            let at = Stamp {
                epoch: EpochId(1),
                part: 0,
            };
            (built.chunks.concat(), built.entry(at, 0))
        };
        let ((mut bytes, mut entry), (other, _)) = (build(b"a"), build(b"b"));
        entry.last.bytes = Bytes::from_static(&[0xFF; 4]);
        let files = MemFiles::default();
        files.put("f", Bytes::from(bytes.clone()));
        let (at, len) = block_on(DataFile::open(&files, &entry))
            .unwrap()
            .footer
            .index;
        let from = usize::try_from(at).unwrap();
        let index = from..from + usize::try_from(len).unwrap();
        assert_ne!(bytes[index.clone()], other[index.clone()]);
        bytes[index.clone()].copy_from_slice(&other[index]);
        files.put("f", Bytes::from(bytes));
        let refused = block_on(DataFile::open(&files, &entry)).unwrap_err();
        assert!(refused.to_string().contains("index is not the one"));
    }

    fn check(files: &MemFiles, entry: &FileEntry) -> Result<(), StoreError> {
        block_on(async {
            DataFile::open(files, entry)
                .await?
                .check(files, entry)
                .await
        })
    }

    #[test]
    fn a_file_reads_back_with_one_or_two_requests_for_its_end() {
        for (rows, value, requests) in [(3_000, 40, 1), (24_000, 9_000, 2)] {
            let (files, entry) = sample(rows, value);
            let file = block_on(DataFile::open(&files, &entry)).unwrap();
            assert_eq!(files.reads.lock().unwrap().len(), requests);
            for i in (0..rows).step_by(97) {
                let n = file.block_of(&key(i)).unwrap();
                let stored = block_on(read(&files, &entry.name, file.block_at(n).unwrap()));
                let found = file.block(n, &stored.unwrap()).unwrap().get(&key(i));
                let value = (i % 7 != 0).then(|| Bytes::from(vec![i.to_le_bytes()[0]; value]));
                assert_eq!(found.unwrap(), Some(value));
            }
            check(&files, &entry).unwrap();
        }
    }

    #[test]
    fn cuts_get_the_epoch_of_the_entry_and_only_relevant_pieces_are_named() {
        let (files, mut entry) = sample(10, 1);
        // The seal decides the epoch after the file was written.
        entry.at.epoch = EpochId(41);
        let file = block_on(DataFile::open(&files, &entry)).unwrap();
        let at: Vec<_> = file
            .cuts_at(|slots, groups| {
                assert_eq!((slots, groups), ((StateSlot(2), StateSlot(2)), &(1..3)));
                true
            })
            .collect();
        assert_eq!(at.len(), 1);
        assert_eq!(file.cuts_at(|_, _| false).count(), 0);
        let stored = block_on(read(&files, &entry.name, at[0].clone())).unwrap();
        let fixed = |epoch, part| {
            CutStamp::Fixed(Stamp {
                epoch: EpochId(epoch),
                part,
            })
        };
        assert_eq!(
            file.cuts(&entry, &stored).unwrap(),
            [cut(fixed(41, 3)), cut(fixed(1, 9))]
        );
    }

    /// T13: whichever byte changes, the check names the file and calls it damaged, never of another version.
    #[test]
    fn one_changed_byte_anywhere_is_damage_of_the_named_file() {
        let (files, entry) = sample(700, 9);
        let good = files.objects.lock().unwrap()["f"].clone();
        for i in 0..good.len() {
            let mut bad = good.to_vec();
            bad[i] ^= 1 << (i % 8);
            files.put("f", Bytes::from(bad));
            match check(&files, &entry) {
                Err(StoreError::Damaged { file, .. }) => assert_eq!(&*file, "f"),
                other => panic!("byte {i}: {other:?}"),
            }
        }
        for len in [0, 10, good.len() / 2, good.len() - 1] {
            files.put("f", good.slice(..len));
            assert!(matches!(
                check(&files, &entry),
                Err(StoreError::Damaged { .. })
            ));
        }
        files.put("f", good);
        check(&files, &entry).unwrap();
    }

    #[test]
    fn a_missing_or_another_intact_file_is_refused() {
        let (files, entry) = sample(700, 9);
        let other = sample(701, 9).0.objects.lock().unwrap()["f"].clone();
        files.put("f", other.clone());
        let mut same_size = entry.clone();
        same_size.size = other.len() as u64;
        assert!(matches!(
            check(&files, &same_size),
            Err(StoreError::Damaged { .. })
        ));
        block_on(files.delete("f")).unwrap();
        assert!(matches!(
            check(&files, &entry),
            Err(StoreError::Missing { .. })
        ));
    }
}
