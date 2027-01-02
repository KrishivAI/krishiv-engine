// SPDX-License-Identifier: Apache-2.0
//! Reading LZO column chunks, which arrow-rs refuses.
//!
//! arrow-rs decompresses pages itself and has no LZO, so the decoder is
//! given a footer in which every LZO chunk is an uncompressed chunk at a
//! *virtual* range past the end of the file ([`remap`]). [`LzoDecoder`] asks
//! the driver for the real range instead, decompresses the pages when the
//! bytes arrive, and pushes the rewritten chunk as the virtual range.
//!
//! A page's bytes are framed as Hadoop's `BlockCompressorStream` writes them
//! ([`unframe`]); the blocks are LZO1X ([`crate::orc::lzo`]).
//!
//! The virtual length must be known before the pages are, so it is a bound
//! from the footer's sizes, and the rest of the chunk is one empty index
//! page, a page type every reader skips ([`pad`]). The chunk's page index and
//! dictionary offset are dropped: they hold offsets of the compressed bytes.
//! A page's CRC is left as it was and is not checked: it covers the compressed
//! bytes, and the parquet crate is built without its `crc` feature.

use std::collections::HashSet;
use std::ops::Range;

use bytes::Bytes;
use parquet::basic::Compression;

use super::decode::{ParquetDecoder, chunk};
use super::meta::ParquetMetadata;
use super::thrift_guard::{self, PageHeader};
use crate::error::{FormatError, FormatResult};
use crate::format::{Decoder, ScanUnitMetrics, Step, UnitPlan};
use crate::orc::lzo::decompress;

/// The most an LZO chunk's footer may say it expands. LZO1X makes at most
/// 255 bytes from one.
const MAX_EXPANSION: u64 = 256;

/// Bytes between virtual ranges, so none touches another.
const GAP: u64 = 64;

/// Bytes of the padding page beside its zeros ([`pad`]).
const PAD_OVERHEAD: usize = 13;

/// One LZO column chunk: where it is, and where the decoder believes it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct LzoChunk {
    file: Range<u64>,
    remapped: Range<u64>,
}

fn corrupt(reason: &str) -> FormatError {
    FormatError::Corrupt(format!("LZO column chunk: {reason}"))
}

const fn length(r: &Range<u64>) -> u64 {
    r.end.saturating_sub(r.start)
}

/// `meta` with the LZO chunks of the planned units as uncompressed chunks at
/// virtual ranges, and those chunks; `None` when there are none. Only the
/// columns `leaves` (sorted) are looked at: the scan reads no other.
///
/// # Errors
/// A chunk's sizes are impossible, or two chunks are the same bytes.
pub(super) fn remap(
    meta: &ParquetMetadata,
    units: &UnitPlan,
    leaves: &[usize],
) -> FormatResult<Option<(ParquetMetadata, Vec<LzoChunk>)>> {
    let footer = meta.reader.metadata();
    let planned: HashSet<usize> = units.units.iter().map(|u| u.index).collect();
    let is_read_lzo = |(leaf, c): (usize, &parquet::file::metadata::ColumnChunkMetaData)| {
        matches!(c.compression(), Compression::LZO) && leaves.binary_search(&leaf).is_ok()
    };
    if !planned
        .iter()
        .filter_map(|&i| footer.row_groups().get(i))
        .any(|rg| rg.columns().iter().enumerate().any(is_read_lzo))
    {
        return Ok(None);
    }
    let too_large = || corrupt("its sizes are too large");
    let mut chunks = Vec::new();
    let mut seen = HashSet::new();
    let mut next = meta.size.checked_add(GAP).ok_or_else(too_large)?;
    let mut groups = Vec::with_capacity(footer.row_groups().len());
    for (i, rg) in footer.row_groups().iter().enumerate() {
        if !planned.contains(&i) {
            groups.push(rg.clone());
            continue;
        }
        let mut columns = Vec::with_capacity(rg.columns().len());
        for (leaf, c) in rg.columns().iter().enumerate() {
            if !is_read_lzo((leaf, c)) {
                columns.push(c.clone());
                continue;
            }
            let file = chunk(rg, leaf).ok_or_else(|| corrupt("no usable byte range"))?;
            let size = u64::try_from(c.uncompressed_size())
                .map_err(|_| corrupt("a negative uncompressed size"))?;
            if size > length(&file).saturating_mul(MAX_EXPANSION) {
                return Err(corrupt("its bytes cannot make the uncompressed size"));
            }
            if !seen.insert((file.start, file.end)) {
                return Err(corrupt("two chunks have the same byte range"));
            }
            // Every page keeps its header, whose size field may grow by four
            // bytes; a header alone is larger than twice that.
            let len = size + length(&file) / 2 + GAP;
            let end = next.checked_add(len).ok_or_else(too_large)?;
            let column = c
                .clone()
                .into_builder()
                .set_compression(Compression::UNCOMPRESSED)
                .set_data_page_offset(i64::try_from(next).map_err(|_| too_large())?)
                .set_dictionary_page_offset(None)
                .set_total_compressed_size(i64::try_from(len).map_err(|_| too_large())?)
                .set_offset_index_offset(None)
                .set_offset_index_length(None)
                .set_column_index_offset(None)
                .set_column_index_length(None)
                .build()
                .map_err(|e| FormatError::Corrupt(e.to_string()))?;
            columns.push(column);
            chunks.push(LzoChunk {
                file,
                remapped: next..end,
            });
            next = end.checked_add(GAP).ok_or_else(too_large)?;
        }
        let group = rg
            .clone()
            .into_builder()
            .set_column_metadata(columns)
            .build()
            .map_err(|e| FormatError::Corrupt(e.to_string()))?;
        groups.push(group);
    }
    let footer = footer
        .as_ref()
        .clone()
        .into_builder()
        .set_row_groups(groups)
        .set_page_index(None)
        .build();
    Ok(Some((meta.with_footer(footer)?, chunks)))
}

/// A [`ParquetDecoder`] over a footer from [`remap`].
pub(super) struct LzoDecoder {
    inner: ParquetDecoder,
    chunks: Vec<LzoChunk>,
    /// Chunks as the file has them, with their index in `chunks`: rewritten
    /// one per step, after the driver reserved what they grow to.
    held: Vec<(usize, Bytes)>,
    /// Chunks already rewritten, waiting for the rest of `held`.
    made: Vec<(Range<u64>, Bytes)>,
    /// The driver reserved [`Decoder::buffered_bytes`] for `held`.
    granted: bool,
    failed: bool,
    /// Bytes pushed to `inner` beyond those read from the file.
    grown: u64,
}

impl LzoDecoder {
    pub(super) fn new(inner: ParquetDecoder, chunks: Vec<LzoChunk>) -> Self {
        Self {
            inner,
            chunks,
            held: Vec::new(),
            made: Vec::new(),
            granted: false,
            failed: false,
            grown: 0,
        }
    }

    /// The range of the file to read for a range `inner` asks for.
    fn to_file(&self, asked: &Range<u64>) -> FormatResult<Range<u64>> {
        if let Some(c) = self.chunks.iter().find(|c| c.remapped == *asked) {
            return Ok(c.file.clone());
        }
        // The bytes of such a range would be taken for the LZO chunk's.
        if self.chunks.iter().any(|c| c.file == *asked) {
            return Err(corrupt("another part of the file has its byte range"));
        }
        if self
            .chunks
            .first()
            .is_some_and(|c| asked.end > c.remapped.start)
        {
            return Err(corrupt("a read past the end of the file"));
        }
        Ok(asked.clone())
    }

    /// Decompresses one held chunk; after the last, gives them all to
    /// `inner`. One chunk at a time bounds the work of a step.
    fn release(&mut self) -> FormatResult<()> {
        let Some((i, bytes)) = self.held.pop() else {
            return Ok(());
        };
        let Some(c) = self.chunks.get(i) else {
            return Err(corrupt("a chunk that was not planned"));
        };
        let len =
            usize::try_from(length(&c.remapped)).map_err(|_| corrupt("its sizes are too large"))?;
        let made = rewrite(&bytes, len).map_err(corrupt)?;
        self.grown += (made.len() as u64).saturating_sub(bytes.len() as u64);
        self.made.push((c.remapped.clone(), Bytes::from(made)));
        if self.held.is_empty() {
            self.granted = false;
            self.inner.push(std::mem::take(&mut self.made))?;
        }
        Ok(())
    }

    fn advance(&mut self) -> FormatResult<Step> {
        if !self.held.is_empty() {
            if !self.granted {
                return Ok(Step::NeedData(Vec::new()));
            }
            self.release()?;
            if !self.held.is_empty() {
                // Back to the driver between chunks.
                return Ok(Step::NeedData(Vec::new()));
            }
        }
        match self.inner.step()? {
            Step::NeedData(ranges) => Ok(Step::NeedData(
                ranges
                    .iter()
                    .map(|r| self.to_file(r))
                    .collect::<FormatResult<_>>()?,
            )),
            step => Ok(step),
        }
    }
}

impl Decoder for LzoDecoder {
    fn step(&mut self) -> FormatResult<Step> {
        if self.failed {
            return Err(corrupt("the decoder failed earlier"));
        }
        let step = self.advance();
        self.failed = step.is_err();
        step
    }

    fn push(&mut self, data: Vec<(Range<u64>, Bytes)>) -> FormatResult<()> {
        if data.is_empty() && !self.held.is_empty() {
            self.granted = true;
            return Ok(());
        }
        let mut rest = Vec::with_capacity(data.len());
        let asked_nothing = data.is_empty();
        for (range, bytes) in data {
            match self.chunks.iter().position(|c| c.file == range) {
                Some(i) => {
                    self.held.push((i, bytes));
                    self.granted = false;
                }
                None => rest.push((range, bytes)),
            }
        }
        if rest.is_empty() && !asked_nothing {
            return Ok(());
        }
        self.inner.push(rest)
    }

    fn upcoming(&self, max_bytes: u64) -> Vec<Range<u64>> {
        self.inner
            .upcoming(max_bytes)
            .iter()
            .filter_map(|r| self.to_file(r).ok())
            .collect()
    }

    fn buffered_bytes(&self) -> usize {
        let made_len = |i: usize| {
            let made = self.chunks.get(i).map_or(0, |c| length(&c.remapped));
            usize::try_from(made).unwrap_or(usize::MAX)
        };
        // [`rewrite`]'s scratch holds one block, at most one rewritten chunk.
        let scratch = self.held.iter().map(|(i, _)| made_len(*i)).max();
        let held = self
            .held
            .iter()
            .fold(scratch.unwrap_or(0), |sum, (i, bytes)| {
                sum.saturating_add(bytes.len()).saturating_add(made_len(*i))
            });
        self.made
            .iter()
            .fold(self.inner.buffered_bytes(), |sum, (_, bytes)| {
                sum.saturating_add(bytes.len())
            })
            .saturating_add(held)
    }

    fn working_bytes(&self) -> usize {
        self.inner.working_bytes()
    }

    fn next_decode_bytes(&self) -> usize {
        self.inner.next_decode_bytes()
    }

    /// As [`Self::buffered_bytes`] has them once every chunk is held: all
    /// rewritten chunks, and the scratch for the largest.
    fn rewrite_bytes(&self) -> usize {
        let made = self.chunks.iter().map(|c| length(&c.remapped));
        let scratch = made.clone().max().unwrap_or(0);
        usize::try_from(made.fold(scratch, u64::saturating_add)).unwrap_or(usize::MAX)
    }

    fn holds_batches(&self) -> bool {
        self.inner.holds_batches()
    }

    fn metrics(&self) -> ScanUnitMetrics {
        let mut m = self.inner.metrics();
        m.bytes_pushed = m.bytes_pushed.saturating_sub(self.grown);
        m
    }

    fn row_filter_measured(&self) -> Option<bool> {
        self.inner.row_filter_measured()
    }
}

/// The LZO chunk `data` as an uncompressed chunk of exactly `len` bytes.
fn rewrite(data: &[u8], len: usize) -> Result<Vec<u8>, &'static str> {
    let mut out = Vec::new();
    out.try_reserve_exact(len)
        .map_err(|_| "its sizes are too large")?;
    let mut scratch = Vec::new();
    let mut work = 0;
    let limit = data.len().saturating_mul(8).saturating_add(1024);
    let mut rest = data;
    while !rest.is_empty() {
        let header = thrift_guard::page_header(rest, &mut work, limit)?;
        let (head, tail) = rest
            .split_at_checked(header.len)
            .ok_or("a page header past the end of the chunk")?;
        let (body, tail) = tail
            .split_at_checked(header.compressed)
            .ok_or("a page past the end of the chunk")?;
        page(head, &header, body, len, &mut scratch, &mut out)?;
        rest = tail;
    }
    pad(&mut out, len)?;
    Ok(out)
}

/// Appends one page, decompressed, to `out`, which may hold `len` bytes.
fn page(
    head: &[u8],
    header: &PageHeader,
    body: &[u8],
    len: usize,
    scratch: &mut Vec<u8>,
    out: &mut Vec<u8>,
) -> Result<(), &'static str> {
    let size = if header.plain {
        header.compressed
    } else {
        header.uncompressed
    };
    let (before, after) = head
        .get(..header.compressed_at.start)
        .zip(head.get(header.compressed_at.end..))
        .ok_or("a page header without its sizes")?;
    let mut field = Vec::with_capacity(5);
    varint(size, &mut field);
    let needed = before.len() + field.len() + after.len();
    if size
        .checked_add(needed)
        .is_none_or(|n| n > len.saturating_sub(out.len()))
    {
        return Err("its pages are larger than the footer says");
    }
    out.extend_from_slice(before);
    out.extend_from_slice(&field);
    out.extend_from_slice(after);
    if header.plain {
        out.extend_from_slice(body);
        return Ok(());
    }
    let (levels, values) = body
        .split_at_checked(header.levels)
        .ok_or("page levels past the end of the page")?;
    let want = size
        .checked_sub(levels.len())
        .ok_or("page levels larger than the page")?;
    out.extend_from_slice(levels);
    unframe(values, want, scratch, out)
}

/// Appends the `want` bytes `src` holds in Hadoop's block framing: blocks of
/// a big-endian `u32` uncompressed size, then chunks (a big-endian `u32`
/// size and that many bytes of LZO1X) until the block has its size. Blocks of
/// no bytes may follow: Hadoop's stream ends an empty page with one.
fn unframe(
    mut src: &[u8],
    want: usize,
    scratch: &mut Vec<u8>,
    out: &mut Vec<u8>,
) -> Result<(), &'static str> {
    let end = out.len() + want;
    while out.len() < end {
        let block = size_field(&mut src)?;
        if block == 0 {
            return Err("a page smaller than its header says");
        }
        let block_end = out.len().saturating_add(block);
        if block_end > end {
            return Err("a block larger than its page");
        }
        while out.len() < block_end {
            let n = size_field(&mut src)?;
            let (packed, tail) = src
                .split_at_checked(n)
                .ok_or("a block past the end of its page")?;
            src = tail;
            decompress(packed, block_end - out.len(), scratch)
                .map_err(|_| "a block does not decompress")?;
            if scratch.is_empty() {
                return Err("an empty block");
            }
            out.extend_from_slice(scratch);
        }
    }
    while let Some(tail) = src.strip_prefix(&[0; 4]) {
        src = tail;
    }
    if !src.is_empty() {
        return Err("bytes after the last block of a page");
    }
    Ok(())
}

fn size_field(src: &mut &[u8]) -> Result<usize, &'static str> {
    let (n, tail) = src
        .split_first_chunk::<4>()
        .ok_or("a page that ends inside a block")?;
    *src = tail;
    usize::try_from(u32::from_be_bytes(*n)).map_err(|_| "a block larger than its page")
}

/// Appends the thrift `i32` `n` (zigzag, then base 128).
fn varint(n: usize, out: &mut Vec<u8>) {
    let mut left = (n as u64) << 1;
    while left >= 0x80 {
        out.push(low_bits(left) | 0x80);
        left >>= 7;
    }
    out.push(low_bits(left));
}

fn low_bits(n: u64) -> u8 {
    n.to_le_bytes()[0] & 0x7f
}

/// Fills `out` up to `len` bytes with one index page that has no body.
///
/// The padding is inside the header, as a binary field Parquet does not
/// define: arrow-rs steps over an index page's header only when it peeks at
/// the next page, so a body would be read as another header.
fn pad(out: &mut Vec<u8>, len: usize) -> Result<(), &'static str> {
    let left = len.saturating_sub(out.len());
    if left == 0 {
        return Ok(());
    }
    let zeros = left
        .checked_sub(PAD_OVERHEAD)
        .filter(|n| i32::try_from(*n).is_ok())
        .ok_or("its pages do not have the size the footer says")?;
    // type = INDEX_PAGE, both sizes 0, then field 18, a binary value.
    out.extend_from_slice(&[0x15, 0x02, 0x15, 0x00, 0x15, 0x00, 0xf8]);
    // Its length takes five bytes whatever the value, so any padding of at
    // least `PAD_OVERHEAD` bytes can be made exactly.
    let size: [u8; 5] =
        std::array::from_fn(|i| low_bits(zeros as u64 >> (7 * i)) | if i < 4 { 0x80 } else { 0 });
    out.extend_from_slice(&size);
    // The value's zeros, and the zero that ends the header.
    out.resize(len, 0);
    Ok(())
}

#[cfg(test)]
mod tests;
