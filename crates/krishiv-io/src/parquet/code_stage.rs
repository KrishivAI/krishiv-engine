// SPDX-License-Identifier: Apache-2.0
//! Runtime filters on the dictionary codes of a column chunk.
//!
//! Before a row group is decoded, a runtime filter that costs more than a
//! range test (a value set, a hash set or a Bloom filter) is run over the
//! chunk's dictionary, once per entry, and the outcome is looked up for each
//! row by its dictionary code. A run of one code is one step. The rows that
//! pass become the row group's selection, so the other columns are decoded
//! only for them; a row group with none is dropped before its other columns
//! are asked for.
//!
//! arrow-rs hands out codes only for byte-array columns, so the definition
//! levels and codes of the chunk's data pages are read here. Everything the
//! file says is checked: page headers first (`thrift_guard`), then every
//! code against the dictionary and the rows against the row group. A chunk
//! that fails a check, or has a page without a dictionary, is not filtered
//! here: arrow-rs decodes it as before and reports what is wrong with it.
//!
//! The chunk's bytes are kept and served to arrow-rs, never read twice.
//! The stage is off for a column once a row group kept more than
//! [`MAX_KEPT`] of its rows. Range tests are left out: a code lookup is no
//! cheaper than two comparisons.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BinaryViewArray, Int8Array, Int16Array, Int32Array, Int64Array,
    StringArray, StringViewArray,
};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder, Buffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::DataType;
use bytes::Bytes;
use parquet::basic::{Encoding, Type as PhysicalType};
use parquet::column::page::{Page, PageReader};
use parquet::file::metadata::{ColumnChunkMetaData, RowGroupMetaData};
use parquet::file::serialized_reader::SerializedPageReader;

use super::index_guard::Rejected;
use super::meta::{ParquetMetadata, leaf_type};
use super::{bloom_probe, dict_probe, thrift_guard};
use crate::runtime_filter::{KeyFilter, ScanFilter};

/// The largest column chunk (as stored) the stage reads. It is walked in one
/// decoder step.
const MAX_CHUNK_BYTES: u64 = 16 << 20;

/// The most rows of a row group the stage tests in one decoder step.
const MAX_ROWS: usize = 8 << 20;

/// The most bytes the stage asks for at once, over a row group's filters.
const MAX_STAGE_BYTES: u64 = 64 << 20;

/// The share of rows above which a filter is not worth a selection: the
/// pass rate above which row-level runtime filters switch themselves off.
const MAX_KEPT: f64 = 0.9;

/// The cost of a row test (`KeyFilter::row_cost_ns`) above which looking a
/// code up is cheaper: more than a range test's.
const MIN_ROW_COST_NS: f64 = 1.0;

/// One filter to run on a row group.
#[derive(Debug, Clone)]
pub(super) struct Candidate {
    /// Its place in the decoder's runtime filters.
    pub(super) filter: usize,
    leaf: usize,
    /// The bytes of its column chunk.
    pub(super) range: Range<u64>,
    /// The file column's type.
    data_type: DataType,
}

/// The per-file state of the stage; see the module docs.
#[derive(Debug, Default)]
pub(super) struct CodeStage {
    on: bool,
    /// The row group looked at last: each is looked at once.
    examined: Option<usize>,
    /// The filters to run on it, while their chunks are asked for.
    waiting: Vec<Candidate>,
    /// Leaves whose filter kept too much or whose chunk failed a check.
    off: Vec<usize>,
    /// Whole column chunks kept for the stage and for arrow-rs, by start.
    held: BTreeMap<u64, Bytes>,
}

impl CodeStage {
    /// A stage that runs only when `on`.
    pub(super) fn new(on: bool) -> Self {
        Self {
            on,
            ..Self::default()
        }
    }

    /// Whether the stage runs at all.
    pub(super) fn is_on(&self) -> bool {
        self.on
    }

    /// The filters waiting for their chunks.
    pub(super) fn take_waiting(&mut self) -> Vec<Candidate> {
        std::mem::take(&mut self.waiting)
    }

    /// Whether row group `unit` still has to be looked at.
    pub(super) fn is_new(&self, unit: usize) -> bool {
        self.on && self.examined != Some(unit)
    }

    /// Starts row group `unit`: picks its filters and returns the chunk
    /// ranges to read.
    pub(super) fn start(
        &mut self,
        unit: usize,
        meta: &ParquetMetadata,
        filters: &[(ScanFilter, u64)],
    ) -> Vec<Range<u64>> {
        self.examined = Some(unit);
        self.waiting.clear();
        let Some(rg) = meta.reader.metadata().row_groups().get(unit) else {
            return Vec::new();
        };
        let mut total = 0u64;
        for (i, (f, _)) in filters.iter().enumerate() {
            let Some(c) = candidate(i, f, meta, rg, &self.off) else {
                continue;
            };
            let size = c.range.end - c.range.start;
            let known = self.waiting.iter().any(|w| w.leaf == c.leaf);
            if !known && total.saturating_add(size) > MAX_STAGE_BYTES {
                continue;
            }
            if !known {
                total += size;
            }
            self.waiting.push(c);
        }
        let mut ranges: Vec<Range<u64>> = self
            .waiting
            .iter()
            .filter(|c| self.slice(&c.range).is_none())
            .map(|c| c.range.clone())
            .collect();
        ranges.sort_by_key(|r| r.start);
        ranges.dedup();
        ranges
    }

    /// Keeps `bytes` of `range` when it is a chunk the stage waits for.
    /// Whether it was kept; otherwise the range goes to arrow-rs.
    pub(super) fn accept(&mut self, range: &Range<u64>, bytes: &Bytes) -> bool {
        let wanted = self.waiting.iter().any(|c| c.range == *range);
        if wanted {
            self.held.insert(range.start, bytes.clone());
        }
        wanted
    }

    /// Hands the held chunk that is exactly `range` over.
    pub(super) fn take(&mut self, range: &Range<u64>) {
        if self
            .held
            .get(&range.start)
            .is_some_and(|b| b.len() as u64 == range.end - range.start)
        {
            self.held.remove(&range.start);
        }
    }

    /// The held bytes of `range`, when one held chunk has all of them.
    pub(super) fn slice(&self, range: &Range<u64>) -> Option<Bytes> {
        let (start, bytes) = self.held.range(..=range.start).next_back()?;
        let from = usize::try_from(range.start - start).ok()?;
        let to = usize::try_from(range.end.checked_sub(*start)?).ok()?;
        (from <= to && to <= bytes.len()).then(|| bytes.slice(from..to))
    }

    /// Releases every held chunk that is not one of `chunks` (those of the
    /// row groups still to read).
    pub(super) fn release<'a>(&mut self, chunks: impl Iterator<Item = &'a Range<u64>>) {
        if self.held.is_empty() {
            return;
        }
        let keep: std::collections::BTreeSet<u64> = chunks.map(|r| r.start).collect();
        self.held.retain(|start, _| keep.contains(start));
    }

    /// Whether any chunk is held.
    pub(super) fn holds_any(&self) -> bool {
        !self.held.is_empty()
    }

    /// The bytes held.
    pub(super) fn held_bytes(&self) -> usize {
        self.held.values().map(Bytes::len).sum()
    }

    /// The rows of row group `unit` that pass `filter`, for candidate `c`,
    /// or `None` when the chunk is not filtered here: it is not held, or it
    /// failed a check or kept too many rows, and the column is then off for
    /// the rest of the file.
    pub(super) fn run(
        &mut self,
        c: &Candidate,
        unit: usize,
        filter: &KeyFilter,
        meta: &ParquetMetadata,
    ) -> Option<BooleanBuffer> {
        let bytes = self.slice(&c.range)?;
        let parquet = meta.reader.metadata();
        let rg = parquet.row_groups().get(unit)?;
        let rows = usize::try_from(rg.num_rows()).ok()?;
        let result = super::contain(
            "reading dictionary codes",
            crate::error::FormatError::Corrupt,
            || {
                Ok(chunk_mask(
                    rg.column(c.leaf),
                    &c.range,
                    bytes,
                    rows,
                    &c.data_type,
                    filter,
                ))
            },
        );
        let mask = match result {
            Ok(Ok(mask)) => mask,
            Ok(Err(why)) => {
                tracing::debug!(
                    row_group = unit,
                    leaf = c.leaf,
                    why = %why.0,
                    "a column chunk is not filtered on its dictionary codes"
                );
                self.off.push(c.leaf);
                return None;
            }
            Err(_) => {
                self.off.push(c.leaf);
                return None;
            }
        };
        #[expect(clippy::cast_precision_loss, reason = "a share of rows")]
        let kept = mask.count_set_bits() as f64 / rows.max(1) as f64;
        if kept > MAX_KEPT {
            self.off.push(c.leaf);
            return None;
        }
        Some(mask)
    }
}

/// Filter `f` (number `filter`) as a candidate for row group `rg`: it is
/// final, costs more than a code lookup, and its column is a flat column of
/// a type compared by value whose chunk is dictionary-encoded throughout.
fn candidate(
    filter: usize,
    f: &ScanFilter,
    meta: &ParquetMetadata,
    rg: &RowGroupMetaData,
    off: &[usize],
) -> Option<Candidate> {
    if f.is_tightening() || f.current()?.row_cost_ns() <= MIN_ROW_COST_NS {
        return None;
    }
    let (path, requested) = f.column()?;
    let descr = meta.reader.parquet_schema();
    let leaf = (0..descr.num_columns()).find(|&l| {
        let d = descr.column(l);
        d.max_rep_level() == 0 && d.path().parts() == path.0.as_slice()
    })?;
    let d = descr.column(leaf);
    let data_type = leaf_type(&meta.schema, &path.0)?;
    // Dates and timestamps are left out: a rebased file's values are not
    // the stored ones.
    let plain = matches!(
        (d.physical_type(), data_type),
        (
            PhysicalType::INT32,
            DataType::Int8 | DataType::Int16 | DataType::Int32
        ) | (PhysicalType::INT64, DataType::Int64)
            | (
                PhysicalType::BYTE_ARRAY,
                DataType::Utf8 | DataType::Binary | DataType::Utf8View | DataType::BinaryView
            )
    );
    let col = rg.columns().get(leaf)?;
    let range = super::decode::chunk(rg, leaf)?;
    let fits = range.end - range.start <= MAX_CHUNK_BYTES
        && usize::try_from(rg.num_rows()).is_ok_and(|n| n <= MAX_ROWS);
    (plain
        && fits
        && data_type == requested
        && !off.contains(&leaf)
        && bloom_probe::eligible(&d)
        && dict_probe::all_dictionary(col))
    .then(|| Candidate {
        filter,
        leaf,
        range,
        data_type: data_type.clone(),
    })
}

/// The rows of the column chunk `col` (its `bytes` at `range`) that pass
/// `filter`, a bit per row of the row group's `rows`.
fn chunk_mask(
    col: &ColumnChunkMetaData,
    range: &Range<u64>,
    bytes: Bytes,
    rows: usize,
    data_type: &DataType,
    filter: &KeyFilter,
) -> Result<BooleanBuffer, Rejected> {
    thrift_guard::check_pages(&bytes, col.compression()).map_err(Rejected::from)?;
    match thrift_guard::first_page_uncompressed_size(&bytes).map_err(Rejected::from)? {
        Some(n) if n <= dict_probe::MAX_DECODED_DICTIONARY_BYTES => {}
        _ => return Err(Rejected::from("the dictionary page is too large to decode")),
    }
    let window = Arc::new(dict_probe::Window {
        base: range.start,
        bytes,
    });
    let values = usize::try_from(col.num_values()).map_err(|_| Rejected::from("a count"))?;
    let mut pages = SerializedPageReader::new(window, col, values, None)
        .map_err(|_| Rejected::from("the page reader"))?;
    let mut next = || {
        pages
            .get_next_page()
            .map_err(|_| Rejected::from("a page does not decode"))
    };
    let Some(Page::DictionaryPage {
        buf,
        num_values,
        encoding: Encoding::PLAIN | Encoding::PLAIN_DICTIONARY,
        ..
    }) = next()?
    else {
        return Err(Rejected::from(
            "the chunk does not start with a plain dictionary page",
        ));
    };
    let count = usize::try_from(num_values).map_err(|_| Rejected::from("a count"))?;
    let entries = dictionary_array(&buf, count, data_type)?;
    let pass = filter
        .evaluate(&entries)
        .filter(|p| p.len() == count)
        .ok_or_else(|| Rejected::from("the filter does not apply to the column"))?;
    let pass: Vec<bool> = pass
        .iter()
        .map(|p| p.unwrap_or(filter.nulls_pass()))
        .collect();
    let max_def = u32::try_from(col.column_descr().max_def_level())
        .map_err(|_| Rejected::from("a definition level"))?;
    let mut out = BooleanBufferBuilder::new(rows);
    while let Some(page) = next()? {
        let n = usize::try_from(page.num_values()).map_err(|_| Rejected::from("a count"))?;
        if n > rows - out.len() {
            return Err(Rejected::from("more values than the row group has rows"));
        }
        let (levels, codes) = split_page(&page, max_def)?;
        append_page(
            levels,
            codes,
            max_def,
            n,
            &pass,
            filter.nulls_pass(),
            &mut out,
        )?;
    }
    if out.len() != rows {
        return Err(Rejected::from("fewer values than the row group has rows"));
    }
    Ok(out.finish())
}

/// The definition levels (none for a required column) and the
/// dictionary-code part of a data page.
fn split_page(page: &Page, max_def: u32) -> Result<(Option<&[u8]>, &[u8]), Rejected> {
    let outside = || Rejected::from("levels outside their page");
    match page {
        Page::DataPage {
            buf,
            encoding: Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY,
            def_level_encoding,
            ..
        } => {
            if max_def == 0 {
                return Ok((None, buf));
            }
            if *def_level_encoding != Encoding::RLE {
                return Err(Rejected::from("definition levels that are not RLE"));
            }
            let (len, rest) = buf.split_first_chunk::<4>().ok_or_else(outside)?;
            let len = usize::try_from(u32::from_le_bytes(*len)).map_err(|_| outside())?;
            let (levels, codes) = rest.split_at_checked(len).ok_or_else(outside)?;
            Ok((Some(levels), codes))
        }
        Page::DataPageV2 {
            buf,
            encoding: Encoding::RLE_DICTIONARY | Encoding::PLAIN_DICTIONARY,
            def_levels_byte_len,
            rep_levels_byte_len,
            ..
        } => {
            let rep = usize::try_from(*rep_levels_byte_len).map_err(|_| outside())?;
            let def = usize::try_from(*def_levels_byte_len).map_err(|_| outside())?;
            let (_, rest) = buf.split_at_checked(rep).ok_or_else(outside)?;
            let (levels, codes) = rest.split_at_checked(def).ok_or_else(outside)?;
            Ok(((max_def > 0).then_some(levels), codes))
        }
        _ => Err(Rejected::from("a page that is not dictionary-encoded")),
    }
}

/// The `count` plain-encoded entries of a dictionary page as an array of
/// `data_type` (one of the types [`candidate`] accepts).
fn dictionary_array(
    values: &Bytes,
    count: usize,
    data_type: &DataType,
) -> Result<ArrayRef, Rejected> {
    let short = || Rejected::from("a dictionary shorter than its count");
    let ints = || -> Result<Vec<i32>, Rejected> {
        let size = count.checked_mul(4).ok_or_else(short)?;
        let bytes = values.get(..size).ok_or_else(short)?;
        Ok(bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|b| i32::from_le_bytes(*b))
            .collect())
    };
    let narrow = || Rejected::from("a dictionary value outside its type");
    Ok(match data_type {
        DataType::Int8 => Arc::new(Int8Array::from(
            ints()?
                .into_iter()
                .map(|v| i8::try_from(v).map_err(|_| narrow()))
                .collect::<Result<Vec<_>, _>>()?,
        )),
        DataType::Int16 => Arc::new(Int16Array::from(
            ints()?
                .into_iter()
                .map(|v| i16::try_from(v).map_err(|_| narrow()))
                .collect::<Result<Vec<_>, _>>()?,
        )),
        DataType::Int32 => Arc::new(Int32Array::from(ints()?)),
        DataType::Int64 => {
            let size = count.checked_mul(8).ok_or_else(short)?;
            let bytes = values.get(..size).ok_or_else(short)?;
            let longs = bytes
                .as_chunks::<8>()
                .0
                .iter()
                .map(|b| i64::from_le_bytes(*b));
            Arc::new(Int64Array::from(longs.collect::<Vec<_>>()))
        }
        DataType::Utf8 | DataType::Binary | DataType::Utf8View | DataType::BinaryView => {
            // Each entry takes at least its length: bounds the offsets.
            if count > values.len() / 4 {
                return Err(short());
            }
            let mut offsets = Vec::with_capacity(count + 1);
            let mut data = Vec::with_capacity(values.len() - 4 * count);
            offsets.push(0i32);
            let mut rest: &[u8] = values;
            for _ in 0..count {
                let (len, after) = rest.split_first_chunk::<4>().ok_or_else(short)?;
                let len = usize::try_from(u32::from_le_bytes(*len)).map_err(|_| short())?;
                let (value, after) = after.split_at_checked(len).ok_or_else(short)?;
                data.extend_from_slice(value);
                offsets.push(i32::try_from(data.len()).map_err(|_| short())?);
                rest = after;
            }
            let offsets = OffsetBuffer::new(ScalarBuffer::from(offsets));
            let data = Buffer::from_vec(data);
            if matches!(data_type, DataType::Utf8 | DataType::Utf8View) {
                let strings = StringArray::try_new(offsets, data, None)
                    .map_err(|_| Rejected::from("a dictionary value that is not UTF-8"))?;
                if *data_type == DataType::Utf8View {
                    Arc::new(StringViewArray::from(&strings))
                } else {
                    Arc::new(strings)
                }
            } else {
                let binaries = BinaryArray::try_new(offsets, data, None)
                    .map_err(|_| Rejected::from("a dictionary that does not decode"))?;
                if *data_type == DataType::BinaryView {
                    Arc::new(BinaryViewArray::from(&binaries))
                } else {
                    Arc::new(binaries)
                }
            }
        }
        _ => return Err(Rejected::from("a column type without a dictionary form")),
    })
}

/// Appends a page's `n` rows to `out`: `pass` by code, `nulls_pass` for a
/// row without a value.
fn append_page(
    levels: Option<&[u8]>,
    codes: &[u8],
    max_def: u32,
    mut n: usize,
    pass: &[bool],
    nulls_pass: bool,
    out: &mut BooleanBufferBuilder,
) -> Result<(), Rejected> {
    // A page of NULLs alone may have no code part at all.
    let mut codes = match codes.split_first() {
        Some((width, data)) => Runs::new(data, u32::from(*width))?,
        None => Runs::new(&[], 0)?,
    };
    let Some(levels) = levels else {
        return codes.append(n, pass, out);
    };
    let mut levels = Runs::new(levels, u32::BITS - max_def.leading_zeros())?;
    while n > 0 {
        let (level, len) = levels.next_equal(n)?;
        if level > max_def {
            return Err(Rejected::from("a definition level above its maximum"));
        }
        if level == max_def {
            codes.append(len, pass, out)?;
        } else {
            out.append_n(len, nulls_pass);
        }
        n -= len;
    }
    Ok(())
}

/// A run of the RLE / bit-packing hybrid encoding, with values left.
#[derive(Debug, Clone, Copy)]
enum Run<'a> {
    /// `left` times `value`.
    Same { value: u32, left: usize },
    /// Values `at..len` of `bytes`.
    Packed {
        bytes: &'a [u8],
        at: usize,
        len: usize,
    },
}

/// The values of the RLE / bit-packing hybrid encoding.
#[derive(Debug)]
struct Runs<'a> {
    data: &'a [u8],
    width: u32,
    run: Run<'a>,
}

impl<'a> Runs<'a> {
    fn new(data: &'a [u8], width: u32) -> Result<Self, Rejected> {
        if width > 32 {
            return Err(Rejected::from("a bit width above 32"));
        }
        Ok(Self {
            data,
            width,
            run: Run::Same { value: 0, left: 0 },
        })
    }

    /// The current run, or the next one when it is used up. It has a value
    /// left. Each run takes at least a byte, so this ends.
    fn current(&mut self) -> Result<&mut Run<'a>, Rejected> {
        while match self.run {
            Run::Same { left, .. } => left == 0,
            Run::Packed { at, len, .. } => at >= len,
        } {
            self.run = self.read_run()?;
        }
        Ok(&mut self.run)
    }

    fn read_run(&mut self) -> Result<Run<'a>, Rejected> {
        let short = || Rejected::from("a run past the end of its page");
        let mut header = 0u64;
        let mut shift = 0;
        loop {
            let (byte, rest) = self.data.split_first().ok_or_else(short)?;
            self.data = rest;
            header |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift > 28 {
                return Err(Rejected::from("a run header that is too long"));
            }
        }
        let count = usize::try_from(header >> 1).map_err(|_| short())?;
        let width = self.width as usize;
        if header & 1 == 0 {
            let (value, rest) = self
                .data
                .split_at_checked(width.div_ceil(8))
                .ok_or_else(short)?;
            self.data = rest;
            let mut le = [0u8; 4];
            for (to, from) in le.iter_mut().zip(value) {
                *to = *from;
            }
            return Ok(Run::Same {
                value: u32::from_le_bytes(le),
                left: count,
            });
        }
        let len = count.checked_mul(8).ok_or_else(short)?;
        let size = count.checked_mul(width).ok_or_else(short)?;
        // Some writers cut the padding of a page's last run.
        let (bytes, rest) = self.data.split_at(size.min(self.data.len()));
        self.data = rest;
        let len = match width {
            0 => len,
            w => len.min(bytes.len() * 8 / w),
        };
        Ok(Run::Packed { bytes, at: 0, len })
    }

    /// The next value and how often it repeats, at most `n` (above 0) times.
    fn next_equal(&mut self, n: usize) -> Result<(u32, usize), Rejected> {
        let width = self.width;
        Ok(match self.current()? {
            Run::Same { value, left } => {
                let k = n.min(*left);
                *left -= k;
                (*value, k)
            }
            Run::Packed { bytes, at, len } => {
                let value = unpack(bytes, width, *at);
                let end = (*len).min(at.saturating_add(n));
                let k = (*at + 1..end)
                    .take_while(|&i| unpack(bytes, width, i) == value)
                    .count()
                    + 1;
                *at += k;
                (value, k)
            }
        })
    }

    /// Appends `pass` of the next `n` codes to `out`.
    fn append(
        &mut self,
        mut n: usize,
        pass: &[bool],
        out: &mut BooleanBufferBuilder,
    ) -> Result<(), Rejected> {
        let unknown = || Rejected::from("a code outside the dictionary");
        let width = self.width;
        while n > 0 {
            let k = match self.current()? {
                Run::Same { value, left } => {
                    let k = n.min(*left);
                    *left -= k;
                    let hit = pass.get(*value as usize).ok_or_else(unknown)?;
                    out.append_n(k, *hit);
                    k
                }
                Run::Packed { bytes, at, len } => {
                    let k = n.min(*len - *at);
                    let mut known = true;
                    let bits = BooleanBuffer::collect_bool(k, |i| {
                        let hit = pass.get(unpack(bytes, width, *at + i) as usize);
                        known &= hit.is_some();
                        hit.copied().unwrap_or(false)
                    });
                    if !known {
                        return Err(unknown());
                    }
                    out.append_buffer(&bits);
                    *at += k;
                    k
                }
            };
            n -= k;
        }
        Ok(())
    }
}

/// Value `i` of the `width`-bit (at most 32) values packed in `bytes`, whose
/// last byte the caller knows to be there.
#[inline]
fn unpack(bytes: &[u8], width: u32, i: usize) -> u32 {
    let bit = i * width as usize;
    let tail = bytes.get(bit / 8..).unwrap_or_default();
    let word = match tail.first_chunk::<8>() {
        Some(w) => u64::from_le_bytes(*w),
        None => tail
            .iter()
            .rev()
            .fold(0u64, |word, b| (word << 8) | u64::from(*b)),
    };
    let mask = (1u64 << width) - 1;
    #[expect(clippy::cast_possible_truncation, reason = "masked to at most 32 bits")]
    let value = ((word >> (bit % 8)) & mask) as u32;
    value
}

#[cfg(test)]
mod tests;
