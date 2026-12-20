// SPDX-License-Identifier: Apache-2.0
//! What opening an `.xls` workbook takes: a pass over its records before
//! calamine parses them.
//!
//! calamine parses every sheet when it opens the file. A cell costs it far
//! more than its record (a `MulRk` record holds one in six bytes, and a
//! `LabelSst` of fourteen bytes copies a shared string of any length), so no
//! factor of the file's size bounds it. This counts the cells and adds up
//! the text instead, from the same records (\[MS-XLS\] 2.3 and 2.4).

use std::io::{Cursor, Read};

use super::workbook::corrupt;
use crate::error::{FormatError, FormatResult, unsupported};

/// One cell of calamine's list of a sheet's cells: a position and a value.
/// The list doubles as it grows, and both copies live while it does.
const LISTED_CELL: usize = 3 * (size_of::<calamine::Data>() + 2 * size_of::<u32>());
/// The same for a sheet's list of formulas.
const LISTED_FORMULA: usize = 3 * (size_of::<String>() + 2 * size_of::<u32>());
/// A shared string in calamine's table, which doubles the same way.
const LISTED_STRING: usize = 3 * size_of::<String>();
/// What an allocator adds to a text.
const TEXT_OVERHEAD: usize = 16;
/// The text calamine writes for a formula it cannot read.
const BAD_FORMULA: usize = 160;

const BOF: u16 = 0x0809;
const EOF: u16 = 0x000A;
const CONTINUE: u16 = 0x003C;
const BOUND_SHEET: u16 = 0x0085;
const SST: u16 = 0x00FC;
const LBL: u16 = 0x0018;
const MUL_RK: u16 = 0x00BD;
const LABEL_SST: u16 = 0x00FD;
const FORMULA: u16 = 0x0006;
/// Records that are one cell without text: Number, BoolErr, Rk.
const PLAIN_CELLS: [u16; 3] = [0x0203, 0x0205, 0x027E];
/// Records that are one cell with its text: Label, RString, and the String
/// that follows a formula.
const TEXT_CELLS: [u16; 3] = [0x0204, 0x00D6, 0x0207];
/// Shared and array formulas: decoded again for each cell that uses them.
const SHARED_FORMULAS: [u16; 2] = [0x04BC, 0x0221];

/// The bytes [`opening`] may hold while it runs, for a file of `file`
/// bytes: the workbook stream, its container's tables and the lengths of
/// the shared strings (four bytes for a string of at least three).
pub(super) fn own_bytes(file: usize) -> usize {
    file.saturating_mul(3)
}

fn u16_at(b: &[u8], at: usize) -> Option<u16> {
    b.get(at..at + 2)
        .and_then(|s| s.try_into().ok())
        .map(u16::from_le_bytes)
}

fn u32_at(b: &[u8], at: usize) -> Option<u32> {
    b.get(at..at + 4)
        .and_then(|s| s.try_into().ok())
        .map(u32::from_le_bytes)
}

/// The records of a stream, each with its `Continue` records unread.
struct Records<'a> {
    stream: &'a [u8],
}

impl<'a> Records<'a> {
    /// The next record; `None` at the end or at a cut record, where calamine
    /// stops too (with an error).
    fn next(&mut self) -> Option<(u16, &'a [u8])> {
        let kind = u16_at(self.stream, 0)?;
        let len = usize::from(u16_at(self.stream, 2)?);
        let data = self.stream.get(4..4 + len)?;
        self.stream = &self.stream[4 + len..];
        Some((kind, data))
    }

    /// The next record's data if it is a `Continue`.
    fn continued(&mut self) -> Option<&'a [u8]> {
        if u16_at(self.stream, 0) != Some(CONTINUE) {
            return None;
        }
        self.next().map(|(_, data)| data)
    }
}

/// The shared string table as it is read: the record's data, then its
/// `Continue` records.
struct Table<'a, 'r> {
    data: &'a [u8],
    more: &'r mut Records<'a>,
}

impl<'a> Table<'a, '_> {
    /// The next `n` bytes, which the format does not split.
    fn fixed(&mut self, n: usize) -> FormatResult<&'a [u8]> {
        let Some((head, rest)) = self.data.split_at_checked(n) else {
            return Err(corrupt("a cut shared string"));
        };
        self.data = rest;
        Ok(head)
    }

    fn advance(&mut self) -> FormatResult<()> {
        self.data = self
            .more
            .continued()
            .ok_or_else(|| corrupt("a cut shared string"))?;
        Ok(())
    }

    fn skip(&mut self, mut n: usize) -> FormatResult<()> {
        while n > 0 {
            if self.data.is_empty() {
                self.advance()?;
            }
            let step = n.min(self.data.len());
            self.data = &self.data[step..];
            n -= step;
        }
        Ok(())
    }

    /// The length in UTF-8 of the next string; `None` after the last one.
    fn string(&mut self) -> FormatResult<Option<usize>> {
        while self.data.is_empty() {
            match self.more.continued() {
                Some(d) => self.data = d,
                None => return Ok(None),
            }
        }
        let head = self.fixed(3)?;
        let mut chars = usize::from(u16_at(head, 0).unwrap_or(0));
        let flags = head[2];
        let runs = if flags & 0x8 == 0 {
            0
        } else {
            usize::from(u16_at(self.fixed(2)?, 0).unwrap_or(0))
        };
        let ext = if flags & 0x4 == 0 {
            0
        } else {
            u32_at(self.fixed(4)?, 0).unwrap_or(0) as usize
        };
        let mut wide = flags & 0x1 != 0;
        let mut len = 0;
        loop {
            let width = if wide { 2 } else { 1 };
            let here = chars.min(self.data.len() / width);
            let (text, rest) = self.data.split_at(here * width);
            len += utf8_len(text, wide);
            self.data = rest;
            chars -= here;
            if chars == 0 {
                break;
            }
            // The text goes on in the next record, after its own flags.
            self.advance()?;
            wide = self.fixed(1)?[0] & 0x1 != 0;
        }
        self.skip(4 * runs)?;
        self.skip(ext)?;
        Ok(Some(len))
    }
}

/// At least the UTF-8 length of UTF-16 or Latin-1 `text`.
fn utf8_len(text: &[u8], wide: bool) -> usize {
    if wide {
        text.as_chunks::<2>()
            .0
            .iter()
            .map(|c| match u16::from_le_bytes(*c) {
                0..=0x7F => 1,
                0x80..=0x7FF => 2,
                _ => 3,
            })
            .sum()
    } else {
        text.iter().map(|b| if *b < 0x80 { 1 } else { 2 }).sum()
    }
}

/// What the records before the sheets say.
#[derive(Default)]
struct Globals {
    /// Where each sheet's records start.
    sheets: Vec<usize>,
    /// The length of each shared string.
    strings: Vec<u32>,
    /// The longest name a formula can spell out (a sheet's or a defined
    /// one).
    longest_name: usize,
    /// The bytes calamine keeps from them.
    bytes: usize,
}

fn globals(stream: &[u8]) -> FormatResult<Globals> {
    let mut g = Globals::default();
    let mut records = Records { stream };
    while let Some((kind, data)) = records.next() {
        match kind {
            EOF => break,
            BOUND_SHEET => {
                // A sheet past the stream: calamine reports it.
                if let Some(at) = u32_at(data, 0) {
                    g.sheets.push(at as usize);
                }
                g.longest_name = g.longest_name.max(data.len().saturating_mul(3));
            }
            LBL => g.longest_name = g.longest_name.max(data.len().min(512).saturating_mul(3)),
            SST => {
                g.strings.clear();
                let Some(rest) = data.get(8..) else {
                    return Err(corrupt("a cut shared string table"));
                };
                let mut table = Table {
                    data: rest,
                    more: &mut records,
                };
                while let Some(len) = table.string()? {
                    g.bytes = g.bytes.saturating_add(LISTED_STRING + TEXT_OVERHEAD + len);
                    g.strings.push(u32::try_from(len).unwrap_or(u32::MAX));
                }
            }
            _ => {}
        }
        // Formats, names and references, spelled out.
        if kind != SST {
            g.bytes = g.bytes.saturating_add(data.len().saturating_mul(4));
        }
    }
    Ok(g)
}

/// What a sheet's records become.
#[derive(Default, Clone, Copy)]
struct SheetCost {
    cells: usize,
    formulas: usize,
    /// The bytes of the cells' and formulas' text.
    text: usize,
    /// The bytes of the stream read to find them.
    scanned: usize,
}

/// The most the sheet passes may read, in streams: a workbook's sheets are
/// disjoint substreams, so their passes read it about once. Sheet records
/// that all point into one long substream would make them quadratic (review
/// of 5e8ce8b25, P3).
const SCAN_STREAMS: usize = 2;

fn sheet(stream: &[u8], g: &Globals) -> SheetCost {
    let mut s = SheetCost::default();
    let mut records = Records { stream };
    let mut depth = 0_usize;
    let mut seen_bof = false;
    // Tokens of formulas used by reference, and the uses.
    let (mut longest_shared, mut uses) = (0_usize, 0_usize);
    // A token of three bytes or more spells out at most a name and a
    // reference or a function.
    let spelled = |tokens: usize| {
        (tokens / 3 + 1)
            .saturating_mul(g.longest_name + 32)
            .max(BAD_FORMULA)
    };
    while let Some((kind, data)) = records.next() {
        if depth > 0 {
            match kind {
                BOF => depth += 1,
                EOF => depth -= 1,
                _ => {}
            }
            continue;
        }
        match kind {
            BOF if seen_bof => depth = 1,
            BOF => seen_bof = true,
            EOF => break,
            MUL_RK => s.cells += data.len().saturating_sub(6) / 6,
            LABEL_SST => {
                let text = u32_at(data, 6)
                    .and_then(|i| g.strings.get(i as usize))
                    .map_or(0, |len| *len as usize);
                s.cells += 1;
                s.text = s.text.saturating_add(text + TEXT_OVERHEAD);
            }
            FORMULA => {
                // Its value, and its text.
                s.cells += 1;
                s.formulas += 1;
                if data.get(22) == Some(&0x01) {
                    uses += 1;
                }
                s.text = s
                    .text
                    .saturating_add(spelled(data.len().saturating_sub(22)));
            }
            k if PLAIN_CELLS.contains(&k) => s.cells += 1,
            k if TEXT_CELLS.contains(&k) => {
                s.cells += 1;
                s.text = s.text.saturating_add(3 * data.len() + TEXT_OVERHEAD);
            }
            k if SHARED_FORMULAS.contains(&k) => {
                longest_shared = longest_shared.max(data.len());
                s.text = s.text.saturating_add(data.len() + TEXT_OVERHEAD);
            }
            _ => {}
        }
    }
    if uses > 0 {
        s.text = s
            .text
            .saturating_add(uses.saturating_mul(spelled(longest_shared)));
    }
    s.scanned = stream.len() - records.stream.len();
    s
}

/// The bytes calamine holds opening the workbook in `bytes`, and copying one
/// of its sheets, besides its dense ranges (`krishiv.excel.maxCells` bounds
/// those). Holds [`own_bytes`] while it runs.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for an encrypted package,
/// `FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER` for a broken file.
pub(super) fn opening(bytes: &[u8]) -> FormatResult<usize> {
    let unreadable = |e: std::io::Error| corrupt(e.to_string());
    let mut file = cfb::CompoundFile::open(Cursor::new(bytes)).map_err(unreadable)?;
    let name = ["Workbook", "Book"]
        .into_iter()
        .find(|name| file.is_stream(name));
    let Some(name) = name else {
        // A password-protected .xlsx is an encrypted package inside a
        // compound file.
        return Err(if file.exists("EncryptedPackage") {
            FormatError::Other(unsupported(
                "an encrypted (password-protected) Excel workbook",
            ))
        } else {
            corrupt("a compound file without a workbook")
        });
    };
    let mut stream = Vec::new();
    file.open_stream(name)
        .map_err(unreadable)?
        .take(bytes.len() as u64 + 1)
        .read_to_end(&mut stream)
        .map_err(unreadable)?;
    drop(file);
    if stream.len() > bytes.len() {
        return Err(corrupt("a workbook stream longer than its file"));
    }
    let g = globals(&stream)?;
    let (mut listed, mut text, mut longest_text) = (0, 0_usize, 0);
    // A sheet listed twice is read once here; calamine reads it twice, so
    // its text still counts twice below.
    let mut seen: std::collections::HashMap<usize, SheetCost> = std::collections::HashMap::new();
    let mut scanned = 0_usize;
    for at in &g.sheets {
        let Some(records) = stream.get(*at..) else {
            break;
        };
        let s = match seen.get(at) {
            Some(s) => *s,
            None => {
                let s = sheet(records, &g);
                scanned = scanned.saturating_add(s.scanned);
                if scanned > stream.len().saturating_mul(SCAN_STREAMS) {
                    return Err(corrupt("sheets whose records overlap"));
                }
                seen.insert(*at, s);
                s
            }
        };
        listed = listed.max(
            s.cells
                .saturating_mul(LISTED_CELL)
                .saturating_add(s.formulas.saturating_mul(LISTED_FORMULA)),
        );
        text = text.saturating_add(s.text);
        longest_text = longest_text.max(s.text);
    }
    // The file's stream and tables (it grows as it is read), the globals,
    // one sheet's lists, the text of every sheet and of the copied one.
    Ok(own_bytes(bytes.len())
        .saturating_add(g.bytes)
        .saturating_add(listed)
        .saturating_add(text)
        .saturating_add(longest_text))
}
