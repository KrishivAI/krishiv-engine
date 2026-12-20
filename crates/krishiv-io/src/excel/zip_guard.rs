// SPDX-License-Identifier: Apache-2.0
//! A check of an `.xlsx` / `.xlsm` package (a zip archive) before calamine
//! opens it, so that a crafted file cannot use more memory than the read
//! reserved.
//!
//! calamine reads some parts whole (the shared strings, styles, the
//! workbook) and streams a sheet's cells, and its zip reader checks an
//! entry's size only through its CRC, after inflating all of it. So this
//! reads the central directory, refuses encrypted entries and compression
//! methods other than stored and deflate, and inflates each entry once,
//! counting, to prove it holds no more bytes than its directory entry
//! declares. What it counts bounds what calamine can hold ([`Package`]).
//!
//! That proof is worth nothing if the zip crate reads another directory
//! than the one checked here. The crate scans for records backwards and
//! falls back to earlier ones, so this accepts only archives it has one
//! reading of: the last end record of the file, on one disk, whose
//! directory lies at the stated offset, ends exactly at the record and
//! holds exactly the stated entries. An archive with bytes in front of it
//! (a shifted directory) is refused.
//!
//! Entries whose sizes sum past the bytes before the directory are refused
//! too, so inflating every entry reads the file at most once: many entries
//! naming one stream would make the check inflate it once for each. (Two
//! entries can still name one stream when the file has room for both: the
//! work stays bounded by the file's size.)
//!
//! Names matter as much: calamine finds a part by the name the zip crate
//! gives it, and the crate renames an entry from an Info-ZIP Unicode Path
//! extra field (it allows a DOS 8.3 alias such as `_rels~1` for `_rels`).
//! No Excel writer emits that field or its comment twin, so an entry with
//! either, in its directory or its local header, is refused, and the name
//! checked here is the stored one calamine sees.
//!
//! Read against zip 9.10.0 (`find_central_directory.rs`,
//! `read/zip_archive.rs`, `extra_fields/extra_field.rs`), pinned in the root
//! `Cargo.toml`: a bump is reread against this module.

use std::io::Read;

use super::markup::Markup;
use crate::error::{FormatError, FormatResult};

/// End of central directory record.
const EOCD: u32 = 0x0605_4b50;
/// ZIP64 end of central directory locator and record.
const ZIP64_LOCATOR: u32 = 0x0706_4b50;
const ZIP64_EOCD: u32 = 0x0606_4b50;
/// Central directory file header.
const CENTRAL: u32 = 0x0201_4b50;
/// Local file header, and its fixed part.
const LOCAL: u32 = 0x0403_4b50;
const LOCAL_LEN: u64 = 30;
/// Info-ZIP Unicode Path and Unicode Comment extra fields.
const UNICODE_PATH: u16 = 0x7075;
const UNICODE_COMMENT: u16 = 0x6375;

/// The fixed part of the end-of-central-directory record.
const EOCD_LEN: usize = 22;
/// The longest zip comment.
const MAX_COMMENT: usize = 0xFFFF;
/// The fixed part of the ZIP64 record, and its stated size (which leaves
/// out its first 12 bytes).
const ZIP64_LEN: u64 = 56;
const ZIP64_LOCATOR_LEN: usize = 20;

/// The memory the zip crate and calamine keep per entry, besides its name.
const ENTRY_BYTES: u64 = 512;
/// The memory one element of a part read whole can become, besides its
/// text: a `String` in a vector that doubles (both copies live while it
/// grows).
const ELEMENT_BYTES: u64 = 3 * size_of::<String>() as u64;
/// The same for `styles.xml`, where an element can become a cell style.
const STYLE_BYTES: u64 = 3 * size_of::<calamine::Style>() as u64;

/// The memory reading the package takes, from sizes proved by inflating
/// every part.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Package {
    /// The most calamine holds once it has opened the package: the
    /// directory, and everything kept from the parts it reads whole.
    pub opened: u64,
    /// The longest stretch of a worksheet that holds one cell: what the
    /// streaming reader buffers (its text can be in any number of runs).
    pub longest_cell: u64,
}

fn corrupt(why: impl Into<String>) -> FormatError {
    FormatError::CorruptFooter(format!("not a readable Excel workbook: {}", why.into()))
}

fn u16_at(b: &[u8], at: usize) -> FormatResult<u16> {
    at.checked_add(2)
        .and_then(|end| b.get(at..end))
        .and_then(|s| s.try_into().ok())
        .map(u16::from_le_bytes)
        .ok_or_else(|| corrupt("a truncated zip directory"))
}

fn u32_at(b: &[u8], at: usize) -> FormatResult<u32> {
    at.checked_add(4)
        .and_then(|end| b.get(at..end))
        .and_then(|s| s.try_into().ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| corrupt("a truncated zip directory"))
}

fn u64_at(b: &[u8], at: usize) -> FormatResult<u64> {
    at.checked_add(8)
        .and_then(|end| b.get(at..end))
        .and_then(|s| s.try_into().ok())
        .map(u64::from_le_bytes)
        .ok_or_else(|| corrupt("a truncated zip directory"))
}

fn usize_of(v: u64) -> FormatResult<usize> {
    usize::try_from(v).map_err(|_| corrupt("a zip offset past the file"))
}

/// The offset of the file's last end-of-central-directory record, the one
/// the zip crate tries first.
fn find_eocd(b: &[u8]) -> FormatResult<usize> {
    if b.len() < EOCD_LEN {
        return Err(corrupt("too short for a zip archive"));
    }
    let lowest = b.len().saturating_sub(EOCD_LEN + MAX_COMMENT);
    let mut at = b.len() - EOCD_LEN;
    loop {
        if u32_at(b, at)? == EOCD {
            return Ok(at);
        }
        if at == lowest {
            return Err(corrupt("no zip end-of-directory record"));
        }
        at -= 1;
    }
}

/// Where the central directory is, and how many entries it holds.
struct Directory {
    entries: u64,
    start: usize,
    end: usize,
}

/// The central directory, if the zip crate can only read the same one (see
/// the module docs).
fn directory(b: &[u8]) -> FormatResult<Directory> {
    let eocd = find_eocd(b)?;
    if eocd + EOCD_LEN + usize::from(u16_at(b, eocd + 20)?) > b.len() {
        return Err(corrupt("a zip comment past the end of the file"));
    }
    let on_disk = u16_at(b, eocd + 8)?;
    let entries = u16_at(b, eocd + 10)?;
    let size = u32_at(b, eocd + 12)?;
    let offset = u32_at(b, eocd + 16)?;
    let (entries, size, offset, end) =
        if entries == 0xFFFF || size == 0xFFFF_FFFF || offset == 0xFFFF_FFFF {
            zip64_directory(b, eocd)?
        } else {
            if u16_at(b, eocd + 4)? != 0 || u16_at(b, eocd + 6)? != 0 || on_disk != entries {
                return Err(corrupt("a zip archive split over several files"));
            }
            (u64::from(entries), u64::from(size), u64::from(offset), eocd)
        };
    if offset.checked_add(size) != Some(end as u64) {
        return Err(corrupt(
            "a zip directory that does not end at its end record",
        ));
    }
    // Each header takes at least 46 bytes: a count beyond that is a lie.
    if entries > size / 46 {
        return Err(corrupt("a zip directory with more entries than it holds"));
    }
    Ok(Directory {
        entries,
        start: usize_of(offset)?,
        end,
    })
}

/// The ZIP64 record's entry count, directory size and offset, and where the
/// directory must end (at the record itself).
fn zip64_directory(b: &[u8], eocd: usize) -> FormatResult<(u64, u64, u64, usize)> {
    let locator = eocd
        .checked_sub(ZIP64_LOCATOR_LEN)
        .ok_or_else(|| corrupt("a ZIP64 archive without its locator"))?;
    if u32_at(b, locator)? != ZIP64_LOCATOR {
        return Err(corrupt("a ZIP64 archive without its locator"));
    }
    let record_at = u64_at(b, locator + 8)?;
    // The record abuts its locator and has no extensible data.
    if record_at.checked_add(ZIP64_LEN) != Some(locator as u64) {
        return Err(corrupt("a bad ZIP64 end-of-directory record"));
    }
    let record = usize_of(record_at)?;
    if u32_at(b, record)? != ZIP64_EOCD || u64_at(b, record + 4)? != ZIP64_LEN - 12 {
        return Err(corrupt("a bad ZIP64 end-of-directory record"));
    }
    let entries = u64_at(b, record + 32)?;
    if u32_at(b, locator + 4)? != 0
        || u32_at(b, locator + 16)? > 1
        || u32_at(b, record + 16)? != 0
        || u32_at(b, record + 20)? != 0
        || u64_at(b, record + 24)? != entries
    {
        return Err(corrupt("a zip archive split over several files"));
    }
    Ok((
        entries,
        u64_at(b, record + 40)?,
        u64_at(b, record + 48)?,
        record,
    ))
}

/// One entry of the central directory.
struct Entry {
    name: String,
    method: u16,
    compressed: u64,
    inflated: u64,
    local: u64,
}

/// The ZIP64 extended sizes and offset of an entry whose 32-bit fields are
/// saturated, from its extra field.
fn zip64_extra(extra: &[u8], e: &mut Entry, saturated: (bool, bool, bool)) -> FormatResult<()> {
    let mut at = 0;
    let mut found = false;
    while at + 4 <= extra.len() {
        let id = u16_at(extra, at)?;
        let len = usize::from(u16_at(extra, at + 2)?);
        let body = extra
            .get(at + 4..at + 4 + len)
            .ok_or_else(|| corrupt("a truncated zip extra field"))?;
        if id == 0x0001 {
            if found {
                return Err(corrupt("a zip entry with two ZIP64 sizes"));
            }
            found = true;
            let mut p = 0;
            if saturated.0 {
                e.inflated = u64_at(body, p)?;
                p += 8;
            }
            if saturated.1 {
                e.compressed = u64_at(body, p)?;
                p += 8;
            }
            if saturated.2 {
                e.local = u64_at(body, p)?;
            }
        }
        at += 4 + len;
    }
    if found {
        Ok(())
    } else {
        Err(corrupt("a ZIP64 entry without its sizes"))
    }
}

/// Refuses an extra-field block that carries a Unicode Path or Unicode
/// Comment field (module docs). Ends early at a malformed block: the zip
/// crate reads the same block and fails there.
fn refuse_unicode_fields(extra: &[u8], name: &str) -> FormatResult<()> {
    let mut at = 0;
    while at + 4 <= extra.len() {
        let id = u16_at(extra, at)?;
        let len = usize::from(u16_at(extra, at + 2)?);
        if id == UNICODE_PATH || id == UNICODE_COMMENT {
            return Err(corrupt(format!(
                "{name} carries a Unicode path or comment field, which no Excel writer emits"
            )));
        }
        at += 4 + len;
    }
    Ok(())
}

/// Hands each entry of `dir` to `each`, in order.
fn for_each_entry(
    b: &[u8],
    dir: &Directory,
    mut each: impl FnMut(&Entry) -> FormatResult<()>,
) -> FormatResult<()> {
    let mut at = dir.start;
    let end = dir.end;
    for _ in 0..dir.entries {
        if at + 46 > end || u32_at(b, at)? != CENTRAL {
            return Err(corrupt("a bad zip directory entry"));
        }
        let flags = u16_at(b, at + 8)?;
        let method = u16_at(b, at + 10)?;
        let compressed = u32_at(b, at + 20)?;
        let inflated = u32_at(b, at + 24)?;
        let name_len = usize::from(u16_at(b, at + 28)?);
        let extra_len = usize::from(u16_at(b, at + 30)?);
        let comment_len = usize::from(u16_at(b, at + 32)?);
        let local = u32_at(b, at + 42)?;
        let name = b
            .get(at + 46..at + 46 + name_len)
            .ok_or_else(|| corrupt("a truncated zip entry name"))?;
        let name = String::from_utf8_lossy(name).into_owned();
        if flags & 1 != 0 {
            return Err(FormatError::Other(crate::error::unsupported(
                "an encrypted (password-protected) Excel workbook",
            )));
        }
        let mut e = Entry {
            name,
            method,
            compressed: u64::from(compressed),
            inflated: u64::from(inflated),
            local: u64::from(local),
        };
        let saturated = (
            inflated == 0xFFFF_FFFF,
            compressed == 0xFFFF_FFFF,
            local == 0xFFFF_FFFF,
        );
        let extra = b
            .get(at + 46 + name_len..at + 46 + name_len + extra_len)
            .ok_or_else(|| corrupt("a truncated zip extra field"))?;
        refuse_unicode_fields(extra, &e.name)?;
        if saturated.0 || saturated.1 || saturated.2 {
            zip64_extra(extra, &mut e, saturated)?;
        }
        at += 46 + name_len + extra_len + comment_len;
        if at > end {
            return Err(corrupt("a zip directory entry past the directory"));
        }
        each(&e)?;
    }
    if at != end {
        return Err(corrupt("a zip directory with more entries than it states"));
    }
    Ok(())
}

/// The compressed bytes of `e`, after its local header.
fn data<'b>(b: &'b [u8], e: &Entry) -> FormatResult<&'b [u8]> {
    let at = usize_of(e.local)?;
    if u32_at(b, at)? != LOCAL {
        return Err(corrupt(format!("a bad local header for {}", e.name)));
    }
    let name_len = usize::from(u16_at(b, at + 26)?);
    let extra_len = usize::from(u16_at(b, at + 28)?);
    let extra = b
        .get(at + 30 + name_len..at + 30 + name_len + extra_len)
        .ok_or_else(|| corrupt(format!("a truncated local header for {}", e.name)))?;
    refuse_unicode_fields(extra, &e.name)?;
    // `at` is inside the file (its header was read), so this cannot overflow.
    let start = at + 30 + name_len + extra_len;
    let end = start
        .checked_add(usize_of(e.compressed)?)
        .ok_or_else(|| corrupt(format!("{} runs past the file", e.name)))?;
    b.get(start..end)
        .ok_or_else(|| corrupt(format!("{} runs past the file", e.name)))
}

/// Inflates `e` without keeping its bytes, failing once it passes its
/// declared size; `see` gets the bytes as they come.
fn verify(b: &[u8], e: &Entry, mut see: impl FnMut(&[u8])) -> FormatResult<u64> {
    let raw = data(b, e)?;
    let limit = e.inflated;
    let mut counted = 0_u64;
    let mut buf = vec![0_u8; 64 << 10];
    let mut reader: Box<dyn Read + '_> = match e.method {
        0 => Box::new(raw),
        8 => Box::new(flate2::read::DeflateDecoder::new(raw)),
        m => {
            return Err(FormatError::Other(crate::error::unsupported(format!(
                "an Excel workbook part compressed with zip method {m} (only stored and deflate are read)"
            ))));
        }
    };
    loop {
        let n = reader
            .read(&mut buf)
            .map_err(|err| corrupt(format!("{} does not inflate: {err}", e.name)))?;
        if n == 0 {
            break;
        }
        counted += n as u64;
        if counted > limit {
            return Err(corrupt(format!(
                "{} inflates past the {limit} bytes its directory entry declares",
                e.name
            )));
        }
        see(&buf[..n]);
    }
    Ok(counted)
}

/// Whether a `_rels/.rels` part can be seen not to name a main workbook part
/// under `worksheets/`: only printable ASCII, no entity, no `worksheets`.
struct PlainRels {
    plain: bool,
    /// The end of the bytes seen, lower case, to match over a chunk's edge.
    tail: Vec<u8>,
}

impl PlainRels {
    const NAME: &'static [u8] = b"worksheets";

    fn see(&mut self, bytes: &[u8]) {
        if !self.plain {
            return;
        }
        for &c in bytes {
            if !(c.is_ascii_graphic() || matches!(c, b' ' | b'\t' | b'\r' | b'\n')) || c == b'&' {
                self.plain = false;
                return;
            }
            if self.tail.len() == Self::NAME.len() {
                self.tail.remove(0);
            }
            self.tail.push(c.to_ascii_lowercase());
            if self.tail == Self::NAME {
                self.plain = false;
                return;
            }
        }
    }
}

/// Checks the package in `b` (see the module docs).
///
/// # Errors
/// `FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER` for a broken archive or an
/// entry larger than declared; `KRISHIV_UNSUPPORTED_FEATURE` for encrypted
/// entries and other compression methods.
pub(crate) fn check(b: &[u8]) -> FormatResult<Package> {
    let dir = directory(b)?;
    let mut p = Package {
        opened: dir
            .entries
            .saturating_mul(ENTRY_BYTES)
            .saturating_add(3 * (dir.end - dir.start) as u64),
        longest_cell: 0,
    };
    // Parts under `worksheets/` are streamed, unless calamine reads one of
    // them whole: it takes the workbook, the shared strings, the styles and
    // the theme from the folder `_rels/.rels` names. When that folder could
    // be under `worksheets/`, every part counts as read whole: unless exactly
    // one entry is stored as `_rels/.rels` and it is plain (calamine cannot
    // open a package without one; review of 5e8ce8b25, P1).
    let mut streamed = 0_u64;
    let mut rels_entries = 0_u32;
    let mut plain_rels = true;
    // The bytes the entries so far take, all of them before the directory:
    // so inflating every entry reads the file at most once.
    let mut taken = 0_u64;
    for_each_entry(b, &dir, |e| {
        taken = taken.saturating_add(LOCAL_LEN).saturating_add(e.compressed);
        if taken > dir.start as u64 {
            return Err(corrupt(
                "zip entries larger in sum than the bytes before the directory",
            ));
        }
        // calamine finds parts in any case and with either separator.
        let name = e.name.replace('\\', "/").to_ascii_lowercase();
        let mut markup = Markup::default();
        let mut rels = PlainRels {
            plain: true,
            tail: Vec::new(),
        };
        let is_rels = name == "_rels/.rels";
        let bytes = verify(b, e, |chunk| {
            markup.see(chunk);
            if is_rels {
                rels.see(chunk);
            }
        })?;
        if is_rels {
            rels_entries += 1;
            plain_rels &= rels.plain;
        }
        let seen = markup.finish();
        let element = if name.ends_with("/styles.xml") || name == "styles.xml" {
            // A style copies its font's name and its number format.
            STYLE_BYTES.saturating_add(2 * seen.longest_gap)
        } else {
            ELEMENT_BYTES
        };
        let whole = bytes
            .saturating_mul(2)
            .saturating_add(seen.elements.saturating_mul(element));
        if name.contains("worksheets/") {
            streamed = streamed.saturating_add(whole);
            p.longest_cell = p.longest_cell.max(seen.longest_cell);
        } else {
            p.opened = p.opened.saturating_add(whole);
        }
        Ok(())
    })?;
    if rels_entries != 1 || !plain_rels {
        p.opened = p.opened.saturating_add(streamed);
    }
    Ok(p)
}
