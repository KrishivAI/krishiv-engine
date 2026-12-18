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
//! declares. The declared sizes then bound what calamine can hold.

use std::io::Read;

use crate::error::{FormatError, FormatResult};

/// End of central directory record.
const EOCD: u32 = 0x0605_4b50;
/// ZIP64 end of central directory locator and record.
const ZIP64_LOCATOR: u32 = 0x0706_4b50;
const ZIP64_EOCD: u32 = 0x0606_4b50;
/// Central directory file header.
const CENTRAL: u32 = 0x0201_4b50;
/// Local file header.
const LOCAL: u32 = 0x0403_4b50;

/// The fixed part of the end-of-central-directory record.
const EOCD_LEN: usize = 22;
/// The longest zip comment.
const MAX_COMMENT: usize = 0xFFFF;

/// What the package holds, by declared and verified sizes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Package {
    /// Inflated bytes of the parts calamine may read whole (every entry
    /// outside `worksheets/`).
    pub whole_parts: u64,
    /// Inflated bytes of the largest worksheet part.
    pub largest_sheet: u64,
    /// Inflated bytes of every part.
    pub total: u64,
}

fn corrupt(why: impl Into<String>) -> FormatError {
    FormatError::CorruptFooter(format!("not a readable Excel workbook: {}", why.into()))
}

fn u16_at(b: &[u8], at: usize) -> FormatResult<u16> {
    b.get(at..at + 2)
        .and_then(|s| s.try_into().ok())
        .map(u16::from_le_bytes)
        .ok_or_else(|| corrupt("a truncated zip directory"))
}

fn u32_at(b: &[u8], at: usize) -> FormatResult<u32> {
    b.get(at..at + 4)
        .and_then(|s| s.try_into().ok())
        .map(u32::from_le_bytes)
        .ok_or_else(|| corrupt("a truncated zip directory"))
}

fn u64_at(b: &[u8], at: usize) -> FormatResult<u64> {
    b.get(at..at + 8)
        .and_then(|s| s.try_into().ok())
        .map(u64::from_le_bytes)
        .ok_or_else(|| corrupt("a truncated zip directory"))
}

fn usize_of(v: u64) -> FormatResult<usize> {
    usize::try_from(v).map_err(|_| corrupt("a zip offset past the file"))
}

/// The offset of the end-of-central-directory record.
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

/// The central directory's entry count, size and offset.
fn directory(b: &[u8]) -> FormatResult<(u64, u64, u64)> {
    let eocd = find_eocd(b)?;
    let mut entries = u64::from(u16_at(b, eocd + 10)?);
    let mut size = u64::from(u32_at(b, eocd + 12)?);
    let mut offset = u64::from(u32_at(b, eocd + 16)?);
    if entries == 0xFFFF || size == 0xFFFF_FFFF || offset == 0xFFFF_FFFF {
        let locator = eocd
            .checked_sub(20)
            .ok_or_else(|| corrupt("a ZIP64 archive without its locator"))?;
        if u32_at(b, locator)? != ZIP64_LOCATOR {
            return Err(corrupt("a ZIP64 archive without its locator"));
        }
        let record = usize_of(u64_at(b, locator + 8)?)?;
        if u32_at(b, record)? != ZIP64_EOCD {
            return Err(corrupt("a bad ZIP64 end-of-directory record"));
        }
        entries = u64_at(b, record + 32)?;
        size = u64_at(b, record + 40)?;
        offset = u64_at(b, record + 48)?;
    }
    let end = offset
        .checked_add(size)
        .ok_or_else(|| corrupt("a zip directory past the file"))?;
    if end > b.len() as u64 {
        return Err(corrupt("a zip directory past the file"));
    }
    Ok((entries, size, offset))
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
    while at + 4 <= extra.len() {
        let id = u16_at(extra, at)?;
        let len = usize::from(u16_at(extra, at + 2)?);
        let body = extra
            .get(at + 4..at + 4 + len)
            .ok_or_else(|| corrupt("a truncated zip extra field"))?;
        if id == 0x0001 {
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
            return Ok(());
        }
        at += 4 + len;
    }
    Err(corrupt("a ZIP64 entry without its sizes"))
}

fn entries(b: &[u8]) -> FormatResult<Vec<Entry>> {
    let (count, size, offset) = directory(b)?;
    let mut at = usize_of(offset)?;
    let end = usize_of(offset + size)?;
    // Each header takes at least 46 bytes: a count beyond that is a lie.
    if count > size / 46 + 1 {
        return Err(corrupt("a zip directory with more entries than it holds"));
    }
    let mut out = Vec::with_capacity(usize_of(count)?);
    for _ in 0..count {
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
        if saturated.0 || saturated.1 || saturated.2 {
            let extra = b
                .get(at + 46 + name_len..at + 46 + name_len + extra_len)
                .ok_or_else(|| corrupt("a truncated zip extra field"))?;
            zip64_extra(extra, &mut e, saturated)?;
        }
        out.push(e);
        at += 46 + name_len + extra_len + comment_len;
    }
    Ok(out)
}

/// The compressed bytes of `e`, after its local header.
fn data<'b>(b: &'b [u8], e: &Entry) -> FormatResult<&'b [u8]> {
    let at = usize_of(e.local)?;
    if u32_at(b, at)? != LOCAL {
        return Err(corrupt(format!("a bad local header for {}", e.name)));
    }
    let name_len = usize::from(u16_at(b, at + 26)?);
    let extra_len = usize::from(u16_at(b, at + 28)?);
    let start = at + 30 + name_len + extra_len;
    let end = start
        .checked_add(usize_of(e.compressed)?)
        .ok_or_else(|| corrupt(format!("{} runs past the file", e.name)))?;
    b.get(start..end)
        .ok_or_else(|| corrupt(format!("{} runs past the file", e.name)))
}

/// Inflates `e` without keeping its bytes, failing once it passes its
/// declared size.
fn verify(b: &[u8], e: &Entry) -> FormatResult<()> {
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
    }
    Ok(())
}

/// Checks the package in `b` (see the module docs).
///
/// # Errors
/// `FAILED_READ_FILE.CANNOT_READ_FILE_FOOTER` for a broken archive or an
/// entry larger than declared; `KRISHIV_UNSUPPORTED_FEATURE` for encrypted
/// entries and other compression methods.
pub(crate) fn check(b: &[u8]) -> FormatResult<Package> {
    let mut p = Package::default();
    for e in entries(b)? {
        if e.name.ends_with('/') {
            continue;
        }
        verify(b, &e)?;
        p.total = p.total.saturating_add(e.inflated);
        if e.name.to_ascii_lowercase().contains("worksheets/") {
            p.largest_sheet = p.largest_sheet.max(e.inflated);
        } else {
            p.whole_parts = p.whole_parts.saturating_add(e.inflated);
        }
    }
    Ok(p)
}
