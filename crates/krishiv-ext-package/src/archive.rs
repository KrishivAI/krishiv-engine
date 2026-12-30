// SPDX-License-Identifier: Apache-2.0
//! A strict, in-memory reader of the ZIP file a package is.
//!
//! Nothing is ever unpacked to disk. The whole directory is checked before any file is read, and everything a
//! package has no use for is refused rather than skipped: two readers must not see two different packages.

use std::collections::HashSet;
use std::io::Read as _;

use flate2::Crc;
use flate2::read::DeflateDecoder;

/// The most files a package may hold.
const MAX_ENTRIES: usize = 1024;
const END_LEN: usize = 22;
const DIRECTORY_LEN: usize = 46;
const LOCAL_LEN: usize = 30;
/// Extra fields that change how other readers see an entry: ZIP64, Unicode path and Unicode comment.
const REFUSED_EXTRA: [u16; 3] = [0x0001, 0x7075, 0x6375];
/// Bit 3: sizes and CRC follow the data. Bits 1 and 2 describe the deflate effort. Bit 11: the name is UTF-8.
const ALLOWED_FLAGS: u16 = 0x0008 | 0x0006 | 0x0800;
const SIZES_FOLLOW: u16 = 0x0008;

#[derive(Debug)]
struct Entry<'a> {
    name: &'a str,
    deflated: bool,
    crc: u32,
    size: u32,
    data: &'a [u8],
}

/// The checked directory of a package.
#[derive(Debug)]
pub(crate) struct Archive<'a> {
    entries: Vec<Entry<'a>>,
}

impl<'a> Archive<'a> {
    /// Checks the whole directory of the ZIP file `bytes`.
    pub(crate) fn open(bytes: &'a [u8]) -> Result<Self, String> {
        let end_at = bytes
            .len()
            .checked_sub(END_LEN)
            .ok_or("the file is too short to be a ZIP file")?;
        let end = slice(bytes, end_at, END_LEN)?;
        if u32_at(end, 0)? != 0x0605_4b50 || u16_at(end, 20)? != 0 {
            return Err("the file does not end with a ZIP end record without a comment".into());
        }
        if u16_at(end, 4)? != 0 || u16_at(end, 6)? != 0 || u16_at(end, 8)? != u16_at(end, 10)? {
            return Err("the ZIP file is split over several disks".into());
        }
        let count = usize::from(u16_at(end, 10)?);
        if count > MAX_ENTRIES {
            return Err(format!(
                "the package holds {count} files, more than {MAX_ENTRIES}"
            ));
        }
        let directory_len = to_usize(u32_at(end, 12)?)?;
        let directory_at = to_usize(u32_at(end, 16)?)?;
        if directory_at.checked_add(directory_len) != Some(end_at) {
            return Err("the ZIP directory does not end where the end record starts".into());
        }

        let mut entries = Vec::with_capacity(count);
        let mut seen = HashSet::with_capacity(count);
        let mut ranges = Vec::with_capacity(count);
        let mut at = directory_at;
        for _ in 0..count {
            let (entry, range, next) = read_entry(bytes, at, directory_at, end_at)?;
            if !seen.insert(entry.name.to_ascii_lowercase()) {
                return Err(format!("the file name \"{}\" is used twice", entry.name));
            }
            entries.push(entry);
            ranges.push(range);
            at = next;
        }
        if at != end_at {
            return Err("the ZIP directory holds more than its files".into());
        }
        // Two entries that share bytes would make a small file unpack to a large one. Bytes that no entry covers
        // may hold a file that a reader which streams the archive sees and the directory does not list.
        ranges.sort_unstable();
        let mut covered = 0;
        for (start, end) in ranges {
            if start < covered {
                return Err("two files of the ZIP file overlap".into());
            }
            if start > covered {
                break;
            }
            covered = end;
        }
        if covered != directory_at {
            return Err("the ZIP file holds bytes that its directory does not list".into());
        }
        Ok(Self { entries })
    }

    /// The content of the file `name`, at most `limit` bytes, or `None` when the package has no such file.
    pub(crate) fn read(&self, name: &str, limit: usize) -> Result<Option<Vec<u8>>, String> {
        let Some(entry) = self.entries.iter().find(|entry| entry.name == name) else {
            return Ok(None);
        };
        let size = to_usize(entry.size)?;
        if size > limit {
            return Err(format!(
                "the file \"{name}\" has {size} bytes, more than {limit}"
            ));
        }
        let content = if entry.deflated {
            // One byte more than declared shows a file that is larger than it says, without inflating the rest.
            let mut content = Vec::new();
            DeflateDecoder::new(entry.data)
                .take(u64::from(entry.size) + 1)
                .read_to_end(&mut content)
                .map_err(|e| format!("the file \"{name}\" cannot be inflated: {e}"))?;
            content
        } else {
            entry.data.to_vec()
        };
        if content.len() != size {
            return Err(format!(
                "the file \"{name}\" does not have the size it declares"
            ));
        }
        let mut crc = Crc::new();
        crc.update(&content);
        if crc.sum() != entry.crc {
            return Err(format!("the file \"{name}\" does not match its checksum"));
        }
        Ok(Some(content))
    }
}

/// Reads the directory record at `at`; gives the entry, the bytes it occupies and where the next record starts.
fn read_entry(
    bytes: &[u8],
    at: usize,
    directory_at: usize,
    end_at: usize,
) -> Result<(Entry<'_>, (usize, usize), usize), String> {
    let head = slice(bytes, at, DIRECTORY_LEN)?;
    if u32_at(head, 0)? != 0x0201_4b50 {
        return Err("a record of the ZIP directory is damaged".into());
    }
    let made_by = u16_at(head, 4)? >> 8;
    let flags = u16_at(head, 8)?;
    let method = u16_at(head, 10)?;
    let crc = u32_at(head, 16)?;
    let packed = u32_at(head, 20)?;
    let size = u32_at(head, 24)?;
    let name_len = usize::from(u16_at(head, 28)?);
    let extra_len = usize::from(u16_at(head, 30)?);
    let comment_len = usize::from(u16_at(head, 32)?);
    let mode = u32_at(head, 38)? >> 16;
    let local_at = to_usize(u32_at(head, 42)?)?;

    let name = file_name(slice(bytes, at + DIRECTORY_LEN, name_len)?)?;
    let refuse = |why: &str| Err(format!("the file \"{name}\" {why}"));
    if flags & !ALLOWED_FLAGS != 0 {
        return refuse("is encrypted or uses a ZIP feature that packages may not use");
    }
    if method != 0 && method != 8 {
        return refuse("is neither stored nor deflated");
    }
    if packed == u32::MAX || size == u32::MAX || u16_at(head, 34)? != 0 {
        return refuse("uses ZIP64 or several disks");
    }
    if method == 0 && packed != size {
        return refuse("is stored with two different sizes");
    }
    // Unix (3) and macOS (19) archives carry the file type; anything but a regular file is a link or a device.
    if (made_by == 3 || made_by == 19) && !matches!(mode & 0o170_000, 0 | 0o100_000) {
        return refuse("is a link or a special file");
    }
    check_extra(slice(bytes, at + DIRECTORY_LEN + name_len, extra_len)?)?;
    let next = at + DIRECTORY_LEN + name_len + extra_len + comment_len;
    if next > end_at {
        return refuse("has a directory record that is too long");
    }

    // A reader that streams the file uses the local header, so it has to say the same.
    let local = slice(bytes, local_at, LOCAL_LEN)?;
    let local_name_len = usize::from(u16_at(local, 26)?);
    let local_extra_len = usize::from(u16_at(local, 28)?);
    // With a data descriptor the local header may leave the three values as zero.
    let mut same_sizes = true;
    for (field, value) in [(14, crc), (18, packed), (22, size)] {
        let written = u32_at(local, field)?;
        same_sizes &= written == value || (flags & SIZES_FOLLOW != 0 && written == 0);
    }
    if u32_at(local, 0)? != 0x0403_4b50
        || u16_at(local, 6)? != flags
        || u16_at(local, 8)? != method
        || slice(bytes, local_at + LOCAL_LEN, local_name_len)? != name.as_bytes()
        || !same_sizes
    {
        return refuse("has a local header that differs from the directory");
    }
    check_extra(slice(
        bytes,
        local_at + LOCAL_LEN + local_name_len,
        local_extra_len,
    )?)?;
    let data_at = local_at + LOCAL_LEN + local_name_len + local_extra_len;
    let data = slice(bytes, data_at, to_usize(packed)?)?;
    let mut data_end = data_at + data.len();
    if flags & SIZES_FOLLOW != 0 {
        data_end = match descriptor_end(bytes, data_end, [crc, packed, size]) {
            Ok(end) => end,
            Err(_) => return refuse("has a data descriptor that differs from the directory"),
        };
    }
    if data_end > directory_at {
        return refuse("reaches into the ZIP directory");
    }
    let entry = Entry {
        name,
        deflated: method == 8,
        crc,
        size,
        data,
    };
    Ok((entry, (local_at, data_end), next))
}

/// Where the data descriptor at `at` ends, with or without its optional signature; it has to hold `values`.
fn descriptor_end(bytes: &[u8], at: usize, values: [u32; 3]) -> Result<usize, String> {
    let holds = |from: usize| -> Result<bool, String> {
        let [crc, packed, size] = values;
        Ok(u32_at(bytes, from)? == crc
            && u32_at(bytes, from + 4)? == packed
            && u32_at(bytes, from + 8)? == size)
    };
    if u32_at(bytes, at)? == 0x0807_4b50 && holds(at + 4)? {
        return Ok(at + 16);
    }
    if holds(at)? {
        return Ok(at + 12);
    }
    Err(cut_short())
}

/// A plain relative path: printable ASCII, `/` between parts, no empty, `.` or `..` part, no drive letter.
fn file_name(raw: &[u8]) -> Result<&str, String> {
    let shown = || String::from_utf8_lossy(raw).escape_debug().to_string();
    let plain = raw.iter().all(|b| {
        b.is_ascii_graphic() && !matches!(b, b'\\' | b':' | b'"' | b'*' | b'?' | b'<' | b'>' | b'|')
    });
    match std::str::from_utf8(raw) {
        Ok(name) if plain && !name.split('/').any(|part| matches!(part, "" | "." | "..")) => {
            Ok(name)
        }
        _ => Err(format!("the file name \"{}\" is not allowed", shown())),
    }
}

fn check_extra(mut extra: &[u8]) -> Result<(), String> {
    while !extra.is_empty() {
        let id = u16_at(extra, 0)?;
        let len = usize::from(u16_at(extra, 2)?);
        if REFUSED_EXTRA.contains(&id) {
            return Err(format!("the ZIP file uses the extra field {id:#06x}"));
        }
        extra = extra.get(4 + len..).ok_or_else(cut_short)?;
    }
    Ok(())
}

fn cut_short() -> String {
    "the ZIP file is cut short or damaged".into()
}

fn slice(bytes: &[u8], at: usize, len: usize) -> Result<&[u8], String> {
    at.checked_add(len)
        .and_then(|end| bytes.get(at..end))
        .ok_or_else(cut_short)
}

fn u16_at(bytes: &[u8], at: usize) -> Result<u16, String> {
    match slice(bytes, at, 2)? {
        [a, b] => Ok(u16::from_le_bytes([*a, *b])),
        _ => Err(cut_short()),
    }
}

fn u32_at(bytes: &[u8], at: usize) -> Result<u32, String> {
    match slice(bytes, at, 4)? {
        [a, b, c, d] => Ok(u32::from_le_bytes([*a, *b, *c, *d])),
        _ => Err(cut_short()),
    }
}

fn to_usize(value: u32) -> Result<usize, String> {
    usize::try_from(value).map_err(|_| cut_short())
}
