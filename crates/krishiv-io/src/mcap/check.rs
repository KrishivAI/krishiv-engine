// SPDX-License-Identifier: Apache-2.0
//! Length checks on MCAP records before the `mcap` crate parses them.
//!
//! The crate's record parser allocates a string or byte field by its length
//! prefix before it reads the bytes, so a damaged prefix (up to 4 GiB) would
//! allocate that much from a record of a few bytes. Every record the reader
//! hands to [`mcap::parse_record`], and every summary record, is first
//! walked here field by field (`website/docs/spec/index.md` of
//! foxglove/mcap): each length prefix must fit in what is left of its
//! record, so nothing larger than the record itself is ever allocated.
//! String fields must also be UTF-8, as the spec requires, so a record is
//! refused the same way whether a reader parses it or only skips it.

use super::meta::Catalog;

/// A cursor over one record body.
struct Body<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> Body<'a> {
    fn left(&self) -> usize {
        self.b.len() - self.at
    }

    fn skip(&mut self, n: usize) -> Result<(), String> {
        if n > self.left() {
            return Err(format!(
                "a field of {n} bytes where {} are left in the record",
                self.left()
            ));
        }
        self.at += n;
        Ok(())
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let start = self.at;
        self.skip(n)?;
        Ok(&self.b[start..self.at])
    }

    fn u32(&mut self) -> Result<usize, String> {
        let raw = self.take(4)?;
        let mut v = [0; 4];
        v.copy_from_slice(raw);
        usize::try_from(u32::from_le_bytes(v)).map_err(|_| "a length too large".to_owned())
    }

    /// A field of a `u32` length and that many bytes.
    fn prefixed(&mut self) -> Result<&'a [u8], String> {
        let n = self.u32()?;
        self.take(n)
    }

    fn u64(&mut self) -> Result<usize, String> {
        let raw = self.take(8)?;
        let mut v = [0; 8];
        v.copy_from_slice(raw);
        usize::try_from(u64::from_le_bytes(v)).map_err(|_| "a length too large".to_owned())
    }

    /// A u32-prefixed byte array.
    fn bytes32(&mut self) -> Result<(), String> {
        let n = self.u32()?;
        self.skip(n)
    }

    /// A u32-prefixed string, which must be UTF-8.
    fn string(&mut self) -> Result<(), String> {
        let n = self.u32()?;
        std::str::from_utf8(self.take(n)?)
            .map(|_| ())
            .map_err(|_| "a string field that is not UTF-8".to_owned())
    }

    /// A u64-prefixed byte array.
    fn bytes64(&mut self) -> Result<(), String> {
        let n = self.u64()?;
        self.skip(n)
    }

    /// A u32 byte-length-prefixed map of strings to strings: the memory
    /// parsing it takes ([`map_bytes`]).
    fn string_map(&mut self) -> Result<usize, String> {
        let n = self.u32()?;
        let inner = self.take(n)?;
        let mut m = Body { b: inner, at: 0 };
        let mut entries = 0usize;
        while m.left() > 0 {
            m.string()?;
            m.string()?;
            entries += 1;
        }
        Ok(map_bytes(entries, n))
    }

    /// A u32 byte-length-prefixed array or map of fixed-size entries.
    fn fixed_entries(&mut self, entry: usize) -> Result<(), String> {
        let n = self.u32()?;
        if n % entry != 0 {
            return Err(format!("{n} bytes of {entry}-byte entries"));
        }
        self.skip(n)
    }
}

/// Bytes one entry of a parsed string map takes beyond its text, roughly:
/// its key and value `String`s and their allocations, and its share of the
/// `BTreeMap`'s nodes.
pub(crate) const MAP_ENTRY_BYTES: usize = 160;

/// The memory parsing a string map of `entries` entries in `bytes` bytes
/// into a `BTreeMap<String, String>` takes, roughly: each entry, and the
/// text, which is at most the map's bytes.
fn map_bytes(entries: usize, bytes: usize) -> usize {
    entries
        .saturating_mul(MAP_ENTRY_BYTES)
        .saturating_add(bytes)
}

/// An upper bound on [`record`]'s map memory for a Channel or Metadata
/// record of `len` bytes not yet read: as many entries as its length holds
/// (each takes at least its two length prefixes).
pub(crate) fn map_bound(len: u64) -> usize {
    let n = usize::try_from(len).unwrap_or(usize::MAX);
    map_bytes(n / 8, n)
}

/// Maps of at most this many entries are checked for a repeated key pair by
/// pair, with no scratch memory.
const SMALL_MAP: usize = 16;

/// The metadata map of the Channel record `body`, whose fields [`record`]
/// checked, with its number of entries; `Err` for a key named twice in a
/// row. `true` when its keys ascend (as writers that keep the map sorted
/// write it), which shows them distinct.
fn channel_map(body: &[u8]) -> Result<(&[u8], usize, bool), String> {
    let mut b = Body { b: body, at: 0 };
    b.skip(4)?;
    b.string()?;
    b.string()?;
    let n = b.u32()?;
    let map = b.take(n)?;
    let mut entries = 0usize;
    let mut ascending = true;
    let mut last: Option<&[u8]> = None;
    let mut m = Body { b: map, at: 0 };
    while m.left() > 0 {
        let n = m.u32()?;
        let key = m.take(n)?;
        m.string()?;
        match last {
            Some(l) if l == key => return repeated(),
            Some(l) if l > key => ascending = false,
            _ => {}
        }
        last = Some(key);
        entries += 1;
    }
    Ok((map, entries, ascending))
}

fn repeated<T>() -> Result<T, String> {
    Err("a map that names a key more than once".to_owned())
}

/// The scratch memory [`distinct_keys`] takes for the Channel record
/// `body`: none for a map whose keys ascend or that has at most
/// [`SMALL_MAP`] entries, else four bytes an entry. Takes none itself.
///
/// # Errors
/// A map entry past the end of its map, or a key named twice in a row.
pub(crate) fn distinct_scratch(body: &[u8]) -> Result<usize, String> {
    let (_, entries, ascending) = channel_map(body)?;
    Ok(if ascending || entries <= SMALL_MAP {
        0
    } else {
        entries.saturating_mul(std::mem::size_of::<u32>())
    })
}

/// Checks that the Channel record `body`, whose fields [`record`] checked,
/// names each key of its metadata map once, as the specification requires
/// of a map. The `mcap` crate refuses a repeated key when it parses a
/// Channel, but the indexed reader skips the Channel records of a chunk
/// unparsed (it has them from the summary), so the chunk is checked here,
/// so that it is refused whichever reader reads it. Takes
/// [`distinct_scratch`] bytes of scratch memory, allocated fallibly.
pub(crate) fn distinct_keys(body: &[u8]) -> Result<(), String> {
    let (map, entries, ascending) = channel_map(body)?;
    if ascending {
        return Ok(());
    }
    // The offset of each key's length prefix in the map.
    let key = |at: usize| -> Result<&[u8], String> {
        let mut k = Body { b: map, at };
        let n = k.u32()?;
        k.take(n)
    };
    let mut offsets = Vec::new();
    let mut small = [0usize; SMALL_MAP];
    if entries > SMALL_MAP {
        offsets
            .try_reserve_exact(entries)
            .map_err(|_| "no memory to check a map's keys".to_owned())?;
    }
    let mut m = Body { b: map, at: 0 };
    let mut i = 0;
    while m.left() > 0 {
        let at = m.at;
        m.string()?;
        m.string()?;
        if entries <= SMALL_MAP {
            let k = key(at)?;
            for earlier in &small[..i] {
                if key(*earlier)? == k {
                    return repeated();
                }
            }
            small[i] = at;
        } else {
            offsets.push(u32::try_from(at).map_err(|_| "a map too large".to_owned())?);
        }
        i += 1;
    }
    if entries > SMALL_MAP {
        let mut bad = false;
        offsets.sort_unstable_by(|a, b| match (key(*a as usize), key(*b as usize)) {
            (Ok(a), Ok(b)) => a.cmp(b),
            _ => {
                bad = true;
                std::cmp::Ordering::Equal
            }
        });
        if bad {
            return Err("a map entry past the end of its map".to_owned());
        }
        for pair in offsets.windows(2) {
            if key(pair[0] as usize)? == key(pair[1] as usize)? {
                return repeated();
            }
        }
    }
    Ok(())
}

/// Checks that every length field of the record `opcode` with `body` lies
/// within the body. Opcode `0x00` is reserved as invalid and refused; other
/// unknown opcodes (private and future records) pass: they are skipped,
/// never parsed. The footer and data end records must be exactly their
/// fields' length: the spec says they will not be extended (other records
/// may gain fields, which readers ignore).
///
/// Returns the memory the parser's string map takes for the record: what
/// a Channel's or Metadata record's map is parsed into (a `BTreeMap` of
/// `String`s, many times the bytes of a map of short entries), so it can be
/// reserved before the record is parsed; 0 for other records.
pub(crate) fn record(opcode: u8, body: &[u8]) -> Result<usize, String> {
    let mut b = Body { b: body, at: 0 };
    let r = &mut b;
    let mut map = 0;
    match opcode {
        0x00 => return Err("a record of the reserved opcode 0x00".to_owned()),
        // Header: profile, library.
        0x01 => {
            r.string()?;
            r.string()?;
        }
        // Footer: summary start, summary offset start, CRC.
        0x02 => r.skip(20)?,
        // Schema: id, name, encoding, data.
        0x03 => {
            r.skip(2)?;
            r.string()?;
            r.string()?;
            r.bytes32()?;
        }
        // Channel: id, schema id, topic, message encoding, metadata.
        0x04 => {
            r.skip(4)?;
            r.string()?;
            r.string()?;
            map = r.string_map()?;
        }
        // Message: channel, sequence, log time, publish time, then data.
        0x05 => r.skip(22)?,
        // Chunk: times, uncompressed size and CRC, compression, records.
        0x06 => {
            r.skip(28)?;
            r.string()?;
            r.bytes64()?;
        }
        // Message index: channel, (time, offset) entries.
        0x07 => {
            r.skip(2)?;
            r.fixed_entries(16)?;
        }
        // Chunk index: times, offset, length, channel offsets, index
        // length, compression, sizes.
        0x08 => {
            r.skip(32)?;
            r.fixed_entries(10)?;
            r.skip(8)?;
            r.string()?;
            r.skip(16)?;
        }
        // Attachment: times, name, media type, data, CRC.
        0x09 => {
            r.skip(16)?;
            r.string()?;
            r.string()?;
            r.bytes64()?;
            r.skip(4)?;
        }
        // Attachment index: offset, length, times, data size, name, media
        // type.
        0x0A => {
            r.skip(40)?;
            r.string()?;
            r.string()?;
        }
        // Statistics: counts, times, per-channel counts.
        0x0B => {
            r.skip(42)?;
            r.fixed_entries(10)?;
        }
        // Metadata: name, map.
        0x0C => {
            r.string()?;
            map = r.string_map()?;
        }
        // Metadata index: offset, length, name.
        0x0D => {
            r.skip(16)?;
            r.string()?;
        }
        // Summary offset: opcode, start, length.
        0x0E => r.skip(17)?,
        // Data end: CRC.
        0x0F => r.skip(4)?,
        _ => {}
    }
    if matches!(opcode, 0x02 | 0x0F) && r.at != body.len() {
        return Err(format!(
            "a {} record longer than its fields",
            if opcode == 0x02 { "footer" } else { "data end" }
        ));
    }
    Ok(map)
}

/// Refuses a Schema or Channel record, its fields checked by [`record`] and
/// a Channel's keys distinct ([`distinct_keys`]), that defines an id of
/// `catalog` differently, as a linear read refuses a second definition. An
/// indexed read labels messages with the summary's `catalog`. Nothing is
/// copied.
pub(crate) fn agrees(catalog: &Catalog, opcode: u8, body: &[u8]) -> Result<(), String> {
    let mut b = Body { b: body, at: 0 };
    let id = match opcode {
        0x03 | 0x04 => {
            let id = b.take(2)?;
            u16::from_le_bytes([id[0], id[1]])
        }
        _ => return Ok(()),
    };
    if opcode == 0x03 {
        let Some(s) = catalog.schemas.get(&id) else {
            return Ok(());
        };
        let (name, encoding) = (b.prefixed()?, b.prefixed()?);
        let data = b.prefixed()?;
        if name != s.name.as_bytes() || encoding != s.encoding.as_bytes() || data != &s.data[..] {
            return Err(format!("the schema {id} defined twice, differently"));
        }
        return Ok(());
    }
    let Some(c) = catalog.channels.get(&id) else {
        return Ok(());
    };
    let schema = b.take(2)?;
    let schema = u16::from_le_bytes([schema[0], schema[1]]);
    let (topic, encoding) = (b.prefixed()?, b.prefixed()?);
    let mut map = Body {
        b: b.prefixed()?,
        at: 0,
    };
    let mut entries = 0_usize;
    let mut same = schema == c.schema_id
        && topic == c.topic.as_bytes()
        && encoding == c.message_encoding.as_bytes();
    while same && map.left() > 0 {
        let (key, value) = (map.prefixed()?, map.prefixed()?);
        entries += 1;
        same = std::str::from_utf8(key)
            .ok()
            .and_then(|k| c.metadata.get(k))
            .is_some_and(|v| v.as_bytes() == value);
    }
    if !same || entries != c.metadata.len() {
        return Err(format!("the channel {id} defined twice, differently"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
