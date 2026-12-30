// SPDX-License-Identifier: Apache-2.0

//! Chunk records: finding them in a window, reading their headers and
//! checking their records, and the buffer sizes the readers reach.

use std::ops::Range;

use bytes::Bytes;

use super::{Linear, corrupt};
use crate::error::{FormatError, FormatResult};
use crate::mcap::check;
use crate::mcap::meta::{Catalog, ChunkUnit};

/// Where the data of an uncompressed chunk record starts: opcode, length,
/// start and end times, size, CRC, an empty compression string and the
/// records' length.
pub(super) const PLAIN_DATA: u64 = 1 + 8 + 8 + 8 + 8 + 4 + 4 + 8;

/// The index of `c` as the indexed reader is given it: uncompressed, since
/// chunks are inflated before it reads them.
pub(super) fn plain_index(c: &ChunkUnit) -> mcap::records::ChunkIndex {
    let mut index = c.index.clone();
    index.compression = String::new();
    index.compressed_size = index.uncompressed_size;
    index
}

/// Where the walk of [`next_chunk`] stopped.
pub(super) enum Walk {
    /// The next chunk: its offset, inflated size, compression and record
    /// length.
    Chunk(u64, u64, String, u64),
    /// A record outside a chunk whose buffer in the reader passes what is
    /// reserved for that buffer, an attachment the read copies into its
    /// batch, or a record whose string map takes more to parse than is
    /// reserved for maps: its offset, its length, whether the read copies
    /// it (an attachment, a message's payload or a schema's data), and the
    /// memory its map takes once parsed ([`check::record`]). The reader
    /// buffers it whole, so it is reserved first, with the copy and the map.
    Record(u64, u64, bool, usize),
    /// A Channel or Metadata record at this offset, of this length, whose
    /// body the window does not hold, and whose map may take more than is
    /// reserved for maps: the reader is fed up to it, then the record is
    /// fetched whole, so its map is measured ([`check::record`]) rather than
    /// bounded from its length ([`check::map_bound`]).
    Body(u64, u64),
    /// The header of the record at this offset is not wholly in the window:
    /// the reader is fed up to it, then the window is fetched again from it.
    Blocked(u64),
}

/// Walks the record headers of `lin` in the fetched window `b` (from
/// `start`) up to the next chunk at or after the reader's position, up to a
/// header the window does not wholly hold, or up to a record outside a
/// chunk that the reader's buffer, reserved at `share` bytes, cannot hold
/// (see [`linear_buffer`]) or that is an attachment the read copies into
/// its batch. `copied` is the opcode of the records the read copies out of
/// the reader (attachments, messages with their payloads, or schemas with
/// their data): such a record is reserved with its copy before the reader
/// reads it. A Channel or Metadata record whose map takes more than `maps`
/// bytes to parse is reserved with them too: as [`check::record`] counts
/// them when the window holds the record, else as many entries as its
/// length could hold. `None` once past the footer, or on a header that
/// cannot be read (the reader reports the damage).
pub(super) fn next_chunk(
    lin: &mut Linear,
    start: u64,
    b: &Bytes,
    share: usize,
    copied: Option<u8>,
    maps: usize,
) -> Option<Walk> {
    loop {
        let at = lin.next_record?;
        let Some(i) = at.checked_sub(start).and_then(|i| usize::try_from(i).ok()) else {
            // Behind the window: a window always starts at the reader, and
            // the reader never passes a header the walk has not read.
            return None;
        };
        let Some(head) = b.get(i..).and_then(|h| h.get(..9)) else {
            return Some(Walk::Blocked(at));
        };
        let opcode = head[0];
        let len = u64::from_le_bytes(head[1..9].try_into().ok()?);
        let next = at.checked_add(9)?.checked_add(len);
        let buffer =
            usize::try_from(len).map_or(usize::MAX, |n| linear_buffer(n.saturating_add(9)));
        let copy = copied == Some(opcode);
        let map = if matches!(opcode, 0x04 | 0x0C) {
            let body = usize::try_from(len)
                .ok()
                .and_then(|n| b.get(i + 9..).and_then(|r| r.get(..n)));
            match body {
                // A damaged record is the reader's to report.
                Some(body) => check::record(opcode, body).unwrap_or(0),
                None if lin.pos <= at && check::map_bound(len) > maps => {
                    return Some(Walk::Body(at, len));
                }
                None => check::map_bound(len),
            }
        } else {
            0
        };
        if opcode != 0x06
            && (buffer > share || (copy && opcode == 0x09) || map > maps)
            && lin.pos <= at
        {
            return Some(Walk::Record(at, len, copy, map));
        }
        if opcode == 0x06 {
            // message_start_time, message_end_time, uncompressed_size,
            // uncompressed_crc, compression (u32 length + text).
            let h = i + 9;
            let Some(fixed) = b.get(h..).and_then(|f| f.get(..32)) else {
                return Some(Walk::Blocked(at));
            };
            let size = u64::from_le_bytes(fixed[16..24].try_into().ok()?);
            let compression_len = u32::from_le_bytes(fixed[28..32].try_into().ok()?) as usize;
            let Some(codec) = b.get(h + 32..).and_then(|c| c.get(..compression_len)) else {
                return Some(Walk::Blocked(at));
            };
            if lin.pos <= at {
                return Some(Walk::Chunk(
                    at,
                    size,
                    String::from_utf8_lossy(codec).into_owned(),
                    len,
                ));
            }
        }
        lin.next_record = if opcode == 0x02 { None } else { next };
        lin.next_record?;
    }
}

/// Where the whole chunk record [`whole_chunk`] looked for is.
pub(super) enum Whole {
    /// In the window, at these indexes.
    Held(Range<usize>),
    /// Past the window: fetch this range (from the window's start) first.
    Fetch(Range<u64>),
}

/// Finds the whole chunk record at `at` in the window `b` (from `start`),
/// or the range to fetch for it, refusing a record longer than a chunk may
/// be.
pub(super) fn whole_chunk(
    at: u64,
    start: u64,
    b: &Bytes,
    size: u64,
    max_chunk: usize,
) -> FormatResult<Whole> {
    let i = usize::try_from(at - start).map_err(|_| corrupt("a chunk past the window"))?;
    let head = b
        .get(i..i + 9)
        .ok_or_else(|| corrupt("a truncated chunk header"))?;
    let len = u64::from_le_bytes(head[1..9].try_into().map_err(|_| corrupt("a bad chunk"))?);
    let end = at
        .checked_add(9)
        .and_then(|e| e.checked_add(len))
        .filter(|e| *e <= size)
        .ok_or_else(|| corrupt("a chunk past the end of the file"))?;
    if usize::try_from(len).map_or(true, |n| n > max_chunk.saturating_add(1 << 16)) {
        return Err(FormatError::ChunkTooLarge {
            codec: "MCAP".to_owned(),
            limit: max_chunk,
        });
    }
    let held = start + b.len() as u64;
    if end > held {
        return Ok(Whole::Fetch(start..end));
    }
    let j = usize::try_from(end - start).map_err(|_| corrupt("a chunk past the window"))?;
    Ok(Whole::Held(i..j))
}

/// The fields of a chunk record, read from its bytes.
pub(super) struct ChunkHead<'a> {
    /// The record's declared length (after its opcode and length).
    pub(super) len: u64,
    /// `message_start_time` and `message_end_time`, as written.
    pub(super) times: &'a [u8],
    /// `uncompressed_size` and `uncompressed_crc`.
    pub(super) size: u64,
    pub(super) crc: u32,
    /// `compression`.
    pub(super) codec: &'a [u8],
    /// Where the records start in the record's bytes, and the records:
    /// exactly their declared length, within the record's.
    pub(super) records_at: usize,
    pub(super) records: &'a [u8],
}

/// The bytes of a chunk record after its records: fields a later version of
/// the format adds.
pub(super) fn len_after_records(head: &ChunkHead<'_>) -> usize {
    usize::try_from(head.len)
        .unwrap_or(usize::MAX)
        .saturating_add(9)
        .saturating_sub(head.records_at.saturating_add(head.records.len()))
}

/// Reads the chunk record `record` (opcode first) up to the end of its
/// records; the bytes after them, fields a later version adds, are not
/// needed.
pub(super) fn chunk_head(record: &[u8]) -> Result<ChunkHead<'_>, String> {
    fn field(b: &[u8], at: usize, n: usize) -> Result<&[u8], String> {
        at.checked_add(n)
            .and_then(|end| b.get(at..end))
            .ok_or_else(|| "a truncated chunk header".to_owned())
    }
    fn word<const N: usize>(b: &[u8], at: usize) -> Result<[u8; N], String> {
        let mut w = [0; N];
        w.copy_from_slice(field(b, at, N)?);
        Ok(w)
    }
    if field(record, 0, 1)? != [0x06] {
        return Err("a chunk index pointing at a record that is not a chunk".to_owned());
    }
    let len = u64::from_le_bytes(word(record, 1)?);
    let times = field(record, 9, 16)?;
    let size = u64::from_le_bytes(word(record, 25)?);
    let crc = u32::from_le_bytes(word(record, 33)?);
    let codec_len = usize::try_from(u32::from_le_bytes(word(record, 37)?))
        .map_err(|_| "a bad chunk compression".to_owned())?;
    let codec = field(record, 41, codec_len)?;
    let at = 41 + codec_len;
    let n = usize::try_from(u64::from_le_bytes(word(record, at)?))
        .map_err(|_| "a chunk whose records run past its end".to_owned())?;
    let records_at = at + 8;
    let inside = records_at
        .checked_add(n)
        .is_some_and(|end| (end - 9) as u64 <= len);
    let records = record
        .get(records_at..records_at.saturating_add(n))
        .filter(|_| inside)
        .ok_or_else(|| "a chunk whose records run past its end".to_owned())?;
    Ok(ChunkHead {
        len,
        times,
        size,
        crc,
        codec,
        records_at,
        records,
    })
}

/// What [`check_records`] found in a chunk.
pub(super) struct Checked {
    /// The longest record, with its header.
    pub(super) most: usize,
    pub(super) messages: usize,
    /// The longest message payload.
    pub(super) payload: usize,
    /// The message payloads, all of them.
    pub(super) payloads: usize,
    /// The longest Schema record's body: an upper bound of its data.
    pub(super) schema: usize,
    /// The most scratch a Channel record's keys take to check
    /// ([`check::distinct_scratch`]).
    pub(super) scratch: usize,
    /// The memory the string maps of its Channel records take once parsed
    /// ([`check::record`]), all of them: a linear read keeps each channel.
    pub(super) maps: usize,
}

/// Checks that the records of a chunk tile it, each with its fields within
/// it ([`check::record`], which also refuses the reserved opcode `0x00`):
/// the mcap crate trusts their lengths, and its indexed reader skips
/// records that are not messages unread. With `Some(scratch)`, the chunk
/// is for that reader, and its Channel records are also checked as the
/// crate's parser checks them ([`check::distinct_keys`]), those that need
/// at most `scratch` bytes for it; [`Checked::scratch`] shows whether
/// any needed more (and went unchecked). With `Some(listed)`, the
/// messages of each channel, as the chunk's message indexes list them
/// (sorted by channel), must be exactly those the records hold: each is
/// counted off, and none may be left. With `Some(known)`, a Schema or
/// Channel record of an id it has must say what it says ([`check::agrees`]).
pub(super) fn check_records(
    records: &[u8],
    scratch: Option<usize>,
    mut listed: Option<&mut [(u16, u64)]>,
    known: Option<&Catalog>,
) -> Result<Checked, String> {
    const DIFFER: &str = "a chunk whose messages differ from its message indexes";
    let mut pos = 0usize;
    let mut c = Checked {
        most: 0,
        messages: 0,
        payload: 0,
        payloads: 0,
        schema: 0,
        scratch: 0,
        maps: 0,
    };
    while pos < records.len() {
        let head = records
            .get(pos..pos + 9)
            .ok_or("a record header past the end of its chunk")?;
        let mut len = [0_u8; 8];
        len.copy_from_slice(&head[1..9]);
        let end = usize::try_from(u64::from_le_bytes(len))
            .ok()
            .and_then(|l| (pos + 9).checked_add(l))
            .filter(|e| *e <= records.len())
            .ok_or("a record past the end of its chunk")?;
        let body = &records[pos + 9..end];
        c.maps = c.maps.saturating_add(check::record(head[0], body)?);
        if let Some(reserved) = scratch
            && head[0] == 0x04
        {
            let need = check::distinct_scratch(body)?;
            c.scratch = c.scratch.max(need);
            if need <= reserved {
                check::distinct_keys(body)?;
            }
        }
        if let Some(known) = known {
            check::agrees(known, head[0], body)?;
        }
        if head[0] == 0x03 {
            c.schema = c.schema.max(body.len());
        }
        if head[0] == 0x05 {
            c.messages += 1;
            // Channel, sequence, log and publish time, then the payload.
            let payload = body.len().saturating_sub(22);
            c.payload = c.payload.max(payload);
            c.payloads = c.payloads.saturating_add(payload);
            if let Some(listed) = listed.as_deref_mut() {
                let channel = body
                    .get(..2)
                    .map(|b| u16::from_le_bytes([b[0], b[1]]))
                    .ok_or(DIFFER)?;
                let i = listed
                    .binary_search_by_key(&channel, |(id, _)| *id)
                    .map_err(|_| DIFFER)?;
                listed[i].1 = listed[i].1.checked_sub(1).ok_or(DIFFER)?;
            }
        }
        c.most = c.most.max(end - pos);
        pos = end;
    }
    if listed.is_some_and(|l| l.iter().any(|(_, n)| *n != 0)) {
        return Err(DIFFER.to_owned());
    }
    Ok(c)
}

/// The shortest message record: opcode, length, and a header of channel,
/// sequence, log and publish time with an empty payload.
pub(super) const MIN_MESSAGE_RECORD: usize = 1 + 8 + 2 + 4 + 8 + 8;

/// One entry of the indexed reader's per-message index: a chunk slot, a
/// log time and an offset (mcap 0.26 `MessageIndex`).
pub(super) const INDEX_ENTRY: usize = 2 * std::mem::size_of::<usize>() + 8;

/// An upper bound on the capacity, in bytes, of the indexed reader's
/// per-message index of capacity `cap` once it holds `messages` entries.
/// It is cleared before each chunk (the reader reads in file order, so the
/// last chunk's entries were all read), keeps its capacity, and grows by
/// pushes, which at most double what they need; it is not sorted in file
/// order.
pub(super) fn index_bytes(cap: usize, messages: usize) -> usize {
    let need = messages.saturating_mul(INDEX_ENTRY);
    if need <= cap {
        cap
    } else {
        need.saturating_mul(2).max(4 * INDEX_ENTRY)
    }
}

/// The capacity a cleared `Vec` of capacity `cap` has once `need` bytes are
/// copied in: std grows a buffer to at least twice its capacity (the
/// indexed reader reuses its chunk slot this way).
pub(super) fn grown(cap: usize, need: usize) -> usize {
    if need <= cap {
        cap
    } else {
        need.max(cap.saturating_mul(2))
    }
}

/// An upper bound on the linear reader's input buffer once it was handed
/// records of at most `record` bytes (header included). It is never fed
/// more than it asks for, so it holds nothing unread when a record starts,
/// and it then moves its unread bytes to the front once more than 4 KiB
/// were read: it spans at most `4 KiB + record` bytes, and its capacity
/// grows to at most twice the most it spanned.
pub(super) fn linear_buffer(record: usize) -> usize {
    record.saturating_add(4096).saturating_mul(2)
}

/// The header of an uncompressed chunk record of `records` bytes of
/// records, with the message times `times`: no CRC (the records were
/// checked as they were inflated) and no compression.
pub(super) fn plain_head(times: &[u8], records: usize) -> Vec<u8> {
    let records = records as u64;
    let mut head = Vec::with_capacity(64);
    head.push(0x06);
    head.extend_from_slice(&(PLAIN_DATA - 9 + records).to_le_bytes());
    head.extend_from_slice(times);
    head.extend_from_slice(&records.to_le_bytes());
    head.extend_from_slice(&0_u32.to_le_bytes());
    head.extend_from_slice(&0_u32.to_le_bytes());
    head.extend_from_slice(&records.to_le_bytes());
    head
}

/// Refuses a chunk larger than the reader holds at once, before anything is
/// fetched or allocated.
pub(crate) fn check_chunk(c: &ChunkUnit, limit: usize) -> FormatResult<()> {
    let too_large = |n: u64| usize::try_from(n).map_or(true, |n| n > limit);
    if too_large(c.index.uncompressed_size) || too_large(c.index.compressed_size) {
        return Err(FormatError::ChunkTooLarge {
            codec: if c.index.compression.is_empty() {
                "MCAP".to_owned()
            } else {
                format!("MCAP {}", c.index.compression)
            },
            limit,
        });
    }
    Ok(())
}
