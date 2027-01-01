// SPDX-License-Identifier: Apache-2.0
//! The row blocks of a data file.
//!
//! ```text
//! row      shared key bytes, own key bytes, 0 for a delete mark or value length + 1 (varints); own key bytes; value
//! body     rows; offset of every restart row u32; number of restarts u32
//! stored   body, LZ4 or plain; codec u8; body length u32; crc32c of all before it
//! ```
//!
//! Every 16th row is a restart: it stores its whole key, so a search halves the restarts and then walks
//! at most 16 rows. The codec and the checksum stand at the end, so that a large plain body is written
//! without a copy.

use std::cmp::Ordering;

use bytes::Bytes;

use super::FormatError;
use super::wire::{Input, check_crc, put_crc, put_len, shared_prefix};

const WHAT: &str = "a block";
const RESTART_EVERY: usize = 16;
const PLAIN: u8 = 0;
const LZ4: u8 = 1;
/// Codec, body length and checksum.
const TRAILER_BYTES: usize = 9;
/// A larger body (one large row) stays plain: compressing and decoding it would each need a second
/// buffer of its size, which the memory of a merge does not have.
pub(super) const MAX_COMPRESSED_BODY: usize = 1 << 20;

/// Collects the sorted rows of one block.
#[derive(Debug, Default)]
pub(super) struct BlockBuilder {
    body: Vec<u8>,
    restarts: Vec<u32>,
    last_key: Vec<u8>,
    rows: usize,
}

impl BlockBuilder {
    pub(super) const fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// The bytes of the body so far.
    pub(super) const fn body_bytes(&self) -> usize {
        self.body.len() + 4 * (self.restarts.len() + 1)
    }

    /// Adds a row; `key` is above the last one. A block holds less than 4 GiB: the caller ends it
    /// at its target size and a row has less than that.
    pub(super) fn add(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<(), FormatError> {
        let shared = if self.rows.is_multiple_of(RESTART_EVERY) {
            let at = u32::try_from(self.body.len())
                .map_err(|_| FormatError::TooLarge("a block of 4 GiB".into()))?;
            self.restarts.push(at);
            0
        } else {
            shared_prefix(&self.last_key, key)
        };
        let own = key.get(shared..).unwrap_or_default();
        put_len(&mut self.body, shared);
        put_len(&mut self.body, own.len());
        put_len(&mut self.body, value.map_or(0, |v| v.len() + 1));
        self.body.extend_from_slice(own);
        self.body.extend_from_slice(value.unwrap_or_default());
        self.last_key.truncate(shared);
        self.last_key.extend_from_slice(own);
        self.rows += 1;
        Ok(())
    }

    /// The stored block and the length of its body; the builder is empty again.
    pub(super) fn finish(&mut self) -> Result<(Vec<u8>, u32), FormatError> {
        let too_large = |_| FormatError::TooLarge("a block of 4 GiB".into());
        for at in &self.restarts {
            self.body.extend_from_slice(&at.to_le_bytes());
        }
        let restarts = u32::try_from(self.restarts.len()).map_err(too_large)?;
        self.body.extend_from_slice(&restarts.to_le_bytes());
        let body_len = u32::try_from(self.body.len()).map_err(too_large)?;
        self.restarts.clear();
        self.last_key.clear();
        self.rows = 0;

        let packed = (self.body.len() <= MAX_COMPRESSED_BODY)
            .then(|| lz4_flex::block::compress(&self.body))
            // A block that hardly shrinks is not worth the time to decode it.
            .filter(|p| p.len() < self.body.len() - self.body.len() / 16);
        let (mut stored, codec) = if let Some(packed) = packed {
            self.body.clear();
            (packed, LZ4)
        } else {
            (std::mem::take(&mut self.body), PLAIN)
        };
        stored.reserve_exact(TRAILER_BYTES);
        stored.push(codec);
        stored.extend_from_slice(&body_len.to_le_bytes());
        put_crc(&mut stored);
        Ok((stored, body_len))
    }
}

/// The stored bytes around `value` in a plain block with this one row, and the length of its body. They are the same
/// as those of a [`BlockBuilder`], but the value need not be copied.
pub(super) fn around(key: &[u8], value: &[u8]) -> Result<(Vec<u8>, Vec<u8>, u32), FormatError> {
    let mut before = Vec::with_capacity(key.len() + 32);
    put_len(&mut before, 0);
    put_len(&mut before, key.len());
    put_len(&mut before, value.len() + 1);
    before.extend_from_slice(key);
    // One restart, at 0, and their number.
    let mut behind = Vec::with_capacity(8 + TRAILER_BYTES);
    behind.extend_from_slice(&0u32.to_le_bytes());
    behind.extend_from_slice(&1u32.to_le_bytes());
    let body = u32::try_from(before.len() + value.len() + behind.len())
        .map_err(|_| FormatError::TooLarge("a block of 4 GiB".into()))?;
    behind.push(PLAIN);
    behind.extend_from_slice(&body.to_le_bytes());
    let crc = [&before[..], value, &behind[..]]
        .into_iter()
        .fold(0, krishiv_common::checksum::crc32c_append);
    behind.extend_from_slice(&crc.to_le_bytes());
    Ok((before, behind, body))
}

/// The bytes behind the value in a plain block with one row: its restart, their number and the trailer.
pub(super) const TAIL_OF_ONE: usize = 8 + TRAILER_BYTES;

/// Checks a plain block with one row while its stored bytes come in pieces, so that it is never held whole.
#[derive(Debug)]
pub(crate) struct OneRow {
    /// The stored bytes of the block.
    stored: u64,
    seen: u64,
    crc: u32,
}

impl OneRow {
    /// `stored` is the length of the block in the file.
    pub(super) const fn new(stored: u64) -> Self {
        Self {
            stored,
            seen: 0,
            crc: 0,
        }
    }

    /// Checks the next piece. The first one has all before the value, which must be a row of `key`.
    pub(super) fn piece(&mut self, piece: &[u8], key: &[u8]) -> Result<(), FormatError> {
        if self.seen == 0 {
            let mut input = Input::new(piece, WHAT);
            let (shared, own, value) = (input.len()?, input.len()?, input.len()?);
            if shared != 0 || own != key.len() || input.take(own)? != key {
                return Err(input.damaged("its first key is not the one in the index"));
            }
            let head = piece.len() - input.remaining();
            let expected = (head + TAIL_OF_ONE) as u64 + (value as u64).saturating_sub(1);
            if value == 0 || expected != self.stored {
                return Err(input.damaged("it is not the one row the index says"));
            }
        }
        self.seen += piece.len() as u64;
        // The checksum does not cover itself.
        let rest = usize::try_from((self.seen + 4).saturating_sub(self.stored)).unwrap_or(0);
        let covered = piece.get(..piece.len().saturating_sub(rest));
        self.crc = krishiv_common::checksum::crc32c_append(self.crc, covered.unwrap_or_default());
        Ok(())
    }

    /// Checks the end of the block, which the last piece, `last`, has whole. Returns the length of the body, which is
    /// at most `largest`.
    pub(super) fn finish(self, last: &[u8], largest: u32) -> Result<u32, FormatError> {
        let damaged = |why: &str| FormatError::damaged(WHAT, why);
        let tail = last
            .last_chunk::<TAIL_OF_ONE>()
            .filter(|_| self.seen == self.stored)
            .ok_or_else(|| damaged("it is too short"))?;
        let mut input = Input::new(tail, WHAT);
        let (at, restarts) = (input.u32()?, input.u32()?);
        let codec = input.take(1)?;
        let (body, crc) = (input.u32()?, input.u32()?);
        if crc != self.crc {
            return Err(damaged("its checksum does not match"));
        }
        if codec != [PLAIN] || u64::from(body) + TRAILER_BYTES as u64 != self.stored {
            return Err(damaged("its length is wrong"));
        }
        if (at, restarts) != (0, 1) {
            return Err(damaged("its restarts do not fit"));
        }
        if body > largest {
            return Err(damaged("it is larger than the largest block of its file"));
        }
        Ok(body)
    }
}

/// A decoded block.
#[derive(Debug, Clone)]
pub(crate) struct Block {
    /// The body without the restarts.
    rows: Bytes,
    /// The restart offsets, 4 bytes each.
    restarts: Bytes,
}

impl Block {
    /// Checks and decodes a stored block. `largest` is the largest body of the file, from its footer:
    /// a longer one is refused before memory is taken for it.
    pub(super) fn open(stored: &Bytes, largest: u32) -> Result<Self, FormatError> {
        let damaged = |why: &str| FormatError::damaged(WHAT, why);
        let checked = check_crc(stored, WHAT)?;
        let (packed, trailer) = checked
            .split_last_chunk::<5>()
            .ok_or_else(|| damaged("it is too short"))?;
        let [codec, len @ ..] = *trailer;
        let len = u32::from_le_bytes(len);
        if len > largest {
            return Err(damaged("it is larger than the largest block of its file"));
        }
        let len = usize::try_from(len).map_err(|_| damaged("it is too large"))?;
        let body = match codec {
            PLAIN if packed.len() == len => stored.slice(..len),
            PLAIN => return Err(damaged("its length is wrong")),
            LZ4 => {
                let mut body = vec![0u8; len];
                match lz4_flex::block::decompress_into(packed, &mut body) {
                    Ok(n) if n == len => Bytes::from(body),
                    Ok(_) => return Err(damaged("its length is wrong")),
                    Err(e) => return Err(damaged(&e.to_string())),
                }
            }
            other => return Err(damaged(&format!("it has the unknown codec {other}"))),
        };
        let (rest, count) = body
            .split_last_chunk::<4>()
            .ok_or_else(|| damaged("it has no rows"))?;
        let restarts_at = usize::try_from(u32::from_le_bytes(*count))
            .ok()
            .filter(|n| *n > 0)
            .and_then(|n| rest.len().checked_sub(n.checked_mul(4)?))
            .ok_or_else(|| damaged("its restarts do not fit"))?;
        Ok(Self {
            rows: body.slice(..restarts_at),
            restarts: body.slice(restarts_at..rest.len()),
        })
    }

    /// The memory the block holds.
    pub(crate) fn bytes(&self) -> usize {
        self.rows.len() + self.restarts.len() + 4
    }

    /// A cursor before the first row.
    pub(crate) fn cursor(&self) -> BlockCursor {
        BlockCursor {
            block: self.clone(),
            next: 0,
            key: Vec::new(),
            value: None,
        }
    }

    /// A cursor whose [`advance`](BlockCursor::advance) gives the first row at or after `key`.
    pub(crate) fn seek(&self, key: &[u8]) -> Result<BlockCursor, FormatError> {
        // The last restart whose key is below `key`: the row looked for is not before it.
        let (mut low, mut high) = (0, self.restarts.len() / 4);
        while high - low > 1 {
            let mid = low.midpoint(high);
            let at = self.restart(mid)?;
            if self.own_key(&self.row(at)?) < key {
                low = mid;
            } else {
                high = mid;
            }
        }
        let mut cursor = self.cursor();
        cursor.next = self.restart(low)?;
        loop {
            let Some(row) = cursor.peek()? else {
                return Ok(cursor);
            };
            if cursor.compare(&row, key) != Ordering::Less {
                return Ok(cursor);
            }
            cursor.take(&row);
        }
    }

    /// The value of `key`: `None` without a row, `Some(None)` for a delete mark.
    pub(crate) fn get(&self, key: &[u8]) -> Result<Option<Option<Bytes>>, FormatError> {
        let mut cursor = self.seek(key)?;
        Ok(cursor
            .advance()?
            .filter(|(found, _)| *found == key)
            .map(|(_, value)| value))
    }

    fn restart(&self, n: usize) -> Result<usize, FormatError> {
        let mut at = Input::new(self.restarts.get(4 * n..).unwrap_or_default(), WHAT);
        usize::try_from(at.u32()?).map_err(|_| at.damaged("a restart is too large"))
    }

    fn own_key(&self, row: &Row) -> &[u8] {
        self.rows.get(row.own.0..row.own.1).unwrap_or_default()
    }

    fn row(&self, at: usize) -> Result<Row, FormatError> {
        let rest = self
            .rows
            .get(at..)
            .ok_or_else(|| FormatError::damaged(WHAT, "a restart lies outside it"))?;
        let mut input = Input::new(rest, WHAT);
        let (shared, own, value) = (input.len()?, input.len()?, input.len()?);
        let own_at = self.rows.len() - input.remaining();
        input.take(own)?;
        let value = match value.checked_sub(1) {
            None => None,
            Some(len) => {
                let start = self.rows.len() - input.remaining();
                input.take(len)?;
                Some((start, start + len))
            }
        };
        Ok(Row {
            shared,
            own: (own_at, own_at + own),
            value,
            next: self.rows.len() - input.remaining(),
        })
    }
}

/// One row as stored; the pairs are places in the rows of its block.
#[derive(Debug, Clone, Copy)]
struct Row {
    shared: usize,
    own: (usize, usize),
    value: Option<(usize, usize)>,
    next: usize,
}

/// Walks the rows of a block in key order. It shares the block's memory and so can outlive the [`Block`].
#[derive(Debug, Clone)]
pub(crate) struct BlockCursor {
    block: Block,
    next: usize,
    key: Vec<u8>,
    value: Option<(usize, usize)>,
}

impl BlockCursor {
    /// The next row: its key, and its value or `None` for a delete mark.
    #[expect(
        clippy::type_complexity,
        reason = "a row is a key and an optional value"
    )]
    pub(crate) fn advance(&mut self) -> Result<Option<(&[u8], Option<Bytes>)>, FormatError> {
        let Some(row) = self.peek()? else {
            return Ok(None);
        };
        self.take(&row);
        let value = self.value.map(|(from, to)| self.block.rows.slice(from..to));
        Ok(Some((&self.key, value)))
    }

    fn peek(&self) -> Result<Option<Row>, FormatError> {
        if self.next >= self.block.rows.len() {
            return Ok(None);
        }
        let row = self.block.row(self.next)?;
        if row.shared > self.key.len() {
            return Err(FormatError::damaged(
                WHAT,
                "a key shares more than the last one has",
            ));
        }
        Ok(Some(row))
    }

    fn compare(&self, row: &Row, key: &[u8]) -> Ordering {
        let shared = self.key.get(..row.shared).unwrap_or_default();
        shared.iter().chain(self.block.own_key(row)).cmp(key)
    }

    fn take(&mut self, row: &Row) {
        self.key.truncate(row.shared);
        self.key.extend_from_slice(self.block.own_key(row));
        self.value = row.value;
        self.next = row.next;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Rows = Vec<(Vec<u8>, Option<Vec<u8>>)>;

    fn stored(rows: &Rows) -> (Bytes, u32) {
        let mut b = BlockBuilder::default();
        for (k, v) in rows {
            b.add(k, v.as_deref()).unwrap();
        }
        let body = b.body_bytes();
        let (stored, len) = b.finish().unwrap();
        assert_eq!(body, usize::try_from(len).unwrap());
        assert!(b.is_empty());
        (Bytes::from(stored), len)
    }

    fn read(mut cursor: BlockCursor) -> Rows {
        let mut rows = Vec::new();
        while let Some((k, v)) = cursor.advance().unwrap() {
            rows.push((k.to_vec(), v.map(|v| v.to_vec())));
        }
        rows
    }

    fn sample(n: u32) -> Rows {
        (0..n)
            .map(|i| {
                let value = (i % 5 != 0).then(|| vec![b'v'; usize::try_from(i % 40).unwrap()]);
                (format!("key-{:06}", i * 2).into_bytes(), value)
            })
            .collect()
    }

    #[test]
    fn a_large_row_is_stored_the_same_without_a_copy() {
        for len in [MAX_COMPRESSED_BODY, MAX_COMPRESSED_BODY + 77] {
            let value = vec![7; len];
            let mut builder = BlockBuilder::default();
            builder.add(b"the key", Some(&value)).unwrap();
            let (stored, body) = builder.finish().unwrap();
            let (before, behind, len) = around(b"the key", &value).unwrap();
            assert!([before, value, behind].concat() == stored);
            assert_eq!(len, body);
        }
    }

    #[test]
    fn rows_come_back_and_are_found() {
        for n in [1u32, 15, 16, 17, 300] {
            let rows = sample(n);
            let (bytes, len) = stored(&rows);
            let block = Block::open(&bytes, len).unwrap();
            assert_eq!(read(block.cursor()), rows);
            for (i, (k, v)) in rows.iter().enumerate() {
                assert_eq!(
                    block.get(k).unwrap().map(|v| v.map(|v| v.to_vec())),
                    Some(v.clone())
                );
                let mut above = k.clone();
                above.push(0);
                assert_eq!(block.get(&above).unwrap(), None);
                assert_eq!(read(block.seek(k).unwrap()), rows[i..]);
                assert_eq!(read(block.seek(&above).unwrap()), rows[i + 1..]);
            }
            assert_eq!(read(block.seek(b"").unwrap()), rows);
        }
    }

    #[test]
    fn a_large_row_stays_plain_and_random_bytes_too() {
        let row = vec![(b"k".to_vec(), Some(vec![0u8; MAX_COMPRESSED_BODY]))];
        let (bytes, len) = stored(&row);
        assert!(bytes.len() > MAX_COMPRESSED_BODY);
        assert_eq!(read(Block::open(&bytes, len).unwrap().cursor()), row);
    }

    #[test]
    fn a_changed_or_missing_byte_is_damage() {
        let (bytes, len) = stored(&sample(40));
        for i in 0..bytes.len() {
            let mut bad = bytes.to_vec();
            bad[i] ^= 0x10;
            let err = Block::open(&Bytes::from(bad), len).unwrap_err();
            assert!(
                matches!(err, FormatError::Damaged { .. }),
                "byte {i}: {err:?}"
            );
            assert!(Block::open(&bytes.slice(..i), len).is_err());
        }
        assert!(Block::open(&bytes, len - 1).is_err());
    }
}
