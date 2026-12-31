// SPDX-License-Identifier: Apache-2.0
//! The index of a data file: where its blocks, filter parts and pieces of cuts are.
//!
//! ```text
//! blocks    count; each: first key (bytes shared with the one before, own bytes), 2 * stored length, + 1 if the
//!           block is one large row
//! last key  of the file; only if it has blocks
//! filter    count; each: number of its first block, stored length
//! cuts      count; each: stored length, slots [first, last], key groups [from, to)
//! crc32c    of all before it
//! ```
//!
//! Counts and lengths are varints. The parts follow each other in the file without gaps, so their
//! offsets are sums.

use std::ops::Range;

use bytes::Bytes;

use super::wire::{Input, check_crc, put_bytes, put_crc, put_len, put_varint, shared_prefix};
use super::{FormatError, HEADER_BYTES};
use crate::key::StateSlot;

const WHAT: &str = "the index";

/// A block of rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct BlockAt {
    pub(super) first_key: Bytes,
    /// Whether it is one row over the block size: its key is known without reading it.
    pub(super) large: bool,
    pub(super) at: Range<u64>,
}

/// A filter part.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct FilterAt {
    /// Its first block; it ends where the next part starts.
    pub(super) first_block: usize,
    pub(super) at: Range<u64>,
}

/// A piece of the cut block, with what its cuts may cover.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CutsAt {
    pub(super) at: Range<u64>,
    pub(super) slots: (StateSlot, StateSlot),
    pub(super) groups: Range<u32>,
}

/// The decoded index.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Index {
    pub(super) blocks: Vec<BlockAt>,
    pub(super) last_key: Bytes,
    pub(super) filters: Vec<FilterAt>,
    pub(super) cuts: Vec<CutsAt>,
}

fn len_of(at: &Range<u64>) -> u64 {
    at.end.saturating_sub(at.start)
}

impl Index {
    /// The framed bytes. The parts must follow each other from the end of the header.
    pub(super) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        put_len(&mut out, self.blocks.len());
        let mut last: &[u8] = &[];
        for block in &self.blocks {
            let shared = shared_prefix(last, &block.first_key);
            put_len(&mut out, shared);
            put_bytes(&mut out, block.first_key.get(shared..).unwrap_or_default());
            put_varint(&mut out, len_of(&block.at) * 2 + u64::from(block.large));
            last = &block.first_key;
        }
        if !self.blocks.is_empty() {
            put_bytes(&mut out, &self.last_key);
        }
        put_len(&mut out, self.filters.len());
        for part in &self.filters {
            put_len(&mut out, part.first_block);
            put_varint(&mut out, len_of(&part.at));
        }
        put_len(&mut out, self.cuts.len());
        for piece in &self.cuts {
            put_varint(&mut out, len_of(&piece.at));
            put_varint(&mut out, u64::from(piece.slots.0.0));
            put_varint(&mut out, u64::from(piece.slots.1.0));
            put_varint(&mut out, u64::from(piece.groups.start));
            put_varint(&mut out, u64::from(piece.groups.end));
        }
        put_crc(&mut out);
        out
    }

    /// Checks and decodes the index that starts at `index_at`.
    pub(super) fn decode(framed: &[u8], index_at: u64) -> Result<Self, FormatError> {
        let mut input = Input::new(check_crc(framed, WHAT)?, WHAT);
        let mut next = HEADER_BYTES as u64;
        let mut place = |input: &Input<'_>, len: u64| {
            let end = len.checked_add(next).filter(|e| *e <= index_at);
            let end = end.ok_or_else(|| input.damaged("a part lies outside the file"))?;
            Ok::<_, FormatError>(std::mem::replace(&mut next, end)..end)
        };

        let mut index = Self::default();
        let mut last = Vec::new();
        // No capacity from a count: it is only trusted as far as entries follow it.
        for n in 0..input.len()? {
            let (shared, own) = (input.len()?, input.bytes()?);
            if shared > last.len() || (n > 0 && last.get(shared..) >= Some(own)) {
                return Err(input.damaged("its keys are not in order"));
            }
            last.truncate(shared);
            last.extend_from_slice(own);
            let len = input.varint()?;
            index.blocks.push(BlockAt {
                first_key: Bytes::copy_from_slice(&last),
                large: len % 2 == 1,
                at: place(&input, len / 2)?,
            });
        }
        if !index.blocks.is_empty() {
            index.last_key = Bytes::copy_from_slice(input.bytes()?);
            if index.last_key < last {
                return Err(input.damaged("its last key is below a block"));
            }
        }
        for n in 0..input.len()? {
            let first_block = input.len()?;
            let after = index.filters.last().map(|p: &FilterAt| p.first_block);
            if (n == 0 && first_block != 0)
                || after.is_some_and(|a| first_block <= a)
                || first_block >= index.blocks.len()
            {
                return Err(input.damaged("its filter parts do not match its blocks"));
            }
            let len = input.varint()?;
            index.filters.push(FilterAt {
                first_block,
                at: place(&input, len)?,
            });
        }
        if index.filters.is_empty() != index.blocks.is_empty() {
            return Err(input.damaged("it has blocks without a filter"));
        }
        for _ in 0..input.len()? {
            let len = input.varint()?;
            let at = place(&input, len)?;
            let mut small = || {
                let v = input.varint()?;
                u32::try_from(v).map_err(|_| input.damaged("a slot or key group is too large"))
            };
            let (first, last, from, to) = (small()?, small()?, small()?, small()?);
            let slot = |v| u16::try_from(v).map(StateSlot);
            let (Ok(first), Ok(last)) = (slot(first), slot(last)) else {
                return Err(input.damaged("a slot is too large"));
            };
            index.cuts.push(CutsAt {
                at,
                slots: (first, last),
                groups: from..to,
            });
        }
        input.end()?;
        if next != index_at {
            return Err(FormatError::damaged(
                WHAT,
                "bytes before it belong to no part",
            ));
        }
        Ok(index)
    }

    /// The block that holds `key` if the file has it.
    pub(super) fn block_of(&self, key: &[u8]) -> Option<usize> {
        let after = self.blocks.partition_point(|b| b.first_key <= key);
        (key <= &self.last_key[..]).then(|| after.checked_sub(1))?
    }

    /// The filter part that covers block `block`.
    pub(super) fn filter_of(&self, block: usize) -> Option<usize> {
        self.filters
            .partition_point(|p| p.first_block <= block)
            .checked_sub(1)
    }

    /// The blocks that may hold keys of `[from, to)`, or of all from `from` on.
    pub(super) fn blocks_in(&self, from: &[u8], to: Option<&[u8]>) -> Range<usize> {
        if to.is_some_and(|to| from >= to) || from > &self.last_key[..] {
            return 0..0;
        }
        let first = self.blocks.partition_point(|b| b.first_key <= from);
        let end = to.map_or(self.blocks.len(), |to| {
            self.blocks.partition_point(|b| b.first_key < to)
        });
        first.saturating_sub(1).min(end)..end
    }

    /// The memory the decoded index takes, about.
    pub(crate) fn bytes(&self) -> usize {
        // A `Bytes` made from a copy has its key in an allocation of its own.
        let keys: usize = self.blocks.iter().map(|b| b.first_key.len() + 16).sum();
        keys + self.last_key.len()
            + size_of_val(self.blocks.as_slice())
            + size_of_val(self.filters.as_slice())
            + size_of_val(self.cuts.as_slice())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> (Index, u64) {
        let key = |k: &str| Bytes::from(k.to_owned());
        let block = |k, at| BlockAt {
            first_key: key(k),
            large: k == "aab",
            at,
        };
        let index = Index {
            blocks: vec![
                block("aa", 14..100),
                block("aab", 100..250),
                block("c", 250..300),
            ],
            last_key: key("cz"),
            filters: vec![
                FilterAt {
                    first_block: 0,
                    at: 300..310,
                },
                FilterAt {
                    first_block: 2,
                    at: 310..330,
                },
            ],
            cuts: vec![CutsAt {
                at: 330..400,
                slots: (StateSlot(1), StateSlot(65_535)),
                groups: 0..4_096,
            }],
        };
        (index, 400)
    }

    #[test]
    fn an_index_comes_back_and_a_changed_byte_is_damage() {
        let (index, end) = sample();
        let bytes = index.encode();
        assert_eq!(Index::decode(&bytes, end).unwrap(), index);
        assert!(Index::decode(&bytes, end + 1).is_err());
        assert!(Index::decode(&bytes, end - 1).is_err());
        for i in 0..bytes.len() {
            let mut bad = bytes.clone();
            bad[i] ^= 1;
            assert!(Index::decode(&bad, end).is_err());
        }
        let empty = Index::default();
        assert_eq!(Index::decode(&empty.encode(), 14).unwrap(), empty);
    }

    #[test]
    fn keys_and_ranges_find_their_blocks() {
        let (index, _) = sample();
        for (key, block) in [
            ("a", None),
            ("aa", Some(0)),
            ("aaa", Some(0)),
            ("aab", Some(1)),
            ("b", Some(1)),
            ("cz", Some(2)),
            ("cz0", None),
        ] {
            assert_eq!(index.block_of(key.as_bytes()), block, "{key}");
        }
        assert_eq!(
            [0, 1, 2].map(|b| index.filter_of(b)),
            [Some(0), Some(0), Some(1)]
        );
        for (from, to, blocks) in [
            ("", "a", 0..0),
            ("", "aa", 0..0),
            ("", "aa0", 0..1),
            ("aab", "c", 1..2),
            ("b", "z", 1..3),
            ("cz", "d", 2..3),
            ("d", "e", 0..0),
            ("b", "a", 0..0),
        ] {
            assert_eq!(
                index.blocks_in(from.as_bytes(), Some(to.as_bytes())),
                blocks,
                "{from}..{to}"
            );
        }
    }
}
