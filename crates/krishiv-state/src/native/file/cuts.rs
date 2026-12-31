// SPDX-License-Identifier: Apache-2.0
//! The cut block of a data file: the range deletes that the manifest does not keep, in pieces of about
//! 16 KiB.
//!
//! ```text
//! cut      slot, key groups [from, to) (varints); from; 0 for the end of the slot or length of `to` + 1; `to`;
//!          0 for "this file's epoch" or 1 and the epoch u64; part u32
//! piece    cuts; crc32c
//! ```
//!
//! The index has the slots and key groups of every piece, so a reader opens only pieces that can matter.

use std::ops::Range;

use bytes::Bytes;
use krishiv_types::stream::EpochId;

use super::FormatError;
use super::wire::{Input, check_crc, put_bytes, put_crc, put_len, put_varint};
use crate::key::StateSlot;
use crate::native::types::{Cut, CutStamp, Stamp};

const WHAT: &str = "a piece of the cut block";
const PIECE_BYTES: usize = 16 << 10;
const OF_FILE: u8 = 0;
const FIXED: u8 = 1;

/// A finished piece with what its cuts may cover.
#[derive(Debug)]
pub(super) struct Piece {
    pub(super) stored: Vec<u8>,
    pub(super) slots: (StateSlot, StateSlot),
    pub(super) groups: Range<u32>,
}

/// Collects cuts into pieces.
#[derive(Debug, Default)]
pub(super) struct CutsBuilder {
    open: Option<Piece>,
    done: Vec<Piece>,
    cuts: u32,
    bytes: usize,
}

impl CutsBuilder {
    /// The number of cuts so far.
    pub(super) const fn cuts(&self) -> u32 {
        self.cuts
    }

    /// The bytes of the finished pieces.
    pub(super) const fn bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn add(&mut self, cut: &Cut) {
        let piece = self.open.get_or_insert_with(|| Piece {
            stored: Vec::new(),
            slots: (cut.slot, cut.slot),
            groups: cut.groups.clone(),
        });
        piece.slots = (piece.slots.0.min(cut.slot), piece.slots.1.max(cut.slot));
        piece.groups =
            piece.groups.start.min(cut.groups.start)..piece.groups.end.max(cut.groups.end);
        let out = &mut piece.stored;
        put_varint(out, u64::from(cut.slot.0));
        put_varint(out, u64::from(cut.groups.start));
        put_varint(out, u64::from(cut.groups.end));
        put_bytes(out, &cut.from);
        put_len(out, cut.to.as_ref().map_or(0, |to| to.len() + 1));
        out.extend_from_slice(cut.to.as_deref().unwrap_or_default());
        let part = match cut.at {
            CutStamp::OfFile { part } => {
                out.push(OF_FILE);
                part
            }
            CutStamp::Fixed(at) => {
                out.push(FIXED);
                out.extend_from_slice(&at.epoch.0.to_le_bytes());
                at.part
            }
        };
        out.extend_from_slice(&part.to_le_bytes());
        self.cuts += 1;
        if out.len() >= PIECE_BYTES {
            self.end_piece();
        }
    }

    fn end_piece(&mut self) {
        if let Some(mut piece) = self.open.take() {
            put_crc(&mut piece.stored);
            self.bytes += piece.stored.len();
            self.done.push(piece);
        }
    }

    pub(super) fn finish(mut self) -> Vec<Piece> {
        self.end_piece();
        self.done
    }
}

/// Checks and decodes a piece.
pub(super) fn decode(stored: &[u8]) -> Result<Vec<Cut>, FormatError> {
    let mut input = Input::new(check_crc(stored, WHAT)?, WHAT);
    let mut cuts = Vec::new();
    while !input.is_empty() {
        let mut small = || {
            let v = input.varint()?;
            u32::try_from(v).map_err(|_| input.damaged("a slot or key group is too large"))
        };
        let (slot, start, end) = (small()?, small()?, small()?);
        let slot = u16::try_from(slot).map_err(|_| input.damaged("a slot is too large"))?;
        let from = Bytes::copy_from_slice(input.bytes()?);
        let to = match input.len()?.checked_sub(1) {
            None => None,
            Some(len) => Some(Bytes::copy_from_slice(input.take(len)?)),
        };
        let at = match input.u8()? {
            OF_FILE => CutStamp::OfFile { part: input.u32()? },
            FIXED => CutStamp::Fixed(Stamp {
                epoch: EpochId(input.u64()?),
                part: input.u32()?,
            }),
            _ => return Err(input.damaged("a cut has an unknown kind of epoch")),
        };
        cuts.push(Cut {
            slot: StateSlot(slot),
            groups: start..end,
            from,
            to,
            at,
        });
    }
    Ok(cuts)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cut(n: u32) -> Cut {
        Cut {
            slot: StateSlot(u16::try_from(n % 7).unwrap()),
            groups: n..n + 3,
            from: Bytes::from(n.to_be_bytes().to_vec()),
            to: (!n.is_multiple_of(3))
                .then(|| Bytes::from(vec![0xFF; usize::try_from(n % 5).unwrap()])),
            at: if n.is_multiple_of(2) {
                CutStamp::OfFile { part: u32::MAX - n }
            } else {
                CutStamp::Fixed(Stamp {
                    epoch: EpochId(u64::from(n)),
                    part: n,
                })
            },
        }
    }

    #[test]
    fn cuts_come_back_and_pieces_say_what_they_cover() {
        let cuts: Vec<Cut> = (0..3_000).map(cut).collect();
        let mut builder = CutsBuilder::default();
        cuts.iter().for_each(|c| builder.add(c));
        assert_eq!(builder.cuts(), 3_000);
        let pieces = builder.finish();
        assert!(pieces.len() > 1);
        let mut back = Vec::new();
        for piece in &pieces {
            let part = decode(&piece.stored).unwrap();
            for c in &part {
                assert!((piece.slots.0..=piece.slots.1).contains(&c.slot));
                assert!(piece.groups.start <= c.groups.start && c.groups.end <= piece.groups.end);
            }
            back.extend(part);
        }
        assert_eq!(back, cuts);
        assert!(CutsBuilder::default().finish().is_empty());
    }

    #[test]
    fn a_changed_or_missing_byte_is_damage() {
        let mut builder = CutsBuilder::default();
        (0..9).for_each(|n| builder.add(&cut(n)));
        let stored = builder.finish().remove(0).stored;
        for i in 0..stored.len() {
            let mut bad = stored.clone();
            bad[i] ^= 0x20;
            assert!(matches!(decode(&bad), Err(FormatError::Damaged { .. })));
            assert!(decode(&stored[..i]).is_err());
        }
    }
}
