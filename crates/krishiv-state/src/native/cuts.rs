// SPDX-License-Identifier: Apache-2.0
//! Which cuts hide a row. A cut hides rows with a strictly smaller stamp only, so the question for a key is always
//! the stamp of the newest cut that covers it.

use std::collections::{BinaryHeap, HashMap};

use krishiv_types::stream::EpochId;

use super::types::{Cut, CutStamp, FileEntry, Stamp, Valid};
use crate::key::{KEY_HEAD_BYTES, StateSlot, key_group_of, slot_of};

/// A block is skipped only if one of this many cuts hides it; the merge itself looks at all of them.
const TRIED_FOR_A_BLOCK: usize = 64;

/// Key group and slot of a full key.
pub(crate) type Head = (u32, StateSlot);

/// Key group and slot of `key`, and the user key behind them.
pub(crate) fn split(key: &[u8]) -> Option<(Head, &[u8])> {
    let head = (u32::from(key_group_of(key)?.get()), slot_of(key)?);
    Some((head, key.get(KEY_HEAD_BYTES..)?))
}

/// The parts of `cut` that lie in the valid part of the file it comes from, with its stamp resolved. There can be one
/// for each range of the valid part, so each is made only when it is asked for.
pub(crate) fn clip<'a>(cut: &'a Cut, file: &'a FileEntry) -> impl Iterator<Item = Cut> + 'a {
    let at = CutStamp::Fixed(cut.at.resolve(file.at.epoch));
    let (whole, slots) = match &file.valid {
        Valid::All => (Some(cut.groups.clone()), None),
        Valid::Slots(slots) => (None, Some(slots)),
    };
    let own = (slots.into_iter().flat_map(|slots| slots.iter()))
        .filter(|(slot, _)| *slot == cut.slot)
        .flat_map(|(_, groups)| groups)
        .map(|part| part.start.max(cut.groups.start)..part.end.min(cut.groups.end));
    (whole.into_iter().chain(own))
        .filter(|groups| !groups.is_empty())
        .map(move |groups| Cut {
            groups,
            at,
            ..cut.clone()
        })
}

/// The stamp of a cut that does not come from a file.
pub(crate) fn stamp(cut: &Cut) -> Stamp {
    // Cuts outside the files are always fixed; epoch 0 would hide nothing.
    cut.at.resolve(EpochId(0))
}

/// Whether `next` starts with the head right behind the one of `key`.
fn follows(key: &[u8], next: &[u8]) -> bool {
    let head = |key: &[u8]| key.first_chunk::<KEY_HEAD_BYTES>().copied();
    let number = |key| head(key).map(u32::from_be_bytes);
    number(key)
        .zip(number(next))
        .is_some_and(|(a, b)| a.checked_add(1) == Some(b))
}

/// Cuts, found by the head of a key.
#[derive(Debug, Default)]
pub(crate) struct CutIndex {
    /// Sorted by `from`, so numbers ascend with it.
    cuts: Vec<Cut>,
    /// Those of one key group.
    narrow: HashMap<Head, Vec<usize>>,
    /// Those of several key groups.
    wide: HashMap<StateSlot, Vec<usize>>,
}

impl CutIndex {
    pub(crate) fn new(mut cuts: Vec<Cut>) -> Self {
        cuts.sort_by(|a, b| a.from.cmp(&b.from));
        let mut index = Self::default();
        for (n, cut) in cuts.iter().enumerate() {
            let list = if cut.groups.end.saturating_sub(cut.groups.start) == 1 {
                index
                    .narrow
                    .entry((cut.groups.start, cut.slot))
                    .or_default()
            } else {
                index.wide.entry(cut.slot).or_default()
            };
            list.push(n);
        }
        index.cuts = cuts;
        index
    }

    fn of(&self, head: Head) -> impl Iterator<Item = (usize, &Cut)> {
        let narrow = self.narrow.get(&head).into_iter().flatten();
        let wide = self.wide.get(&head.1).into_iter().flatten();
        (narrow.chain(wide))
            .filter_map(|n| Some((*n, self.cuts.get(*n)?)))
            .filter(move |(_, cut)| cut.groups.contains(&head.0))
    }

    /// Whether one cut newer than `at` hides every key from `first` up to `next`, which itself counts if `closed`.
    /// It may miss a cut, never claim one.
    pub(crate) fn hides(&self, first: &[u8], next: &[u8], closed: bool, at: Stamp) -> bool {
        // The start of the next head stands for the end of this one, which only a cut without an end reaches.
        let to_the_end = !closed && next.len() == KEY_HEAD_BYTES && follows(first, next);
        let (Some((head, first)), Some((next_head, next))) = (split(first), split(next)) else {
            return false;
        };
        (to_the_end || head == next_head)
            && self.of(head).take(TRIED_FOR_A_BLOCK).any(|(_, cut)| {
                stamp(cut) > at
                    && cut.from[..] <= *first
                    && (cut.to.as_ref()).is_none_or(|to| {
                        !to_the_end
                            && if closed {
                                to[..] > *next
                            } else {
                                to[..] >= *next
                            }
                    })
            })
    }
}

/// Goes through ascending keys and knows for each the newest cut that covers it.
#[derive(Debug, Default)]
pub(crate) struct Sweep {
    head: Option<Head>,
    /// The cuts of the head that start above the last key, the lowest one at the end.
    ahead: Vec<usize>,
    /// The cuts that start at or below it, newest first. Some may have ended.
    begun: BinaryHeap<(Stamp, usize)>,
}

impl Sweep {
    /// The stamp of the newest cut of `index` that covers `key`, which is not below the key asked before.
    pub(crate) fn newest(&mut self, index: &CutIndex, key: &[u8]) -> Option<Stamp> {
        let (head, user) = split(key)?;
        if self.head != Some(head) {
            self.head = Some(head);
            self.begun.clear();
            self.ahead.clear();
            self.ahead.extend(index.of(head).map(|(n, _)| n));
            self.ahead.sort_unstable_by(|a, b| b.cmp(a));
        }
        while let Some(n) = self.ahead.last().copied() {
            let cut = index.cuts.get(n)?;
            if cut.from[..] > *user {
                break;
            }
            self.ahead.pop();
            self.begun.push((stamp(cut), n));
        }
        while let Some((at, n)) = self.begun.peek().copied() {
            let to = index.cuts.get(n)?.to.as_ref();
            if to.is_none_or(|to| *user < to[..]) {
                return Some(at);
            }
            self.begun.pop();
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bytes::Bytes;
    use proptest::prelude::*;

    use super::*;
    use crate::key::encode_key;
    use crate::snapshot::KeyGroup;

    fn at(epoch: u64) -> Stamp {
        Stamp {
            epoch: EpochId(epoch),
            part: 0,
        }
    }

    fn cut() -> impl Strategy<Value = Cut> {
        let bound = || proptest::collection::vec(0u8..4, 0..3).prop_map(Bytes::from);
        (
            0u16..2,
            0u32..4,
            1u32..4,
            bound(),
            proptest::option::of(bound()),
            1u64..9,
        )
            .prop_map(|(slot, start, len, from, to, epoch)| Cut {
                slot: StateSlot(slot),
                groups: start..start + len,
                from,
                to,
                at: CutStamp::Fixed(at(epoch)),
            })
    }

    proptest! {
        /// Both answers against a look at every cut.
        #[test]
        fn the_index_agrees_with_the_cuts(cuts in proptest::collection::vec(cut(), 0..20)) {
            let index = CutIndex::new(cuts.clone());
            let mut keys = Vec::new();
            for group in 0..5 {
                for slot in 0..2 {
                    for user in [&[][..], &[0], &[0, 3], &[1], &[1, 0], &[2, 2], &[3], &[3, 3, 3]] {
                        keys.push(encode_key(KeyGroup::new(group).unwrap(), StateSlot(slot), user));
                    }
                }
            }
            let newest = |key: &[u8]| cuts.iter().filter(|c| c.covers(key)).map(stamp).max();
            let mut sweep = Sweep::default();
            for key in &keys {
                prop_assert_eq!(sweep.newest(&index, key), newest(key));
            }
            for (i, first) in keys.iter().enumerate() {
                for (j, next) in keys.iter().enumerate().skip(i) {
                    for age in 0..9 {
                        if index.hides(first, next, true, at(age)) {
                            prop_assert!(keys[i..=j].iter().all(|k| newest(k) > Some(at(age))));
                        }
                        if index.hides(first, next, false, at(age)) {
                            prop_assert!(keys[i..j].iter().all(|k| newest(k) > Some(at(age))));
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn only_a_cut_without_an_end_hides_all_up_to_the_next_head() {
        let cut = |to: Option<&'static [u8]>| Cut {
            slot: StateSlot(0),
            groups: 0..4,
            from: Bytes::new(),
            to: to.map(Bytes::from_static),
            at: CutStamp::Fixed(at(5)),
        };
        let key = |group, slot| encode_key(KeyGroup::new(group).unwrap(), StateSlot(slot), b"");
        let hides =
            |to, next: &[u8]| CutIndex::new(vec![cut(to)]).hides(&key(1, 0), next, false, at(4));
        assert!(hides(None, &key(1, 1)));
        assert!(!hides(None, &key(2, 0)), "the slots between them");
        assert!(!hides(Some(b"\xff\xff"), &key(1, 1)));
    }

    #[test]
    fn a_cut_is_limited_to_the_valid_part_of_its_file() {
        let cut = Cut {
            slot: StateSlot(1),
            groups: 2..9,
            from: Bytes::new(),
            to: None,
            at: CutStamp::OfFile { part: 4 },
        };
        let mut file = FileEntry {
            name: Arc::from("f"),
            size: 0,
            footer_crc: 0,
            at: at(7),
            level: 0,
            first: Bytes::new(),
            last: super::super::types::KeyEnd {
                bytes: Bytes::new(),
                open: false,
            },
            rows: 0,
            cuts: 1,
            slots: Arc::from([]),
            version: 0,
            features: 0,
            largest_block: 0,
            valid: Valid::All,
            cuts_applied: None,
            cut_bytes: 0,
        };
        let clipped = |file: &FileEntry| {
            let out: Vec<_> = clip(&cut, file).collect();
            assert!(out.iter().all(|c| stamp(c)
                == Stamp {
                    epoch: EpochId(7),
                    part: 4
                }));
            out.into_iter()
                .map(|c| (c.groups.start, c.groups.end))
                .collect::<Vec<_>>()
        };
        assert_eq!(clipped(&file), [(2, 9)]);
        file.valid = Valid::Slots(Arc::from([
            (StateSlot(0), vec![0..4, 5..9]),
            (StateSlot(1), vec![0..3, 5..6, 8..20]),
        ]));
        assert_eq!(clipped(&file), [(2, 3), (5, 6), (8, 9)]);
        file.valid = Valid::Slots(Arc::from([(StateSlot(2), vec![0..4, 5..9])]));
        assert!(clipped(&file).is_empty());
    }
}
