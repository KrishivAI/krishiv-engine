// SPDX-License-Identifier: Apache-2.0
//! The writes of one handle that no manifest holds yet (`docs/own-store.md`, 3.4): the open buffer, and the sorted
//! runs it becomes.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use bytes::Bytes;

use super::types::{Cut, CutStamp, Row, Stamp};
use crate::key::{KEY_HEAD_BYTES, MAX_KEY_BYTES, key_group_of, slot_end, slot_of};

/// What a row costs in memory beside its bytes: two `Bytes` and its share of a tree node.
const ROW_OVERHEAD: usize = 96;
/// The same for a range delete.
const RANGE_OVERHEAD: usize = 80;

fn row_bytes(key: &Bytes, value: Option<&Bytes>) -> usize {
    ROW_OVERHEAD + key.len() + value.map_or(0, Bytes::len)
}

fn range_bytes(from: &Bytes, to: &Bytes) -> usize {
    RANGE_OVERHEAD + from.len() + to.len()
}

/// The bound `to` of a range, in at most [`MAX_KEY_BYTES`]: a longer one gives way to the shortest that no key lies
/// between, since no key is longer. So it holds for the start of a range as for its end.
fn short_bound(to: &[u8]) -> Bytes {
    let Some((head, user)) = (to.get(..MAX_KEY_BYTES))
        .filter(|_| to.len() > MAX_KEY_BYTES)
        .and_then(|cut| cut.split_at_checked(KEY_HEAD_BYTES))
    else {
        return Bytes::copy_from_slice(to);
    };
    match user.iter().rposition(|b| *b != u8::MAX) {
        Some(last) => {
            let kept = user.iter().take(last + 1).enumerate();
            let next = kept.map(|(i, b)| if i == last { b.saturating_add(1) } else { *b });
            head.iter().copied().chain(next).collect()
        }
        None => match key_group_of(to).zip(slot_of(to)) {
            Some((group, slot)) => slot_end(group, slot),
            None => Bytes::copy_from_slice(to),
        },
    }
}

/// The writes since the last commit or spill. Each key is there once. A range delete drops the rows that came before
/// it, so one that stands here hides only older runs and files, never a row beside it.
#[derive(Debug, Default)]
pub(crate) struct OpenBuffer {
    rows: BTreeMap<Bytes, Option<Bytes>>,
    /// Disjoint ranges of full keys, first key to end. Each stays in one slot of one key group.
    ranges: BTreeMap<Bytes, Bytes>,
    bytes: usize,
}

impl OpenBuffer {
    /// The memory it holds.
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.rows.is_empty() && self.ranges.is_empty()
    }

    /// Writes `value`, or a delete mark.
    pub(crate) fn write(&mut self, key: Bytes, value: Option<Bytes>) {
        self.bytes += row_bytes(&key, value.as_ref());
        let key_len = key.len();
        if let Some(old) = self.rows.insert(key, value) {
            let old = ROW_OVERHEAD + key_len + old.as_ref().map_or(0, Bytes::len);
            self.bytes = self.bytes.saturating_sub(old);
        }
    }

    /// Deletes `[from, to)`, which stays in one slot of one key group.
    pub(crate) fn delete_range(&mut self, from: &[u8], to: &[u8]) {
        let mut joined = (short_bound(from), short_bound(to));
        if joined.0 >= joined.1 {
            return;
        }
        let gone: usize = (self.rows)
            .extract_if(joined.0.clone()..joined.1.clone(), |_, _| true)
            .map(|(k, v)| row_bytes(&k, v.as_ref()))
            .sum();
        self.bytes = self.bytes.saturating_sub(gone);

        // Join it with the ranges that it touches, but never past the end of its slot.
        let head = from.get(..KEY_HEAD_BYTES);
        while let Some((start, end)) = (self.ranges)
            .range::<[u8], _>((
                Bound::Unbounded,
                // A range that starts at the end of the slot is the next slot's.
                if joined.1.get(..KEY_HEAD_BYTES) == head {
                    Bound::Included(&joined.1[..])
                } else {
                    Bound::Excluded(&joined.1[..])
                },
            ))
            .next_back()
            .filter(|(s, e)| **e >= joined.0 && s.get(..KEY_HEAD_BYTES) == head)
            .map(|(s, e)| (s.clone(), e.clone()))
        {
            self.ranges.remove(&start);
            self.bytes = self.bytes.saturating_sub(range_bytes(&start, &end));
            joined = (joined.0.min(start), joined.1.max(end));
        }
        self.bytes += range_bytes(&joined.0, &joined.1);
        self.ranges.insert(joined.0, joined.1);
    }

    /// Everything in it as a run, and an empty buffer in its place.
    pub(crate) fn take(&mut self) -> Run {
        let taken = std::mem::take(self);
        Run {
            rows: taken.rows.into_iter().collect(),
            ranges: taken.ranges.into_iter().collect(),
            bytes: taken.bytes,
        }
    }
}

/// Writes of one handle in key order, which nobody changes any more. The range deletes hide older runs and files, not
/// the rows beside them.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Run {
    /// Each key once.
    pub(crate) rows: Vec<Row>,
    /// Disjoint, each in one slot of one key group.
    pub(crate) ranges: Vec<(Bytes, Bytes)>,
    /// The memory it holds.
    pub(crate) bytes: usize,
}

/// What a run knows about a key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Found {
    /// It wrote this value.
    Value(Bytes),
    /// It deleted the key.
    Deleted,
    /// Nothing: an older run or file decides.
    Nothing,
}

impl Run {
    pub(crate) fn is_empty(&self) -> bool {
        self.rows.is_empty() && self.ranges.is_empty()
    }

    /// Whether a range delete of this run holds `key`.
    pub(crate) fn hides(&self, key: &[u8]) -> bool {
        let after = self.ranges.partition_point(|(from, _)| &from[..] <= key);
        after
            .checked_sub(1)
            .and_then(|i| self.ranges.get(i))
            .is_some_and(|(_, to)| key < &to[..])
    }

    pub(crate) fn find(&self, key: &[u8]) -> Found {
        match (self.rows).binary_search_by(|(k, _)| k[..].cmp(key)) {
            Ok(i) => match self.rows.get(i) {
                Some((_, Some(value))) => Found::Value(value.clone()),
                _ => Found::Deleted,
            },
            Err(_) if self.hides(key) => Found::Deleted,
            Err(_) => Found::Nothing,
        }
    }

    /// The rows with a key in `[from, to)`.
    pub(crate) fn rows_in(&self, from: &[u8], to: &[u8]) -> &[Row] {
        let start = self.rows.partition_point(|(k, _)| &k[..] < from);
        let end = self.rows.partition_point(|(k, _)| &k[..] < to);
        self.rows.get(start..end).unwrap_or_default()
    }

    /// The range deletes as cuts with the stamp `at`, neighbouring key groups joined.
    pub(crate) fn cuts(&self, at: Stamp) -> Vec<Cut> {
        cuts_of(&self.ranges, CutStamp::Fixed(at))
    }
}

/// The memory of `cuts`, never more than that of the ranges they come from.
pub(crate) fn cut_bytes(cuts: &[Cut]) -> usize {
    (cuts.iter())
        .map(|c| RANGE_OVERHEAD + c.from.len() + c.to.as_ref().map_or(0, Bytes::len))
        .sum()
}

/// The cuts of the full-key ranges `ranges`, each in one slot of one key group, all with the stamp `at`.
pub(crate) fn cuts_of(ranges: &[(Bytes, Bytes)], at: CutStamp) -> Vec<Cut> {
    let cuts = ranges.iter().filter_map(|(from, to)| {
        let (group, slot) = key_group_of(from).zip(slot_of(from))?;
        let first = u32::from(group.get());
        // An end outside the slot lies behind all of it, also one that is shorter than the head of a key.
        let whole = to.get(..KEY_HEAD_BYTES) != from.get(..KEY_HEAD_BYTES);
        Some(Cut {
            slot,
            groups: first..first + 1,
            from: from.slice(KEY_HEAD_BYTES..),
            to: (!whole).then(|| to.slice(KEY_HEAD_BYTES.min(to.len())..)),
            at,
        })
    });
    join(cuts.collect())
}

/// Joins cuts of neighbouring or overlapping key groups with the same slot, bounds and stamp. The result is sorted by
/// slot, bounds and stamp.
pub(crate) fn join(mut cuts: Vec<Cut>) -> Vec<Cut> {
    fn same(a: &Cut, b: &Cut) -> bool {
        a.slot == b.slot && a.from == b.from && a.to == b.to && a.at == b.at
    }
    let age = |c: &Cut| match c.at {
        CutStamp::OfFile { part } => (0, 0, part),
        CutStamp::Fixed(at) => (1, at.epoch.0, at.part),
    };
    cuts.sort_unstable_by(|a, b| {
        (a.slot, &a.from, &a.to, age(a), a.groups.start).cmp(&(
            b.slot,
            &b.from,
            &b.to,
            age(b),
            b.groups.start,
        ))
    });
    let mut out: Vec<Cut> = Vec::with_capacity(cuts.len());
    for cut in cuts {
        match out.last_mut() {
            Some(last) if same(last, &cut) && cut.groups.start <= last.groups.end => {
                last.groups.end = last.groups.end.max(cut.groups.end);
            }
            _ => out.push(cut),
        }
    }
    out
}

/// One run with the content of `runs` (newest first).
pub(crate) fn merge_runs(runs: &[Arc<Run>]) -> Arc<Run> {
    if let [one] = runs {
        return Arc::clone(one);
    }
    let mut all = OpenBuffer::default();
    for run in runs.iter().rev() {
        for (from, to) in &run.ranges {
            all.delete_range(from, to);
        }
        for (key, value) in &run.rows {
            all.write(key.clone(), value.clone());
        }
    }
    Arc::new(all.take())
}

#[cfg(test)]
mod tests;
