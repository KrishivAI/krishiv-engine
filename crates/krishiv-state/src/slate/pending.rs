// SPDX-License-Identifier: Apache-2.0
//! Range deletes that are not finished yet (F11). SlateDB 0.18.1 has no range tombstone, so a range costs one point
//! delete per row; a commit writes a limited number of them, and the rest of the range stays *pending*.
//!
//! - A committed epoch hides its pending ranges from reads, and its handle bytes carry them, so a restore hides them too.
//! - A put into a pending range first finishes the range: else a later epoch would delete the new row.
//! - Every range lies in one slot of one key group, as `delete_range` requires.
//!
//! In the handle bytes (big-endian) ranges that differ only in their key group are stored once:
//!
//! | bytes | field |
//! |---|---|
//! | 4 | number of entries |
//! | per entry: 2 + n | lower end without the key group |
//! | 2 + n | upper end without the key group; empty: the end of the key group |
//! | 2 | number of runs of key groups |
//! | per run: 2 + 2 | first key group, number of key groups |

use std::collections::BTreeMap;
use std::ops::Range;

use ::slatedb::{Db, DbIterator, KeyValue, WriteBatch};
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt as _, TryStreamExt as _};
use krishiv_kernels::hash::routing::KEY_GROUPS;

use super::{DELETE_BATCH, DELETE_SCAN_CONCURRENCY, Unflushed, scan_options};

/// The most bytes of pending ranges in a snapshot's handle, and so in every checkpoint manifest. What is over it is
/// deleted at once.
const MAX_ENCODED_BYTES: usize = 16 << 10;

/// The ends of a range without their key groups.
type Ends<'a> = (&'a [u8], &'a [u8]);

/// Disjoint ranges, by their lower ends.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Pending(BTreeMap<Bytes, Bytes>);

impl Pending {
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Adds `from..to`, joined with the ranges it overlaps. Ranges that only meet stay apart: they can be of two slots.
    pub(crate) fn insert(&mut self, mut from: Bytes, mut to: Bytes) {
        if from >= to {
            return;
        }
        if let Some((start, end)) = self.covering(&from) {
            from = start;
            to = to.max(end);
        }
        while let Some(start) = self.0.range(from.clone()..to.clone()).next() {
            let start = start.0.clone();
            if let Some(end) = self.0.remove(&start) {
                to = to.max(end);
            }
        }
        self.0.insert(from, to);
    }

    /// The range that holds `key`.
    pub(crate) fn covering(&self, key: &Bytes) -> Option<(Bytes, Bytes)> {
        let (from, to) = self.0.range(..=key.clone()).next_back()?;
        (key < to).then(|| (from.clone(), to.clone()))
    }

    /// Adds the ranges of `other` in the key groups `groups`.
    pub(crate) fn add_groups(&mut self, other: &Self, groups: &Range<u32>) {
        for (from, to) in &other.0 {
            if group_of(from).is_some_and(|g| groups.contains(&u32::from(g))) {
                self.insert(from.clone(), to.clone());
            }
        }
    }

    /// The range that starts at `from` is done up to `next`, or to its end.
    fn advance(&mut self, from: &Bytes, next: Option<Bytes>) {
        if let Some(to) = self.0.remove(from)
            && let Some(next) = next
        {
            self.0.insert(next, to);
        }
    }

    /// Whether the handle bytes may carry these ranges.
    pub(crate) fn fits(&self) -> bool {
        self.is_empty()
            || self
                .encode()
                .is_some_and(|bytes| bytes.len() <= MAX_ENCODED_BYTES)
    }

    /// The bytes of the module's table; `None` when a key is too long for them.
    pub(crate) fn encode(&self) -> Option<Vec<u8>> {
        let mut entries: BTreeMap<Ends<'_>, Vec<(u16, u16)>> = BTreeMap::new();
        for (from, to) in &self.0 {
            let group = group_of(from)?;
            let end = if group_of(to)? == group {
                to.get(2..)?
            } else {
                &[]
            };
            let runs = entries.entry((from.get(2..)?, end)).or_default();
            match runs.last_mut() {
                Some((first, n)) if first.checked_add(*n) == Some(group) => *n += 1,
                _ => runs.push((group, 1)),
            }
        }
        let mut out = u32::try_from(entries.len()).ok()?.to_be_bytes().to_vec();
        for ((from, to), runs) in entries {
            for part in [from, to] {
                out.extend_from_slice(&u16::try_from(part.len()).ok()?.to_be_bytes());
                out.extend_from_slice(part);
            }
            out.extend_from_slice(&u16::try_from(runs.len()).ok()?.to_be_bytes());
            for (first, n) in runs {
                out.extend_from_slice(&first.to_be_bytes());
                out.extend_from_slice(&n.to_be_bytes());
            }
        }
        Some(out)
    }

    /// The ranges in `bytes`, all in the key groups `groups`; `None` when the bytes are anything else.
    pub(crate) fn decode(mut bytes: &[u8], groups: &Range<u32>) -> Option<Self> {
        let mut all = Self::default();
        let entries = u32::from_be_bytes(take(&mut bytes, 4)?.try_into().ok()?);
        for _ in 0..entries {
            let len = usize::from(take_u16(&mut bytes)?);
            let from = take(&mut bytes, len)?;
            let len = usize::from(take_u16(&mut bytes)?);
            let to = take(&mut bytes, len)?;
            for _ in 0..take_u16(&mut bytes)? {
                let first = u32::from(take_u16(&mut bytes)?);
                let end = first + u32::from(take_u16(&mut bytes)?);
                if first < groups.start || end > groups.end.min(KEY_GROUPS) {
                    return None;
                }
                for group in first..end {
                    let start = with_group(group, from)?;
                    let end = with_group(if to.is_empty() { group + 1 } else { group }, to)?;
                    if start >= end {
                        return None;
                    }
                    all.insert(start, end);
                }
            }
        }
        bytes.is_empty().then_some(all)
    }
}

fn group_of(key: &[u8]) -> Option<u16> {
    Some(u16::from_be_bytes(key.get(..2)?.try_into().ok()?))
}

fn with_group(group: u32, rest: &[u8]) -> Option<Bytes> {
    let group = u16::try_from(group).ok()?.to_be_bytes();
    Some([&group[..], rest].concat().into())
}

fn take<'a>(bytes: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    let (head, rest) = bytes.split_at_checked(n)?;
    *bytes = rest;
    Some(head)
}

fn take_u16(bytes: &mut &[u8]) -> Option<u16> {
    Some(u16::from_be_bytes(take(bytes, 2)?.try_into().ok()?))
}

/// The next point deletes of one range.
struct Step {
    /// Where the range starts now.
    from: Bytes,
    deletes: WriteBatch,
    rows: usize,
    /// The first row after them; `None` at the end of the range.
    next: Option<Bytes>,
}

/// The point deletes of what `db` holds in `from..to`, in steps of up to `size` rows.
fn steps(
    db: &Db,
    from: Bytes,
    to: Bytes,
    size: usize,
) -> BoxStream<'_, Result<Step, ::slatedb::Error>> {
    stream::once(async move {
        let mut it: DbIterator = db
            .scan_with_options(from.clone()..to, &scan_options())
            .await?;
        let first: Option<KeyValue> = it.next().await?;
        let start = Some((it, from, first));
        Ok::<_, ::slatedb::Error>(stream::try_unfold(start, move |state| async move {
            let Some((mut it, from, mut row)) = state else {
                return Ok(None);
            };
            let mut deletes = WriteBatch::new();
            let mut rows = 0_usize;
            while rows < size
                && let Some(kv) = row
            {
                deletes.delete(&kv.key);
                rows += 1;
                row = it.next().await?;
            }
            let next = row.as_ref().map(|kv| kv.key.clone());
            let step = Step {
                from,
                deletes,
                rows,
                next: next.clone(),
            };
            Ok(Some((step, next.map(|next| (it, next, row)))))
        }))
    })
    .try_flatten()
    .boxed()
}

/// Deletes about `limit` rows of `pending`, or all when it has fewer, and takes what is done out of it. Several ranges
/// are scanned at the same time: among deletes, order does not matter.
pub(super) async fn delete_some(
    db: &Db,
    pending: &mut Pending,
    limit: usize,
    unflushed: &mut Unflushed,
) -> Result<(), ::slatedb::Error> {
    let ranges: Vec<_> = (pending.0.iter())
        .map(|(from, to)| (from.clone(), to.clone()))
        .collect();
    delete_rows(db, pending, ranges, limit, unflushed).await
}

/// Deletes every row of the pending range that holds `key`, if one does.
pub(super) async fn finish_at(
    db: &Db,
    pending: &mut Pending,
    key: &Bytes,
    unflushed: &mut Unflushed,
) -> Result<(), ::slatedb::Error> {
    match pending.covering(key) {
        Some(range) => delete_rows(db, pending, vec![range], usize::MAX, unflushed).await,
        None => Ok(()),
    }
}

/// Deletes every row in `ranges`, which are made as they are scanned and never held.
pub(super) async fn delete_ranges(
    db: &Db,
    ranges: impl Iterator<Item = (Bytes, Bytes)>,
    unflushed: &mut Unflushed,
) -> Result<(), ::slatedb::Error> {
    let mut all = stream::iter(ranges)
        .map(|(from, to)| steps(db, from, to, DELETE_BATCH))
        .flatten_unordered(DELETE_SCAN_CONCURRENCY);
    while let Some(step) = all.try_next().await? {
        if step.rows > 0 {
            unflushed.write(db, step.deletes, step.rows).await?;
        }
    }
    Ok(())
}

async fn delete_rows(
    db: &Db,
    pending: &mut Pending,
    ranges: Vec<(Bytes, Bytes)>,
    limit: usize,
    unflushed: &mut Unflushed,
) -> Result<(), ::slatedb::Error> {
    let size = limit.clamp(1, DELETE_BATCH);
    let mut all = stream::iter(ranges)
        .map(|(from, to)| steps(db, from, to, size))
        .flatten_unordered(DELETE_SCAN_CONCURRENCY);
    let mut deleted = 0_usize;
    while deleted < limit
        && let Some(step) = all.try_next().await?
    {
        if step.rows > 0 {
            unflushed.write(db, step.deletes, step.rows).await?;
        }
        deleted = deleted.saturating_add(step.rows);
        pending.advance(&step.from, step.next);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(bytes: &[u8]) -> Bytes {
        Bytes::copy_from_slice(bytes)
    }

    fn pending(ranges: &[(&[u8], &[u8])]) -> Pending {
        let mut p = Pending::default();
        for (from, to) in ranges {
            p.insert(b(from), b(to));
        }
        p
    }

    #[test]
    fn ranges_that_overlap_join_and_ranges_that_meet_do_not() {
        let mut p = pending(&[(b"b", b"d"), (b"f", b"h"), (b"d", b"e")]);
        assert_eq!(p.0.len(), 3);
        assert_eq!(p.covering(&b(b"d")), Some((b(b"d"), b(b"e"))));
        assert_eq!(p.covering(&b(b"e")), None);
        p.insert(b(b"c"), b(b"g"));
        assert_eq!(p, pending(&[(b"b", b"h")]));
        p.insert(b(b"c"), b(b"d"));
        assert_eq!(p, pending(&[(b"b", b"h")]));
        p.insert(b(b"x"), b(b"x"));
        p.insert(b(b"a"), b(b"b"));
        assert_eq!(p, pending(&[(b"a", b"b"), (b"b", b"h")]));
    }

    #[test]
    fn a_range_moves_on_and_ends() {
        let mut p = pending(&[(b"b", b"d")]);
        p.advance(&b(b"b"), Some(b(b"c")));
        assert_eq!(p, pending(&[(b"c", b"d")]));
        p.advance(&b(b"c"), None);
        assert!(p.is_empty());
    }

    #[test]
    fn equal_ranges_of_many_key_groups_are_stored_once() {
        let mut p = Pending::default();
        for group in 0..4_096_u32 {
            for (from, to) in [(&b"\0\x07"[..], &b"\0\x07end"[..]), (b"\xff\xff", b"")] {
                let end = if to.is_empty() { group + 1 } else { group };
                let range = with_group(group, from).zip(with_group(end, to));
                let (from, to) = range.unwrap_or_default();
                p.insert(from, to);
            }
        }
        assert_eq!(p.0.len(), 8_192);
        let bytes = p.encode().unwrap_or_default();
        assert_eq!(
            bytes.len(),
            4 + (2 + 2 + 2 + 5 + 2 + 4) + (2 + 2 + 2 + 2 + 4)
        );
        assert_eq!(Pending::decode(&bytes, &(0..4_096)), Some(p.clone()));
        assert_eq!(Pending::decode(&bytes, &(0..4_095)), None);
        assert_eq!(
            Pending::decode(&bytes[..bytes.len() - 1], &(0..4_096)),
            None
        );
        assert!(p.fits());

        let mut half = Pending::default();
        half.add_groups(&p, &(8..16));
        assert_eq!(half.0.len(), 16);
    }

    #[test]
    fn too_many_ranges_do_not_fit() {
        let mut p = Pending::default();
        for i in 0..2_000_u32 {
            let key = [&[0, 1, 0, 7][..], &i.to_be_bytes()].concat();
            p.insert(b(&key), b(&[&key[..], &[1]].concat()));
        }
        assert!(!p.fits());
    }
}
