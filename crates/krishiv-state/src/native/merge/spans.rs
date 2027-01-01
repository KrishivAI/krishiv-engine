// SPDX-License-Identifier: Apache-2.0
//! The merge of a job whose cuts the pool has no memory for. It goes through the keys in spans, each as long as the
//! cuts that hide something in it fit into a fixed area. Each span reads the stretches of the
//! cut files again that may say something about it ([`Seen`]), so it is slow; but it ends with any number of cuts and a
//! full pool, and a seal may wait for it.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;

use super::join::{self, Source};
use super::{CUT_SIDE, Older, Part, finished, groups_of, reaches, write_rows};
use crate::key::{KEY_HEAD_BYTES, StateSlot};
use crate::native::budget::Charge;
use crate::native::cuts::{CutIndex, Head, split, stamp};
use crate::native::files::StoreError;
use crate::native::narrow::{Memory, Rows};
use crate::native::output::{OutputLimits, Outputs};
use crate::native::read::Reader;
use crate::native::rows::Bounds;
use crate::native::types::{Cut, CutStamp, FileEntry, MergeJob, NextName, Stamp};

/// The rows of an output here, so that the area of a whole one has room for the cuts of a span too. A part of an upload
/// and the pieces of a large row on their way fit into it.
const ROWS: u64 = 12 << 20;
/// About what one part takes besides its keys, here and in the index that is made of it.
const PART_BYTES: usize = 384;

/// The newest stamp that hides each key, for the lowest keys from `from` on. The parts share no key.
struct Envelope {
    from: Option<(Head, Bytes)>,
    /// The first key that is left out, if there is one.
    limit: Option<(Head, Bytes)>,
    /// By head and start: the end (`None`: that of the head) and the stamp.
    parts: BTreeMap<(Head, Bytes), (Option<Bytes>, Stamp)>,
    bytes: usize,
    max: usize,
}

fn size(from: &Bytes, to: Option<&Bytes>) -> usize {
    PART_BYTES + from.len() + to.map_or(0, Bytes::len)
}

/// Whether the end `a` lies before the end or start `b`.
fn ends_before(a: Option<&Bytes>, b: Option<&Bytes>) -> bool {
    match (a, b) {
        (None, _) => false,
        (Some(_), None) => true,
        (Some(a), Some(b)) => a < b,
    }
}

impl Envelope {
    fn new(from: &[u8], max: usize) -> Self {
        Self {
            from: split(from).map(|(head, user)| (head, Bytes::copy_from_slice(user))),
            limit: None,
            parts: BTreeMap::new(),
            bytes: 0,
            max,
        }
    }

    fn put(&mut self, head: Head, from: Bytes, to: Option<Bytes>, at: Stamp) {
        self.bytes += size(&from, to.as_ref());
        self.parts.insert((head, from), (to, at));
    }

    /// Adds what `cut` hides in the key groups `groups`.
    fn add(&mut self, cut: &Cut, groups: &Range<u32>) {
        let groups = cut.groups.start.max(groups.start)..cut.groups.end.min(groups.end);
        for group in groups {
            let head = (group, cut.slot);
            let mut from = &cut.from;
            if let Some((first, user)) = &self.from {
                if head < *first {
                    continue;
                }
                if head == *first {
                    from = from.max(user);
                }
            }
            if (cut.to.as_ref()).is_some_and(|to| to <= from) {
                continue;
            }
            // Heads ascend with the groups.
            if (self.limit.as_ref()).is_some_and(|(last, user)| (head, from) >= (*last, user)) {
                break;
            }
            let from = from.clone();
            self.add_part(head, &from, cut.to.clone(), stamp(cut));
            while self.bytes > self.max && self.parts.len() > 1 {
                let Some((key, (to, _))) = self.parts.pop_last() else {
                    break;
                };
                self.bytes -= size(&key.1, to.as_ref());
                // A part may start behind the limit, which never goes up again.
                if (self.limit.as_ref()).is_none_or(|limit| key < *limit) {
                    self.limit = Some(key);
                }
            }
        }
    }

    /// Adds `from..to` where no newer part is.
    fn add_part(&mut self, head: Head, from: &Bytes, to: Option<Bytes>, at: Stamp) {
        let before = (self.parts.range(..=(head, from.clone())).next_back())
            .filter(|((own, _), (end, _))| *own == head && ends_before(Some(from), end.as_ref()))
            .map(|((_, start), _)| start.clone());
        let first = before.unwrap_or_else(|| from.clone());
        let met: Vec<Bytes> = (self.parts.range((head, first)..))
            .take_while(|((own, start), _)| *own == head && ends_before(Some(start), to.as_ref()))
            .map(|((_, start), _)| start.clone())
            .collect();
        // Up to where the new part is in place; `None` once nothing of it is left.
        let mut rest = Some(from.clone());
        for start in met {
            let key = (head, start);
            let Some((end, age)) = self.parts.get(&key).cloned() else {
                continue;
            };
            if age >= at {
                if let Some(rest) = rest.take()
                    && rest < key.1
                {
                    self.put(head, rest, Some(key.1), at);
                }
                rest = end;
                continue;
            }
            self.parts.remove(&key);
            self.bytes -= size(&key.1, end.as_ref());
            if key.1 < *from {
                self.put(head, key.1, Some(from.clone()), age);
            }
            if let Some(to) = &to
                && ends_before(Some(to), end.as_ref())
            {
                self.put(head, to.clone(), end, age);
            }
        }
        if let Some(rest) = rest
            && ends_before(Some(&rest), to.as_ref())
        {
            self.put(head, rest, to, at);
        }
    }

    /// The cuts, and the first key they say nothing about.
    fn end(self) -> (CutIndex, Option<Bytes>) {
        let limit = self.limit.map(|((group, slot), user)| {
            let mut key = Vec::with_capacity(KEY_HEAD_BYTES + user.len());
            // Key groups of keys have two bytes.
            key.extend_from_slice(&u16::try_from(group).unwrap_or(u16::MAX).to_be_bytes());
            key.extend_from_slice(&slot.0.to_be_bytes());
            key.extend_from_slice(&user);
            Bytes::from(key)
        });
        let parts = self.parts.into_iter();
        let cuts = parts.map(|(((group, slot), from), (to, at))| Cut {
            slot,
            groups: group..group + 1,
            from,
            to,
            at: CutStamp::Fixed(at),
        });
        (CutIndex::new(cuts.collect()), limit)
    }
}

/// How much of a bound [`Seen`] keeps.
const SEEN_BOUND: usize = 32;
/// The most that it takes for a stretch: a place in a map that may be half empty, and two bounds of their own.
const SEEN_BYTES: usize = 320;
/// The shortest stretch.
const STRETCH: u64 = 16 << 10;

/// Cuts hide no key below `first` and none from `end` on. Either may be too wide.
struct Extent {
    first: (Head, Bytes),
    /// `None` if it is not known.
    end: Option<(Head, Bytes)>,
    /// What an [`Envelope`] takes for the cuts if none hides a part of another.
    room: usize,
}

impl Extent {
    fn of(cut: &Cut) -> Self {
        let group = cut.groups.end.saturating_sub(1);
        let end = match &cut.to {
            Some(to) => above(to).map(|to| ((group, cut.slot), to)),
            // Above the last slot there is no head to name.
            None => {
                (cut.slot.0.checked_add(1)).map(|slot| ((group, StateSlot(slot)), Bytes::new()))
            }
        };
        let low = cut.from.get(..SEEN_BOUND).unwrap_or(&cut.from);
        Self {
            // The copies keep no piece in memory.
            first: ((cut.groups.start, cut.slot), Bytes::copy_from_slice(low)),
            end,
            room: size(&cut.from, cut.to.as_ref()).saturating_mul(cut.groups.len()),
        }
    }

    /// That of both.
    fn and(self, other: Self) -> Self {
        Self {
            first: self.first.min(other.first),
            end: self.end.zip(other.end).map(|(a, b)| a.max(b)),
            room: self.room.saturating_add(other.room),
        }
    }
}

/// A short key that is not below `to`, if there is one of the same start.
fn above(to: &[u8]) -> Option<Bytes> {
    let Some(short) = to.get(..SEEN_BOUND).filter(|_| to.len() > SEEN_BOUND) else {
        return Some(Bytes::copy_from_slice(to));
    };
    let mut short = short.to_vec();
    let last = short.last_mut()?;
    *last = last.checked_add(1)?;
    Some(Bytes::from(short))
}

/// What the first span learnt about the cuts of each stretch of each file, so that the later ones read only what may
/// say something about them. It takes its memory from the area of the cuts, at most half of it: the more cuts there
/// are, the longer are the stretches. What finds no room all the same is read for every span.
struct Seen {
    /// By file and number. `None`: no cut of the stretch hides anything in this job.
    stretches: BTreeMap<(usize, u64), Option<Extent>>,
    /// The files that have all their stretches here.
    whole: BTreeSet<usize>,
    stretch: u64,
    most: usize,
}

impl Seen {
    /// For `files` files with `bytes` of cuts, in an area of `area` bytes.
    fn new(files: usize, bytes: u64, area: usize) -> Self {
        let most = area / 2 / SEEN_BYTES;
        // The cuts of a file may begin and end within a stretch.
        let inner = most.saturating_sub(2 * files) as u64;
        Self {
            stretches: BTreeMap::new(),
            whole: BTreeSet::new(),
            stretch: bytes
                .checked_div(inner)
                .map_or(u64::MAX, |n| n.max(STRETCH)),
            most,
        }
    }

    /// Adds a stretch of which every cut that hides anything was read; `false` if there is no room.
    fn add(&mut self, stretch: (usize, u64), extent: Option<Extent>) -> bool {
        if self.stretches.contains_key(&stretch) {
            return true;
        }
        let room = self.stretches.len() < self.most;
        if room {
            self.stretches.insert(stretch, extent);
        }
        room
    }

    /// Where a span from `from` on may end, so that the stretches that begin in it fit into `max` bytes. Without this
    /// limit a span would read, of each file that only has later keys, as much as fits before it comes to its own.
    /// Stretches that begin before `from` do not count: if there are many of them, the envelope ends the span earlier.
    fn limit(&self, from: Option<&(Head, Bytes)>, max: usize) -> Option<(Head, Bytes)> {
        let from = from?;
        let known = self.stretches.values().flatten();
        let mut later: Vec<&Extent> = known.filter(|extent| extent.first >= *from).collect();
        later.sort_unstable_by(|a, b| a.first.cmp(&b.first));
        let mut room = 0_usize;
        for extent in later {
            room = room.saturating_add(extent.room);
            // A span is never empty.
            if room > max && extent.first > *from {
                return Some(extent.first.clone());
            }
        }
        None
    }

    /// Whether the piece at `at` of file `file` may have a cut for the keys that `envelope` is about.
    fn wanted(&self, file: usize, at: u64, envelope: &Envelope) -> bool {
        (self.stretches.get(&(file, at / self.stretch)))
            .is_none_or(|extent| meets(extent.as_ref(), envelope))
    }

    /// The same for the whole file.
    fn wants_file(&self, file: usize, envelope: &Envelope) -> bool {
        let mut own = self.stretches.range((file, 0)..=(file, u64::MAX));
        !self.whole.contains(&file) || own.any(|(_, extent)| meets(extent.as_ref(), envelope))
    }
}

fn meets(extent: Option<&Extent>, envelope: &Envelope) -> bool {
    extent.is_some_and(|Extent { first, end, .. }| {
        let over =
            (end.as_ref().zip(envelope.from.as_ref())).is_some_and(|(end, from)| end <= from);
        let later = (envelope.limit.as_ref()).is_some_and(|limit| first >= limit);
        !over && !later
    })
}

/// The files of `job` that have cuts.
fn with_cuts(job: &MergeJob) -> impl Iterator<Item = &Arc<FileEntry>> {
    let own = job.inputs.iter().filter(|f| f.cuts > 0);
    own.chain(&job.cut_files)
}

/// The cuts that hide rows of the inputs of `job` from the key `from` on, as many as fit into `max` bytes.
async fn cuts_from(
    reader: &Reader,
    job: &MergeJob,
    from: &[u8],
    seen: &mut Seen,
    max: usize,
) -> Result<(CutIndex, Option<Bytes>), StoreError> {
    let with_rows = || job.inputs.iter().filter(|f| f.rows > 0);
    let of_files = with_rows().map(|f| groups_of(f));
    let all = of_files.reduce(|a, b| a.start.min(b.start)..a.end.max(b.end));
    let all = all.unwrap_or(0..0);
    let all = all.start..all.end.min(1 << 16);
    let mut envelope = Envelope::new(from, max);
    envelope.limit = seen.limit(envelope.from.as_ref(), max);
    let useful = |cut: &Cut| with_rows().any(|f| reaches(cut, f));
    for cut in job.cuts.iter().filter(|c| useful(c)) {
        envelope.add(cut, &all);
    }
    let first = (envelope.from.as_ref()).map_or(all.start, |((group, _), _)| all.start.max(*group));
    for (n, entry) in with_cuts(job).enumerate() {
        if !seen.wants_file(n, &envelope) {
            continue;
        }
        // What this leaves out no later span needs either, so a stretch is complete without it.
        let wanted = |slots: (StateSlot, StateSlot), groups: &Range<u32>| {
            groups.start < all.end
                && first < groups.end
                && with_rows()
                    .any(|f| (f.slots.iter()).any(|b| b.from <= slots.1 && slots.0 <= b.to))
        };
        let mut source = Source::open(reader, entry, 1, wanted).await?;
        source.keep(|at| seen.wanted(n, at, &envelope));
        // The stretch that is being read. One that was not seen before is read to its end.
        let mut now: Option<(u64, Option<Extent>)> = None;
        let mut whole = true;
        while let Some((at, mut cuts)) = source.piece(reader).await? {
            let number = at / seen.stretch;
            if let Some((before, extent)) = now.take_if(|(now, _)| *now != number) {
                whole &= seen.add((n, before), extent);
            }
            cuts.retain(|cut| useful(cut));
            let own = cuts.iter().map(Extent::of);
            let (_, extent) = now.get_or_insert((number, None));
            *extent = own.chain(extent.take()).reduce(Extent::and);
            for cut in &cuts {
                envelope.add(cut, &all);
            }
            source.keep(|at| seen.wanted(n, at, &envelope));
        }
        if let Some((number, extent)) = now {
            whole &= seen.add((n, number), extent);
        }
        if whole {
            seen.whole.insert(n);
        }
    }
    Ok(envelope.end())
}

/// Like [`rewrite`](super::rewrite), with no more memory than the reserve. The cuts that older files need go to files of
/// their own.
pub(super) async fn rewrite(
    reader: &Reader,
    part: &Part,
    at: Stamp,
    names: &NextName,
    limits: OutputLimits,
) -> Result<Vec<FileEntry>, StoreError> {
    let job = &part.job;
    let budget = reader.budget();
    let _reserve = budget.merge().await;
    let cut_limits = OutputLimits {
        side: CUT_SIDE,
        ..limits
    };
    let mut files = if part.cuts_done {
        Vec::new()
    } else {
        join::write(reader, job, names, cut_limits).await?
    };
    let limits = OutputLimits {
        rows: limits.rows.min(ROWS),
        ..limits
    };
    let mut older = Older::new(&job.older);
    let mut out = Outputs::new(reader.files(), names, at, job.level, limits);
    let written = async {
        let mut from = Bytes::new();
        let area = budget.sizes.cuts;
        let bytes = with_cuts(job).map(|f| f.cut_bytes).sum();
        let mut seen = Seen::new(with_cuts(job).count(), bytes, area);
        let room = area - seen.most * SEEN_BYTES;
        loop {
            let (cuts, to) = cuts_from(reader, job, &from, &mut seen, room).await?;
            let mut bounds = Bounds::merge(cuts);
            bounds.from = from;
            bounds.to.clone_from(&to);
            let memory = Memory {
                large: Charge::fixed(usize::MAX),
                cuts: Charge::fixed(usize::MAX),
            };
            let charge = Charge::fixed(budget.sizes.inputs);
            let rows = Rows::new(reader.clone(), job.inputs.clone(), bounds, charge, memory);
            let mut rows = Box::pin(rows).await?;
            write_rows(reader, &mut rows, &mut older, &mut out).await?;
            let Some(next) = to else { break };
            from = next;
        }
        out.finish().await
    };
    let written: Result<(), StoreError> = written.await;
    if let Err(e) = written {
        out.give_up().await;
        return Err(e);
    }
    files.extend(finished(out, part));
    Ok(files)
}

#[cfg(test)]
mod tests {
    use krishiv_types::stream::EpochId;
    use proptest::prelude::*;

    use super::*;
    use crate::key::encode_key;
    use crate::native::cuts::Sweep;
    use crate::snapshot::KeyGroup;

    fn cut() -> impl Strategy<Value = Cut> {
        let bound = || proptest::collection::vec(0u8..4, 0..3).prop_map(Bytes::from);
        let to = proptest::option::of(bound());
        (0u16..2, 0u32..4, 1u32..4, bound(), to, 1u64..9).prop_map(
            |(slot, start, len, from, to, epoch)| Cut {
                slot: StateSlot(slot),
                groups: start..start + len,
                from,
                to,
                at: CutStamp::Fixed(Stamp {
                    epoch: EpochId(epoch),
                    part: 0,
                }),
            },
        )
    }

    proptest! {
        #[test]
        fn the_spans_together_say_what_all_cuts_say(
            cuts in proptest::collection::vec(cut(), 0..30),
            parts in 1usize..9,
            // So long that only the first byte after it is in what `Seen` keeps of a bound.
            long in any::<bool>(),
            room in 0usize..12,
        ) {
            let start = if long { &[2; SEEN_BOUND - 1][..] } else { &[] };
            let longer = |bound: Bytes| Bytes::from([start, &bound[..]].concat());
            let cuts = cuts.into_iter().map(|cut| Cut {
                from: longer(cut.from),
                to: cut.to.map(longer),
                ..cut
            });
            let cuts: Vec<_> = cuts.collect();
            let mut keys = Vec::new();
            for group in 0..5 {
                for slot in 0..2 {
                    for user in [&[][..], &[0], &[0, 3], &[1], &[1, 0], &[2, 2], &[3], &[3, 3, 3]] {
                        keys.push(encode_key(KeyGroup::new(group).unwrap(), StateSlot(slot), &[start, user].concat()));
                    }
                }
            }
            // The last key group is not asked for.
            let newest = |key: &Bytes| {
                let asked = split(key).is_some_and(|((group, _), _)| group < 4);
                cuts.iter().filter(|c| asked && c.covers(key)).map(stamp).max()
            };
            let (mut from, mut checked) = (Bytes::new(), 0);
            let mut seen = Seen::new(1, 0, 2 * room * SEEN_BYTES);
            seen.stretch = 1;
            loop {
                let mut envelope = Envelope::new(&from, parts * PART_BYTES);
                envelope.limit = seen.limit(envelope.from.as_ref(), parts * PART_BYTES);
                for (n, piece) in (0..).zip(cuts.chunks(3)) {
                    // A file whose stretches hold one piece each.
                    if !seen.wanted(0, n, &envelope) {
                        continue;
                    }
                    for cut in piece {
                        envelope.add(cut, &(0..4));
                    }
                    seen.add((0, n), piece.iter().map(Extent::of).reduce(Extent::and));
                }
                let sizes = envelope.parts.iter().map(|((_, from), (to, _))| size(from, to.as_ref()));
                prop_assert_eq!(sizes.sum::<usize>(), envelope.bytes);
                prop_assert!(envelope.parts.len() <= parts);
                let (index, to) = envelope.end();
                let mut sweep = Sweep::default();
                for key in keys.iter().filter(|k| **k >= from && to.as_ref().is_none_or(|to| *k < to)) {
                    prop_assert_eq!(sweep.newest(&index, key), newest(key));
                    checked += 1;
                }
                let Some(next) = to else { break };
                prop_assert!(next > from, "no span is empty");
                from = next;
            }
            prop_assert_eq!(checked, keys.len());
        }
    }
}
