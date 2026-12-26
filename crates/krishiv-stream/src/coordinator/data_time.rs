// SPDX-License-Identifier: Apache-2.0
//! The data time of a stream's output (`design/P4-FEB-2-data-time.md` §4): every change a source
//! showed at that time is in what the query committed.
//!
//! A source is asked for its newest position (its head) when an epoch is cut. The clock is read
//! just before, so a head holds every change visible at its time. [`DataTime`] keeps the heads the
//! query has not committed yet; once the committed offsets cover one, the source has reached its
//! time. The query's data time is the oldest time its sources reached. A query behind its source
//! keeps the older time, and an idle one moves on each time it asks and finds nothing new.
//!
//! Late rows do not hold the data time back: they are counted (`late_rows`) and left out.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use krishiv_types::stream::{EpochId, SourceId, SourceOffset, SourceSplit};

use super::io::Offsets;

/// The most heads kept per source. When the list is full an entry between two others goes, which
/// can only make the data time older than it could be.
const MAX_HEADS: usize = 64;

/// Whether a split read up to the first offset has everything up to the second
/// ([`CoordinatorIo::reached`](super::io::CoordinatorIo::reached)).
pub(crate) type Reached<'a> = &'a dyn Fn(&SourceSplit, &SourceOffset, &SourceOffset) -> bool;

/// A source's newest position, and the time read just before it was asked for.
#[derive(Debug)]
struct Head {
    offsets: Offsets,
    at_us: i64,
}

/// One source: the time it reached, and the heads after it.
#[derive(Debug, Default)]
struct SourceHeads {
    pending: VecDeque<Head>,
    reached: Option<i64>,
}

/// An aligned epoch that is not committed yet.
#[derive(Debug)]
struct Noted {
    ends: Offsets,
    ended: BTreeSet<SourceSplit>,
}

/// The data time of one query run; see the module docs.
#[derive(Debug, Default)]
pub(crate) struct DataTime {
    sources: BTreeMap<SourceId, SourceHeads>,
    noted: BTreeMap<EpochId, Noted>,
    committed: Offsets,
    current: Option<i64>,
}

impl DataTime {
    /// The data time of a run over `sources`, starting at a restored manifest's time.
    pub(crate) fn new(sources: impl IntoIterator<Item = SourceId>, restored: Option<i64>) -> Self {
        Self {
            sources: sources
                .into_iter()
                .map(|s| (s, SourceHeads::default()))
                .collect(),
            current: restored,
            ..Self::default()
        }
    }

    /// The data time in microseconds; `None` until every source reached a head.
    pub(crate) fn current(&self) -> Option<i64> {
        self.current
    }

    /// `source` answered `head` when asked just after `at_us`. Returns whether the data time moved
    /// (the query had committed everything up to `head` already).
    pub(crate) fn observe(
        &mut self,
        source: SourceId,
        head: Offsets,
        at_us: i64,
        reached: Reached<'_>,
    ) -> bool {
        let Some(heads) = self.sources.get_mut(&source) else {
            return false;
        };
        match heads.pending.back_mut() {
            Some(last) if last.offsets == head => last.at_us = last.at_us.max(at_us),
            _ => heads.pending.push_back(Head {
                offsets: head,
                at_us,
            }),
        }
        thin(&mut heads.pending);
        heads.settle(&self.committed, &BTreeSet::new(), reached);
        self.advance()
    }

    /// `epoch` aligned: it reads up to `ends`, and the splits of `ended` have nothing after it.
    pub(crate) fn note(&mut self, epoch: EpochId, ends: Offsets, ended: BTreeSet<SourceSplit>) {
        let _replayed = self.noted.insert(epoch, Noted { ends, ended });
    }

    /// Everything through `epoch` is committed. Returns whether the data time moved.
    pub(crate) fn commit(&mut self, epoch: EpochId, reached: Reached<'_>) -> bool {
        let later = epoch
            .next()
            .map_or_else(BTreeMap::new, |next| self.noted.split_off(&next));
        let done = std::mem::replace(&mut self.noted, later);
        let mut ended = BTreeSet::new();
        for (_, noted) in done {
            ended.extend(noted.ended);
            self.committed = noted.ends;
        }
        for heads in self.sources.values_mut() {
            heads.settle(&self.committed, &ended, reached);
        }
        self.advance()
    }

    /// The data time once `epoch` is committed, for its manifest: a restart from it commits the
    /// epoch first.
    pub(crate) fn once_committed(&self, epoch: EpochId, reached: Reached<'_>) -> Option<i64> {
        let mut ended = BTreeSet::new();
        let mut ends = &self.committed;
        for (_, noted) in self.noted.range(..=epoch) {
            ended.extend(noted.ended.iter().cloned());
            ends = &noted.ends;
        }
        let oldest = oldest(self.sources.values().map(|heads| {
            heads
                .newest_covered(ends, &ended, reached)
                .and_then(|i| heads.pending.get(i))
                .map(|head| head.at_us)
                .max(heads.reached)
        }));
        oldest.max(self.current)
    }

    /// Moves the data time to the oldest time the sources reached, never back.
    fn advance(&mut self) -> bool {
        let next = oldest(self.sources.values().map(|heads| heads.reached)).max(self.current);
        let moved = next != self.current;
        self.current = next;
        moved
    }
}

impl SourceHeads {
    /// The newest pending head that `ends` covers. A split of `ended` is read to its end, so it is
    /// covered wherever the head had it.
    fn newest_covered(
        &self,
        ends: &Offsets,
        ended: &BTreeSet<SourceSplit>,
        reached: Reached<'_>,
    ) -> Option<usize> {
        self.pending.iter().rposition(|head| {
            head.offsets.iter().all(|(split, to)| {
                ended.contains(split) || ends.get(split).is_some_and(|at| reached(split, at, to))
            })
        })
    }

    /// Takes the heads that `ends` covers off the list. The ended splits leave the others too:
    /// later epochs no longer list them.
    fn settle(&mut self, ends: &Offsets, ended: &BTreeSet<SourceSplit>, reached: Reached<'_>) {
        if let Some(i) = self.newest_covered(ends, ended, reached) {
            for head in self.pending.drain(..=i) {
                self.reached = self.reached.max(Some(head.at_us));
            }
        }
        if !ended.is_empty() {
            for head in &mut self.pending {
                head.offsets.retain(|split, _| !ended.contains(split));
            }
        }
    }
}

/// The smallest of `times`; `None` when there are none or one is unknown.
fn oldest(times: impl Iterator<Item = Option<i64>>) -> Option<i64> {
    times.min().flatten()
}

/// Drops the entries over [`MAX_HEADS`], each time the one whose neighbours are closest in time.
/// The first and the last stay.
fn thin(pending: &mut VecDeque<Head>) {
    while pending.len() > MAX_HEADS {
        let gap = |i: usize| match (pending.get(i - 1), pending.get(i + 1)) {
            (Some(before), Some(after)) => after.at_us.saturating_sub(before.at_us),
            _ => i64::MAX,
        };
        let Some(i) = (1..pending.len() - 1).min_by_key(|i| gap(*i)) else {
            return;
        };
        let _dropped = pending.remove(i);
    }
}

#[cfg(test)]
mod tests;
