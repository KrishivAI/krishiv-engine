// SPDX-License-Identifier: Apache-2.0
//! The memory a batch will add to a [`RowTable`], per partition: the accumulators' bytes (sketch aggregates read the
//! batch's sketch columns) and the radix partition of each input row.

use super::*;
use crate::aggregate::kept::Kept;

impl RowTable {
    /// The accumulators' bytes after `new[p]` more groups in each partition
    /// `p` and a fold of `cols` (`fold` says which columns each aggregate
    /// reads; a string `min`/`max` may keep all their bytes, once).
    pub(super) fn projected_accs(
        &self,
        new: &[usize],
        cols: &[ArrayRef],
        fold: Fold,
        row_part: Option<&[u8]>,
    ) -> usize {
        let states = matches!(fold, Fold::States { .. });
        // The sketch bytes of each partition's own rows, per argument column (when the rows' partitions are known).
        let mut by_part: HashMap<usize, Vec<usize>> = HashMap::new();
        if let Some(rp) = row_part {
            for (a, r) in self
                .parts
                .first()
                .iter()
                .flat_map(|p| p.accs.iter().zip(&self.core.ranges))
            {
                if !a.theta_reads_sketches(states) {
                    continue;
                }
                if let Some(i) = Self::sketch_column(a, r, fold)
                    && let Some(c) = cols.get(i)
                    && !by_part.contains_key(&i)
                {
                    let mut v = vec![0_usize; PARTS];
                    for (row, &q) in rp.iter().enumerate() {
                        v[usize::from(q)] += sketch_row_bytes(c.as_ref(), row);
                    }
                    by_part.insert(i, v);
                }
            }
        }
        // The largest sketch of each sketch column: what a fold holds decoded at once.
        let mut largest: HashMap<usize, usize> = HashMap::new();
        for (a, r) in self
            .parts
            .first()
            .iter()
            .flat_map(|p| p.accs.iter().zip(&self.core.ranges))
        {
            if a.theta_reads_sketches(states)
                && let Some(i) = Self::sketch_column(a, r, fold)
                && let Some(c) = cols.get(i)
            {
                largest
                    .entry(i)
                    .or_insert_with(|| largest_sketch_bytes(c.as_ref()));
            }
        }
        let kept = self.kept_parts(new, cols, fold, row_part);
        let parts: usize = self
            .parts
            .iter()
            .zip(new.iter().copied().chain(std::iter::repeat(0)))
            .enumerate()
            .map(|(pi, (part, n))| {
                part.accs
                    .iter()
                    .zip(&self.core.ranges)
                    .enumerate()
                    .map(|(i, (a, r))| {
                        let own = kept.get(i).and_then(|k| k.get(pi)).copied();
                        if let Some(bytes) = a.projected_kept(n, own.unwrap_or_default()) {
                            return bytes;
                        }
                        // A partition with no row reads none of the column; the others each take it whole
                        // (a bound: the fold of a batch adds at most its bytes times a constant in all).
                        let at = (n > 0 && a.theta_reads_sketches(states))
                            .then(|| Self::sketch_column(a, r, fold))
                            .flatten();
                        let one = at.and_then(|i| largest.get(&i).copied()).unwrap_or(0);
                        let state_bytes = if n > 0 && a.theta_reads_sketches(states) {
                            at.and_then(|i| {
                                by_part
                                    .get(&i)
                                    .and_then(|v| v.get(pi).copied())
                                    .or_else(|| cols.get(i).map(|c| sketch_bytes(c.as_ref())))
                            })
                            .unwrap_or(0)
                        } else if n > 0 && a.theta_raw_values(states) {
                            // The one buffer an array value is copied into while it hashes.
                            a.args()
                                .first()
                                .and_then(|&i| cols.get(i))
                                .map_or(0, |c| largest_array_bytes(c.as_ref()))
                        } else {
                            0
                        };
                        a.projected_part(n, states, state_bytes, one)
                    })
                    .sum::<usize>()
            })
            .sum();
        let shared: usize = self.parts.first().map_or(0, |p| {
            p.accs
                .iter()
                .zip(&self.core.ranges)
                .map(|(a, r)| {
                    // The sketches and the kept values are bounded per partition above.
                    if a.projects_by_partition() {
                        return 0;
                    }
                    // The value column, then the ordering keys.
                    let at = |n: usize| Self::column(a, r, fold, n).and_then(|i| cols.get(i));
                    a.projected(0, &at, states)
                        .saturating_sub(a.projected(0, &|_| None, false))
                })
                .sum()
        });
        parts + shared
    }

    /// For each aggregate that keeps its values, what every partition keeps of `cols` (empty for the others): its
    /// own rows' when the rows' partitions are known, all of them otherwise.
    fn kept_parts(
        &self,
        new: &[usize],
        cols: &[ArrayRef],
        fold: Fold,
        row_part: Option<&[u8]>,
    ) -> Vec<Vec<Kept>> {
        let states = matches!(fold, Fold::States { .. });
        let accs = self.parts.first().map_or(&[][..], |p| &p.accs);
        accs.iter()
            .zip(&self.core.ranges)
            .map(|(a, r)| {
                let mut sum = vec![Kept::default(); if a.kept_columns() > 0 { PARTS } else { 0 }];
                for n in 0..a.kept_columns() {
                    let Some(c) = Self::column(a, r, fold, n).and_then(|i| cols.get(i)) else {
                        continue;
                    };
                    let each = if let Some(of) = row_part {
                        Kept::of_rows(c, states, a.keeps_distinct(), of, PARTS)
                    } else {
                        let all = Kept::whole(c, states, a.keeps_distinct());
                        let touched = new
                            .iter()
                            .map(|&n| if n > 0 { all } else { Kept::default() });
                        touched.collect()
                    };
                    for (s, k) in sum.iter_mut().zip(each) {
                        *s = s.beside(k);
                    }
                }
                sum
            })
            .collect()
    }

    /// The `n`-th column of a batch that the aggregate at `range` reads: the value, then the ordering keys.
    fn column(a: &Accumulator, range: &Range<usize>, fold: Fold, n: usize) -> Option<usize> {
        match fold {
            Fold::States { offset } => range.start.checked_sub(offset).map(|i| i + n),
            Fold::Raw => a.args().get(n).copied(),
        }
    }

    /// The column of a batch that holds the sketches the aggregate at `range` reads.
    fn sketch_column(a: &Accumulator, range: &Range<usize>, fold: Fold) -> Option<usize> {
        Self::column(a, range, fold, 0)
    }

    /// The radix partition of each input row, when a batch of sketches or of values to keep spreads over several
    /// partitions (so each is charged its own rows' bytes); `None` for one partition or no such aggregate.
    pub(super) fn row_parts(&self, p: &RowPrepared) -> Option<Vec<u8>> {
        let spread = p.counts.iter().filter(|&&c| c > 0).count() > 1;
        let hashes = p.keys.hashes();
        if self.bits == 0 || !spread || (p.local.is_none() && hashes.len() != p.rows()) {
            return None;
        }
        let reads = self.parts.first().is_some_and(|v| {
            v.accs
                .iter()
                .any(|a| a.kept_columns() > 0 || a.theta_reads_sketches(p.states))
        });
        if !reads {
            return None;
        }
        let of = |&h: &u64| u8::try_from(part_of(h, self.bits)).ok();
        match &p.local {
            // The direct path: the keys are the batch's distinct ones.
            Some(ids) => {
                let parts: Vec<u8> = hashes.iter().map(of).collect::<Option<_>>()?;
                let of = |&i: &u16| parts.get(usize::from(i)).copied();
                ids.iter().map(of).collect()
            }
            None => hashes.iter().map(of).collect(),
        }
    }
}

#[cfg(test)]
mod tests;
