// SPDX-License-Identifier: Apache-2.0
//! `AsOfJoinOp`'s state: both inputs in as-of order, and the left rows a Δ can give another match.
//!
//! A left row matches the nearest right row in one direction, so a changed right row at `R` matters only to the
//! left rows between `R` and the next right value that stays: nearer rows hide it from the others. Those left rows
//! and the changed left rows are matched again, against the state before and after the Δ, and the difference is
//! emitted. With a condition besides the `=` keys, a nearer right row can fail it and hide nothing; the range then
//! runs to the end of the key ([`AsOfOptions::conditional`]).
//!
//! Right rows of one as-of value are tied; Spark's pick depends on the rows' order. Here it is the last by the tie
//! columns going backward and the first going forward, a function of the stored rows alone, and the order a full
//! refresh sorts them in (`krishiv_optimizer::ivm::total_order`).

use std::collections::{BTreeMap, BTreeSet};

use arrow_array::ArrayRef;
use krishiv_types::DataType;

use super::{Entry, OrderedBatch, OrderedSet, SortCode, SortColumn, split};
use crate::error::{Result, internal};
use crate::ivm::weighted::{LateRetraction, PreparedDelta};
use crate::rows::norm_key::{NormKeyEncoder, is_null_value, prefix_successor as after};

/// The state keys `[from, to)` (`None` for no end), and the length of their `norm(key)`.
pub(super) type KeyRange = (Vec<u8>, Option<Vec<u8>>, usize);

/// How an as-of join matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "four independent switches of the plan node"
)]
pub struct AsOfOptions {
    /// The least `R` at or after `L` instead of the greatest at or before it.
    pub forward: bool,
    /// Whether `R = L` matches.
    pub allow_exact: bool,
    /// Whether a left row without a match is emitted with NULLs (`LEFT OUTER`).
    pub left_outer: bool,
    /// Whether the evaluator may skip a right row for a farther one ([`Candidate::Skip`]).
    pub conditional: bool,
}

/// What the evaluator says of a left and a right row, asked from the nearest right row on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Candidate {
    /// The match.
    Match,
    /// The condition fails; a farther row may pass.
    Skip,
    /// Past the tolerance: no farther row matches either.
    Stop,
}

/// One output change: a left row with the right row it matches.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct JoinedMatch {
    /// The left row, `RowValue v1`.
    pub left: Vec<u8>,
    /// The right row, `RowValue v1`; `None` for NULLs (left outer).
    pub right: Option<Vec<u8>>,
    /// Its weight, never zero.
    pub weight: i64,
}

/// A checked Δ of both inputs.
#[derive(Debug)]
pub struct AsOfDelta {
    left: PreparedDelta,
    right: PreparedDelta,
}

impl AsOfDelta {
    /// Whether neither input changes.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.left.is_empty() && self.right.is_empty()
    }

    /// The left and the right input's change.
    #[must_use]
    pub fn sides(&self) -> [&PreparedDelta; 2] {
        [&self.left, &self.right]
    }

    /// The rows not stored because they match nothing: a NULL in an `=` key or the as-of value (right rows, and
    /// left rows of an inner join).
    #[must_use]
    pub fn null_keys_dropped(&self) -> u64 {
        self.left
            .null_keys_dropped()
            .saturating_add(self.right.null_keys_dropped())
    }

    /// The retracted weight `warn_drop` dropped.
    #[must_use]
    pub fn late_retractions_dropped(&self) -> u64 {
        self.left
            .late_retractions_dropped()
            .saturating_add(self.right.late_retractions_dropped())
    }
}

/// An as-of join's state. An entry's weight multiplies the left row only: a left row has one match, however
/// often the matched right row is stored.
#[derive(Debug)]
pub struct AsOf {
    left: OrderedSet,
    right: OrderedSet,
    options: AsOfOptions,
}

fn has_null(columns: &[ArrayRef], row: usize) -> bool {
    columns.iter().any(|c| is_null_value(c.as_ref(), row))
}

fn concat(a: &[u8], b: &[u8]) -> Vec<u8> {
    [a, b].concat()
}

impl AsOf {
    /// The state of operator `operator_id`: state names `asof_left.k1` and `asof_right.k1`, with `.c1` when an
    /// `=` key is collated. `key_types` are the `=` keys (none for a join on the match condition alone), and
    /// `value_type` the common type of the two as-of values. `tie_types` are the right columns that order the right
    /// rows of one value, ascending with NULLs first; the right Δ's [`OrderedBatch::sort`] holds them after the
    /// value.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a type that is never a key.
    pub fn new(
        operator_id: u32,
        key_types: &[DataType],
        value_type: &DataType,
        tie_types: &[DataType],
        options: AsOfOptions,
    ) -> Result<Self> {
        let ascending = |types: &[DataType]| {
            let column = |t: &DataType| SortColumn {
                data_type: t.clone(),
                descending: false,
                nulls_first: true,
            };
            SortCode::new(types.iter().map(column).collect())
        };
        let side = |base: &str, ties: &[DataType]| -> Result<OrderedSet> {
            Ok(OrderedSet::with_ties(
                operator_id,
                base,
                NormKeyEncoder::new(key_types)?,
                ascending(std::slice::from_ref(value_type))?,
                ascending(ties)?,
            ))
        };
        Ok(Self {
            left: side("asof_left", &[])?,
            right: side("asof_right", tie_types)?,
            options,
        })
    }

    /// The names of the left and the right state.
    #[must_use]
    pub fn state_names(&self) -> [&str; 2] {
        [self.left.set.state_name(), self.right.set.state_name()]
    }

    /// Takes a stored entry of the left state, as it was read.
    pub fn load_left(&mut self, state_key: Vec<u8>, weight: i64) {
        self.left.set.load(state_key, weight);
    }

    /// Takes a stored entry of the right state, as it was read.
    pub fn load_right(&mut self, state_key: Vec<u8>, weight: i64) {
        self.right.set.load(state_key, weight);
    }

    /// The weights of a left and a right state key, zero for one that is not stored.
    #[must_use]
    pub fn weights(&self) -> [impl Fn(&[u8]) -> i64 + '_; 2] {
        [&self.left, &self.right].map(|side| |state_key: &[u8]| side.set.weight(state_key))
    }

    /// Consolidates a Δ batch of each input and checks both against the stored rows (check before emit).
    ///
    /// # Errors
    /// As [`TopN::prepare`](super::TopN::prepare). The state is unchanged.
    pub fn prepare(
        &self,
        left: &OrderedBatch<'_>,
        right: &OrderedBatch<'_>,
        policy: LateRetraction,
    ) -> Result<AsOfDelta> {
        // A NULL tie column orders its row; only the value, which is first, must be there.
        let matches = |b: &OrderedBatch<'_>, row| {
            !has_null(b.key, row) && !has_null(b.sort.get(..1).unwrap_or_default(), row)
        };
        Ok(AsOfDelta {
            left: self.left.prepare(left, policy, |row| {
                self.options.left_outer || matches(left, row)
            })?,
            right: self
                .right
                .prepare(right, policy, |row| matches(right, row))?,
        })
    }

    /// Integrates a prepared Δ and returns the output changes, consolidated and in row order. `accept` judges a
    /// (left row, right row) pair, both `RowValue v1`: the tolerance and the conditions besides the `=` keys.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a Δ prepared against another state, or a [`Candidate::Skip`] without
    /// [`AsOfOptions::conditional`]; an error of `accept`. The state may then hold the Δ (the epoch is aborted and
    /// its state discarded).
    pub fn apply(
        &mut self,
        delta: &AsOfDelta,
        mut accept: impl FnMut(&[u8], &[u8]) -> Result<Candidate>,
    ) -> Result<Vec<JoinedMatch>> {
        let affected = self.affected(delta)?;
        let mut changes = BTreeMap::new();
        self.matches(&affected, -1, &mut accept, &mut changes)?;
        self.left.set.integrate(&delta.left)?;
        self.right.set.integrate(&delta.right)?;
        self.matches(&affected, 1, &mut accept, &mut changes)?;
        Ok(changes
            .into_iter()
            .filter(|&(_, weight)| weight != 0)
            .map(|((left, right), weight)| JoinedMatch {
                left,
                right,
                weight,
            })
            .collect())
    }

    /// The left rows to match again, as (state key, length of its `norm(key)`).
    pub(super) fn affected(&self, delta: &AsOfDelta) -> Result<BTreeSet<(Vec<u8>, usize)>> {
        let mut affected: BTreeSet<(Vec<u8>, usize)> = delta
            .left
            .rows()
            .map(|(key, rest, _)| (concat(key, rest), key.len()))
            .collect();
        for (from, to, key_len) in self.affected_ranges(delta)? {
            affected.extend(
                self.left
                    .set
                    .range(&from, to.as_deref())
                    .map(|(left, _)| (left.to_vec(), key_len)),
            );
        }
        Ok(affected)
    }

    /// The ranges of left state keys the right side's Δ reaches, disjoint and in key order. Changed right rows
    /// of one key can reach the same left rows (all of them do with a condition), and those are read once.
    pub(super) fn affected_ranges(&self, delta: &AsOfDelta) -> Result<Vec<KeyRange>> {
        let mut ranges: Vec<KeyRange> = Vec::new();
        let mut previous: Option<(&[u8], &[u8])> = None;
        for (key, rest, _) in delta.right.rows() {
            let code = split(rest)?.code;
            // Rows of one as-of value have one range.
            if previous == Some((key, code)) {
                continue;
            }
            previous = Some((key, code));
            let (from, to) = self.reach(&delta.right, key, code)?;
            if to.as_ref().is_none_or(|to| from < *to) {
                ranges.push((from, to, key.len()));
            }
        }
        ranges.sort_unstable();
        let mut merged: Vec<KeyRange> = Vec::new();
        for (from, to, key_len) in ranges {
            match merged.last_mut() {
                // Ranges of two keys can touch but not overlap, so the key's length stays right.
                Some((_, end, _)) if end.as_ref().is_none_or(|end| from < *end) => {
                    if to.is_none() || (end.is_some() && *end < to) {
                        *end = to;
                    }
                }
                _ => merged.push((from, to, key_len)),
            }
        }
        Ok(merged)
    }

    /// The range of left state keys whose match can be a right row at `code`.
    ///
    /// The other end is the nearest right value that is stored and not in the Δ: it is there before and after, so
    /// it hides `code` from the left rows behind it both times.
    fn reach(
        &self,
        delta: &PreparedDelta,
        key: &[u8],
        code: &[u8],
    ) -> Result<(Vec<u8>, Option<Vec<u8>>)> {
        let AsOfOptions {
            forward,
            allow_exact,
            conditional,
            ..
        } = self.options;
        let at = concat(key, code);
        let stays = |(entry, _): &(&[u8], i64)| !delta.entries.contains_key(*entry);
        let value = |(entry, _): (&[u8], i64)| -> Result<Vec<u8>> {
            let rest = entry.get(key.len()..).unwrap_or(&[]);
            Ok(concat(key, split(rest)?.code))
        };
        if forward {
            let next = if conditional {
                None
            } else {
                self.right.set.range(key, Some(&at)).rev().find(stays)
            };
            let next = next.map(value).transpose()?;
            Ok(if allow_exact {
                // next < L <= R.
                let from = next.map_or_else(|| Some(key.to_vec()), |n| after(&n));
                (from.unwrap_or_else(|| at.clone()), after(&at))
            } else {
                // next <= L < R.
                (next.unwrap_or_else(|| key.to_vec()), Some(at))
            })
        } else {
            let end = after(key);
            let Some(above) = after(&at) else {
                // Unreachable: a code starts with a sentinel below 0xFF, so its range has an end.
                return Err(internal("an as-of value without a successor".to_owned()));
            };
            let next = if conditional {
                None
            } else {
                self.right.set.range(&above, end.as_deref()).find(stays)
            };
            let next = next.map(value).transpose()?;
            Ok(if allow_exact {
                // R <= L < next.
                (at, next.or(end))
            } else {
                // R < L <= next.
                (above, next.map_or(end, |n| after(&n)))
            })
        }
    }

    /// Adds `sign` times the output of the `affected` left rows, as the state is now, to `into`.
    fn matches(
        &self,
        affected: &BTreeSet<(Vec<u8>, usize)>,
        sign: i64,
        accept: &mut impl FnMut(&[u8], &[u8]) -> Result<Candidate>,
        into: &mut BTreeMap<(Vec<u8>, Option<Vec<u8>>), i64>,
    ) -> Result<()> {
        for (entry, key_len) in affected {
            let weight = self.left.set.weight(entry);
            if weight == 0 {
                continue;
            }
            let (key, rest) = entry.split_at_checked(*key_len).unwrap_or((entry, &[]));
            let left = split(rest)?;
            let right = self.best(key, left, accept)?;
            if right.is_none() && !self.options.left_outer {
                continue;
            }
            // One left row has one match in each state, so a pair gets at most one term of each sign.
            *into.entry((left.row.to_vec(), right)).or_insert(0) += sign * weight;
        }
        Ok(())
    }

    /// The right row `left` matches.
    fn best(
        &self,
        key: &[u8],
        left: Entry<'_>,
        accept: &mut impl FnMut(&[u8], &[u8]) -> Result<Candidate>,
    ) -> Result<Option<Vec<u8>>> {
        // A NULL as-of value (sentinel 0) compares with nothing. A NULL `=` key finds no right row: none is
        // stored.
        if left.code.first() == Some(&0) {
            return Ok(None);
        }
        let at = concat(key, left.code);
        let above = after(&at);
        let end = after(key);
        let AsOfOptions {
            forward,
            allow_exact,
            ..
        } = self.options;
        let (from, to) = match (forward, allow_exact) {
            (false, true) => (key, above.as_deref()),
            (false, false) => (key, Some(at.as_slice())),
            (true, true) => (at.as_slice(), end.as_deref()),
            (true, false) => (above.as_deref().unwrap_or(&at), end.as_deref()),
        };
        let mut candidates = self.right.set.range(from, to);
        while let Some((entry, _)) = if forward {
            candidates.next()
        } else {
            candidates.next_back()
        } {
            let right = split(entry.get(key.len()..).unwrap_or(&[]))?.row;
            match accept(left.row, right)? {
                Candidate::Match => return Ok(Some(right.to_vec())),
                Candidate::Stop => return Ok(None),
                Candidate::Skip if self.options.conditional => {}
                Candidate::Skip => {
                    return Err(internal(
                        "an as-of join without a condition skipped a right row".to_owned(),
                    ));
                }
            }
        }
        Ok(None)
    }
}
