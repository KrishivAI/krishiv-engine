// SPDX-License-Identifier: Apache-2.0
//! Moving group states between accumulators of the same aggregate by plain
//! vector copies (a widening table's repartition), instead of building the
//! states as Arrow columns and merging them back.

use super::{Accumulator, Kind, Values};
use crate::error::{Result, internal};

/// Appends `src[i]` for each of `ids` to `dst`.
fn take<T: Copy>(dst: &mut Vec<T>, src: &[T], ids: &[u32]) -> Result<()> {
    dst.reserve_exact(ids.len());
    for &i in ids {
        let v = src
            .get(i as usize)
            .ok_or_else(|| internal("a gathered group outside its states".to_owned()))?;
        dst.push(*v);
    }
    Ok(())
}

/// [`take`] of decimal sums, with an overflowed group's sum as zero (as a
/// merge of its NULL state leaves it), raising `max_sum` (the bound of every
/// sum's magnitude, as a merge's refresh keeps it) to the sums taken.
fn take_dec(
    dst: &mut Vec<i128>,
    src: &[i128],
    ids: &[u32],
    overflowed: impl Fn(usize) -> bool,
    max_sum: &mut u128,
) -> Result<()> {
    dst.reserve_exact(ids.len());
    for &i in ids {
        let i = i as usize;
        let v = src
            .get(i)
            .ok_or_else(|| internal("a gathered group outside its states".to_owned()))?;
        let v = if overflowed(i) { 0 } else { *v };
        *max_sum = (*max_sum).max(v.unsigned_abs());
        dst.push(v);
    }
    Ok(())
}

/// [`take`] over [`Values`] of fixed width; `false` for byte values.
fn take_values(dst: &mut Values, src: &Values, ids: &[u32]) -> Result<bool> {
    match (dst, src) {
        (Values::Int(d), Values::Int(s)) => take(d, s, ids)?,
        (Values::Float(d), Values::Float(s)) => take(d, s, ids)?,
        _ => return Ok(false),
    }
    Ok(true)
}

impl Accumulator {
    /// Appends the states of `from`'s groups `ids`, in order, as this
    /// accumulator's next groups: the states a merge of `from.state(ids)`
    /// into fresh groups would hold, by plain copies. `from` must be an
    /// accumulator of the same aggregate. `false` (and nothing changed)
    /// for the kinds without fixed-width vector states (UDFs, sketches,
    /// byte and struct values, collections): those take the state and
    /// merge path.
    pub(crate) fn gather_from(&mut self, from: &Self, ids: &[u32]) -> Result<bool> {
        if from.expr.function != self.expr.function || from.result != self.result {
            return Err(internal(
                "states gathered from another aggregate".to_owned(),
            ));
        }
        let max_sum = &mut self.max_sum;
        match (&mut self.kind, &from.kind) {
            (Kind::Count(d), Kind::Count(s)) => {
                take(d, s, ids)?;
            }
            (Kind::SumInt { sum, seen }, Kind::SumInt { sum: s, seen: ss }) => {
                take(sum, s, ids)?;
                take(seen, ss, ids)?;
            }
            (Kind::SumFloat { sum, seen }, Kind::SumFloat { sum: s, seen: ss }) => {
                take(sum, s, ids)?;
                take(seen, ss, ids)?;
            }
            (Kind::SumDec { sum, state }, Kind::SumDec { sum: s, state: ss }) => {
                take_dec(sum, s, ids, |i| ss.get(i) == Some(&2), max_sum)?;
                take(state, ss, ids)?;
            }
            (Kind::AvgFloat { sum, count }, Kind::AvgFloat { sum: s, count: c }) => {
                take(sum, s, ids)?;
                take(count, c, ids)?;
            }
            (
                Kind::AvgDec {
                    sum,
                    count,
                    overflow,
                },
                Kind::AvgDec {
                    sum: s,
                    count: c,
                    overflow: o,
                },
            ) => {
                take_dec(sum, s, ids, |i| o.get(i) == Some(&true), max_sum)?;
                take(count, c, ids)?;
                take(overflow, o, ids)?;
            }
            (Kind::TrySumInt { sum, state }, Kind::TrySumInt { sum: s, state: ss }) => {
                take(sum, s, ids)?;
                take(state, ss, ids)?;
            }
            (
                Kind::SumInterval {
                    sum, count, over, ..
                },
                Kind::SumInterval {
                    sum: s,
                    count: c,
                    over: o,
                    ..
                },
            ) => {
                take(sum, s, ids)?;
                take(count, c, ids)?;
                take(over, o, ids)?;
            }
            (
                Kind::MinMax { values, set, .. } | Kind::Bit { values, set, .. },
                Kind::MinMax {
                    values: v, set: ss, ..
                }
                | Kind::Bit {
                    values: v, set: ss, ..
                },
            ) => {
                // Byte values (and their heap count) take the merge path;
                // checked before any copy, so a refusal changes nothing.
                if matches!(values, Values::Bytes(_)) {
                    return Ok(false);
                }
                if !take_values(values, v, ids)? {
                    return Err(internal("gathered values of another kind".to_owned()));
                }
                take(set, ss, ids)?;
            }
            _ => return Ok(false),
        }
        Ok(true)
    }
}
