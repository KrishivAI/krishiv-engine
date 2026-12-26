// SPDX-License-Identifier: Apache-2.0
//! Writing partial states to a spill run in frames of a bounded size.
//!
//! A chunk of groups is sized by the table's average bytes per group
//! ([`super::chunking::spill_chunk`]), so one heavy group (a `collect_list`
//! key with 100,000 values among 200,000 small ones) makes a batch far over
//! [`SPILL_FRAME`]. Its write asked for about four times the group in scratch
//! while the pool was full, and failed the query.
//!
//! Here a batch over the frame is halved by rows, and a single row over it is
//! cut into several rows of the same key: the collected values (`collect_list`,
//! `collect_set`, `listagg`, `mode`) in pieces, in order, each small enough;
//! every other aggregate's state in the first row, and in the rest the state
//! of a group without input, which changes nothing when merged (a grouped
//! aggregate whose `FILTER` took no row writes the same). Every such row
//! repeats the key and those empty states, so a row is cut only while its
//! largest list is larger than them: past that, smaller pieces write more
//! bytes in all for little smaller frames. Readers merge the rows of a key
//! wherever they are, in file order, so the collected order is unchanged. A
//! UDF's empty buffer is the user's code: with one, a row is never cut.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch};
use arrow_buffer::OffsetBuffer;
use arrow_schema::DataType;
use krishiv_memory::{SpillError, SpillWriter};
use krishiv_types::batch::Batch;

use super::Spiller;
use super::chunking::SPILL_FRAME;
use crate::aggregate::AggregateFunction as F;
use crate::aggregate::table::{AggCore, batch};
use crate::error::{Result, internal};

/// What a write gave: the inner error is the writer's.
type Written = std::result::Result<(), SpillError>;

impl Spiller {
    /// Writes the partial states `states` with `w`, in frames of about
    /// [`SPILL_FRAME`] bytes where rows or collected lists can be cut. A
    /// refused scratch is tried again in halves; the inner error (a refusal of
    /// what cannot be cut among them) leaves part of `states` written, so the
    /// caller drops the writer's file.
    pub(super) fn write_states(&self, w: &mut SpillWriter, states: RecordBatch) -> Result<Written> {
        write_cut(&self.core, states, &mut |b| w.write(b))
    }
}

/// [`Spiller::write_states`] with the writer's `write`.
fn write_cut(
    core: &AggCore,
    states: RecordBatch,
    write: &mut dyn FnMut(&Batch) -> Written,
) -> Result<Written> {
    // Pieces not written yet, the next one last.
    let mut todo = vec![states];
    let mut empty: Option<Vec<ArrayRef>> = None;
    while let Some(b) = todo.pop() {
        let b = Batch::new(b);
        let refused = if SpillWriter::frame_bytes(&b) <= SPILL_FRAME {
            match write(&b) {
                Ok(()) => continue,
                Err(e @ SpillError::Memory(_)) => Some(e),
                Err(e) => return Ok(Err(e)),
            }
        } else {
            None
        };
        if let Some((now, later)) = halves(core, b.data(), &mut empty)? {
            todo.push(later);
            todo.push(now);
        } else if let Some(e) = refused {
            return Ok(Err(e));
        } else if let Err(e) = write(&b) {
            return Ok(Err(e));
        }
    }
    Ok(Ok(()))
}

/// `b` in two parts that merge to what it merges to, in order: its rows
/// halved, or one row's largest collected state halved. `None` when neither can
/// be, or when that state is no larger than what both halves would repeat (the
/// key and the empty states). `empty` keeps the state columns of a group without input.
fn halves(
    core: &AggCore,
    b: &RecordBatch,
    empty: &mut Option<Vec<ArrayRef>>,
) -> Result<Option<(RecordBatch, RecordBatch)>> {
    let rows = b.num_rows();
    if rows > 1 {
        let half = rows / 2;
        return Ok(Some((b.slice(0, half), b.slice(half, rows - half))));
    }
    let aggregates = &core.spec.aggregates;
    if aggregates.iter().any(|a| matches!(a.function, F::Udf(_))) {
        return Ok(None);
    }
    // An aggregate of these keeps lists of one length: the values, and beside
    // each its ordering keys (`listagg`) or its count (`mode`).
    let collects = |f: &F| {
        matches!(
            f,
            F::CollectList
                | F::CollectSet
                | F::ListAgg { .. }
                | F::Mode
                | F::ModeBuilt { .. }
                | F::ModeMin
                | F::ModeMax
        )
    };
    let heaviest = aggregates
        .iter()
        .zip(&core.ranges)
        .filter(|(a, _)| collects(&a.function))
        .filter_map(|(_, r)| {
            let lists = b.columns().get(r.clone())?;
            let len = lists.first()?.as_list_opt::<i32>()?.value(0).len();
            let bytes = lists.iter().map(crate::aggregate::collect::kept_bytes);
            (len > 1).then(|| (bytes.sum::<usize>(), len, r))
        })
        .max_by_key(|&(bytes, ..)| bytes);
    let Some((bytes, len, lists)) = heaviest else {
        return Ok(None);
    };
    let states = match empty {
        Some(states) => states,
        None => empty.insert(empty_states(core)?),
    };
    let keys = b.columns().iter().take(core.keys());
    let mut second: Vec<ArrayRef> = keys.chain(states.iter()).cloned().collect();
    let repeated = Batch::new(batch(&core.state_schema, second.clone(), 1)?);
    if bytes <= SpillWriter::frame_bytes(&repeated) {
        return Ok(None);
    }
    let mut first = b.columns().to_vec();
    let half = len / 2;
    for at in lists.clone() {
        let column = b.column(at);
        let list = column
            .as_list_opt::<i32>()
            .map(|l| l.value(0))
            .filter(|l| l.len() == len)
            .ok_or_else(|| internal(format!("aggregate state column {at} is not its lists")))?;
        let parts = [
            (&mut first, list.slice(0, half)),
            (&mut second, list.slice(half, len - half)),
        ];
        for (cols, values) in parts {
            *cols
                .get_mut(at)
                .ok_or_else(|| internal(format!("aggregate state column {at} missing")))? =
                one_list(column.data_type(), values)?;
        }
    }
    Ok(Some((
        batch(&core.state_schema, first, 1)?,
        batch(&core.state_schema, second, 1)?,
    )))
}

/// The state columns of one group without input.
fn empty_states(core: &AggCore) -> Result<Vec<ArrayRef>> {
    let mut out = Vec::new();
    for a in &core.spec.aggregates {
        let mut acc = core.accumulator(a)?;
        acc.resize(1);
        out.extend(acc.state(&[0])?);
    }
    Ok(out)
}

/// A list column of type `t` with the one row `values`.
fn one_list(t: &DataType, values: ArrayRef) -> Result<ArrayRef> {
    let DataType::List(field) = t else {
        return Err(internal(format!("a collect state of type {t}")));
    };
    let offsets = OffsetBuffer::from_lengths([values.len()]);
    ListArray::try_new(Arc::clone(field), offsets, values, None)
        .map(|l| Arc::new(l) as ArrayRef)
        .map_err(|e| internal(e.to_string()))
}

#[cfg(test)]
mod tests;
