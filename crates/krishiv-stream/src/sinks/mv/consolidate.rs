// SPDX-License-Identifier: Apache-2.0
//! Adds up the weights of equal rows across the batches of a commit.
//!
//! Tasks and epochs stage their changes apart: a row one of them took away and another added
//! again must not reach the table, which would look for a row to delete that it may not hold.
//! Rows are equal when their stored values are (floats by bit pattern), as in
//! [`KeyEncoder`](krishiv_exec::mv_table::KeyEncoder).

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use arrow_array::{Int64Array, UInt32Array};
use arrow_row::{Row, RowConverter, Rows, SortField};
use arrow_select::take::take_record_batch;
use krishiv_common::error::KrishivError;
use krishiv_exec::Result;
use krishiv_memory::Reservation;
use krishiv_types::batch::{Batch, Weights};

use super::internal;
use super::staged::memory;

/// What the table of distinct rows takes per row: the row's reference, its number, its first
/// place and its weight, at a load factor of one half.
const PER_ROW: usize = 96;

/// `batches` (of one schema, paid for by `held`) with one row per distinct value, in the order
/// first seen, and no weight of 0. Afterwards `held` pays for at least the rows returned.
pub(super) async fn consolidate(batches: Vec<Batch>, held: &mut Reservation) -> Result<Vec<Batch>> {
    let Some(first) = batches.first() else {
        return Ok(batches);
    };
    let input: usize = batches.iter().map(memory).fold(0, usize::saturating_add);
    let rows: usize = batches.iter().map(Batch::num_rows).sum();
    let mut scratch = held.split(0);
    let fields = first
        .schema()
        .fields()
        .iter()
        .map(|f| SortField::new(f.data_type().clone()))
        .collect();
    let converter = RowConverter::new(fields).map_err(encoding)?;
    let table = rows.saturating_mul(PER_ROW);
    grow(&mut scratch, table).await?;
    let mut encoded = Vec::with_capacity(batches.len());
    for batch in &batches {
        grow(&mut scratch, memory(batch)).await?;
        let keys = converter
            .convert_columns(batch.data().columns())
            .map_err(encoding)?;
        if keys.num_rows() != batch.num_rows() {
            return Err(internal("a view without columns has no rows".to_owned()));
        }
        encoded.push(keys);
        let used: usize = encoded.iter().map(Rows::size).sum();
        let used = used.saturating_add(table);
        if used > scratch.size() {
            let more = used - scratch.size();
            grow(&mut scratch, more).await?;
        } else {
            scratch.shrink(scratch.size() - used);
        }
    }
    let sums = sum(&batches, &encoded)?;
    drop(encoded);
    scratch.shrink(scratch.size());
    // The rows that stay, before the ones read go.
    grow(&mut scratch, input).await?;
    let mut out = Vec::with_capacity(batches.len());
    for (batch, sums) in batches.iter().zip(sums) {
        let kept = sums.iter().zip(0_u32..).filter(|(w, _)| **w != 0);
        let (weights, places): (Vec<i64>, Vec<u32>) = kept.map(|(w, i)| (*w, i)).unzip();
        if places.is_empty() {
            continue;
        }
        let data = take_record_batch(batch.data(), &UInt32Array::from(places)).map_err(encoding)?;
        out.push(Batch::with_weights(
            data,
            Weights::Column(Int64Array::from(weights)),
        )?);
    }
    drop(batches);
    Ok(out)
}

/// Per batch and row, the weight of all rows equal to it at the first of them, and 0 at the rest.
fn sum(batches: &[Batch], encoded: &[Rows]) -> Result<Vec<Vec<i64>>> {
    let mut sums: Vec<Vec<i64>> = Vec::with_capacity(batches.len());
    let mut first: HashMap<Row<'_>, (usize, usize)> =
        HashMap::with_capacity(batches.iter().map(Batch::num_rows).sum());
    for (b, (batch, keys)) in batches.iter().zip(encoded).enumerate() {
        sums.push(vec![0; batch.num_rows()]);
        for (r, key) in keys.iter().enumerate() {
            let weight = match batch.weights() {
                Weights::Const(w) => *w,
                Weights::Column(c) => c.values().get(r).copied().unwrap_or(0),
            };
            let (b, r) = match first.entry(key) {
                Entry::Occupied(at) => *at.get(),
                Entry::Vacant(free) => *free.insert((b, r)),
            };
            if let Some(total) = sums.get_mut(b).and_then(|s| s.get_mut(r)) {
                *total = total
                    .checked_add(weight)
                    .ok_or_else(|| internal("the weight of a view's row is past i64".to_owned()))?;
            }
        }
    }
    Ok(sums)
}

async fn grow(held: &mut Reservation, bytes: usize) -> Result<()> {
    held.grow(bytes).await.map_err(KrishivError::from)
}

#[expect(clippy::needless_pass_by_value, reason = "for `map_err`")]
fn encoding(e: arrow_schema::ArrowError) -> KrishivError {
    internal(format!("cannot match the rows of a view's change: {e}"))
}
