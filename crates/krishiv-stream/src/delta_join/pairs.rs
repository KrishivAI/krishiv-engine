// SPDX-License-Identifier: Apache-2.0
//! A delta join of two inputs without a key: every row of one input is a candidate for every row of the other.
//!
//! The pairs of an epoch's change can be far more than those the condition keeps, so they are made and filtered a
//! chunk at a time and only the kept ones stay in memory. Each pair with a changed row is visited once, with its
//! weight after the epoch less the one before, so the condition never sees a pair that neither snapshot has.

use std::collections::BTreeMap;

use arrow_array::{ArrayRef, Int64Array, UInt32Array};
use arrow_schema::Fields;
use krishiv_exec::Result;
use krishiv_exec::ivm::arrangement::Arrangement;
use krishiv_exec::ivm::weighted::PreparedDelta;
use krishiv_exec::rows::row_value::{RowValueError, decode_rows};
use krishiv_memory::Reservation;

use super::{COLUMN_BYTES, Joined, StreamDeltaJoin, build_bytes, counted_batch};
use crate::ivm_state::{arrow_error, internal, resize};
use crate::task::yield_once;

/// The most pairs of one chunk.
const CHUNK_ROWS: usize = 8192;

/// The bytes of stored rows after which a chunk ends before it has [`CHUNK_ROWS`] pairs.
const CHUNK_BYTES: usize = 4 << 20;

/// What a row takes besides its columns: its two weights, its length and its place.
const SIDE_ROW_BYTES: usize = 64;

/// One input's rows before and after the epoch, the changed ones first.
struct Side {
    columns: Vec<ArrayRef>,
    /// Each row's weight before and after the epoch.
    weights: Vec<(i64, i64)>,
    /// Each row's encoded length.
    sizes: Vec<usize>,
    changed: usize,
}

/// The rows of one input, encoded, as [`Side`] orders them.
struct Encoded<'a> {
    rows: Vec<&'a [u8]>,
    weights: Vec<(i64, i64)>,
    changed: usize,
}

impl<'a> Encoded<'a> {
    fn new(arrangement: &'a Arrangement, delta: &'a PreparedDelta) -> Result<Self> {
        // Without a key a row's encoding is its whole state key.
        let changes: BTreeMap<&[u8], i64> = delta.rows().map(|(_, row, w)| (row, w)).collect();
        let mut rows = Vec::with_capacity(changes.len());
        let mut weights = Vec::with_capacity(changes.len());
        for (row, change) in &changes {
            let before = arrangement.weight(row);
            let after = before
                .checked_add(*change)
                .ok_or_else(|| arrangement.weight_overflow())?;
            rows.push(*row);
            weights.push((before, after));
        }
        for (row, weight) in arrangement.entries() {
            if !changes.contains_key(row) {
                rows.push(row);
                weights.push((weight, weight));
            }
        }
        Ok(Self {
            rows,
            weights,
            changed: changes.len(),
        })
    }

    /// What [`Side`] takes: the encoded rows are an upper bound of their values' bytes.
    fn bytes(&self, width: usize) -> usize {
        let values: usize = self.rows.iter().map(|row| row.len()).sum();
        values + self.rows.len() * (SIDE_ROW_BYTES + width * COLUMN_BYTES)
    }

    fn decode(self, arrangement: &Arrangement, fields: &Fields, raw: u16) -> Result<Side> {
        let columns = decode_rows(fields, &self.rows).map_err(|e| match e {
            RowValueError::Unsupported(_) => {
                internal(format!("the rows of {}: {e}", arrangement.state_name()))
            }
            e => e.into_state_corrupt(arrangement.operator_id(), arrangement.state_name(), raw),
        })?;
        Ok(Side {
            columns,
            sizes: self.rows.iter().map(|row| row.len()).collect(),
            weights: self.weights,
            changed: self.changed,
        })
    }
}

/// The pairs of a chunk, by their rows' places in the two sides.
#[derive(Default)]
struct Chunk {
    left: Vec<u32>,
    right: Vec<u32>,
    weights: Vec<i64>,
    bytes: usize,
}

impl StreamDeltaJoin {
    /// Adds the change of a join without a key to `joined`, filtered by the condition. `arrangements` are as they were
    /// before the epoch, and `kept` is what stays charged, which grows by what `joined` does. Returns the bytes that
    /// are missing when the pool refuses them.
    pub(crate) async fn pairs(
        &self,
        memory: &mut Reservation,
        arrangements: &[Arrangement],
        deltas: &[PreparedDelta],
        raw: u16,
        joined: &mut Joined,
        kept: &mut usize,
    ) -> Result<Option<usize>> {
        let ([left, right], [left_delta, right_delta], [left_fields, right_fields]) =
            (arrangements, deltas, &self.fields[..])
        else {
            return Err(internal("a join without a key has two inputs"));
        };
        let loaded = memory.size();
        let encoded = (
            Encoded::new(left, left_delta)?,
            Encoded::new(right, right_delta)?,
        );
        let sides = encoded.0.bytes(left_fields.len()) + encoded.1.bytes(right_fields.len());
        if memory.try_grow(sides).is_err() {
            return Ok(Some(sides));
        }
        let held = loaded + sides;
        let left_side = encoded.0.decode(left, left_fields, raw)?;
        let right_side = encoded.1.decode(right, right_fields, raw)?;

        let before = joined.bytes;
        let mut chunk = Chunk::default();
        for (l, (&(l_before, l_after), l_size)) in
            (0_u32..).zip(left_side.weights.iter().zip(&left_side.sizes))
        {
            // An unchanged row meets only the changed rows of the other side.
            let partners = if (l as usize) < left_side.changed {
                right_side.weights.len()
            } else {
                right_side.changed
            };
            let others = right_side.weights.iter().zip(&right_side.sizes);
            for (r, (&(r_before, r_after), r_size)) in (0_u32..).zip(others.take(partners)) {
                let weight = i128::from(l_after) * i128::from(r_after)
                    - i128::from(l_before) * i128::from(r_before);
                if weight == 0 {
                    continue;
                }
                chunk.left.push(l);
                chunk.right.push(r);
                chunk
                    .weights
                    .push(i64::try_from(weight).map_err(|_| left.weight_overflow())?);
                chunk.bytes += l_size + r_size;
                if chunk.weights.len() >= CHUNK_ROWS || chunk.bytes >= CHUNK_BYTES {
                    let full = std::mem::take(&mut chunk);
                    let grown = joined.bytes - before;
                    if let Some(missing) = self.keep(
                        memory,
                        full,
                        (&left_side, &right_side),
                        held + grown,
                        joined,
                    )? {
                        return Ok(Some(missing));
                    }
                    // A large product takes a while: the other tasks run and a cancelled refresh stops here.
                    yield_once().await;
                }
            }
        }
        let grown = joined.bytes - before;
        let refused = self.keep(
            memory,
            chunk,
            (&left_side, &right_side),
            held + grown,
            joined,
        )?;
        *kept += joined.bytes - before;
        Ok(refused)
    }

    /// Adds the pairs of `chunk` that the condition keeps to `joined`; `held` is charged before and what they take
    /// after.
    fn keep(
        &self,
        memory: &mut Reservation,
        chunk: Chunk,
        (left, right): (&Side, &Side),
        held: usize,
        joined: &mut Joined,
    ) -> Result<Option<usize>> {
        let rows = chunk.weights.len();
        if rows == 0 {
            return Ok(None);
        }
        let width = self.spec.schema.fields().len();
        let build = build_bytes(rows, chunk.bytes, width);
        if memory.try_grow(build).is_err() {
            return Ok(Some(build));
        }
        let mut columns = Vec::with_capacity(width);
        for (side, at) in [(left, chunk.left), (right, chunk.right)] {
            let at = UInt32Array::from(at);
            for column in &side.columns {
                let taken = arrow_select::take::take(column.as_ref(), &at, None);
                columns.push(taken.map_err(|e| arrow_error(&e))?);
            }
        }
        let batch = counted_batch(&self.spec.schema, columns, rows)?;
        let (batch, weights) = self.matching(batch, Int64Array::from(chunk.weights))?;
        let before = joined.bytes;
        if batch.num_rows() > 0 {
            joined.push(batch, weights.values());
        }
        Ok(resize(memory, held + joined.bytes - before))
    }
}
