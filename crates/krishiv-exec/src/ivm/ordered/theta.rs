// SPDX-License-Identifier: Apache-2.0
//! `ThetaJoinOp`'s state (0.4 row 5; pure): an inner join without an `=` key, such as a range join, a cross
//! join with a small side, or a scalar subquery read as a join with its one row.
//!
//! Each side keeps all its rows under the empty lookup key. With a [`Band`], one comparison between a column of
//! each side, the rows are in the order of that column, so a changed row reads only the range of the other side
//! it can match, and a row whose column is NULL is not stored: the comparison is never true for it. Without a
//! band (a cross join, `<>`, a condition over expressions) a changed row reads the whole other side: the cost of
//! a refresh is `|ΔL| · |R| + |L| · |ΔR|`, which is only cheap when a side is small.
//!
//! The join condition's other conjuncts are the caller's: [`apply`](ThetaJoin::apply) hands out the joined rows
//! in chunks, and the caller filters a chunk before the next one is made, so memory follows the chunk and not
//! the product.

use krishiv_types::DataType;

use super::{Entry, OrderedBatch, OrderedSet, SortCode, SortColumn, split};
use crate::error::Result;
use crate::ivm::arrangement::JoinedRow;
use crate::ivm::weighted::{LateRetraction, PreparedDelta};
use crate::rows::norm_key::{NormKeyEncoder, is_null_value, prefix_successor as after};

/// The most joined rows [`ThetaJoin::apply`] hands out at once.
pub const CHUNK_ROWS: usize = 8_192;

/// A comparison `left column OP right column`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BandOp {
    /// `<`.
    Lt,
    /// `<=`.
    LtEq,
    /// `>`.
    Gt,
    /// `>=`.
    GtEq,
}

impl BandOp {
    /// The operator with its operands swapped.
    fn flip(self) -> Self {
        match self {
            Self::Lt => Self::Gt,
            Self::LtEq => Self::GtEq,
            Self::Gt => Self::Lt,
            Self::GtEq => Self::LtEq,
        }
    }

    /// The codes `x` with `code OP x`, as `[from, to)`; `to` is `None` for no end.
    fn range(self, code: &[u8]) -> (Vec<u8>, Option<Vec<u8>>) {
        // A stored code is of a value, so it starts with a sentinel that has a successor, and so does the code.
        match self {
            Self::Lt => (after(code).unwrap_or_default(), None),
            Self::LtEq => (code.to_vec(), None),
            Self::Gt => (Vec::new(), Some(code.to_vec())),
            Self::GtEq => (Vec::new(), after(code)),
        }
    }
}

/// The comparison both sides are ordered by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Band {
    /// The type of both columns.
    pub data_type: DataType,
    /// How the left column compares with the right one.
    pub op: BandOp,
}

/// The Δ of both sides, checked against the state.
#[derive(Debug)]
pub struct ThetaDelta {
    left: PreparedDelta,
    right: PreparedDelta,
}

impl ThetaDelta {
    /// Whether neither side has a row left.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.left.is_empty() && self.right.is_empty()
    }

    /// Rows dropped for a NULL in the band's column.
    #[must_use]
    pub fn nulls_dropped(&self) -> u64 {
        let right = self.right.null_keys_dropped();
        self.left.null_keys_dropped().saturating_add(right)
    }

    /// The retracted weight `warn_drop` dropped, of both sides.
    #[must_use]
    pub fn late_retractions_dropped(&self) -> u64 {
        let right = self.right.late_retractions_dropped();
        self.left.late_retractions_dropped().saturating_add(right)
    }
}

/// The two sides of an inner join without an `=` key.
#[derive(Debug)]
pub struct ThetaJoin {
    left: OrderedSet,
    right: OrderedSet,
    band: Option<BandOp>,
}

impl ThetaJoin {
    /// The empty state of operator `operator_id`; `band` is the comparison a probe reads a range of.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a band over a type `norm v1` does not encode.
    pub fn new(operator_id: u32, band: Option<&Band>) -> Result<Self> {
        let side = |base: &str| -> Result<OrderedSet> {
            let column = band.map(|b| SortColumn {
                data_type: b.data_type.clone(),
                descending: false,
                nulls_first: true,
            });
            let code = SortCode::new(column.into_iter().collect())?;
            Ok(OrderedSet::new(
                operator_id,
                base,
                NormKeyEncoder::new(&[])?,
                code,
            ))
        };
        Ok(Self {
            left: side("theta_left")?,
            right: side("theta_right")?,
            band: band.map(|b| b.op),
        })
    }

    /// Consolidates the Δ of each side and checks it against the state. A batch's `key` is empty and its `sort`
    /// is the band's column of that side, or empty without a band.
    ///
    /// # Errors
    /// The errors of a late retraction under `policy`, of a weight overflow and of a too large state key;
    /// `INTERNAL_ERROR` for columns that do not match the state.
    pub fn prepare(
        &self,
        left: &OrderedBatch<'_>,
        right: &OrderedBatch<'_>,
        policy: LateRetraction,
    ) -> Result<ThetaDelta> {
        let side = |set: &OrderedSet, batch: &OrderedBatch<'_>| {
            set.prepare(batch, policy, |row| {
                !batch.sort.iter().any(|c| is_null_value(c.as_ref(), row))
            })
        };
        Ok(ThetaDelta {
            left: side(&self.left, left)?,
            right: side(&self.right, right)?,
        })
    }

    /// Integrates `delta` and hands the change of the join to `sink`, at most [`CHUNK_ROWS`] rows at a time:
    /// `ΔL ⋈ R + (L + ΔL) ⋈ ΔR`, not consolidated. A joined row holds the left row, then the right one.
    ///
    /// After an error the state is part way through the epoch and must be dropped, as a failed refresh does.
    ///
    /// # Errors
    /// Those of `sink`; `KRISHIV_IVM_WEIGHT_OVERFLOW`; `INTERNAL_ERROR` for a corrupt entry.
    pub fn apply(
        &mut self,
        delta: &ThetaDelta,
        mut sink: impl FnMut(&[JoinedRow]) -> Result<()>,
    ) -> Result<()> {
        let mut chunk = Vec::new();
        for (_, rest, weight) in delta.left.rows() {
            let entry = split(rest)?;
            matches(&self.right, self.band, entry, |right, w| {
                let rows = vec![entry.row.to_vec(), right.to_vec()];
                push(
                    &mut chunk,
                    rows,
                    product(&self.right, weight, w)?,
                    &mut sink,
                )
            })?;
        }
        self.left.set.integrate(&delta.left)?;
        for (_, rest, weight) in delta.right.rows() {
            let entry = split(rest)?;
            matches(&self.left, self.band.map(BandOp::flip), entry, |left, w| {
                let rows = vec![left.to_vec(), entry.row.to_vec()];
                push(&mut chunk, rows, product(&self.left, weight, w)?, &mut sink)
            })?;
        }
        self.right.set.integrate(&delta.right)?;
        if !chunk.is_empty() {
            sink(&chunk)?;
        }
        Ok(())
    }

    /// The number of rows stored on the left and on the right (distinct ones).
    #[must_use]
    pub fn stored(&self) -> (usize, usize) {
        let count = |s: &OrderedSet| s.set.entries().count();
        (count(&self.left), count(&self.right))
    }
}

/// Calls `each` with every row of `other`, and its weight, that `band` pairs with `entry`.
fn matches(
    other: &OrderedSet,
    band: Option<BandOp>,
    entry: Entry<'_>,
    mut each: impl FnMut(&[u8], i64) -> Result<()>,
) -> Result<()> {
    let (from, to) = band.map_or((Vec::new(), None), |op| op.range(entry.code));
    for (key, weight) in other.set.range(&from, to.as_deref()) {
        each(split(key)?.row, weight)?;
    }
    Ok(())
}

fn product(probed: &OrderedSet, a: i64, b: i64) -> Result<i64> {
    a.checked_mul(b).ok_or_else(|| probed.set.weight_overflow())
}

fn push(
    chunk: &mut Vec<JoinedRow>,
    rows: Vec<Vec<u8>>,
    weight: i64,
    sink: &mut impl FnMut(&[JoinedRow]) -> Result<()>,
) -> Result<()> {
    chunk.push(JoinedRow { rows, weight });
    if chunk.len() >= CHUNK_ROWS {
        sink(chunk)?;
        chunk.clear();
    }
    Ok(())
}

#[cfg(test)]
mod tests;
