// SPDX-License-Identifier: Apache-2.0
//! The ordered states of incremental views (0.4 rows 4 and 5; pure: no state backend, no epochs):
//! [`TopN`] (`TopNOp`, an `ORDER BY` under a `LIMIT` or `OFFSET`), [`AsOf`] (`AsOfJoinOp`) and [`ThetaJoin`]
//! (`ThetaJoinOp`, an inner or cross join with no equality).
//!
//! All keep rows under one key layout, so one lookup key's rows are one range in sort order:
//!
//! ```text
//! norm(key) ‖ sort code ‖ tie code ‖ RowValue(row) ‖ length of the tie code ‖ length of the sort code   →  weight
//! ```
//!
//! The **sort code** ([`SortCode`]) is `norm v1` per sort column, whose byte order is the ascending order of the
//! values (Spark's: `-0.0` equals `0.0`, NaN is the greatest, a string by its collation key), with two changes: a
//! descending column's value bytes are inverted, and the NULL sentinel is `0x00` for `NULLS FIRST` and `0x02` for
//! `NULLS LAST`. It is prefix-free, as `norm v1` is, so comparing concatenated codes compares column by column.
//! The **tie code**, empty but for the right rows of an as-of join, orders the rows of one sort code the same way, and
//! rows of one tie code are in the order of their `RowValue` bytes. Both lengths are u32, big-endian.
//!
//! **Ties (G3).** A `LIMIT` that cuts through rows its `ORDER BY` ties may keep any of them. The incremental and
//! the full refresh must keep the same ones, so the plan is made total first: the remaining output columns follow
//! as the last sort keys (`krishiv_optimizer::ivm::total_order`), in both paths. The `RowValue` bytes then only
//! separate rows equal in every sort key, such as `0.0` and `-0.0`. The right rows an as-of join ties get their order
//! from the same rewrite, as the tie code.

mod asof;
mod code;
mod theta;
mod topn;

pub use asof::{AsOf, AsOfDelta, AsOfOptions, Candidate, JoinedMatch};
pub use code::{SortCode, SortColumn};
pub use theta::{Band, BandOp, CHUNK_ROWS, ThetaDelta, ThetaJoin};
pub use topn::{RowRange, TopN};

use arrow_array::ArrayRef;

use super::weighted::{LateRetraction, PreparedDelta, WeightedSet};
use crate::error::{Result, internal};
use crate::rows::norm_key::{NormKeyEncoder, state_name};
use crate::rows::row_value::encode_row;

/// Bytes of one code's length at the end of an entry.
const CODE_LEN: usize = 4;

/// One stored row, without its lookup key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Entry<'a> {
    code: &'a [u8],
    row: &'a [u8],
}

/// Splits what follows `norm(key)` in a state key into the sort code and the row, leaving out the tie code.
fn split(rest: &[u8]) -> Result<Entry<'_>> {
    let corrupt = || internal("an ordered state's key is shorter than its layout".to_owned());
    let length = |rest: &mut &[u8]| {
        let (body, len) = rest.split_last_chunk::<CODE_LEN>()?;
        *rest = body;
        usize::try_from(u32::from_be_bytes(*len)).ok()
    };
    let mut body = rest;
    let code = length(&mut body).ok_or_else(corrupt)?;
    let ties = length(&mut body).ok_or_else(corrupt)?;
    let (code, body) = body.split_at_checked(code).ok_or_else(corrupt)?;
    let row = body.get(ties..).ok_or_else(corrupt)?;
    Ok(Entry { code, row })
}

/// Rows stored by lookup key and sort code.
#[derive(Debug)]
struct OrderedSet {
    key: NormKeyEncoder,
    code: SortCode,
    /// The order of the rows of one code; no column for none.
    ties: SortCode,
    set: WeightedSet,
}

/// The columns of a Δ batch as an ordered state reads them.
#[derive(Debug, Clone, Copy)]
pub struct OrderedBatch<'a> {
    /// The lookup key's columns: the partition of a top-N, the `=` keys of an as-of join.
    pub key: &'a [ArrayRef],
    /// The sort columns, one per [`SortColumn`]; those that order tied rows come last.
    pub sort: &'a [ArrayRef],
    /// Every column of the row.
    pub columns: &'a [ArrayRef],
    /// One weight per row.
    pub weights: &'a [i64],
}

impl OrderedSet {
    fn new(operator_id: u32, base: &str, key: NormKeyEncoder, code: SortCode) -> Result<Self> {
        Ok(Self::with_ties(
            operator_id,
            base,
            key,
            code,
            SortCode::new(Vec::new())?,
        ))
    }

    fn with_ties(
        operator_id: u32,
        base: &str,
        key: NormKeyEncoder,
        code: SortCode,
        ties: SortCode,
    ) -> Self {
        let collated = key.collated() || code.collated() || ties.collated();
        let name = state_name(base, collated);
        Self {
            key,
            code,
            ties,
            set: WeightedSet::new(operator_id, name),
        }
    }

    /// Consolidates `batch` and checks it against the stored rows; `keep` says from a row's index whether it
    /// is stored at all.
    fn prepare(
        &self,
        batch: &OrderedBatch<'_>,
        policy: LateRetraction,
        keep: impl Fn(usize) -> bool,
    ) -> Result<PreparedDelta> {
        let num_rows = batch.weights.len();
        let lengths = batch.key.iter().chain(batch.sort).chain(batch.columns);
        if batch.key.len() != self.key.types().len()
            || batch.sort.len() != self.code.len() + self.ties.len()
            || lengths.into_iter().any(|c| c.len() != num_rows)
        {
            return Err(internal(format!(
                "ordered state {}: {} key and {} sort columns, or rows of other lengths than {num_rows} weights",
                self.set.state_name(),
                batch.key.len(),
                batch.sort.len()
            )));
        }
        let norm = self.key.encode(batch.key, num_rows)?;
        let (sort, ties) = batch.sort.split_at(self.code.len());
        let codes = self.code.encode(sort, num_rows)?;
        let ties = self.ties.encode(ties, num_rows)?;
        let length = |code: &[u8]| u32::try_from(code.len()).map_err(|e| internal(e.to_string()));
        let mut delta = PreparedDelta::default();
        for (row, (((key, code), tie), &weight)) in norm
            .into_iter()
            .zip(codes)
            .zip(ties)
            .zip(batch.weights)
            .enumerate()
        {
            if weight == 0 {
                continue;
            }
            if !keep(row) {
                delta.null_keys_dropped = delta.null_keys_dropped.saturating_add(1);
                continue;
            }
            let (code_len, tie_len) = (length(&code)?, length(&tie)?);
            let mut rest = code;
            rest.extend_from_slice(&tie);
            encode_row(batch.columns, row, &mut rest).map_err(|e| internal(e.to_string()))?;
            rest.extend_from_slice(&tie_len.to_be_bytes());
            rest.extend_from_slice(&code_len.to_be_bytes());
            self.set.add_encoded(&mut delta, key, &rest, weight)?;
        }
        self.set.check(&mut delta, policy)?;
        Ok(delta)
    }
}

#[cfg(test)]
mod tests;
