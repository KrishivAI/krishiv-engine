// SPDX-License-Identifier: Apache-2.0
//! The columns an operand of a short circuit reads. Such an operand runs over
//! a copy of the rows left open ([`super::eval_where`]); knowing its columns,
//! only those are copied.

use std::sync::Arc;

use arrow_array::{Array as _, BooleanArray, RecordBatch, RecordBatchOptions};
use arrow_buffer::BooleanBuffer;
use arrow_schema::DataType as ArrowType;
use krishiv_plan::Expr;

use super::{Input, PhysExpr, Value};
use crate::error::Result;
use crate::planner::build::{internal, util::columns_read};

/// An operand with the input columns it reads.
#[derive(Debug)]
struct Operand {
    inner: Arc<dyn PhysExpr>,
    /// By input column index.
    reads: Arc<[bool]>,
}

/// `compiled`, the form of `e` over `input`, with the columns it reads. It is
/// returned as it is when it reads every column, is constant, or its reads
/// cannot be told (a subquery). `compiled` must run over a batch with the
/// layout of `input`: never pass the arguments of a split operator, which see
/// the two columns of its operands' values.
pub(super) fn operand(
    e: &Expr,
    input: Input<'_>,
    compiled: Arc<dyn PhysExpr>,
) -> Arc<dyn PhysExpr> {
    if compiled.is_constant() {
        return compiled;
    }
    let Some(ids) = columns_read([e]) else {
        return compiled;
    };
    let reads: Arc<[bool]> = input.layout.iter().map(|id| ids.contains(id)).collect();
    if reads.iter().all(|read| *read) {
        return compiled;
    }
    Arc::new(Operand {
        inner: compiled,
        reads,
    })
}

impl PhysExpr for Operand {
    fn data_type(&self) -> &ArrowType {
        self.inner.data_type()
    }

    fn nullable(&self) -> bool {
        self.inner.nullable()
    }

    fn eval(&self, batch: &RecordBatch, partition: u32) -> Result<Value> {
        self.inner.eval(batch, partition)
    }

    fn columns_read(&self) -> Option<&[bool]> {
        Some(&self.reads)
    }
}

/// The rows of `batch` set in `mask`. With `reads`, only those columns are
/// copied: every other one is a slice of the input's, of the right length and
/// type but with other rows' values, which nothing reads.
pub(super) fn selected_rows(
    batch: &RecordBatch,
    mask: &BooleanBuffer,
    reads: Option<&[bool]>,
) -> Result<RecordBatch> {
    let keep = BooleanArray::new(mask.clone(), None);
    let failed = |e: arrow_schema::ArrowError| internal(&e.to_string());
    let Some(reads) = reads.filter(|r| r.len() == batch.num_columns()) else {
        return arrow_select::filter::filter_record_batch(batch, &keep).map_err(failed);
    };
    let rows = mask.count_set_bits();
    let read = reads.iter().filter(|r| **r).count();
    // As `filter_record_batch`: working out the selection first pays only when
    // more than one column is copied; with none there is nothing to build.
    let predicate = (read > 0).then(|| {
        let builder = arrow_select::filter::FilterBuilder::new(&keep);
        if read > 1 {
            builder.optimize().build()
        } else {
            builder.build()
        }
    });
    let columns = batch
        .columns()
        .iter()
        .zip(reads)
        .map(|(column, read)| match &predicate {
            Some(predicate) if *read => predicate.filter(column.as_ref()),
            _ => Ok(column.slice(0, rows)),
        })
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(failed)?;
    RecordBatch::try_new_with_options(
        batch.schema(),
        columns,
        &RecordBatchOptions::new().with_row_count(Some(rows)),
    )
    .map_err(failed)
}

#[cfg(test)]
mod tests;
