// SPDX-License-Identifier: Apache-2.0
//! `onBadRecord=skip` and `dead_letter` for expressions: the rows a stateless
//! operator's expression fails on are left out and counted, and with
//! `dead_letter` also kept for the query's dead-letter table, instead of
//! failing the query (the decoders' half of the option is in `krishiv-io`).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use krishiv_common::error::{KrishivError, KrishivInvalidFormatOptionValue};
use krishiv_types::bad_record::{BadRecord, BadRecords};
use krishiv_types::batch::Batch;

use crate::context::TaskContext;
use crate::error::Result;

/// Whether `e` is what a row's value raised (a cast, an overflow, a division
/// by zero), and not a failure of the query: out of memory, cancelled, a
/// bug, or something Krishiv has not built. `TryEval` turns the first kind
/// into NULL, [`BadRows`] leaves the row out.
pub(crate) fn is_row_failure(e: &KrishivError) -> bool {
    let class = e.error_class().name();
    !(class.starts_with("KRISHIV_")
        || class.starts_with("INTERNAL_ERROR")
        || class.starts_with("UNABLE_TO_ACQUIRE_MEMORY")
        || class.starts_with("OPERATION_CANCELED"))
}

/// The rows one operator skipped. Give it only to an operator whose
/// expressions are deterministic and read no subquery: a batch with a bad
/// row is evaluated again in pieces, and a failed subquery fails on every
/// row.
///
/// With `onBadRecord=dead_letter` ([`keeping`](Self::keeping)) each such row
/// is also kept, as JSON with its error, for the table the query stores them
/// in.
#[derive(Debug, Default)]
pub(crate) struct BadRows {
    skipped: AtomicU64,
    /// The operator's name, when its bad rows are kept.
    keeps_as: Option<&'static str>,
    /// What the rows were read from, where one scan is below.
    source: Option<String>,
}

/// Where `ctx`'s task keeps its bad records.
///
/// # Errors
/// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` when the query has no table to store
/// them in.
pub(crate) fn dead_letters(ctx: &TaskContext) -> Result<Arc<BadRecords>> {
    let kept = ctx.bad_records().filter(|b| b.keeps());
    kept.cloned().ok_or_else(|| {
        KrishivInvalidFormatOptionValue {
            value: "'dead_letter'".to_owned(),
            option: format!("\"{}\"", krishiv_io::ON_BAD_RECORD),
            format: "\"any\"".to_owned(),
            reason: "only a query that writes to a table can store the bad records; use 'skip' \
                     to leave them out"
                .to_owned(),
        }
        .into()
    })
}

impl BadRows {
    /// The bad rows of the operator `operator`, kept for the dead-letter
    /// table; `source` is what they were read from, where that is known.
    pub(crate) fn keeping(operator: &'static str, source: Option<String>) -> Self {
        Self {
            skipped: AtomicU64::new(0),
            keeps_as: Some(operator),
            source,
        }
    }

    /// Where the operator `ctx` belongs to counts its bad rows, and keeps
    /// them with `dead_letter`; `None` when it only skips them and the query
    /// has no collector.
    ///
    /// # Errors
    /// As [`dead_letters`].
    pub(crate) fn collector(&self, ctx: &TaskContext) -> Result<Option<Arc<BadRecords>>> {
        match self.keeps_as {
            Some(_) => dead_letters(ctx).map(Some),
            None => Ok(ctx.bad_records().cloned()),
        }
    }

    /// The one row of `piece`, which failed with `error`.
    fn record(&self, piece: &Batch, error: &KrishivError) -> Result<BadRecord> {
        // No file is involved: the path only shows in errors a row cannot cause.
        let json = krishiv_io::row_as_json(piece.data()).map_err(|e| e.into_error("a row"))?;
        let mut r = BadRecord::new(json, error);
        r.operator = self.keeps_as.map(str::to_owned);
        r.source.clone_from(&self.source);
        Ok(r)
    }

    /// `run` over `input`, or, where it fails on a row, over the pieces of
    /// `input` without the rows it fails on, in order. The good path is one
    /// call; each bad row costs about `log2(rows)` more. The failing rows are
    /// counted in `kept`, and go there where the operator keeps them.
    ///
    /// # Errors
    /// `run`'s, when no row's value caused it; a bad row that has no JSON form
    /// (a nested column), and more bad rows than `kept` holds.
    pub(crate) fn run<T>(
        &self,
        input: &Batch,
        kept: Option<&BadRecords>,
        run: impl Fn(&Batch) -> Result<T>,
    ) -> Result<Vec<T>> {
        let mut good = Vec::new();
        let mut skipped = 0;
        let mut records = Vec::new();
        // The pieces still to run, the first on top.
        let mut todo = vec![input.clone()];
        while let Some(piece) = todo.pop() {
            match run(&piece) {
                Ok(out) => good.push(out),
                Err(e) if !is_row_failure(&e) => return Err(e),
                Err(e) if piece.num_rows() <= 1 => {
                    skipped += 1;
                    if kept.is_some() && self.keeps_as.is_some() {
                        records.push(self.record(&piece, &e)?);
                    }
                }
                Err(_) => {
                    let half = piece.num_rows() / 2;
                    todo.push(piece.slice(half, piece.num_rows() - half)?);
                    todo.push(piece.slice(0, half)?);
                }
            }
        }
        // Kept and counted once the whole batch is through: a batch that
        // fails the query skipped nothing.
        if let Some(kept) = kept {
            kept.extend(records)?;
            kept.count(skipped);
        }
        self.skipped.fetch_add(skipped, Ordering::Relaxed);
        Ok(good)
    }

    /// As [`run`](Self::run) for a `run` that gives batches: their rows in
    /// one batch with `input`'s split, `None` when every row was bad.
    ///
    /// # Errors
    /// As [`run`](Self::run).
    pub(crate) fn run_batch(
        &self,
        input: &Batch,
        kept: Option<&BadRecords>,
        run: impl Fn(&Batch) -> Result<Batch>,
    ) -> Result<Option<Batch>> {
        let mut good = self.run(input, kept, run)?;
        let schema = match good.as_slice() {
            [] | [_] => return Ok(good.pop()),
            [first, ..] => first.data().schema(),
        };
        Ok(Some(
            Batch::concat(&schema, &good)?.with_split(input.split()),
        ))
    }

    /// The operator's `bad_records` metric; nothing when no row was skipped.
    pub(crate) fn metrics(&self) -> crate::metrics::ExtraMetrics {
        match self.skipped.load(Ordering::Relaxed) {
            0 => crate::metrics::ExtraMetrics::new(),
            n => crate::metrics::counts([("bad_records", n)]),
        }
    }
}

#[cfg(all(test, not(loom)))]
mod tests;
