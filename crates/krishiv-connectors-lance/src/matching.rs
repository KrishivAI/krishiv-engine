// SPDX-License-Identifier: Apache-2.0
//! Reads a filter's columns first, to find the rows of a fragment worth reading whole.
//!
//! Lance files hold no minimum and maximum values, so nothing can be skipped before some column is
//! read. What this saves is the other columns, wide ones above all (embeddings, blobs, text).

use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};

use arrow_array_59::cast::AsArray;
use arrow_array_59::types::UInt64Type;
use arrow_schema_59::DataType;
use futures::StreamExt;
use krishiv_arrow_bridge::record_batch_59_to_60;
use krishiv_common::error::KrishivError;
use krishiv_exec::PushedFilter;
use krishiv_io::parquet::RowMatcher;
use krishiv_io::{PushdownExpr, ScanShare};
use lance_core::ROW_ADDR;
use lance_core::datatypes::{Field, Schema as LanceSchema};
use lance_table_runtime::fragment::{FileFragment, FragReadConfig};

use crate::error::{from_lance, internal};
use crate::scan::ReadSchemas;

/// Bytes read to get at one value: about one of Lance's compressed chunks.
const CHUNK: f64 = 8192.0;

/// Bytes assumed for a value whose size the schema does not tell.
const UNKNOWN_WIDTH: f64 = 64.0;

/// The part of a unit's bytes the filter's columns may be when nothing is known yet of how many
/// rows match: reading them for nothing then costs at most this much more.
const PROBE: f64 = 0.25;

/// A filter whose columns are read before the others.
pub(crate) struct FilterFirst {
    matcher: RowMatcher,
    /// The table's name, for errors.
    table: String,
    /// The filter's columns.
    schemas: ReadSchemas,
    /// Estimated bytes a row, of the filter's columns.
    filter_width: f64,
    /// Estimated bytes a row, of each stored column the scan reads.
    widths: Vec<f64>,
    /// Rows the filter was evaluated on, and those it kept.
    seen: AtomicU64,
    kept: AtomicU64,
}

impl FilterFirst {
    /// `None` when `filters` cannot be evaluated here, or their columns are most of what
    /// `scanned` reads.
    pub(crate) fn new(
        filters: &[PushedFilter],
        stored: &LanceSchema,
        scanned: &LanceSchema,
        table: &str,
    ) -> Result<Option<Self>, KrishivError> {
        let Some(matcher) = pushed(filters).as_ref().and_then(RowMatcher::new) else {
            return Ok(None);
        };
        let schemas = ReadSchemas::new(stored, Some(matcher.columns()), table)?;
        if schemas.blobs || schemas.read.fields.len() != matcher.columns().len() {
            return Ok(None);
        }
        let filter_width = widths(&schemas.read).iter().sum();
        let first = Self {
            matcher,
            table: table.to_owned(),
            schemas,
            filter_width,
            widths: widths(scanned),
            seen: AtomicU64::new(0),
            kept: AtomicU64::new(0),
        };
        Ok(first.pays_to_look(None).then_some(first))
    }

    /// Whether to read the filter's columns first in the next unit, going by the units before it.
    pub(crate) fn worthwhile(&self) -> bool {
        let seen = self.seen.load(Ordering::Relaxed);
        let kept = self.kept.load(Ordering::Relaxed);
        self.pays_to_look((seen > 0).then(|| fraction(kept, seen)))
    }

    fn pays_to_look(&self, kept: Option<f64>) -> bool {
        let whole: f64 = self.widths.iter().sum();
        match kept {
            None => self.filter_width <= whole * PROBE,
            Some(kept) => self.filter_width + self.sparse(kept) < whole,
        }
    }

    /// Estimated bytes a row of the unit, when only the fraction `kept` of its rows is read.
    fn sparse(&self, kept: f64) -> f64 {
        self.widths.iter().map(|w| w.min(kept * w.max(CHUNK))).sum()
    }

    /// The rows of `rows` that may match, as ranges of positions in the fragment, or `None` when
    /// so many do that all of `rows` is better read in one piece. Deleted rows are never among
    /// them. `ahead` bytes of `share` stay held for the read-ahead.
    pub(crate) async fn rows(
        &self,
        fragment: &FileFragment,
        rows: &Range<u64>,
        config: FragReadConfig,
        batch_size: u32,
        share: &mut ScanShare,
        ahead: usize,
    ) -> Result<Option<Vec<Range<u64>>>, KrishivError> {
        let lance = |e: lance_core::Error| from_lance(&e, &self.table);
        let reader = fragment
            .open(&self.schemas.read, config.with_row_address(true))
            .await
            .map_err(lance)?;
        let mut batches = reader
            .read_ranges([rows.clone()].into(), batch_size)
            .await
            .map_err(lance)?;
        let mut found = Vec::new();
        let (mut seen, mut kept) = (0_u64, 0_u64);
        while let Some(batch) = batches.next().await {
            let mut batch = batch.await.map_err(lance)?;
            let held = ahead.saturating_add(batch.get_array_memory_size());
            share.resize(held).await?;
            let at = batch
                .schema()
                .index_of(ROW_ADDR)
                .map_err(|_| internal("Lance returned no row addresses"))?;
            let addresses = batch.remove_column(at);
            let addresses = addresses
                .as_primitive_opt::<UInt64Type>()
                .ok_or_else(|| internal("Lance's row addresses are not 64-bit integers"))?;
            let converted = self.schemas.conversion_bound(&batch);
            share.resize(held.saturating_add(converted)).await?;
            let batch = self.schemas.engine_batch(&record_batch_59_to_60(&batch)?)?;
            let matching = self.matcher.matching(&batch);
            seen += batch.num_rows() as u64;
            kept += matching.count_set_bits() as u64;
            for row in matching.set_indices() {
                // The low half of an address is the position in the fragment.
                add(&mut found, addresses.value(row) & u64::from(u32::MAX));
            }
        }
        self.seen.fetch_add(seen, Ordering::Relaxed);
        self.kept.fetch_add(kept, Ordering::Relaxed);
        let total = rows.end.saturating_sub(rows.start);
        let whole: f64 = self.widths.iter().sum();
        Ok((self.sparse(fraction(kept, total)) < whole).then_some(found))
    }
}

/// Adds `position`, which is past every range in `found`.
fn add(found: &mut Vec<Range<u64>>, position: u64) {
    match found.last_mut() {
        Some(last) if last.end == position => last.end += 1,
        _ => found.push(position..position + 1),
    }
}

/// What rows may be dropped by: a conjunct written after one that may raise drops none, because the
/// one before it must see them.
fn pushed(filters: &[PushedFilter]) -> Option<PushdownExpr> {
    let level = PushedFilter::row_level(filters);
    let all = || PushdownExpr::And(filters.iter().filter_map(|f| f.expr.clone()).collect());
    level.predicate(Some(&all())).cloned()
}

#[expect(clippy::cast_precision_loss, reason = "an estimate")]
fn fraction(part: u64, whole: u64) -> f64 {
    part as f64 / whole.max(1) as f64
}

/// Estimated bytes a row, of each stored column (a struct's fields are stored apart).
fn widths(schema: &LanceSchema) -> Vec<f64> {
    fn walk(field: &Field, out: &mut Vec<f64>) {
        if matches!(field.data_type(), DataType::Struct(_)) && !field.children.is_empty() {
            field.children.iter().for_each(|child| walk(child, out));
        } else {
            out.push(width(&field.data_type()));
        }
    }
    let mut out = Vec::new();
    schema.fields.iter().for_each(|field| walk(field, &mut out));
    out
}

fn width(data_type: &DataType) -> f64 {
    match data_type {
        DataType::Boolean => 0.125,
        DataType::FixedSizeBinary(n) => f64::from(*n),
        DataType::FixedSizeList(item, n) => f64::from(*n) * width(item.data_type()),
        other => other
            .primitive_width()
            .and_then(|bytes| u32::try_from(bytes).ok())
            .map_or(UNKNOWN_WIDTH, f64::from),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn neighbouring_positions_are_one_range() {
        let mut found = Vec::new();
        for position in [3, 4, 5, 9, 11, 12] {
            add(&mut found, position);
        }
        assert_eq!(found, [3..6, 9..10, 11..13]);
    }
}
