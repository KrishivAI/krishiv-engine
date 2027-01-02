// SPDX-License-Identifier: Apache-2.0
//! The rows a copy-on-write commit only copied, left out of a table's changes.
//!
//! Such a commit removes whole files and adds files that hold most of their rows again. Read as it stands, an update
//! of one row is a change of every row beside it. [`CopiedRows`] cancels the equal rows of the two sides in three
//! passes: [`count`](CopiedRows::count) over the removed rows, [`inserted`](CopiedRows::inserted) over the added ones,
//! and [`retracted`](CopiedRows::retracted) over the removed ones again. What the last two return adds up to the
//! difference of the sides.
//!
//! Only 16-byte hashes of the removed rows are kept, never rows. When their memory is not granted, the hashes from a
//! bound on are forgotten and the bound is halved: rows at or above it are returned from both sides uncancelled. The
//! sum stays right, and only the changes are more. A bound on the hash, and not on a row's place, so that the two
//! passes over the removed rows need not see them in one order.

use std::hash::RandomState;

use arrow_array::{BooleanArray, RecordBatch};
use arrow_row::{RowConverter, SortField};
use arrow_schema::Schema;
use hashbrown::HashMap;
use krishiv_memory::Reservation;
use krishiv_types::batch::{Batch, Weights};
use twox_hash::XxHash3_128;

use crate::error::{Result, internal};

/// The bytes of one slot of the map: its entry, aligned to the hash, and its control byte.
const SLOT: usize = size_of::<(u128, u64)>() + 1;
/// The map's control bytes past its slots, and its alignment.
const MAP_EXTRA: usize = 64;

/// See the module docs.
#[derive(Debug)]
pub struct CopiedRows {
    /// `None` for columns that have no row encoding: then nothing is cancelled.
    converter: Option<RowConverter>,
    /// The removed rows not cancelled yet, by hash: as many as were counted.
    counts: HashMap<u128, u64, RandomState>,
    /// Hashes from here on are not counted. 0 counts none.
    below: u128,
    memory: Reservation,
}

impl CopiedRows {
    /// For rows of `schema`, with the hashes charged to `memory`.
    #[must_use]
    pub fn new(schema: &Schema, memory: Reservation) -> Self {
        let fields = schema.fields().iter();
        let fields = fields.map(|f| SortField::new(f.data_type().clone()));
        let converter = RowConverter::new(fields.collect()).ok();
        Self {
            below: if converter.is_some() { u128::MAX } else { 0 },
            converter,
            counts: HashMap::default(),
            memory,
        }
    }

    /// Counts removed rows: the first pass.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a batch of another schema.
    pub fn count(&mut self, removed: &RecordBatch) -> Result<()> {
        if self.below == 0 {
            return Ok(());
        }
        let hashes = self.hashes(removed)?;
        self.reserve(hashes.len());
        for hash in hashes {
            if hash < self.below {
                *self.counts.entry(hash).or_default() += 1;
            }
        }
        Ok(())
    }

    /// The added rows no counted removed row equals, each an insertion: the second pass.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a batch of another schema.
    pub fn inserted(&mut self, added: RecordBatch) -> Result<Option<Batch>> {
        if self.counts.is_empty() {
            return kept(added, None, 1);
        }
        let mask = self.hashes(&added)?.into_iter().map(|hash| {
            // A copy of a removed row takes one of its count.
            !self.take(hash)
        });
        let mask = mask.collect::<Vec<_>>();
        kept(added, Some(mask), 1)
    }

    /// The removed rows no added row took, each a retraction: the third pass, over the rows of the first.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a batch of another schema.
    pub fn retracted(&mut self, removed: RecordBatch) -> Result<Option<Batch>> {
        if self.below == 0 {
            return kept(removed, None, -1);
        }
        let mask = self.hashes(&removed)?.into_iter().map(|hash| {
            // A row that was counted and is not any more has its copy among the added ones.
            hash >= self.below || self.take(hash)
        });
        let mask = mask.collect::<Vec<_>>();
        kept(removed, Some(mask), -1)
    }

    /// Ends the third pass.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when it did not return every row the first counted: the changes lack retractions.
    pub fn finish(&self) -> Result<()> {
        if self.counts.is_empty() {
            return Ok(());
        }
        Err(internal(format!(
            "{} removed rows were not found again when their files were read a second time",
            self.counts.values().sum::<u64>()
        )))
    }

    /// Takes one row of `hash` from the counts, if they hold one.
    fn take(&mut self, hash: u128) -> bool {
        let Some(count) = self.counts.get_mut(&hash) else {
            return false;
        };
        *count -= 1;
        if *count == 0 {
            self.counts.remove(&hash);
        }
        true
    }

    fn hashes(&self, batch: &RecordBatch) -> Result<Vec<u128>> {
        let Some(converter) = &self.converter else {
            return Ok(Vec::new());
        };
        if batch.num_columns() == 0 {
            return Ok(vec![0; batch.num_rows()]);
        }
        let rows = converter
            .convert_columns(batch.columns())
            .map_err(|e| internal(format!("the rows of a rewritten file: {e}")))?;
        Ok(rows
            .iter()
            .map(|row| XxHash3_128::oneshot(row.as_ref()))
            .collect())
    }

    /// Makes room for `more` hashes, or for those below a lower bound.
    fn reserve(&mut self, more: usize) {
        while self.below > 0 && self.counts.capacity() - self.counts.len() < more {
            let held = self.memory.size();
            let wanted = map_bytes(
                self.counts
                    .len()
                    .saturating_add(more)
                    .max(self.counts.capacity().saturating_add(1)),
            );
            // The old map is held while its entries move to the new one.
            if self.memory.try_grow(wanted).is_ok() {
                self.counts.reserve(more);
                let now = self.counts.allocation_size();
                // Equal when the map kept its size and only cleared removed slots.
                self.memory
                    .shrink(held.saturating_add(wanted).saturating_sub(now));
                return;
            }
            self.below /= 2;
            let below = self.below;
            self.counts.retain(|hash, _| *hash < below);
            if self.counts.is_empty() {
                self.below = 0;
            }
        }
    }
}

/// The bytes of a map that holds `entries`.
fn map_bytes(entries: usize) -> usize {
    // A map is at most seven eighths full, and its slots are a power of two.
    let slots = entries.saturating_mul(8).div_ceil(7).max(4);
    let slots = slots.checked_next_power_of_two().unwrap_or(usize::MAX);
    slots.saturating_mul(SLOT).saturating_add(MAP_EXTRA)
}

/// The rows of `batch` that `mask` keeps, all without one, each with `weight`; `None` when that is no row.
fn kept(batch: RecordBatch, mask: Option<Vec<bool>>, weight: i64) -> Result<Option<Batch>> {
    let batch = Batch::with_weights(batch, Weights::Const(weight))?;
    let batch = match mask {
        Some(mask) if mask.contains(&false) => batch.filter(&BooleanArray::from(mask))?,
        _ => batch,
    };
    Ok((batch.num_rows() > 0).then_some(batch))
}

#[cfg(test)]
mod tests;
