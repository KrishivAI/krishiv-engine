// SPDX-License-Identifier: Apache-2.0

//! Krishiv: the bytes a stripe's decoders allocate, counted before they allocate them.
//!
//! Lengths in an ORC file (of lists, maps, strings and dictionaries) are file input: a few
//! kilobytes of RLE can say a row holds 2^31 values. Every column decoder charges a
//! stripe-wide [`BatchBytes`] before it allocates a batch's values, so a batch past
//! [`MAX_BATCH_BYTES`] is an error before its memory is taken, and the stripe decoder picks the
//! next batch's rows from the bytes per row it measured ([`next_rows`]), so a file of large rows
//! is read in smaller batches. Review of b59ea8cc3, finding 2.

use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_buffer::NullBuffer;
use arrow_schema::DataType as ArrowDataType;

use super::ArrayBatchDecoder;
use crate::orc::error::{BatchTooLargeSnafu, Result};
use arrow_array::ArrayRef;

/// The most one batch of a stripe may allocate, every column and level together, plus what the
/// stripe holds for its life (dictionaries).
pub(crate) const MAX_BATCH_BYTES: usize = 256 << 20;

/// The bytes a batch aims at: the stripe decoder picks a batch's rows so the bytes per row it
/// measured stay under this.
pub(crate) const TARGET_BATCH_BYTES: usize = 32 << 20;

/// What a stripe's decoders hold: `held` for the stripe's life (dictionaries), `batch` for the
/// batch being decoded. Shared by the stripe's decoders; one stripe is decoded on one thread at
/// a time, so relaxed atomics only make it `Sync`.
#[derive(Debug)]
pub(crate) struct BatchBytes {
    held: AtomicUsize,
    batch: AtomicUsize,
    /// The bytes a row is expected to take in the dictionary-encoded columns, before any batch
    /// was measured: the average entry of each dictionary, added up.
    entries: AtomicUsize,
    /// [`MAX_BATCH_BYTES`]; tests lower it to read small files as large ones.
    limit: AtomicUsize,
}

impl Default for BatchBytes {
    fn default() -> Self {
        Self {
            held: AtomicUsize::new(0),
            batch: AtomicUsize::new(0),
            entries: AtomicUsize::new(0),
            limit: AtomicUsize::new(MAX_BATCH_BYTES),
        }
    }
}

impl BatchBytes {
    /// Count `bytes` the batch being decoded is about to allocate; an error, before anything is
    /// allocated, when the batch and the stripe's held bytes would pass [`MAX_BATCH_BYTES`].
    pub(crate) fn charge(&self, bytes: usize) -> Result<()> {
        let batch = self.batch.load(Ordering::Relaxed).saturating_add(bytes);
        let total = batch.saturating_add(self.held.load(Ordering::Relaxed));
        let limit = self.limit.load(Ordering::Relaxed);
        if total > limit {
            return BatchTooLargeSnafu {
                bytes: total,
                limit,
            }
            .fail();
        }
        self.batch.store(batch, Ordering::Relaxed);
        Ok(())
    }

    /// Count `bytes` the stripe keeps for its life (a dictionary), checked as [`charge`](Self::charge).
    pub(crate) fn hold(&self, bytes: usize) -> Result<()> {
        let held = self.held.load(Ordering::Relaxed).saturating_add(bytes);
        let limit = self.limit.load(Ordering::Relaxed);
        if held > limit {
            return BatchTooLargeSnafu { bytes: held, limit }.fail();
        }
        self.held.store(held, Ordering::Relaxed);
        Ok(())
    }

    /// A lower limit than [`MAX_BATCH_BYTES`], so a test reads a small file as a large one.
    #[cfg(test)]
    pub(crate) fn set_limit(&self, limit: usize) {
        self.limit.store(limit, Ordering::Relaxed);
    }

    /// Nothing held or charged: the stripe's decoders are built again.
    pub(crate) fn reset(&self) {
        self.held.store(0, Ordering::Relaxed);
        self.batch.store(0, Ordering::Relaxed);
        self.entries.store(0, Ordering::Relaxed);
    }

    /// Start a batch: nothing charged to it yet.
    pub(crate) fn start_batch(&self) {
        self.batch.store(0, Ordering::Relaxed);
    }

    /// The bytes charged to the current (or last) batch.
    pub(crate) fn batch(&self) -> usize {
        self.batch.load(Ordering::Relaxed)
    }

    /// A dictionary of `entries` entries and `bytes` bytes was read: a row repeats one of them.
    pub(crate) fn add_dictionary(&self, bytes: usize, entries: usize) {
        let row = self
            .entry_bytes()
            .saturating_add(bytes.div_ceil(entries.max(1)));
        self.entries.store(row, Ordering::Relaxed);
    }

    /// The bytes per row the stripe's dictionaries suggest ([`add_dictionary`](Self::add_dictionary)).
    pub(crate) fn entry_bytes(&self) -> usize {
        self.entries.load(Ordering::Relaxed)
    }

    /// The bytes held for the stripe's life.
    pub(crate) fn held(&self) -> usize {
        self.held.load(Ordering::Relaxed)
    }

    /// The rows of the next batch of this stripe, at most `max`: as many as fit, at
    /// `bytes_per_row`, the smaller of [`TARGET_BATCH_BYTES`] and half of what the stripe's
    /// held bytes leave under the limit, so a stripe holding a large dictionary aims below the
    /// limit instead of passing it and reading the batch again (review of d53ccab35, finding 1).
    pub(crate) fn next_rows(&self, bytes_per_row: usize, max: usize) -> usize {
        let free = self
            .limit
            .load(Ordering::Relaxed)
            .saturating_sub(self.held());
        rows_within(TARGET_BATCH_BYTES.min(free / 2), bytes_per_row, max)
    }
}

/// The most rows a batch of a stripe asks for. A batch past the limit cuts it to half that
/// batch's rows; after [`FIRST_WAIT`] batches that fit it doubles again, up to the batch size, so
/// a few large rows do not leave the rest of the stripe in tiny batches. A cut that follows a
/// rise doubles the wait: a stripe whose rows keep turning is read again ever more rarely. Every
/// cut halves it at least, so there are at most log2(batch size) cuts more than rises.
#[derive(Debug)]
pub(crate) struct Ceiling {
    max: usize,
    now: usize,
    /// Batches that fitted since the last cut or rise.
    fitted: usize,
    /// Batches that must fit before a rise.
    wait: usize,
    /// Raised since the last cut.
    raised: bool,
}

/// Batches that fit before a cut [`Ceiling`] first rises.
const FIRST_WAIT: usize = 4;

impl Ceiling {
    pub(crate) fn new(max: usize) -> Self {
        Self {
            max,
            now: max,
            fitted: 0,
            wait: FIRST_WAIT,
            raised: false,
        }
    }

    /// The most rows of the next batch.
    pub(crate) fn rows(&self) -> usize {
        self.now
    }

    /// A batch passed the limit and is read again as `rows` rows.
    pub(crate) fn cut(&mut self, rows: usize) {
        self.now = self.now.min(rows);
        self.fitted = 0;
        if self.raised {
            self.wait = self.wait.saturating_mul(2);
            self.raised = false;
        }
    }

    /// A batch fitted.
    pub(crate) fn fit(&mut self) {
        if self.now >= self.max {
            return;
        }
        self.fitted += 1;
        if self.fitted >= self.wait {
            self.now = self.now.saturating_mul(2).min(self.max);
            self.fitted = 0;
            self.raised = true;
        }
    }
}

/// The rows of the next batch, at most `max`: as many as fit [`TARGET_BATCH_BYTES`] at
/// `bytes_per_row`, at least one.
pub(crate) fn next_rows(bytes_per_row: usize, max: usize) -> usize {
    rows_within(TARGET_BATCH_BYTES, bytes_per_row, max)
}

/// As many rows as fit `target` bytes at `bytes_per_row`, between one and `max`.
fn rows_within(target: usize, bytes_per_row: usize, max: usize) -> usize {
    (target / bytes_per_row.max(1)).clamp(1, max.max(1))
}

/// The bytes one value of `data_type` takes in the vectors its decoder fills: its fixed Arrow
/// width (lengths, offsets and tags for the variable and nested ones, whose values their
/// children and [`BatchBytes::charge`] in the string decoder count), and a byte of presence.
fn value_bytes(data_type: &ArrowDataType) -> usize {
    let slot = match data_type {
        ArrowDataType::Struct(_) => 0,
        ArrowDataType::Boolean => 1,
        // Decimals decode through an i128 and a scale per value.
        ArrowDataType::Decimal128(..) => 32,
        // Timestamps decode seconds and nanoseconds apart.
        ArrowDataType::Timestamp(..) => 16,
        // Variable and nested types: an i64 length read and an i32 offset per value; a union
        // an i8 tag and an i32 offset.
        other => other.primitive_width().unwrap_or(12),
    };
    slot + 1
}

/// A column decoder that charges its batch's values to the stripe before decoding them.
pub(crate) struct Charged {
    inner: Box<dyn ArrayBatchDecoder>,
    width: usize,
    bytes: std::sync::Arc<BatchBytes>,
}

impl Charged {
    pub(crate) fn wrap(
        inner: Box<dyn ArrayBatchDecoder>,
        data_type: &ArrowDataType,
        bytes: std::sync::Arc<BatchBytes>,
    ) -> Box<dyn ArrayBatchDecoder> {
        Box::new(Self {
            inner,
            width: value_bytes(data_type),
            bytes,
        })
    }
}

impl ArrayBatchDecoder for Charged {
    fn next_batch(
        &mut self,
        batch_size: usize,
        parent_present: Option<&NullBuffer>,
    ) -> Result<ArrayRef> {
        self.bytes.charge(batch_size.saturating_mul(self.width))?;
        self.inner.next_batch(batch_size, parent_present)
    }

    fn skip_values(&mut self, n: usize, parent_present: Option<&NullBuffer>) -> Result<()> {
        self.inner.skip_values(n, parent_present)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        BatchBytes, Ceiling, FIRST_WAIT, MAX_BATCH_BYTES, TARGET_BATCH_BYTES, next_rows,
        value_bytes,
    };
    use arrow_schema::DataType;

    #[test]
    fn a_batch_past_the_limit_is_refused_before_it_counts() {
        let bytes = BatchBytes::default();
        bytes.charge(MAX_BATCH_BYTES - 10).unwrap();
        let err = bytes.charge(11).unwrap_err();
        assert!(err.to_string().contains("268435457"), "{err}");
        assert_eq!(bytes.batch(), MAX_BATCH_BYTES - 10);
        bytes.start_batch();
        assert_eq!(bytes.batch(), 0);
        bytes.charge(usize::MAX).unwrap_err();
    }

    /// A cut ceiling rises back to the batch size, and each cut after a rise doubles the wait.
    #[test]
    fn a_cut_ceiling_rises_again() {
        let mut c = Ceiling::new(1000);
        c.cut(250);
        c.cut(125);
        assert_eq!(c.rows(), 125);
        for want in [250, 500, 1000] {
            for _ in 0..FIRST_WAIT {
                assert!(c.rows() < want);
                c.fit();
            }
            assert_eq!(c.rows(), want);
        }
        c.cut(500);
        for _ in 0..FIRST_WAIT * 2 - 1 {
            c.fit();
        }
        assert_eq!(c.rows(), 500);
        c.fit();
        assert_eq!(c.rows(), 1000);
    }

    /// The average entries of the dictionaries add up, and a reset forgets them.
    #[test]
    fn dictionaries_give_the_bytes_of_a_row() {
        let bytes = BatchBytes::default();
        bytes.add_dictionary(0, 0);
        assert_eq!(bytes.entry_bytes(), 0);
        bytes.add_dictionary(1000, 10);
        bytes.add_dictionary(11, 2);
        assert_eq!(bytes.entry_bytes(), 106);
        bytes.reset();
        assert_eq!(bytes.entry_bytes(), 0);
    }

    #[test]
    fn held_bytes_count_against_every_batch() {
        let bytes = BatchBytes::default();
        bytes.hold(MAX_BATCH_BYTES - 5).unwrap();
        assert_eq!(bytes.held(), MAX_BATCH_BYTES - 5);
        bytes.charge(5).unwrap();
        bytes.start_batch();
        bytes.charge(6).unwrap_err();
        bytes.hold(6).unwrap_err();
    }

    #[test]
    fn rows_follow_the_bytes_per_row() {
        assert_eq!(next_rows(0, 4096), 4096);
        assert_eq!(next_rows(100, 4096), 4096);
        assert_eq!(next_rows(TARGET_BATCH_BYTES / 10, 4096), 10);
        assert_eq!(next_rows(usize::MAX, 4096), 1);
        assert_eq!(next_rows(1, 0), 1);
    }

    #[test]
    fn rows_leave_room_for_what_the_stripe_holds() {
        let bytes = BatchBytes::default();
        assert_eq!(bytes.next_rows(TARGET_BATCH_BYTES / 10, 4096), 10);
        // 240 MiB held leaves 16 MiB: a batch aims at 8 MiB.
        bytes.hold(240 << 20).unwrap();
        assert_eq!(bytes.next_rows(1 << 20, 4096), 8);
        bytes.reset();
        bytes.set_limit(100);
        bytes.hold(100).unwrap();
        assert_eq!(bytes.next_rows(1, 4096), 1);
    }

    #[test]
    fn values_have_their_widths() {
        assert_eq!(value_bytes(&DataType::Int64), 9);
        assert_eq!(value_bytes(&DataType::Boolean), 2);
        assert_eq!(value_bytes(&DataType::Utf8), 13);
        assert_eq!(value_bytes(&DataType::Decimal128(10, 2)), 33);
    }
}
