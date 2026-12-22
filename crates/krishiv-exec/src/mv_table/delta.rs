// SPDX-License-Identifier: Apache-2.0
//! An MV sink's incremental change (design `0.4-M3-lake-mvs.md` §2.1-§2.3, §3.2): [`MvDelta`],
//! M1's consolidated weighted rows split into the copies a format deletes (Δ⁻) and appends
//! (Δ⁺), with the keyed checks that need no lake I/O and the counts the commit reports;
//! [`KeyEncoder`], the stored-bytes equality a format resolves Δ⁻ rows to positions with; and
//! [`commit_delta`], §3.2 for an incremental MERGE, shared by both formats.
//!
//! Row identity (§2.2): a keyed MV (`key` is `Some`) compares the key columns only, a bag MV
//! every column; equality is null-safe and byte-exact (floats by bit pattern: `-0.0` is not
//! `0.0`, NaN payloads differ), as Arrow's row format encodes values. A retraction `(r, -w)`
//! deletes `w` rows, an insert `(r, +w)` appends `w` copies.

use std::collections::HashMap;

use arrow_array::{ArrayRef, RecordBatch, UInt32Array};
use arrow_row::{RowConverter, SortField};
use arrow_schema::SchemaRef;
use futures::future::BoxFuture;
use krishiv_common::error::{KrishivError, KrishivMvTableStateMismatch};
use krishiv_memory::Reservation;
use krishiv_types::batch::{Batch, Weights};

use super::{MvCommit, MvSink, SinkCommit, TableCheck, TableVersion, mark_check};
use crate::Result;
use crate::error::internal;

/// The default of how many times [`commit_delta`] resolves and sends its commit against a new
/// head after a lost race (§3.2 step 5) before it gives up with the race's error.
pub const MAX_DELTA_ATTEMPTS: usize = 10;

/// The counts an MV MERGE reports (Krishiv's mapping onto delta-spark's `MERGE` metrics, design
/// §2.4 and Q3): the MERGE `t USING Δ ON <identity>` that makes the same change.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeltaCounts {
    /// The source rows of that MERGE: keyed, one per key Δ names; bag, one per copy.
    pub source_rows: u64,
    /// Keyed keys with both a retraction and an insert: one row deleted and one appended.
    pub updated: u64,
    /// Rows deleted that are not half of an update.
    pub deleted: u64,
    /// Rows appended that are not half of an update.
    pub inserted: u64,
}

/// One incremental change of an MV table (see the module docs).
#[derive(Debug, Clone)]
pub struct MvDelta {
    mv: String,
    key: Option<Vec<usize>>,
    schema: SchemaRef,
    retractions: Vec<RecordBatch>,
    inserts: Vec<RecordBatch>,
    fresh: Vec<RecordBatch>,
    counts: DeltaCounts,
}

impl MvDelta {
    /// The change `rows` (consolidated weighted rows of Q's output, weights not 0) of the MV
    /// `mv` whose output key is `key` (`None`: a bag MV; `Some(vec![])`: a global aggregate).
    ///
    /// # Errors
    /// `KRISHIV_MV_TABLE_STATE_MISMATCH` for a keyed insert with a weight above 1 or two inserts
    /// of one key (§2.2, r4 nit: raised before any lake I/O); `INTERNAL_ERROR` for a weight of
    /// 0, batches of different schemas or a key column out of range.
    pub fn new(mv: impl Into<String>, key: Option<Vec<usize>>, rows: Vec<Batch>) -> Result<Self> {
        Self::build(mv.into(), key, rows, None)
    }

    /// As [`MvDelta::new`], with the copies' memory taken from `reservation` before any is
    /// made: a weight is a count of copies, so a compact change can expand to billions of rows.
    /// The bytes stay on `reservation` (the caller releases them when the delta is dropped).
    ///
    /// # Errors
    /// As [`MvDelta::new`]; `UNABLE_TO_ACQUIRE_MEMORY` when the copies do not fit.
    pub fn with_reservation(
        mv: impl Into<String>,
        key: Option<Vec<usize>>,
        rows: Vec<Batch>,
        reservation: &mut Reservation,
    ) -> Result<Self> {
        Self::build(mv.into(), key, rows, Some(reservation))
    }

    fn build(
        mv: String,
        key: Option<Vec<usize>>,
        rows: Vec<Batch>,
        mut reservation: Option<&mut Reservation>,
    ) -> Result<Self> {
        let mut unmetered_copies: u64 = 0;
        let Some(schema) = rows.first().map(Batch::schema) else {
            return Ok(Self {
                mv,
                key,
                schema: SchemaRef::new(arrow_schema::Schema::empty()),
                retractions: Vec::new(),
                inserts: Vec::new(),
                fresh: Vec::new(),
                counts: DeltaCounts::default(),
            });
        };
        if let Some(k) = &key
            && let Some(bad) = k.iter().find(|i| **i >= schema.fields().len())
        {
            return Err(internal(format!(
                "the output key column {bad} of the MV {mv} is past its {} columns",
                schema.fields().len()
            )));
        }
        let mut retractions = Vec::new();
        let mut inserts = Vec::new();
        for b in rows {
            if b.schema() != schema {
                return Err(internal(format!(
                    "the change of the MV {mv} has batches of different schemas"
                )));
            }
            let (data, weights) = b.into_parts();
            // Size the copies before any is made (the weights are counts, not rows).
            let row_bytes = data.get_array_memory_size() / data.num_rows().max(1) + 4;
            // Saturating: an overflow still reports the (capped) size the change asked for.
            let copies = match &weights {
                Weights::Const(w) => w.unsigned_abs().saturating_mul(data.num_rows() as u64),
                Weights::Column(c) => c
                    .values()
                    .iter()
                    .fold(0_u64, |a, w| a.saturating_add(w.unsigned_abs())),
            };
            let bytes = usize::try_from(copies)
                .unwrap_or(usize::MAX)
                .saturating_mul(row_bytes);
            match reservation.as_deref_mut() {
                Some(r) => r.try_grow(bytes).map_err(KrishivError::from)?,
                None => {
                    unmetered_copies = unmetered_copies.saturating_add(copies);
                    if unmetered_copies > MAX_UNMETERED_COPIES {
                        return Err(too_many_copies(unmetered_copies, row_bytes));
                    }
                }
            }
            let w: Vec<i64> = match &weights {
                Weights::Const(w) => vec![*w; data.num_rows()],
                Weights::Column(c) => c.values().to_vec(),
            };
            let (mut del, mut ins) = (Vec::new(), Vec::new());
            for (i, w) in w.iter().enumerate() {
                let row =
                    u32::try_from(i).map_err(|_| internal("a batch past 2^32 rows".into()))?;
                let n = w.unsigned_abs();
                // A keyed insert above weight 1 is refused before any copy is made.
                if key.is_some() && *w > 1 {
                    return Err(mismatch(
                        &mv,
                        n,
                        "an insert of one key with a weight above 1",
                    ));
                }
                let to = match w.signum() {
                    1 => &mut ins,
                    -1 => &mut del,
                    _ => {
                        return Err(internal(format!(
                            "the change of the MV {mv} holds a row of weight 0"
                        )));
                    }
                };
                for _ in 0..n {
                    to.push(row);
                }
            }
            for (idx, out) in [(del, &mut retractions), (ins, &mut inserts)] {
                if !idx.is_empty() {
                    let take = UInt32Array::from(idx);
                    out.push(
                        arrow_select::take::take_record_batch(&data, &take)
                            .map_err(|e| internal(format!("the change's copies: {e}")))?,
                    );
                }
            }
        }
        let mut delta = Self {
            mv,
            key,
            schema,
            retractions,
            inserts,
            fresh: Vec::new(),
            counts: DeltaCounts::default(),
        };
        delta.classify()?;
        Ok(delta)
    }

    /// The keyed checks of §2.2 and the counts; keyed, the pure inserts in `fresh`.
    fn classify(&mut self) -> Result<()> {
        let dels: u64 = rows_of(&self.retractions);
        let ins: u64 = rows_of(&self.inserts);
        if self.key.is_none() {
            self.counts = DeltaCounts {
                source_rows: dels + ins,
                updated: 0,
                deleted: dels,
                inserted: ins,
            };
            return Ok(());
        }
        let enc = self.encoder()?;
        let mut retracted: HashMap<Vec<u8>, u64> = HashMap::new();
        for b in &self.retractions {
            for k in enc.encode_batch(b)? {
                *retracted.entry(k).or_default() += 1;
            }
        }
        let mut seen: HashMap<Vec<u8>, ()> = HashMap::new();
        let mut fresh = Vec::new();
        let (mut updated, mut inserted) = (0_u64, 0_u64);
        for b in &self.inserts {
            let keys = enc.encode_batch(b)?;
            let mut keep = Vec::new();
            for (i, k) in keys.into_iter().enumerate() {
                if retracted.contains_key(&k) {
                    updated += 1;
                } else {
                    inserted += 1;
                    keep.push(
                        u32::try_from(i).map_err(|_| internal("a batch past 2^32 rows".into()))?,
                    );
                }
                if seen.insert(k, ()).is_some() {
                    return Err(mismatch(
                        &self.mv,
                        2,
                        "two inserts of one key in one change",
                    ));
                }
            }
            if !keep.is_empty() {
                fresh.push(
                    arrow_select::take::take_record_batch(b, &UInt32Array::from(keep))
                        .map_err(|e| internal(format!("the change's pure inserts: {e}")))?,
                );
            }
        }
        let deleted_keys = u64::try_from(retracted.len())
            .unwrap_or(u64::MAX)
            .saturating_sub(updated);
        self.fresh = fresh;
        self.counts = DeltaCounts {
            source_rows: deleted_keys + updated + inserted,
            updated,
            deleted: dels - updated.min(dels),
            inserted,
        };
        Ok(())
    }

    /// The MV's name, for errors.
    #[must_use]
    pub fn mv(&self) -> &str {
        &self.mv
    }

    /// The output key (`None`: a bag MV).
    #[must_use]
    pub fn key(&self) -> Option<&[usize]> {
        self.key.as_deref()
    }

    /// The columns rows are identified by: the key's, or every column of a bag MV.
    #[must_use]
    pub fn identity(&self) -> Vec<usize> {
        match &self.key {
            Some(k) => k.clone(),
            None => (0..self.schema.fields().len()).collect(),
        }
    }

    /// Q's output schema (the change's rows).
    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The rows to delete, one row per copy.
    #[must_use]
    pub fn retractions(&self) -> &[RecordBatch] {
        &self.retractions
    }

    /// The rows to append, one row per copy.
    #[must_use]
    pub fn inserts(&self) -> &[RecordBatch] {
        &self.inserts
    }

    /// Keyed: the inserts whose key has no retraction in this change. None of them may match
    /// a row of the table (§2.2); a bag MV has none.
    #[must_use]
    pub fn fresh(&self) -> &[RecordBatch] {
        &self.fresh
    }

    /// The counts the commit reports.
    #[must_use]
    pub fn counts(&self) -> DeltaCounts {
        self.counts
    }

    /// Whether the change deletes and appends nothing.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        rows_of(&self.retractions) == 0 && rows_of(&self.inserts) == 0
    }

    /// The encoder of the identity columns.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a column type Arrow's row format does not encode.
    pub fn encoder(&self) -> Result<KeyEncoder> {
        // An empty change has no schema; its key indexes name no column.
        let columns = if self.schema.fields().is_empty() {
            Vec::new()
        } else {
            self.identity()
        };
        let fields = columns
            .iter()
            .map(|i| SortField::new(self.schema.field(*i).data_type().clone()))
            .collect::<Vec<_>>();
        let converter = if fields.is_empty() {
            None
        } else {
            Some(
                RowConverter::new(fields)
                    .map_err(|e| internal(format!("the MV row identity: {e}")))?,
            )
        };
        Ok(KeyEncoder { columns, converter })
    }

    /// `KRISHIV_MV_TABLE_STATE_MISMATCH` for this MV (`count` rows, `reason`).
    #[must_use]
    pub fn mismatch(&self, count: u64, reason: &str) -> KrishivError {
        mismatch(&self.mv, count, reason)
    }
}

/// The copies a change may expand to when no reservation meters them
/// ([`MvDelta::new`]); past it the change is refused, not allocated.
const MAX_UNMETERED_COPIES: u64 = 1 << 24;

/// The refusal of a change of `copies` rows of about `row_bytes` each: it names the bytes the
/// change would take (saturated), not `usize::MAX`.
fn too_many_copies(copies: u64, row_bytes: usize) -> KrishivError {
    krishiv_memory::MemoryError::Exhausted {
        requested: usize::try_from(copies)
            .unwrap_or(usize::MAX)
            .saturating_mul(row_bytes),
        available: 0,
    }
    .into()
}

fn rows_of(batches: &[RecordBatch]) -> u64 {
    batches
        .iter()
        .map(|b| u64::try_from(b.num_rows()).unwrap_or(u64::MAX))
        .sum()
}

fn mismatch(mv: &str, count: u64, reason: &str) -> KrishivError {
    KrishivMvTableStateMismatch {
        mv_name: mv.to_owned(),
        count: count.to_string(),
        reason: reason.to_owned(),
    }
    .into()
}

/// The identity columns of a row as bytes: equal bytes are equal stored values (null-safe,
/// floats by bit pattern). Formats encode the table's rows with it after casting each column
/// to the change's type ([`MvDelta::schema`]).
#[derive(Debug)]
pub struct KeyEncoder {
    columns: Vec<usize>,
    converter: Option<RowConverter>,
}

impl KeyEncoder {
    /// The identity columns, as indexes into Q's output.
    #[must_use]
    pub fn columns(&self) -> &[usize] {
        &self.columns
    }

    /// Each row's bytes, given the identity columns in [`Self::columns`]'s order and of the
    /// change's types, and the row count (a global aggregate has no identity column: every
    /// row is the one key).
    ///
    /// # Errors
    /// `INTERNAL_ERROR` when the columns do not match the encoder's types.
    pub fn encode(&self, columns: &[ArrayRef], rows: usize) -> Result<Vec<Vec<u8>>> {
        let Some(converter) = &self.converter else {
            return Ok(vec![Vec::new(); rows]);
        };
        let encoded = converter
            .convert_columns(columns)
            .map_err(|e| internal(format!("the MV row identity: {e}")))?;
        Ok(encoded.iter().map(|r| r.as_ref().to_vec()).collect())
    }

    /// [`Self::encode`] of a batch of Q's output.
    ///
    /// # Errors
    /// As [`Self::encode`].
    pub fn encode_batch(&self, batch: &RecordBatch) -> Result<Vec<Vec<u8>>> {
        let columns =
            self.columns
                .iter()
                .map(|i| {
                    batch.columns().get(*i).map(std::sync::Arc::clone).ok_or_else(|| {
                    internal(format!(
                        "the MV row identity column {i} is missing from a batch of {} columns",
                        batch.num_columns()
                    ))
                })
                })
                .collect::<Result<Vec<ArrayRef>>>()?;
        self.encode(&columns, batch.num_rows())
    }
}

/// One attempt of the format's incremental MERGE ([`MvSink::apply_delta`]).
#[derive(Debug)]
#[non_exhaustive]
pub enum DeltaAttempt {
    /// The commit landed, or a commit with this mark at the epoch or above was found
    /// (`NoOp`).
    Done(SinkCommit),
    /// A commit after the head conflicted and this attempt did not land: its commit-time files
    /// are deleted, and [`commit_delta`] checks again and retries on the new head.
    LostRace(KrishivError),
}

/// An incremental MERGE (design §3.2): the mark check; `SkippedEmpty` when the change deletes
/// and appends nothing; `check(checked)`; then the format's attempt on the checked head. On a
/// lost race the mark check runs again (another process may have committed this group), then
/// `check(checked)` again (never `check(head)`): a clean answer starts the next attempt on its
/// head, at most [`MvCommit::max_attempts`] attempts ([`MAX_DELTA_ATTEMPTS`] unless the caller set
/// the format's budget).
///
/// The keyed checks that need no lake I/O ran when `delta` was built ([`MvDelta::new`]).
///
/// # Errors
/// The table's read and write errors; the last lost race's error past the bound;
/// `KRISHIV_MV_TABLE_STATE_MISMATCH` from the format.
pub async fn commit_delta<S: MvSink + ?Sized>(
    sink: &S,
    commit: &MvCommit,
    checked: TableVersion,
    table_id: &str,
    delta: &MvDelta,
) -> Result<SinkCommit> {
    let mut attempt = 0;
    loop {
        if let Some(done) = mark_check(
            sink.newest_own_commit(commit.mark()).await?.as_ref(),
            table_id,
            commit.epoch(),
        ) {
            return Ok(done);
        }
        if delta.is_empty() {
            return Ok(SinkCommit::SkippedEmpty);
        }
        let check = sink.check(checked.clone(), commit.mark(), table_id).await?;
        let TableCheck::Clean { head } = check else {
            return Ok(SinkCommit::NotClean(check));
        };
        attempt += 1;
        match sink.apply_delta(commit, table_id, head, delta).await? {
            DeltaAttempt::Done(done) => return Ok(done),
            DeltaAttempt::LostRace(e) if attempt >= commit.max_attempts() => return Err(e),
            DeltaAttempt::LostRace(_) => {}
        }
    }
}

/// The default [`MvSink::apply_delta`] of a format without incremental MERGE yet.
pub(super) fn unsupported<'a>(format: &str) -> BoxFuture<'a, Result<DeltaAttempt>> {
    let e: KrishivError = krishiv_common::error::KrishivUnsupportedFeature {
        feature: format!("an incremental MV refresh on a {format} table"),
    }
    .into();
    Box::pin(async move { Err(e) })
}

#[cfg(test)]
#[path = "delta_tests.rs"]
mod tests;
