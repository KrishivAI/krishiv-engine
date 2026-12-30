// SPDX-License-Identifier: Apache-2.0
//! The memory source (Spark's `MemoryStream`, for tests and embedding): the caller adds batches, and an
//! epoch holds the batches added since the previous cut.
//!
//! One logical split. Its offset is the number of batches before it, and each batch is one read unit.
//! Every batch is kept, so an epoch is replayable **within one process only**: after a restart the
//! source is empty and an offset from the earlier process is refused.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::Result;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use crate::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};

const SPLIT: &str = "0";
const OFFSET_VERSION: u16 = 1;
const UNIT_VERSION: u16 = 1;

/// A source over batches held in memory.
#[derive(Debug)]
pub struct MemorySource {
    id: SourceId,
    schema: SchemaRef,
    batches: Mutex<Vec<RecordBatch>>,
}

impl MemorySource {
    /// An empty source of rows with `schema`.
    #[must_use]
    pub fn new(id: SourceId, schema: SchemaRef) -> Self {
        Self {
            id,
            schema,
            batches: Mutex::new(Vec::new()),
        }
    }

    /// Appends a batch; the next cut includes it.
    ///
    /// # Errors
    /// When the batch's schema is not the source's.
    pub fn add(&self, batch: RecordBatch) -> Result<()> {
        if batch.schema_ref() != &self.schema {
            return Err(internal(&format!(
                "a memory source batch has schema {}, the source has {}",
                batch.schema_ref(),
                self.schema
            )));
        }
        self.batches().push(batch);
        Ok(())
    }

    // A push is the only write, so the vector is whole even after a holder panicked.
    fn batches(&self) -> MutexGuard<'_, Vec<RecordBatch>> {
        self.batches.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn cut(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        let held = self.batches().len();
        start
            .iter()
            .map(|(split, offset)| {
                within(decode(offset)?, held)?;
                Ok((split.clone(), encode(held as u64)))
            })
            .collect()
    }

    fn units(
        &self,
        split: &SplitId,
        from: &SourceOffset,
        to: Option<&SourceOffset>,
    ) -> Result<Vec<ReadUnit>> {
        let from = decode(from)?;
        let to = decode(to.ok_or_else(|| internal("the memory source has no unbounded read"))?)?;
        within(to, self.batches().len())?;
        (from..to)
            .zip(0_u32..)
            .map(|(batch, index)| {
                Ok(ReadUnit {
                    split: split.clone(),
                    index,
                    version: UNIT_VERSION,
                    descriptor: batch.to_le_bytes().as_slice().into(),
                })
            })
            .collect()
    }

    fn open(&self, unit: &ReadUnit) -> Result<Box<dyn SplitReader>> {
        let bytes = <[u8; 8]>::try_from(&*unit.descriptor)
            .ok()
            .filter(|_| unit.version == UNIT_VERSION)
            .ok_or_else(|| internal("not a memory source read unit"))?;
        let at = u64::from_le_bytes(bytes);
        let batch = usize::try_from(at)
            .ok()
            .and_then(|i| self.batches().get(i).cloned())
            .ok_or_else(another_process)?;
        Ok(Box::new(MemoryReader {
            batch: Some(batch),
            at,
        }))
    }
}

fn within(offset: u64, held: usize) -> Result<()> {
    if offset > held as u64 {
        return Err(another_process());
    }
    Ok(())
}

fn another_process() -> KrishivError {
    internal("a memory source is replayable within one process: this offset is past its batches")
}

fn encode(batches: u64) -> SourceOffset {
    SourceOffset::new(OFFSET_VERSION, &batches.to_le_bytes())
}

fn decode(offset: &SourceOffset) -> Result<u64> {
    let bytes: &[u8] = &offset.bytes;
    <[u8; 8]>::try_from(bytes)
        .ok()
        .filter(|_| offset.version == OFFSET_VERSION)
        .map(u64::from_le_bytes)
        .ok_or_else(|| internal("not a memory source offset"))
}

impl StreamSource for MemorySource {
    fn id(&self) -> SourceId {
        self.id
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn replayable(&self) -> bool {
        true
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        ready(Ok(vec![SplitId::new(SPLIT)])).boxed()
    }

    fn initial_offset(
        &self,
        _split: SplitId,
        _at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        ready(Ok(encode(0))).boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        _limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        ready(self.cut(start)).boxed()
    }

    fn head(
        &self,
        cut: &BTreeMap<SplitId, SourceOffset>,
    ) -> Option<BTreeMap<SplitId, SourceOffset>> {
        Some(cut.clone())
    }

    fn reached(&self, _split: &SplitId, at: &SourceOffset, head: &SourceOffset) -> bool {
        matches!((decode(at), decode(head)), (Ok(at), Ok(head)) if at >= head)
    }

    fn supports_available_now(&self) -> bool {
        // Spark's `MemoryStream` implements `SupportsTriggerAvailableNow` (memory.scala:206).
        true
    }

    fn prepare_available_now<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        ready(self.cut(start)).boxed()
    }

    fn latest_offset_until<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        _limit: &'a ReadLimit,
        until: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        let ends = self.cut(start).and_then(|ends| {
            ends.into_iter()
                .map(|(split, end)| {
                    let end = match until.get(&split) {
                        Some(target) => encode(decode(&end)?.min(decode(target)?)),
                        None => start.get(&split).cloned().unwrap_or(end),
                    };
                    Ok((split, end))
                })
                .collect()
        });
        ready(ends).boxed()
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        ready(self.units(&split, &from, to.as_ref())).boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        ready(self.open(&unit)).boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        _units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        Err(internal(
            "the memory source does not run in the continuous profile",
        ))
    }

    fn committed<'a>(
        &'a self,
        _offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }

    fn committed_is_destructive(&self) -> bool {
        false
    }
}

struct MemoryReader {
    batch: Option<RecordBatch>,
    at: u64,
}

impl SplitReader for MemoryReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        let event = match self.batch.take() {
            Some(batch) => SplitEvent::Data(Batch::new(batch)),
            None => SplitEvent::End,
        };
        ready(Ok(event)).boxed()
    }

    fn position(&self) -> SourceOffset {
        encode(self.at + u64::from(self.batch.is_none()))
    }
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}
