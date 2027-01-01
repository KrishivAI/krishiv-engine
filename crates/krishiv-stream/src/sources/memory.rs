// SPDX-License-Identifier: Apache-2.0
//! The memory source (Spark's `MemoryStream`, for tests and embedding): the caller adds batches, and an
//! epoch holds the batches added since the previous cut.
//!
//! One logical split. Its offset is the number of batches before it. In an epoch with a known end each
//! batch is one read unit; without one (the continuous profile) a single unit reads every batch from its
//! start on, also those added later.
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
/// A unit of one batch; the descriptor is the batch's index.
const UNIT_VERSION: u16 = 1;
/// A unit without an end; the descriptor is the index of its first batch.
const OPEN_UNIT_VERSION: u16 = 2;

/// A source over batches held in memory.
#[derive(Debug)]
pub struct MemorySource {
    id: SourceId,
    schema: SchemaRef,
    batches: Arc<Mutex<Vec<RecordBatch>>>,
}

impl MemorySource {
    /// An empty source of rows with `schema`.
    #[must_use]
    pub fn new(id: SourceId, schema: SchemaRef) -> Self {
        Self {
            id,
            schema,
            batches: Arc::new(Mutex::new(Vec::new())),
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

    fn batches(&self) -> MutexGuard<'_, Vec<RecordBatch>> {
        held(&self.batches)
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
        let Some(to) = to else {
            within(from, self.batches().len())?;
            return Ok(vec![ReadUnit {
                split: split.clone(),
                index: 0,
                version: OPEN_UNIT_VERSION,
                descriptor: from.to_le_bytes().as_slice().into(),
            }]);
        };
        let to = decode(to)?;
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
        let (at, to) = decode_unit(unit)?;
        if to.is_none() {
            within(at, self.batches().len())?;
            return Ok(Box::new(OpenReader {
                batches: Arc::clone(&self.batches),
                at,
            }));
        }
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

// A push is the only write, so the vector is whole even after a holder panicked.
fn held(batches: &Mutex<Vec<RecordBatch>>) -> MutexGuard<'_, Vec<RecordBatch>> {
    batches.lock().unwrap_or_else(PoisonError::into_inner)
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

/// The first batch of a unit, and the one after its last: `None` for a unit without an end.
fn decode_unit(unit: &ReadUnit) -> Result<(u64, Option<u64>)> {
    let at = <[u8; 8]>::try_from(&*unit.descriptor)
        .ok()
        .map(u64::from_le_bytes);
    match (unit.version, at) {
        (UNIT_VERSION, Some(at)) => Ok((at, Some(at.saturating_add(1)))),
        (OPEN_UNIT_VERSION, Some(at)) => Ok((at, None)),
        _ => Err(internal("not a memory source read unit")),
    }
}

/// The first batch of `split` not read, from how far each of its `units` was read.
fn combined(split: &SplitId, units: &[(ReadUnit, SourceOffset)]) -> Result<u64> {
    let mut read = Vec::with_capacity(units.len());
    for (unit, position) in units {
        if unit.split != *split {
            return Err(internal("a memory source read unit is of another split"));
        }
        let (from, to) = decode_unit(unit)?;
        let (to, at) = (to.unwrap_or(u64::MAX), decode(position)?);
        if at < from || at > to {
            return Err(internal(
                "a memory source position lies outside its read unit",
            ));
        }
        read.push((from, to, at));
    }
    read.sort_unstable();
    let mut read = read.into_iter();
    let (_, mut end, mut next) = read
        .next()
        .ok_or_else(|| internal("no memory source read unit gives the position"))?;
    for (from, to, at) in read {
        if from != end {
            return Err(internal(
                "the memory source read units do not follow each other",
            ));
        }
        if next == end {
            next = at;
        } else if at != from {
            return Err(internal(
                "a memory source read unit was read before the one it follows ended",
            ));
        }
        end = to;
    }
    Ok(next)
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
        split: SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        combined(&split, units).map(encode)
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

/// Reads on as batches are added; it never ends.
struct OpenReader {
    batches: Arc<Mutex<Vec<RecordBatch>>>,
    at: u64,
}

impl SplitReader for OpenReader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        let batch = usize::try_from(self.at)
            .ok()
            .and_then(|at| held(&self.batches).get(at).cloned());
        let event = match batch {
            Some(batch) => {
                self.at += 1;
                SplitEvent::Data(Batch::new(batch))
            }
            None => SplitEvent::Idle,
        };
        ready(Ok(event)).boxed()
    }

    fn position(&self) -> SourceOffset {
        encode(self.at)
    }
}

fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}
