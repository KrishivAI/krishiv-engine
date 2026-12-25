// SPDX-License-Identifier: Apache-2.0
//! [`PythonStreamSource`]: a [`PythonStream`] as the streaming runtime's `StreamSource`, one split whose offsets are
//! the reader's JSON text.
//!
//! The reader sees Spark 4.2.0's calls (`tests/spark-golden/streaming/python-source`), with these rules:
//! - `commit(end)` comes when the next batch is planned, not when `end` is durable, so a query's last batch is
//!   committed by its next run.
//! - A restarted query first plans the empty batch at its start offset: a simple reader before Spark 4.2 learns from
//!   that call where to go on.
//!
//! - A batch repeated after a restart is planned after the empty batch at its end.
//!
//! One difference: `initialOffset` comes before the first `latestOffset`, and once.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_schema::SchemaRef;
use futures::StreamExt as _;
use futures::future::BoxFuture;
use krishiv_common::error::KrishivError;
use krishiv_exec::Result;
use krishiv_stream::source::{ReadLimit, ReadUnit, SplitEvent, SplitReader, StreamSource};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use crate::source_read::PartitionRead;
use crate::sources::internal;
use crate::streams::{PythonStream, StreamTrigger};

const SPLIT: &str = "0";
/// Offset format 1: the offset's JSON text in UTF-8.
const OFFSET_VERSION: u16 = 1;
/// Unit format 1: a byte (1: the rows were read ahead), the start and end offsets, each behind its length (4 bytes,
/// little endian), and the pickled partition.
const UNIT_VERSION: u16 = 1;
/// The most bytes the offsets in one batch's units may take together; no reservation counts them.
const MAX_UNIT_OFFSETS: usize = 64 << 20;

/// A Python data source's streaming reader as a source of a query.
#[derive(Debug)]
pub struct PythonStreamSource {
    id: SourceId,
    stream: PythonStream,
    schema: SchemaRef,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// The reader knows where the query stands.
    placed: bool,
    /// Durable, and not yet told to the reader.
    commit: Option<String>,
}

impl PythonStreamSource {
    /// The source `id` of a query, read through `stream`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a stream opened for [`StreamTrigger::AvailableNow`]: `StreamSource` cannot say yet that a
    /// source takes several batches under it, so the query would end after the reader's first limited batch.
    pub fn new(id: SourceId, stream: PythonStream) -> Result<Self> {
        if stream.trigger() == StreamTrigger::AvailableNow {
            return Err(internal(
                "Trigger.AvailableNow over a Python streaming data source is not supported yet",
            ));
        }
        Ok(Self {
            id,
            schema: stream.instance().arrow_schema(),
            stream,
            state: Mutex::default(),
        })
    }

    fn state<T>(&self, change: impl FnOnce(&mut State) -> T) -> T {
        change(&mut self.state.lock().unwrap_or_else(PoisonError::into_inner))
    }

    async fn latest(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        let split = SplitId::new(SPLIT);
        let from = text(start.get(&split).ok_or_else(|| {
            internal("a Python streaming source without the offset it starts from")
        })?)?;
        if !self.state(|s| s.placed) {
            self.stream.plan_batch(from, from).await?;
            self.state(|s| {
                s.placed = true;
                s.commit = Some(from.to_owned());
            });
        }
        let end = self.stream.latest_offset(from).await?;
        Ok(BTreeMap::from([(split, offset(&end))]))
    }

    async fn units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> Result<Vec<ReadUnit>> {
        let to = to.ok_or_else(continuous)?;
        let (from, to) = (text(&from)?, text(&to)?);
        if let Some(end) = self.state(|s| s.commit.take()) {
            self.stream.commit(&end).await?;
        }
        if !self.state(|s| std::mem::replace(&mut s.placed, true)) {
            self.stream.plan_batch(to, to).await?;
        }
        let batch = self.stream.plan_batch(from, to).await?;
        // Each unit repeats the offsets, whose size the user's code chose.
        let units = (from.len() + to.len()).saturating_mul(batch.partitions.len());
        if units > MAX_UNIT_OFFSETS {
            return Err(internal(&format!(
                "the offsets of a Python streaming source take {units} bytes over the batch's {} partitions, over \
                 the bound of {MAX_UNIT_OFFSETS} bytes",
                batch.partitions.len()
            )));
        }
        batch
            .partitions
            .iter()
            .zip(0..)
            .map(|(partition, index)| {
                Ok(ReadUnit {
                    split: split.clone(),
                    index,
                    version: UNIT_VERSION,
                    descriptor: describe(batch.fetched, from, to, partition)?,
                })
            })
            .collect()
    }

    fn open(&self, unit: &ReadUnit) -> Result<Box<dyn SplitReader>> {
        let parts = (unit.version == UNIT_VERSION)
            .then(|| parse(&unit.descriptor))
            .flatten()
            .ok_or_else(|| internal("not a read unit of a Python streaming source"))?;
        let rows = if parts.fetched {
            self.stream.fetched_rows(parts.start, parts.end)?
        } else {
            self.stream.read(parts.partition)?
        };
        Ok(Box::new(Reader {
            rows,
            from: offset(parts.start),
            to: offset(parts.end),
            ended: false,
        }))
    }
}

impl StreamSource for PythonStreamSource {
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
        Box::pin(std::future::ready(Ok(vec![SplitId::new(SPLIT)])))
    }

    fn initial_offset(
        &self,
        _split: SplitId,
        _at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        Box::pin(async move {
            let start = self.stream.initial_offset().await?;
            self.state(|s| s.placed = true);
            Ok(offset(&start))
        })
    }

    /// The reader's own read limit applies, not `limit`: Spark has no option that bounds a Python source's batch.
    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        _limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        Box::pin(self.latest(start))
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        Box::pin(self.units(split, from, to))
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        Box::pin(std::future::ready(self.open(&unit)))
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        _units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        Err(continuous())
    }

    fn committed<'a>(
        &'a self,
        offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        let end = offsets
            .get(&SplitId::new(SPLIT))
            .map(|o| text(o).map(str::to_owned))
            .transpose()
            .map(|end| self.state(|s| s.commit = end));
        Box::pin(std::future::ready(end))
    }

    /// A reader may delete what it was told is done.
    fn committed_is_destructive(&self) -> bool {
        true
    }
}

fn continuous() -> KrishivError {
    internal("a Python data source does not run in the continuous profile")
}

fn offset(text: &str) -> SourceOffset {
    SourceOffset::new(OFFSET_VERSION, text.as_bytes())
}

fn text(offset: &SourceOffset) -> Result<&str> {
    if offset.version != OFFSET_VERSION {
        return Err(internal(
            "an offset of a Python data source of an unknown version",
        ));
    }
    std::str::from_utf8(&offset.bytes)
        .map_err(|_| internal("an offset of a Python data source that is not text"))
}

fn describe(fetched: bool, start: &str, end: &str, partition: &[u8]) -> Result<Arc<[u8]>> {
    let mut bytes = vec![u8::from(fetched)];
    for text in [start, end] {
        let len = u32::try_from(text.len())
            .map_err(|_| internal("an offset of a Python data source over 4 GiB"))?;
        bytes.extend(len.to_le_bytes());
        bytes.extend(text.as_bytes());
    }
    bytes.extend(partition);
    Ok(bytes.into())
}

struct UnitParts<'a> {
    fetched: bool,
    start: &'a str,
    end: &'a str,
    partition: &'a [u8],
}

fn parse(bytes: &[u8]) -> Option<UnitParts<'_>> {
    fn sized(bytes: &[u8]) -> Option<(&str, &[u8])> {
        let (len, rest) = bytes.split_first_chunk::<4>()?;
        let (text, rest) =
            rest.split_at_checked(usize::try_from(u32::from_le_bytes(*len)).ok()?)?;
        Some((std::str::from_utf8(text).ok()?, rest))
    }
    let (fetched, rest) = bytes.split_first()?;
    let (start, rest) = sized(rest)?;
    let (end, partition) = sized(rest)?;
    Some(UnitParts {
        fetched: match fetched {
            0 => false,
            1 => true,
            _ => return None,
        },
        start,
        end,
        partition,
    })
}

struct Reader {
    rows: PartitionRead,
    from: SourceOffset,
    to: SourceOffset,
    ended: bool,
}

impl SplitReader for Reader {
    fn next(&mut self) -> BoxFuture<'_, Result<SplitEvent>> {
        Box::pin(async move {
            if self.ended {
                return Ok(SplitEvent::End);
            }
            match self.rows.next().await {
                Some(batch) => Ok(SplitEvent::Data(Batch::new(batch?))),
                None => {
                    self.ended = true;
                    Ok(SplitEvent::End)
                }
            }
        })
    }

    /// The batch's end once every row was returned, its start before: a partition has no offsets of its own.
    fn position(&self) -> SourceOffset {
        if self.ended {
            self.to.clone()
        } else {
            self.from.clone()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_unit_keeps_its_offsets_and_partition() {
        let bytes = describe(true, r#"{"n": 1}"#, "null", b"p").unwrap();
        let parts = parse(&bytes).unwrap();
        assert_eq!(
            (parts.fetched, parts.start, parts.end, parts.partition),
            (true, r#"{"n": 1}"#, "null", &b"p"[..])
        );
    }

    #[test]
    fn a_damaged_unit_is_refused() {
        let good = describe(false, "1", "2", b"").unwrap();
        assert!(parse(&good).is_some());
        for end in 0..good.len() {
            assert!(parse(&good[..end]).is_none(), "{end} bytes");
        }
        let mut other = good.to_vec();
        other[0] = 2;
        assert!(parse(&other).is_none());
    }
}
