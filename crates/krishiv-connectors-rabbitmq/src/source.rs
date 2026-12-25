// SPDX-License-Identifier: Apache-2.0
//! [`RabbitmqStreamSource`], a stream or a super stream as a source of a streaming query.
//!
//! The position comes from the checkpoint only; nothing is stored in the broker. Each stream is one split, so a super
//! stream has one split for each partition.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow_schema::{Schema, SchemaRef};
use futures::FutureExt;
use futures::future::{BoxFuture, ready, try_join_all};
use krishiv_common::error::KrishivStreamSourceDataLoss;
use krishiv_exec::Result;
use krishiv_store::egress::EgressScope;
use krishiv_stream::source::{ReadLimit, ReadUnit, SplitReader, StreamSource};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use krishiv_types::{ArrayType, DataType, StructField, StructType};

use crate::broker::Broker;
use crate::offset::{Position, unit};
use crate::options::{
    FORMAT, Start, Starting, StreamOptions, Streams, client_error, internal, invalid,
};
use crate::reader::StreamReader;
use crate::stream::client::{at_time, bounds, partitions};

/// How many streams are asked at the same time.
pub(crate) const PARALLEL: usize = 16;

/// The type of the column `headers`.
pub(crate) fn headers_type() -> DataType {
    let entry = StructType::new(vec![
        StructField::new("key", DataType::String, false),
        StructField::new("value", DataType::Binary, true),
    ]);
    DataType::Array(ArrayType::new(DataType::Struct(entry), false).into())
}

/// The columns of a stream.
pub(crate) fn schema(include_headers: bool) -> SchemaRef {
    let mut fields = vec![
        DataType::Binary.to_arrow_field("value", true),
        DataType::Long.to_arrow_field("offset", false),
        DataType::Timestamp.to_arrow_field("timestamp", true),
        DataType::String.to_arrow_field("stream", false),
        DataType::String.to_arrow_field("messageId", true),
        DataType::String.to_arrow_field("contentType", true),
    ];
    if include_headers {
        fields.push(headers_type().to_arrow_field("headers", false));
    }
    Arc::new(Schema::new(fields))
}

/// What the source, its readers and a table share.
#[derive(Debug)]
pub(crate) struct Shared {
    pub(crate) broker: Arc<Broker>,
    pub(crate) options: StreamOptions,
    lost: AtomicBool,
    /// The streams the broker named last.
    listed: Mutex<Vec<String>>,
}

impl Shared {
    pub(crate) fn new(broker: Broker, options: StreamOptions) -> Self {
        Self {
            broker: Arc::new(broker),
            options,
            lost: AtomicBool::new(false),
            listed: Mutex::new(Vec::new()),
        }
    }

    /// The streams to read.
    pub(crate) async fn list(&self) -> Result<Vec<String>> {
        let streams = match &self.options.streams {
            Streams::One(stream) => vec![stream.clone()],
            Streams::Super(name) => partitions(&self.broker, name)
                .await
                .map_err(|e| client_error("list the partitions of a super stream", &e))?,
        };
        lock(&self.listed).clone_from(&streams);
        Ok(streams)
    }

    pub(crate) fn data_lost(&self) -> bool {
        self.lost.load(Ordering::Relaxed)
    }

    /// Fails the query, or notes the loss when the option `failOnDataLoss` is `false`.
    pub(crate) fn data_loss(&self, split: &str, wanted: &str, available: &str) -> Result<()> {
        if self.options.fail_on_data_loss {
            return Err(KrishivStreamSourceDataLoss {
                format: FORMAT.to_owned(),
                split: split.to_owned(),
                wanted: wanted.to_owned(),
                available: available.to_owned(),
            }
            .into());
        }
        tracing::warn!(
            split,
            "RabbitMQ: some data may have been lost: the query needs {wanted}, but {available}"
        );
        self.lost.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// The first offset of `split` and the end of its last message.
    async fn bounds(&self, split: &str) -> Result<(u64, u64)> {
        bounds(&self.broker, self.options.advertised, split)
            .await
            .map_err(|e| client_error("find the end of a stream", &e))
    }

    /// The start that `starting`, the value of `option`, has for `split`.
    pub(crate) fn named(&self, option: &str, starting: &Starting, split: &str) -> Result<Start> {
        let splits = match starting {
            Starting::All(start) => return Ok(*start),
            Starting::Splits(splits) => splits,
        };
        let listed = lock(&self.listed);
        if let Some(other) = splits.keys().find(|name| !listed.contains(name)) {
            return Err(invalid(option, other, "the query reads no such stream"));
        }
        splits.get(split).copied().ok_or_else(|| {
            invalid(
                option,
                split,
                "the query reads this stream, but the option does not name it",
            )
        })
    }

    /// The offset that `start`, a value of `option`, means now.
    pub(crate) async fn resolve(
        &self,
        option: &str,
        split: &str,
        start: Start,
    ) -> Result<Position> {
        Ok(Position(match start {
            Start::Earliest => self.bounds(split).await?.0,
            Start::Latest => self.bounds(split).await?.1,
            Start::Time(ms) => at_time(&self.broker, self.options.advertised, split, ms)
                .await
                .map_err(|e| client_error("find the offset of a time", &e))?,
            Start::At(offset) => {
                let end = self.bounds(split).await?.1;
                if offset > end {
                    let reason = format!("the stream `{split}` ends at {end}");
                    return Err(invalid(option, &offset.to_string(), &reason));
                }
                offset
            }
        }))
    }

    /// The end of a batch that starts at `from` and has at most `share` messages.
    async fn cut(&self, split: &str, from: Position, share: Option<u64>) -> Result<Position> {
        let end = self.bounds(split).await?.1;
        if end < from.0 {
            // Offsets only grow, also when the broker removes messages. So this is a new stream with the old name.
            let available = format!("the stream was created again and ends at {end}");
            self.data_loss(split, &from.0.to_string(), &available)?;
        }
        let most = share.map_or(u64::MAX, |share| from.0.saturating_add(share));
        Ok(Position(end.min(most)))
    }
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The smaller of the limit of the trigger and the option `maxOffsetsPerTrigger`.
fn row_limit(limit: &ReadLimit, option: Option<u64>) -> Option<u64> {
    let of_trigger = match limit {
        ReadLimit::MaxRows(rows) => Some(*rows),
        ReadLimit::Composite(limits) => limits.iter().filter_map(|l| row_limit(l, None)).min(),
        ReadLimit::All | ReadLimit::MaxFiles(_) | ReadLimit::MaxBytes(_) => None,
    };
    of_trigger.into_iter().chain(option).min()
}

/// A RabbitMQ stream, or all partitions of a super stream.
#[derive(Debug)]
pub struct RabbitmqStreamSource {
    id: SourceId,
    schema: SchemaRef,
    shared: Arc<Shared>,
}

impl RabbitmqStreamSource {
    /// A source with these options. It does not connect yet.
    ///
    /// # Errors
    /// An option that is unknown, missing or wrong, or certificates that cannot be read.
    pub fn try_new(
        id: SourceId,
        options: &BTreeMap<String, String>,
        scope: EgressScope,
    ) -> Result<Self> {
        let options = StreamOptions::parse(options)?;
        let broker = Broker::try_new(options.connection.clone(), scope)
            .map_err(|e| client_error("read the certificates", &e))?;
        Ok(Self {
            id,
            schema: schema(options.include_headers),
            shared: Arc::new(Shared::new(broker, options)),
        })
    }

    /// Whether the query went on past messages that a stream no longer had (`failOnDataLoss` = `false`).
    #[must_use]
    pub fn data_lost(&self) -> bool {
        self.shared.data_lost()
    }

    async fn initial(&self, split: SplitId, at_query_start: bool) -> Result<SourceOffset> {
        let start = if at_query_start {
            let unknown = lock(&self.shared.listed).is_empty();
            if unknown {
                self.shared.list().await?;
            }
            let starting = &self.shared.options.start;
            self.shared
                .named("startingOffsets", starting, split.as_str())?
        } else {
            // A partition that was added later is read whole.
            Start::Earliest
        };
        let position = self
            .shared
            .resolve("startingOffsets", split.as_str(), start)
            .await?;
        Ok(position.encode())
    }

    async fn latest(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
        limit: &ReadLimit,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        let splits = u64::try_from(start.len()).unwrap_or(u64::MAX).max(1);
        let share =
            row_limit(limit, self.shared.options.max_offsets).map(|rows| (rows / splits).max(1));
        let all: Vec<_> = start.iter().collect();
        let mut ends = BTreeMap::new();
        for some in all.chunks(PARALLEL) {
            let mut found: Vec<BoxFuture<'_, Result<(SplitId, SourceOffset)>>> = Vec::new();
            for &(split, from) in some {
                let from = Position::decode(from)?;
                found.push(
                    async move {
                        let end = self.shared.cut(split.as_str(), from, share).await?;
                        Ok((split.clone(), end.encode()))
                    }
                    .boxed(),
                );
            }
            ends.extend(try_join_all(found).await?);
        }
        Ok(ends)
    }
}

impl StreamSource for RabbitmqStreamSource {
    fn id(&self) -> SourceId {
        self.id
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn replayable(&self) -> bool {
        true
    }

    fn may_lose(&self) -> bool {
        !self.shared.options.fail_on_data_loss
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        async {
            let streams = self.shared.list().await?;
            Ok(streams.iter().map(|stream| SplitId::new(stream)).collect())
        }
        .boxed()
    }

    fn initial_offset(
        &self,
        split: SplitId,
        at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        self.initial(split, at_query_start).boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        self.latest(start, limit).boxed()
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        ready(unit(split, &from, to.as_ref()).map(|unit| unit.into_iter().collect())).boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        let reader = StreamReader::open(Arc::clone(&self.shared), Arc::clone(&self.schema), &unit);
        ready(reader.map(|reader| Box::new(reader) as Box<dyn SplitReader>)).boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        match units {
            [(_, position)] => Ok(position.clone()),
            _ => Err(internal("a RabbitMQ stream is read as one unit")),
        }
    }

    /// The checkpoint holds the position; RabbitMQ is not told of it.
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

#[cfg(test)]
mod tests;
