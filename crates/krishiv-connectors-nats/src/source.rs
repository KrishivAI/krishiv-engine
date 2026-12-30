// SPDX-License-Identifier: Apache-2.0
//! The streaming source: one `JetStream` stream, read by sequence.
//!
//! The position is the checkpoint's alone; nothing is acknowledged or deleted on the server. A position also names the
//! time the stream was made, which is how a stream that was deleted and made again is noticed.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_schema::{Schema, SchemaRef};
use async_nats::jetstream::stream::{Info, RawMessageErrorKind, RetentionPolicy};
use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krishiv_common::error::KrishivStreamSourceDataLoss;
use krishiv_exec::Result;
use krishiv_store::egress::EgressScope;
use krishiv_stream::source::{ReadLimit, ReadUnit, SplitReader, StreamSource};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use krishiv_types::{ArrayType, DataType, StructField, StructType};

use crate::client::{NatsClient, Session};
use crate::error::NatsFailure;
use crate::offset::{Position, unit};
use crate::options::{FORMAT, NatsOptions, Start, client_error, internal, invalid};
use crate::reader::NatsReader;

/// A NATS stream as a streaming source.
#[derive(Debug, Clone)]
pub struct NatsSource {
    id: SourceId,
    schema: SchemaRef,
    shared: Arc<Shared>,
}

/// What the source, its readers and a batch scan share.
#[derive(Debug)]
pub(crate) struct Shared {
    pub(crate) client: NatsClient,
    pub(crate) options: NatsOptions,
    /// Reading went on past data that is gone.
    pub(crate) lost: AtomicBool,
}

impl NatsSource {
    /// A source of `options` (names ignore case). It connects at the first read, and only to servers that `scope`
    /// allows.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` naming the option.
    pub fn try_new(
        id: SourceId,
        options: &BTreeMap<String, String>,
        scope: EgressScope,
    ) -> Result<Self> {
        let options = NatsOptions::parse(options)?;
        let client = NatsClient::new(options.client.clone(), scope);
        Ok(Self {
            id,
            schema: schema(options.include_headers),
            shared: Arc::new(Shared::new(client, options)),
        })
    }

    /// Whether the source went on past data that the stream no longer had (`failOnDataLoss` = `false`).
    #[must_use]
    pub fn data_lost(&self) -> bool {
        self.shared.lost.load(Ordering::Relaxed)
    }
}

/// The columns of a read.
pub(crate) fn schema(include_headers: bool) -> SchemaRef {
    let mut fields = vec![
        DataType::Binary.to_arrow_field("value", false),
        DataType::String.to_arrow_field("subject", false),
        DataType::String.to_arrow_field("stream", false),
        DataType::Long.to_arrow_field("sequence", false),
        DataType::Timestamp.to_arrow_field("timestamp", false),
    ];
    if include_headers {
        let header = StructType::new(vec![
            StructField::new("key", DataType::String, false),
            StructField::new("value", DataType::Binary, false),
        ]);
        let headers = DataType::Array(ArrayType::new(DataType::Struct(header), false).into());
        fields.push(headers.to_arrow_field("headers", false));
    }
    Arc::new(Schema::new(fields))
}

/// What a read needs to know of the stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StreamInfo {
    /// When the stream was made, in nanoseconds since 1970.
    pub(crate) created: i64,
    /// The first sequence the stream still has; one more than `last` when it is empty (0 when it never had a message).
    pub(crate) first: u64,
    /// The last sequence the stream gave out.
    pub(crate) last: u64,
}

impl StreamInfo {
    /// The sequence of the next message that is published.
    pub(crate) fn end(&self) -> u64 {
        self.last.saturating_add(1)
    }
}

impl Shared {
    pub(crate) fn new(client: NatsClient, options: NatsOptions) -> Self {
        Self {
            client,
            options,
            lost: AtomicBool::new(false),
        }
    }

    pub(crate) fn stream(&self) -> &str {
        &self.options.stream
    }

    /// Fails for data that is gone, or notes it and goes on with `failOnDataLoss` = `false`.
    pub(crate) fn data_loss(&self, wanted: String, available: &str) -> Result<()> {
        if self.options.fail_on_data_loss {
            return Err(KrishivStreamSourceDataLoss {
                format: FORMAT.to_owned(),
                split: self.stream().to_owned(),
                wanted,
                available: available.to_owned(),
            }
            .into());
        }
        self.lost.store(true, Ordering::Relaxed);
        tracing::warn!(
            stream = self.stream(),
            "NATS: some data may have been lost: the query needs {wanted}, but {available}"
        );
        Ok(())
    }

    /// What the server knows of the stream.
    pub(crate) async fn info(&self) -> Result<StreamInfo> {
        const DESCRIBE: &str = "describe the stream";
        let name = self.stream();
        let describe = |session: Session| async move {
            let stream = session.jetstream.get_stream_no_info(name).await;
            let info = stream.map_err(|e| NatsFailure::of(&e))?.get_info().await;
            info.map_err(|e| NatsFailure::of(&e))
        };
        let info: Info = self
            .client
            .read(describe)
            .await
            .map_err(|e| client_error(DESCRIBE, &e))?;
        if info.config.retention != RetentionPolicy::Limits {
            let reason = "the stream deletes messages when its consumers acknowledge them (retention `workqueue` or \
                          `interest`), so they cannot be read again after a failure; read a stream with the retention \
                          `limits`, which can have this one as its source";
            return Err(invalid("stream", name, reason));
        }
        let created = i64::try_from(info.created.unix_timestamp_nanos())
            .map_err(|_| internal("the time the NATS stream was made is out of range"))?;
        Ok(StreamInfo {
            created,
            first: info.state.first_sequence,
            last: info.state.last_sequence,
        })
    }

    /// The position `start` means now.
    pub(crate) async fn position(&self, start: Start, info: &StreamInfo) -> Result<Position> {
        let next = match start {
            Start::Earliest => info.first.max(1),
            Start::Latest => info.end(),
            Start::At(sequence) => sequence,
            Start::Time(millis) => self.at_time(millis, info).await?,
        };
        Ok(Position {
            next,
            created: info.created,
        })
    }

    /// The first sequence whose message is not older than `millis`, or the stream's end.
    ///
    /// A binary search with reads that the stream's leader answers: a consumer may be on a replica that is behind.
    async fn at_time(&self, millis: i64, info: &StreamInfo) -> Result<u64> {
        let wanted = i128::from(millis) * 1_000_000;
        let (mut low, mut high) = (info.first.max(1), info.end());
        while low < high {
            let middle = low + (high - low) / 2;
            match self.message_from(middle, ">").await? {
                Some((sequence, time)) if time < wanted => low = sequence.saturating_add(1),
                _ => high = middle,
            }
        }
        // What is at `low` may be deleted, and the first message after it is then the one.
        if low >= info.end() {
            return Ok(low);
        }
        let found = self.message_from(low, ">").await?;
        Ok(found.map_or_else(|| info.end(), |(sequence, _)| sequence))
    }

    /// The sequence and the time (nanoseconds since 1970) of the first message from `from` on that matches `subject`.
    async fn message_from(&self, from: u64, subject: &str) -> Result<Option<(u64, i128)>> {
        let name = self.stream();
        let find = |session: Session| async move {
            let stream = session.jetstream.get_stream_no_info(name).await;
            let stream = stream.map_err(|e| NatsFailure::of(&e))?;
            match stream.get_first_raw_message_by_subject(subject, from).await {
                Ok(found) => Ok(Some((found.sequence, found.time.unix_timestamp_nanos()))),
                Err(e) if e.kind() == RawMessageErrorKind::NoMessageFound => Ok(None),
                Err(e) => Err(NatsFailure::of(&e)),
            }
        };
        let found = self.client.read(find).await;
        found.map_err(|e| client_error("find a message", &e))
    }

    /// The sequence of the first message from `from` on that the read's subjects match, as the stream's leader has it.
    pub(crate) async fn next_match(&self, from: u64) -> Result<Option<u64>> {
        let from = from.max(1);
        if self.options.subjects.is_empty() {
            return Ok(self.message_from(from, ">").await?.map(|(s, _)| s));
        }
        let mut least = None;
        for subject in &self.options.subjects {
            if let Some((sequence, _)) = self.message_from(from, subject).await? {
                least = Some(least.map_or(sequence, |l: u64| l.min(sequence)));
            }
        }
        Ok(least)
    }

    /// The position to go on from: `from`, unless messages after it are gone, which is an error unless
    /// `failOnDataLoss` is `false`.
    pub(crate) fn check(&self, from: &Position, info: &StreamInfo) -> Result<Position> {
        let (available, position) = if from.created != info.created {
            let text = "the stream was deleted and made again".to_owned();
            (text, Position::start_of(info.created))
        } else if from.next > info.end() {
            let text = format!("the stream ends at {}", info.last);
            (text, Position::start_of(info.created))
        } else if from.next > 0 && info.first > from.next {
            let position = Position {
                next: info.first,
                created: info.created,
            };
            (format!("the stream begins at {}", info.first), position)
        } else {
            return Ok(*from);
        };
        self.data_loss(
            format!("the messages from sequence {}", from.next),
            &available,
        )?;
        Ok(position)
    }

    /// The position at most `limit` sequences after `from`, or the stream's end.
    async fn cut(&self, from: Position, limit: Option<u64>) -> Result<Position> {
        let info = self.info().await?;
        let from = self.check(&from, &info)?;
        let start = from.next.max(info.first).max(1);
        let next = limit.map_or(u64::MAX, |limit| start.saturating_add(limit));
        let next = next.min(info.end());
        // Nothing was published yet, or the limit is 0.
        if next <= from.next.max(1) {
            return Ok(from);
        }
        Ok(Position {
            next,
            created: info.created,
        })
    }
}

/// The smaller of the option and the trigger's row limit, none when the trigger asks for everything available.
fn row_limit(limit: &ReadLimit, option: Option<u64>) -> Option<u64> {
    fn rows(limit: &ReadLimit) -> Option<u64> {
        match limit {
            ReadLimit::MaxRows(rows) => Some(*rows),
            ReadLimit::Composite(limits) => limits.iter().filter_map(rows).min(),
            ReadLimit::SourceDefault
            | ReadLimit::All
            | ReadLimit::MaxFiles(_)
            | ReadLimit::MaxBytes(_) => None,
        }
    }
    if limit.reads_all() {
        return None;
    }
    rows(limit).into_iter().chain(option).min()
}

impl StreamSource for NatsSource {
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
        ready(Ok(vec![SplitId::new(self.shared.stream())])).boxed()
    }

    fn initial_offset(
        &self,
        _split: SplitId,
        _at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        async move {
            let info = self.shared.info().await?;
            let starting = self.shared.options.starting;
            Ok(self.shared.position(starting, &info).await?.encode())
        }
        .boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        async move {
            let limit = row_limit(limit, self.shared.options.max_offsets_per_trigger);
            let mut end = BTreeMap::new();
            for (split, from) in start {
                let to = self.shared.cut(Position::decode(from)?, limit).await?;
                end.insert(split.clone(), to.encode());
            }
            Ok(end)
        }
        .boxed()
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
        let reader = NatsReader::open(Arc::clone(&self.shared), self.schema(), &unit);
        ready(reader.map(|r| Box::new(r) as Box<dyn SplitReader>)).boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        positions: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        match positions {
            [(_, position)] => Ok(position.clone()),
            _ => Err(internal("a NATS stream is read by one reader")),
        }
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

#[cfg(test)]
mod tests;
