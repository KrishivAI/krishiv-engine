// SPDX-License-Identifier: Apache-2.0
//! [`RabbitmqStreamSource`], a stream or a super stream as a source of a streaming query.
//!
//! The position comes from the checkpoint only; nothing is stored in the broker. Each stream is one split, so a super
//! stream has one split for each partition.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow_schema::{Schema, SchemaRef};
use futures::FutureExt;
use futures::future::{BoxFuture, ready, try_join_all};
use krishiv_common::error::{KrishivStreamSourceDataLoss, KrishivUnsupportedFeature};
use krishiv_exec::Result;
use krishiv_store::egress::EgressScope;
use krishiv_stream::source::{ReadLimit, ReadUnit, SplitReader, StreamSource};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use krishiv_types::{ArrayType, DataType, StructField, StructType};
use tokio::time::{Instant, sleep};

use crate::broker::Broker;
use crate::connect::pause;
use crate::offset::{NO_MESSAGE, Position, Seen, unit};
use crate::options::{
    FORMAT, Start, Starting, StreamOptions, Streams, client_error, internal, invalid,
};
use crate::reader::StreamReader;
use crate::stream::Begin;
use crate::stream::client::{at_time, bounds, partitions, peek};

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
    /// Since when a stream has ended before the offset the query has read up to.
    behind: Mutex<BTreeMap<String, Instant>>,
    /// For each stream, the last end returned and the time of the message before it. The checkpoint keeps it too.
    seen: Mutex<BTreeMap<String, Seen>>,
}

impl Shared {
    pub(crate) fn new(broker: Broker, options: StreamOptions) -> Self {
        Self {
            broker: Arc::new(broker),
            options,
            lost: AtomicBool::new(false),
            listed: Mutex::new(Vec::new()),
            behind: Mutex::new(BTreeMap::new()),
            seen: Mutex::new(BTreeMap::new()),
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

    /// The first offset of `split`, the end of its last message and the time of that one.
    async fn bounds(&self, split: &str) -> Result<(u64, u64, Option<i64>)> {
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
            Start::Time(ms) => self.at_time(split, ms, 0).await?,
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

    /// The offset of the first message of `split` from `time` on. Without one it is the end of a broker that has the
    /// stream at least up to `reach`.
    pub(crate) async fn at_time(&self, split: &str, time: i64, reach: u64) -> Result<u64> {
        at_time(&self.broker, self.options.advertised, split, time, reach)
            .await
            .map_err(|e| client_error("find the offset of a time", &e))
    }

    /// The end of the stream `split`, of which the query has read up to `from`. `restored` is what the checkpoint says
    /// the query had seen.
    async fn end(&self, split: &str, from: Position, restored: Option<Seen>) -> Result<u64> {
        let seen = lock(&self.seen).get(split).copied().or(restored);
        self.check(split, from, seen, false).await
    }

    /// The end of the stream `split`, which has to be the one that the query read up to `from` and saw `seen` of.
    /// With `received` a read has messages from `from` on that only this call can vouch for.
    pub(crate) async fn check(
        &self,
        split: &str,
        from: Position,
        seen: Option<Seen>,
        received: bool,
    ) -> Result<u64> {
        let (_, mut end, mut time) = self.bounds(split).await?;
        let replica = !self.options.advertised;
        // Offsets only grow, so the stream must reach the position and, on a replica, the end returned before.
        let wanted = seen.map_or(from.0, |(seen, _)| seen.max(from.0));
        // Without the advertised addresses a replica that is behind can answer, so it gets time. The call waits:
        // success before the replica has the offset would say that nothing is new, and `Trigger.Once` would end.
        if replica {
            let mut attempt = 0;
            while end < wanted {
                // Kept over calls, so that a caller that gives up and asks again does not wait anew.
                let since = *lock(&self.behind)
                    .entry(split.to_owned())
                    .or_insert_with(Instant::now);
                let left = self.broker.settings.reconnect.checked_sub(since.elapsed());
                let Some(left) = left.filter(|left| !left.is_zero()) else {
                    break;
                };
                sleep(pause(attempt).min(left)).await;
                attempt = attempt.saturating_add(1);
                (_, end, time) = self.bounds(split).await?;
            }
        }
        let mut removed = false;
        let replaced = match seen {
            Some((seen, time)) if end >= seen => {
                let mut attempt = 0;
                loop {
                    if let Some(found) = self.recorded(split, seen, time).await? {
                        // A stream created again that has dropped the message already looks like this, too.
                        removed = matches!(found, Recorded::Removed) && received && from.0 < seen;
                        break matches!(found, Recorded::Other);
                    }
                    // The broker asked does not have the message: a replica behind the one that gave the end.
                    let since = *lock(&self.behind)
                        .entry(split.to_owned())
                        .or_insert_with(Instant::now);
                    let left = self.broker.settings.reconnect.checked_sub(since.elapsed());
                    let Some(left) = left.filter(|left| replica && !left.is_zero()) else {
                        break true;
                    };
                    sleep(pause(attempt).min(left)).await;
                    attempt = attempt.saturating_add(1);
                }
            }
            _ => false,
        };
        if end < wanted || replaced {
            // So this is a new stream with the old name.
            let available = format!("the stream was created again and ends at {end}");
            self.data_loss(split, &from.0.to_string(), &available)?;
        } else if removed {
            let available =
                "the stream no longer has the message that tells whether it is the same one";
            self.data_loss(split, &from.0.to_string(), available)?;
        }
        // The stream has caught up, or the loss is accepted: a later lag gets its own time. Kept until here, because
        // an earlier call may have been given up while it waited.
        lock(&self.behind).remove(split);
        match sighting(end, time) {
            Some(seen) => lock(&self.seen).insert(split.to_owned(), seen),
            None => lock(&self.seen).remove(split),
        };
        Ok(end)
    }

    /// What became of the chunk that ended at `end`, written at `time`; `None` when the broker asked does not have it
    /// yet.
    async fn recorded(&self, split: &str, end: u64, time: i64) -> Result<Option<Recorded>> {
        let Some(last) = end.checked_sub(1) else {
            return Ok(Some(Recorded::Same));
        };
        let (chunk, stats) = peek(
            &self.broker,
            self.options.advertised,
            split,
            Begin::Offset(last),
        )
        .await
        .map_err(|e| client_error("look at a message of a stream", &e))?;
        if time == NO_MESSAGE {
            // Retention only moves the start of a stream forward, and the offset `end` held a chunk of the broker. A
            // stream that begins earlier, or delivers a message from there or before (even one that it has dropped by the
            // time of its statistics), is another one, or a replica that has dropped less, which gets time. Otherwise the stream can be the same one, but it has nothing left before `end`: messages
            // that a read got from there are from another one, or cannot be told apart.
            let taken = chunk.is_some_and(|c| c.first <= end);
            return Ok((stats.first >= end && !taken).then_some(Recorded::Removed));
        }
        // A chunk that begins after `last`, or a stream that begins after it with no message left: the broker has
        // removed the chunk.
        Ok(match chunk {
            Some(c) if c.first > last => Some(Recorded::Removed),
            Some(c) if c.next == end && c.time == time => Some(Recorded::Same),
            Some(_) => Some(Recorded::Other),
            None => (stats.first > last).then_some(Recorded::Removed),
        })
    }
}

/// What to keep of a stream that ends at `end`, whose last message is from `time`.
fn sighting(end: u64, time: Option<i64>) -> Option<Seen> {
    match time {
        Some(time) => Some((end, time)),
        None => (end > 0).then_some((end, NO_MESSAGE)),
    }
}

/// The chunk that a query has seen, as the stream has it now.
enum Recorded {
    Same,
    Other,
    /// Retention has dropped it, so it says nothing about the stream.
    Removed,
}

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The smaller of the limit of the trigger and the option `maxOffsetsPerTrigger`, none when the trigger asks for
/// everything available.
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

/// Divides `budget` messages among splits that have `waiting` messages each: equal shares, and what a split does not
/// use goes to the others. With fewer messages than splits the turn starts at `first`, so that each split gets one.
fn share_out(budget: u64, waiting: &[u64], first: usize) -> Vec<u64> {
    let mut shares = vec![0; waiting.len()];
    let mut left = budget;
    loop {
        let open = shares.iter().zip(waiting).filter(|(s, w)| s < w).count();
        let open = u64::try_from(open).unwrap_or(u64::MAX);
        if left == 0 || open == 0 {
            return shares;
        }
        let share = (left / open).max(1);
        for turn in 0..waiting.len() {
            let i = (first % waiting.len() + turn) % waiting.len();
            let more = share.min(left).min(waiting[i] - shares[i]);
            shares[i] += more;
            left -= more;
        }
    }
}

/// A RabbitMQ stream, or all partitions of a super stream.
#[derive(Debug)]
pub struct RabbitmqStreamSource {
    id: SourceId,
    schema: SchemaRef,
    shared: Arc<Shared>,
    /// Which split is first when there are fewer messages allowed than splits.
    turn: AtomicUsize,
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
            turn: AtomicUsize::new(0),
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
        // The end first: a stream created again between the two questions then differs from what was seen, where the
        // other order would name the new stream as the one the position is from.
        let (position, end, time) = loop {
            let (_, end, time) = self.shared.bounds(split.as_str()).await?;
            let position = self
                .shared
                .resolve("startingOffsets", split.as_str(), start)
                .await?;
            // A stream that had no message at the first question and has the position only now is asked again: without a
            // message the checkpoint would not tell which stream the position is from. A stream that only has chunks of
            // the broker left keeps its positions, and is not waited on.
            if position.0 <= end || time.is_some() {
                break (position, end, time);
            }
        };
        // At offset 0 a stream that was created again is read whole.
        let seen = sighting(end, time).filter(|_| position.0 > 0);
        Ok(position.encode_seen(seen))
    }

    async fn latest(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
        limit: &ReadLimit,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        let all: Vec<_> = start.iter().collect();
        let mut found = Vec::with_capacity(all.len());
        for some in all.chunks(PARALLEL) {
            let mut ends: Vec<BoxFuture<'_, Result<(SplitId, u64, u64)>>> = Vec::new();
            for &(split, from) in some {
                let (position, seen) = Position::decode_seen(from)?;
                ends.push(
                    async move {
                        let end = self.shared.end(split.as_str(), position, seen).await?;
                        Ok((split.clone(), position.0, end))
                    }
                    .boxed(),
                );
            }
            found.extend(try_join_all(ends).await?);
        }
        // The limit holds for all splits together.
        let shares = row_limit(limit, self.shared.options.max_offsets).map(|rows| {
            let waiting: Vec<u64> = found
                .iter()
                .map(|(_, from, end)| end.saturating_sub(*from))
                .collect();
            share_out(rows, &waiting, self.turn.fetch_add(1, Ordering::Relaxed))
        });
        let ends = found
            .into_iter()
            .enumerate()
            .map(|(i, (split, from, end))| {
                let most = shares
                    .as_ref()
                    .map_or(u64::MAX, |shares| from.saturating_add(shares[i]));
                let to = end.min(most);
                // A split with nothing new keeps its bytes, so that it is not taken for new data. One that only waits for
                // its share takes what was seen of it into the checkpoint: another split moves then.
                // One that ends before the position was created again and goes back to its end.
                let offset = if end == from {
                    start[&split].clone()
                } else {
                    let seen = lock(&self.shared.seen).get(split.as_str()).copied();
                    Position(to).encode_seen(seen)
                };
                (split, offset)
            })
            .collect();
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

    /// The end of a batch holds what was seen of the stream, by which the next one notices that the
    /// stream was deleted and created again. The position of a running reader does not.
    fn check_continuous(&self) -> Result<()> {
        Err(KrishivUnsupportedFeature {
            feature: "a continuous query over a RabbitMQ stream, which would not notice a stream that was deleted and created again; use a processing time trigger"
                .to_owned(),
        }
        .into())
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
