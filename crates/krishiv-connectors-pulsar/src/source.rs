// SPDX-License-Identifier: Apache-2.0
//! The streaming source: which partitions there are, where a query begins in each and where a micro-batch ends.

use std::collections::{BTreeMap, BTreeSet};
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

use crate::client::{Begin, Client, Consumer};
use crate::entries::{Entries, Step};
use crate::error::PulsarError;
use crate::message;
use crate::offset::{Position, unit};
use crate::options::{
    FORMAT, PulsarOptions, Start, Starting, Topics, client_error, internal, invalid,
};
use crate::proto::ServerError;
use crate::reader::TopicReader;

/// How many partitions are asked about at the same time.
pub(crate) const PARALLEL: usize = 16;

/// How often the end of a topic is asked for when its broker goes away.
const ATTEMPTS: u32 = 5;

/// The columns of a message, in the order the reader builds them.
pub(crate) fn schema(include_headers: bool) -> SchemaRef {
    let mut fields = vec![
        DataType::Binary.to_arrow_field("key", true),
        DataType::Binary.to_arrow_field("value", true),
        DataType::String.to_arrow_field("topic", true),
        DataType::Integer.to_arrow_field("partition", true),
        DataType::String.to_arrow_field("messageId", true),
        DataType::Timestamp.to_arrow_field("timestamp", true),
        DataType::Timestamp.to_arrow_field("eventTimestamp", true),
        DataType::Binary.to_arrow_field("schemaVersion", true),
    ];
    if include_headers {
        let header = StructType::new(vec![
            StructField::new("key", DataType::String, false),
            StructField::new("value", DataType::Binary, false),
        ]);
        let headers = ArrayType::new(DataType::Struct(header), false);
        fields.push(DataType::Array(headers.into()).to_arrow_field("headers", false));
    }
    Arc::new(Schema::new(fields))
}

/// The topic that `split` belongs to, and its number when it is a partition.
pub(crate) fn topic_and_partition(split: &str) -> (&str, Option<i32>) {
    let parts = split.rsplit_once("-partition-");
    match parts.and_then(|(topic, n)| Some((topic, n.parse().ok().filter(|n: &i32| *n >= 0)?))) {
        Some((topic, partition)) => (topic, Some(partition)),
        None => (split, None),
    }
}

/// What the source and its readers have in common.
#[derive(Debug)]
pub(crate) struct Shared {
    client: Arc<Client>,
    pub(crate) options: PulsarOptions,
    /// The durable subscription that keeps the messages the query still needs; none for a batch read.
    hold: Option<String>,
    lost: AtomicBool,
    /// The open subscription of each partition. They get no messages.
    holds: Mutex<BTreeMap<String, Arc<Consumer>>>,
    /// Up to where each partition was acknowledged.
    acknowledged: Mutex<BTreeMap<String, Position>>,
    /// The partitions as last listed.
    listed: Mutex<Vec<String>>,
}

impl Shared {
    pub(crate) fn new(client: Client, options: PulsarOptions, hold: Option<String>) -> Self {
        Self {
            client: Arc::new(client),
            options,
            hold,
            lost: AtomicBool::new(false),
            holds: Mutex::default(),
            acknowledged: Mutex::default(),
            listed: Mutex::default(),
        }
    }

    /// The partitions of all topics of the query; a topic without partitions is one itself.
    pub(crate) async fn list(&self) -> Result<Vec<String>> {
        let failed = |e: PulsarError| client_error("list the topics", &e);
        let (topics, named) = match &self.options.topics {
            Topics::Named(topics) => (topics.iter().cloned().collect::<BTreeSet<_>>(), true),
            Topics::Pattern { namespace, pattern } => {
                let all = self.client.topics(namespace).await.map_err(failed)?;
                let topics = all.iter().map(|t| topic_and_partition(t).0);
                let system = |t: &str| t.rsplit('/').next().is_some_and(|t| t.starts_with("__"));
                let topics = topics.filter(|t| !system(t) && pattern.is_match(t));
                (topics.map(str::to_owned).collect(), false)
            }
        };
        let topics: Vec<String> = topics.into_iter().collect();
        let mut splits = Vec::new();
        for some in topics.chunks(PARALLEL) {
            let counts = some
                .iter()
                .map(|topic| self.client.partitions(topic, false));
            for (topic, count) in some.iter().zip(futures::future::join_all(counts).await) {
                match count {
                    Ok(0) => splits.push(topic.clone()),
                    Ok(n) => splits.extend((0..n).map(|n| format!("{topic}-partition-{n}"))),
                    // It was deleted after the namespace was listed.
                    Err(e) if !named && e.code() == Some(ServerError::TopicNotFound) => {}
                    Err(e) => return Err(failed(e)),
                }
            }
        }
        splits.dedup();
        lock(&self.listed).clone_from(&splits);
        Ok(splits)
    }

    pub(crate) fn data_lost(&self) -> bool {
        self.lost.load(Ordering::Relaxed)
    }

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
            "Pulsar: some data may have been lost: the query needs {wanted}, but {available}"
        );
        self.lost.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// The entries of `split` from the one before `from` on, so that the reader sees whether it is still there.
    pub(crate) fn entries(&self, split: &str, from: Position, bounded: bool) -> Entries {
        Entries::new(
            Arc::clone(&self.client),
            split.to_owned(),
            from.witness().unwrap_or(from),
            self.options.receiver_queue_size,
            bounded,
        )
    }

    /// The subscription of `split`, opened when it is not. A named one keeps the messages it has not acknowledged.
    async fn hold(&self, split: &str) -> Result<Arc<Consumer>, PulsarError> {
        let old = {
            let mut holds = lock(&self.holds);
            match holds.get(split) {
                Some(open) if !open.is_closed() => return Ok(Arc::clone(open)),
                _ => holds.remove(split),
            }
        };
        // The broker lets only one consumer have the subscription.
        drop(old);
        let begin = match &self.hold {
            Some(name) => Begin::Durable(name.clone()),
            None => Begin::Reader(Position::BEGINNING.start()),
        };
        let consumer = Arc::new(self.client.subscribe(split, &begin, 0).await?);
        lock(&self.holds).insert(split.to_owned(), Arc::clone(&consumer));
        Ok(consumer)
    }

    /// The place after the last message of `split`.
    async fn end(&self, split: &str) -> Result<Position, PulsarError> {
        let mut attempt = 1;
        loop {
            let last = match self.hold(split).await {
                Ok(hold) => hold.last_message().await,
                Err(e) => return Err(e),
            };
            match last {
                Ok(last) => return Ok(Position::after_last(&last)),
                Err(e) if e.is_transient() && attempt < ATTEMPTS => {
                    lock(&self.holds).remove(split);
                    tokio::time::sleep(crate::connect::pause(attempt)).await;
                    attempt += 1;
                }
                Err(e) => return Err(e),
            }
        }
    }

    pub(crate) async fn latest(&self, split: &str) -> Result<Position> {
        let end = self.end(split).await;
        end.map_err(|e| client_error("find the end of a topic", &e))
    }

    /// The place `start` names in `split`. The subscription exists before the place is known, so nothing from there on
    /// is deleted.
    pub(crate) async fn resolve(&self, split: &str, start: &Start) -> Result<Position> {
        let hold = self.hold(split).await;
        hold.map_err(|e| client_error("subscribe to a topic", &e))?;
        match start {
            Start::Earliest => Ok(Position::BEGINNING),
            Start::Latest => self.latest(split).await,
            Start::Time(ms) => self.first_since(split, *ms).await,
            Start::At(position) => Ok(*position),
        }
    }

    /// The place of the first message published at or after `ms`, or the topic's end.
    pub(crate) async fn first_since(&self, split: &str, ms: i64) -> Result<Position> {
        let latest = self.latest(split).await?;
        let ms = u64::try_from(ms).unwrap_or(0);
        let permits = self.options.receiver_queue_size;
        let mut entries = Entries::since(Arc::clone(&self.client), split.to_owned(), ms, permits);
        let mut seen = false;
        loop {
            let step = entries.next().await;
            match step.map_err(|e| client_error("find the start of a read", &e))? {
                Step::Entry(at, _) if at >= latest => return Ok(latest),
                Step::Entry(at, entry)
                    if message::count(&entry.metadata) > 0 && entry.metadata.publish_time >= ms =>
                {
                    return Ok(at);
                }
                Step::Entry(..) => seen = true,
                // Silence in the middle of the topic is not its end: what follows would be passed over.
                Step::Quiet if seen => {
                    return Err(client_error(
                        "find the start of a read",
                        &PulsarError::Timeout,
                    ));
                }
                Step::Quiet | Step::End => return Ok(latest),
            }
        }
    }

    /// Where a micro-batch from `from` on ends: at the topic's end, or after `share` messages.
    async fn cut(&self, split: &str, from: Position, share: Option<u64>) -> Result<Position> {
        let latest = match self.end(split).await {
            Ok(latest) => latest,
            Err(e) if e.code() == Some(ServerError::TopicNotFound) => {
                self.data_loss(split, "the rest of the topic", "the topic does not exist")?;
                return Ok(from);
            }
            Err(e) => return Err(client_error("find the end of a topic", &e)),
        };
        if latest <= from {
            return Ok(from);
        }
        let Some(mut share) = share else {
            return Ok(latest);
        };
        let mut entries = self.entries(split, from, true);
        loop {
            let step = entries.next().await;
            match step.map_err(|e| client_error("count the messages of a topic", &e))? {
                Step::Entry(at, _) if at >= latest => return Ok(latest),
                Step::Entry(at, _) if at.after_entry() <= from => {}
                Step::Entry(at, entry) => {
                    let begin = if at < from { from.batch } else { 0 };
                    let count = u64::from(message::count(&entry.metadata).saturating_sub(begin));
                    if count > share {
                        let batch = begin.saturating_add(u32::try_from(share).unwrap_or(u32::MAX));
                        return Ok(latest.min(Position { batch, ..at }));
                    }
                    share -= count;
                    if share == 0 {
                        return Ok(latest.min(at.after_entry()));
                    }
                }
                Step::Quiet | Step::End => return Ok(latest),
            }
        }
    }

    /// What `option` says about `split`. A list must name each partition there is, and no other.
    pub(crate) fn named(&self, option: &str, starting: &Starting, split: &str) -> Result<Start> {
        let splits = match starting {
            Starting::All(start) => return Ok(start.clone()),
            Starting::Splits(splits) => splits,
        };
        let listed = lock(&self.listed);
        if let Some(other) = splits.keys().find(|name| !listed.contains(name)) {
            return Err(invalid(option, other, "the query reads no such partition"));
        }
        let start = splits.get(split).cloned();
        start.ok_or_else(|| {
            let reason = "the query reads this partition, but the option does not name it";
            invalid(option, split, reason)
        })
    }

    /// Lets the broker delete what comes before `position`, except the entry just before it: with that one the next
    /// read tells whether messages were lost.
    async fn release(&self, split: &str, position: Position) -> Result<(), PulsarError> {
        let Some(last) = position.witness().and_then(Position::witness) else {
            return Ok(());
        };
        if lock(&self.acknowledged).get(split) == Some(&last) {
            return Ok(());
        }
        let hold = self.hold(split).await?;
        hold.acknowledge(last.ledger, last.entry).await?;
        lock(&self.acknowledged).insert(split.to_owned(), last);
        Ok(())
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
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

/// Reads Pulsar topics as a stream.
///
/// The position is only in the query's checkpoint. For each partition the query has a durable subscription with the name
/// `krishiv-<query>-<source>`, which keeps the messages that are not in a committed epoch yet. It is never removed: a
/// query that will not run again leaves it to the user.
#[derive(Debug)]
pub struct PulsarSource {
    id: SourceId,
    schema: SchemaRef,
    shared: Arc<Shared>,
}

impl PulsarSource {
    /// The source `id` of the query `query`, with the options of `readStream.format("pulsar")`.
    ///
    /// # Errors
    /// When an option is unknown, missing or not valid.
    pub fn try_new(
        id: SourceId,
        query: &str,
        options: &BTreeMap<String, String>,
        scope: EgressScope,
    ) -> Result<Self> {
        let options = PulsarOptions::parse(options)?;
        let client = Client::new(options.connection.clone(), scope)
            .map_err(|e| client_error("read the certificates", &e))?;
        let hold = format!("krishiv-{query}-{id}");
        Ok(Self {
            id,
            schema: schema(options.include_headers),
            shared: Arc::new(Shared::new(client, options, Some(hold))),
        })
    }

    /// Whether the source went on past data that a topic no longer had (`failOnDataLoss` = `false`).
    #[must_use]
    pub fn data_lost(&self) -> bool {
        self.shared.data_lost()
    }

    async fn initial(&self, split: &SplitId, at_query_start: bool) -> Result<SourceOffset> {
        let split = split.as_str();
        let start = if at_query_start {
            let starting = &self.shared.options.starting;
            if lock(&self.shared.listed).is_empty() {
                self.shared.list().await?;
            }
            self.shared.named("startingOffsets", starting, split)?
        } else {
            Start::Earliest
        };
        Ok(self.shared.resolve(split, &start).await?.encode())
    }

    async fn latest(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
        limit: &ReadLimit,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        let splits = u64::try_from(start.len().max(1)).unwrap_or(u64::MAX);
        let share = row_limit(limit, self.shared.options.max_offsets_per_trigger)
            .map(|rows| (rows / splits).max(1));
        let start: Vec<_> = start.iter().collect();
        let mut ends = BTreeMap::new();
        for some in start.chunks(PARALLEL) {
            let mut cuts: Vec<BoxFuture<'_, Result<(SplitId, SourceOffset)>>> = Vec::new();
            for &(split, from) in some {
                let cut = async move {
                    let from = Position::decode(from)?;
                    let to = self.shared.cut(split.as_str(), from, share).await?;
                    Ok((split.clone(), to.encode()))
                };
                cuts.push(cut.boxed());
            }
            ends.extend(try_join_all(cuts).await?);
        }
        Ok(ends)
    }

    async fn release(&self, offsets: &BTreeMap<SplitId, SourceOffset>) -> Result<()> {
        let offsets: Vec<_> = offsets.iter().collect();
        for some in offsets.chunks(PARALLEL) {
            let mut releases: Vec<BoxFuture<'_, Result<()>>> = Vec::new();
            for &(split, offset) in some {
                let release = async move {
                    let position = Position::decode(offset)?;
                    // The next epoch does it again.
                    if let Err(e) = self.shared.release(split.as_str(), position).await {
                        let detail = e.log_detail();
                        tracing::warn!(%split, detail, "Pulsar: cannot acknowledge messages: {e}");
                    }
                    Ok(())
                };
                releases.push(release.boxed());
            }
            try_join_all(releases).await?;
        }
        Ok(())
    }
}

impl StreamSource for PulsarSource {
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
        async move {
            let splits = self.shared.list().await?;
            Ok(splits.iter().map(|split| SplitId::new(split)).collect())
        }
        .boxed()
    }

    fn initial_offset(
        &self,
        split: SplitId,
        at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        async move { self.initial(&split, at_query_start).await }.boxed()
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
        async move {
            let (shared, schema) = (Arc::clone(&self.shared), Arc::clone(&self.schema));
            let reader = TopicReader::open(shared, schema, &unit)?;
            Ok(Box::new(reader) as Box<dyn SplitReader>)
        }
        .boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        match units {
            [(_, position)] => Ok(position.clone()),
            _ => Err(internal("a Pulsar partition is read by one unit")),
        }
    }

    fn committed<'a>(
        &'a self,
        offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        self.release(offsets).boxed()
    }

    fn committed_is_destructive(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests;
