// SPDX-License-Identifier: Apache-2.0
//! `readStream.format("kinesis")`: each shard is a split, read by polling or by enhanced fan-out.
//!
//! The service has no "newest sequence number" call, so the end of an epoch is found by reading: from a moment ago
//! first, from further back when that shows nothing, and at last from the epoch's own start. A page without records
//! says nothing; only `MillisBehindLatest = 0` says that the end of the shard was reached.
//!
//! With fan-out the records of an epoch are pushed, but its end is still found with `GetRecords`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_schema::{Schema, SchemaRef};
use futures::FutureExt;
use futures::future::{BoxFuture, ready, try_join_all};
use krishiv_common::error::KrishivStreamSourceDataLoss;
use krishiv_exec::Result;
use krishiv_store::PolicyConnector;
use krishiv_stream::source::{ReadLimit, ReadUnit, SplitReader, StreamSource};
use krishiv_types::DataType;
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};

use crate::aggregation::{Unpacked, unpack};
use crate::api::{IteratorStart, Record};
use crate::client::{CredentialsProvider, KinesisClient, pause};
use crate::error::KinesisError;
use crate::offset::{Offset, unit};
use crate::options::{FORMAT, KinesisOptions, Start, Starting, client_error, internal, invalid};
use crate::reader::ShardReader;
use crate::sequence::SequenceNumber;
use crate::shards::{Shard, readable};
use crate::subscription::Subscription;

/// How far back the search for the newest record looks before it reads from the epoch's start.
const WINDOWS_MS: [i64; 4] = [1_000, 10_000, 60_000, 600_000];
/// The most this machine's clock can differ from the service's: a request signed further off is refused.
const CLOCK_SKEW_MS: i64 = 900_000;
/// The service allows five reads of a shard per second.
pub(crate) const PACE: Duration = Duration::from_millis(200);
/// Shards asked at the same time.
pub(crate) const PARALLEL_SHARDS: usize = 16;
/// Once a record was seen, the search follows the shard for this many pages at most.
const CUT_PAGES: usize = 5;
const RETENTION_REFRESH: Duration = Duration::from_secs(60);
/// How long a new consumer may take until it can read, and an earlier subscription until it gives way.
const FAN_OUT_WAIT: Duration = Duration::from_secs(60);

/// The Kinesis stream source.
#[derive(Debug)]
pub struct KinesisSource {
    id: SourceId,
    schema: SchemaRef,
    shared: Arc<Shared>,
}

/// What the source shares with its readers.
#[derive(Debug)]
pub(crate) struct Shared {
    pub(crate) client: KinesisClient,
    pub(crate) options: KinesisOptions,
    pub(crate) pace: Duration,
    pub(crate) lost: AtomicBool,
    shards: Mutex<Vec<Shard>>,
    retention: Mutex<Option<(Instant, i64)>>,
    /// Where the last search left each shard: an iterator, and the offset after which it saw nothing.
    tails: Mutex<BTreeMap<String, (Offset, String)>>,
    /// The ARN of the fan-out consumer, once it can read.
    consumer: Mutex<Option<String>>,
    /// Open subscriptions between two epochs, each with the offset the last epoch ended at.
    parked: Mutex<BTreeMap<String, (Offset, Subscription)>>,
}

/// What following a shard found.
enum Walk {
    /// The offset after the last record seen, and an iterator from there when it is the end of the shard for now.
    Seen(Offset, Option<String>),
    /// No record up to the end of the shard, where this iterator starts.
    Nothing(String),
    /// The iterator cannot be used: it is too old, or its time is still ahead of the service's clock.
    NoIterator,
}

impl KinesisSource {
    /// A source of `options` (names ignore case), which connects through `connector`. `credentials` is used when the
    /// options hold no access key.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` naming the option, or `KRISHIV_KINESIS_CLIENT_ERROR`.
    pub fn try_new(
        id: SourceId,
        options: &BTreeMap<String, String>,
        connector: &PolicyConnector,
        credentials: Option<Arc<dyn CredentialsProvider>>,
    ) -> Result<Self> {
        let options = KinesisOptions::parse(options)?;
        let client = options.connection.open(connector, credentials)?;
        Ok(Self::with_client(id, client, options, PACE))
    }

    pub(crate) fn with_client(
        id: SourceId,
        client: KinesisClient,
        options: KinesisOptions,
        pace: Duration,
    ) -> Self {
        Self {
            id,
            schema: schema(),
            shared: Arc::new(Shared::new(client, options, pace)),
        }
    }

    /// Whether the source went on past data that the stream no longer had (`failOnDataLoss` = `false`).
    #[must_use]
    pub fn data_lost(&self) -> bool {
        self.shared.lost.load(Ordering::Relaxed)
    }

    async fn start_offset(&self, split: &SplitId, at_query_start: bool) -> Result<Offset> {
        if !at_query_start {
            // The shard came from a split or merge: all of it is new.
            return Ok(Offset::Horizon);
        }
        let starting = &self.shared.options.starting;
        let start = self
            .shared
            .named("startingOffsets", starting, split.as_str())
            .await?;
        self.shared.start_at(&start).await
    }

    async fn latest(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
        limit: &ReadLimit,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        let offsets = start
            .iter()
            .map(|(split, offset)| Ok((split.as_str(), Offset::decode(offset)?)))
            .collect::<Result<BTreeMap<_, _>>>()?;
        let mut listed = self.shared.known_shards();
        let open = |id: &str| offsets.get(id).is_some_and(|o| *o != Offset::Ended);
        if offsets
            .keys()
            .any(|id| open(id) && !listed.iter().any(|s| s.id == *id))
        {
            listed = self.shared.list_shards().await?;
        }
        // A listed shard that the query no longer carries was read to its end.
        let ended: BTreeSet<String> = listed
            .iter()
            .filter(|s| !open(&s.id))
            .map(|s| s.id.clone())
            .collect();
        let readable = readable(&listed, &ended);
        let share = row_limit(limit, self.shared.options.max_offsets_per_trigger)
            .map(|rows| (rows / readable.len().max(1) as u64).max(1));

        let mut ends = start.clone();
        let mut work = Vec::new();
        for (id, from) in &offsets {
            if *from == Offset::Ended {
                continue;
            }
            if !listed.iter().any(|s| s.id == *id) {
                self.shared
                    .data_loss(id, "the rest of the shard", NOT_LISTED)?;
                ends.insert(SplitId::new(id), Offset::Ended.encode());
            } else if let Some(shard) = readable.get(id) {
                work.push((*shard, from));
            }
        }
        for shards in work.chunks(PARALLEL_SHARDS) {
            let mut found: Vec<BoxFuture<'_, Result<(SplitId, SourceOffset)>>> = Vec::new();
            for &(shard, from) in shards {
                found.push(self.shared.encoded_cut(shard, from, share).boxed());
            }
            let found = try_join_all(found).await?;
            ends.extend(found);
        }
        Ok(ends)
    }
}

/// What is available of a shard that was dropped.
pub(crate) const NOT_LISTED: &str = "the stream does not list the shard any more";

impl Shared {
    pub(crate) fn new(client: KinesisClient, options: KinesisOptions, pace: Duration) -> Self {
        Self {
            client,
            options,
            pace,
            lost: AtomicBool::new(false),
            shards: Mutex::default(),
            retention: Mutex::default(),
            tails: Mutex::default(),
            consumer: Mutex::default(),
            parked: Mutex::default(),
        }
    }

    /// What `option` says of a shard. An option that names shards must name each shard of the stream and no other.
    pub(crate) async fn named(
        &self,
        option: &str,
        positions: &Starting,
        shard: &str,
    ) -> Result<Start> {
        let shards = match positions {
            Starting::All(start) => return Ok(start.clone()),
            Starting::Shards(shards) => shards,
        };
        let mut listed = self.known_shards();
        if shards.keys().any(|n| !listed.iter().any(|s| s.id == *n)) {
            listed = self.list_shards().await?;
        }
        if let Some(name) = shards.keys().find(|n| !listed.iter().any(|s| s.id == **n)) {
            return Err(invalid(option, name, "the stream has no such shard"));
        }
        shards.get(shard).cloned().ok_or_else(|| {
            let reason = "the stream has this shard, but the option does not name it";
            invalid(option, shard, reason)
        })
    }

    /// The offset a read that begins at `start` has first.
    pub(crate) async fn start_at(&self, start: &Start) -> Result<Offset> {
        Ok(match start {
            Start::Earliest => Offset::Horizon,
            Start::Latest => Offset::Time(now_ms()),
            Start::Time(ms) if *ms < now_ms() - self.retention_ms().await? => Offset::Horizon,
            Start::Time(ms) => Offset::Time(*ms),
            Start::At(position) => Offset::At(position.clone()),
        })
    }

    /// The first record that arrived at `ms` or later, if the shard has one now.
    pub(crate) async fn first_since(&self, shard: &str, ms: i64) -> Result<Option<SequenceNumber>> {
        if ms > now_ms() {
            return Ok(None);
        }
        let mut iterator = self
            .iterator(shard, &IteratorStart::AtTimestamp(ms))
            .await?;
        while let Some(open) = iterator {
            let page = self
                .client
                .get_records(&self.options.connection.stream, &open, 1)
                .await
                .map_err(|e| client_error("read records", &e))?;
            if let Some(first) = page.records.into_iter().next() {
                return Ok(Some(first.sequence_number));
            }
            if page.millis_behind_latest == Some(0) {
                return Ok(None);
            }
            iterator = page.next;
            tokio::time::sleep(self.pace).await;
        }
        Ok(None)
    }

    fn known_shards(&self) -> Vec<Shard> {
        lock(&self.shards).clone()
    }

    /// Whether the stream had this shard when its shards were last listed.
    pub(crate) fn is_known(&self, shard: &str) -> bool {
        lock(&self.shards).iter().any(|s| s.id == shard)
    }

    /// Whether `error` means that the stream dropped the shard after it was listed, which is data loss.
    async fn is_gone(&self, shard: &str, error: &KinesisError) -> Result<bool> {
        if error.code() != Some("ResourceNotFoundException") {
            return Ok(false);
        }
        self.list_shards().await?;
        if self.is_known(shard) {
            return Ok(false);
        }
        self.data_loss(shard, "the rest of the shard", NOT_LISTED)?;
        Ok(true)
    }

    pub(crate) async fn list_shards(&self) -> Result<Vec<Shard>> {
        let shards = self
            .client
            .list_shards(&self.options.connection.stream)
            .await
            .map_err(|e| client_error("list the shards", &e))?;
        lock(&self.shards).clone_from(&shards);
        Ok(shards)
    }

    /// The shard with this id, or none when the stream does not list it.
    pub(crate) async fn shard(&self, id: &str) -> Result<Option<Shard>> {
        let find = |shards: Vec<Shard>| shards.into_iter().find(|s| s.id == id);
        if let Some(shard) = find(self.known_shards()) {
            return Ok(Some(shard));
        }
        Ok(find(self.list_shards().await?))
    }

    /// How long the stream keeps a record. It can be changed while the query runs.
    async fn retention_ms(&self) -> Result<i64> {
        if let Some((read, ms)) = *lock(&self.retention)
            && read.elapsed() < RETENTION_REFRESH
        {
            return Ok(ms);
        }
        let summary = self
            .client
            .describe_stream(&self.options.connection.stream)
            .await
            .map_err(|e| client_error("describe the stream", &e))?;
        let ms = i64::try_from(summary.retention_hours)
            .unwrap_or(i64::MAX)
            .saturating_mul(3_600_000);
        *lock(&self.retention) = Some((Instant::now(), ms));
        Ok(ms)
    }

    /// `failOnDataLoss`: the error, or a warning and `Ok`.
    pub(crate) fn data_loss(&self, shard: &str, wanted: &str, available: &str) -> Result<()> {
        if self.options.fail_on_data_loss {
            return Err(KrishivStreamSourceDataLoss {
                format: FORMAT.to_owned(),
                split: shard.to_owned(),
                wanted: wanted.to_owned(),
                available: available.to_owned(),
            }
            .into());
        }
        tracing::warn!(
            shard,
            "Kinesis: some data may have been lost: the query needs {wanted}, but {available}"
        );
        self.lost.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// `from`, or the oldest record when the stream may have dropped records after `from`. The service itself does
    /// not tell: an iterator after a dropped record starts at the oldest one that is left. So a query that was stopped
    /// for longer than the retention fails even when nothing arrived in that time.
    pub(crate) async fn check_kept(&self, shard: &str, from: &Offset) -> Result<Offset> {
        if let Some(time) = from.time_ms() {
            let retention = self.retention_ms().await?;
            if time < now_ms().saturating_sub(retention) {
                self.data_loss(
                    shard,
                    &format!("the records that arrived after {time} (milliseconds since 1970)"),
                    &format!(
                        "the stream keeps records for {} hours",
                        retention / 3_600_000
                    ),
                )?;
                return Ok(Offset::Horizon);
            }
        }
        Ok(from.clone())
    }

    /// [`Self::cut`] as an entry of a source offset.
    async fn encoded_cut(
        &self,
        shard: &Shard,
        start: &Offset,
        share: Option<u64>,
    ) -> Result<(SplitId, SourceOffset)> {
        let end = self.cut(shard, start, share).await?;
        Ok((SplitId::new(&shard.id), end.encode()))
    }

    /// The end of an epoch that starts at `start`: after a record the shard has now, or `start` itself. With `share`,
    /// after the record that brings the epoch to that many rows.
    pub(crate) async fn cut(
        &self,
        shard: &Shard,
        start: &Offset,
        share: Option<u64>,
    ) -> Result<Offset> {
        self.cut_within(shard, start, share, Some(CUT_PAGES)).await
    }

    /// The end of a batch read that starts at `start`: after the newest record the shard has now. Unlike
    /// [`Self::cut`], it follows the shard however far that is, because no later epoch reads the rest.
    pub(crate) async fn tip(&self, shard: &Shard, start: &Offset) -> Result<Offset> {
        self.cut_within(shard, start, None, None).await
    }

    /// [`Self::cut`], following the shard for `pages` at most once a record was seen, or to its end.
    async fn cut_within(
        &self,
        shard: &Shard,
        start: &Offset,
        share: Option<u64>,
        pages: Option<usize>,
    ) -> Result<Offset> {
        let now = now_ms();
        let from = self.check_kept(&shard.id, start).await?;
        let tail = lock(&self.tails).remove(&shard.id);
        let tail = tail.filter(|(offset, _)| *offset == from);
        // The last epoch was cut here, so what follows `from` is short: no window is needed to find its end.
        let resumed = tail.is_some();
        if let Some((_, iterator)) = tail {
            match self.walk(shard, iterator, &from, share, pages).await? {
                Walk::Seen(end, tail) => return Ok(self.seen(shard, end, tail)),
                Walk::Nothing(tail) => {
                    self.seen(shard, from, Some(tail));
                    return self.idle(start, now).await;
                }
                Walk::NoIterator => {}
            }
        }
        if share.is_none() && !resumed {
            for window in WINDOWS_MS {
                let time = now - window;
                if from.time_ms().is_some_and(|start| time <= start) {
                    break;
                }
                if let Some(iterator) = self
                    .iterator(&shard.id, &IteratorStart::AtTimestamp(time))
                    .await?
                    && let Walk::Seen(end, tail) =
                        self.walk(shard, iterator, &from, None, pages).await?
                {
                    return Ok(self.seen(shard, end, tail));
                }
                tokio::time::sleep(self.pace).await;
            }
        }
        let Some(first) = from.iterator() else {
            return Ok(Offset::Ended);
        };
        let Some(iterator) = self.iterator(&shard.id, &first).await? else {
            let gone = !self.is_known(&shard.id);
            return Ok(if gone { Offset::Ended } else { start.clone() });
        };
        match self.walk(shard, iterator, &from, share, pages).await? {
            Walk::Seen(end, tail) => Ok(self.seen(shard, end, tail)),
            // Only this walk covered everything after `from`: a window that shows nothing leaves no tail.
            Walk::Nothing(tail) => {
                self.seen(shard, from, Some(tail));
                self.idle(start, now).await
            }
            // The shard was not read to its end, so the start must not move past what is there.
            Walk::NoIterator => Ok(start.clone()),
        }
    }

    /// Keeps the iterator for the epoch that starts at `end`, which is returned.
    fn seen(&self, shard: &Shard, end: Offset, tail: Option<String>) -> Offset {
        if let Some(iterator) = tail {
            lock(&self.tails).insert(shard.id.clone(), (end.clone(), iterator));
        }
        end
    }

    /// The end of an epoch without records. The start's time moves on before the stream's retention passes it, or a
    /// quiet shard would later look like one that lost data.
    async fn idle(&self, start: &Offset, now: i64) -> Result<Offset> {
        let old = now - self.retention_ms().await? / 2;
        Ok(if start.time_ms().is_some_and(|time| time < old) {
            Offset::Time(now - CLOCK_SKEW_MS)
        } else {
            start.clone()
        })
    }

    /// Follows the shard from `iterator` to its end, and looks for records after `from`.
    async fn walk(
        &self,
        shard: &Shard,
        mut iterator: String,
        from: &Offset,
        share: Option<u64>,
        most: Option<usize>,
    ) -> Result<Walk> {
        let mut last = None;
        let mut rows = 0;
        let mut pages = 0;
        loop {
            pages += 1;
            let limit = share.map_or(10_000, |s| {
                usize::try_from(s - rows).map_or(10_000, |n| n.min(10_000))
            });
            let page = match self
                .client
                .get_records(&self.options.connection.stream, &iterator, limit)
                .await
            {
                Ok(page) => page,
                // A batch read must not end where the iterator happened to expire.
                Err(e) if most.is_some() && e.code() == Some("ExpiredIteratorException") => {
                    return Ok(last.map_or(Walk::NoIterator, |end| Walk::Seen(end, None)));
                }
                Err(e) => return Err(client_error("read records", &e)),
            };
            let new = Page {
                records: &page.records,
                is_last: page.next.is_none(),
            };
            if new.scan(shard, from, share, &mut rows, &mut last)?
                && let Some(end) = last
            {
                return Ok(Walk::Seen(end, None));
            }
            let Some(next) = page.next else {
                return Ok(Walk::Seen(Offset::Ended, None));
            };
            let behind = page.millis_behind_latest.ok_or_else(|| {
                let error = KinesisError::Protocol("a page has no MillisBehindLatest");
                client_error("read records", &error)
            })?;
            if behind == 0 {
                return Ok(match last {
                    Some(end) => Walk::Seen(end, Some(next)),
                    None => Walk::Nothing(next),
                });
            }
            if share.is_none()
                && most.is_some_and(|most| pages >= most)
                && let Some(end) = last
            {
                return Ok(Walk::Seen(end, Some(next)));
            }
            iterator = next;
            tokio::time::sleep(self.pace).await;
        }
    }

    /// An iterator, or none when its time is not past yet by the service's clock, or when the shard is gone and
    /// [`Self::is_known`] no more.
    pub(crate) async fn iterator(
        &self,
        shard: &str,
        start: &IteratorStart,
    ) -> Result<Option<String>> {
        match self
            .client
            .shard_iterator(&self.options.connection.stream, shard, start)
            .await
        {
            Ok(iterator) => Ok(Some(iterator)),
            Err(e) if is_ahead(start, &e) || self.is_gone(shard, &e).await? => Ok(None),
            Err(e) => Err(client_error("open a shard", &e)),
        }
    }

    /// A subscription, or none as for [`Self::iterator`].
    pub(crate) async fn subscribe(
        &self,
        name: &str,
        shard: &str,
        start: &IteratorStart,
    ) -> Result<Option<Subscription>> {
        let consumer = self.consumer(name).await?;
        let give_up = Instant::now() + FAN_OUT_WAIT;
        let mut attempt = 1;
        loop {
            match self.client.subscribe(&consumer, shard, start).await {
                Ok(subscription) => return Ok(Some(subscription)),
                Err(e) if is_ahead(start, &e) => return Ok(None),
                // For five seconds the shard belongs to the consumer's last subscription.
                Err(e)
                    if (e.is_transient() || e.code() == Some("ResourceInUseException"))
                        && Instant::now() < give_up =>
                {
                    tracing::debug!(target: "krishiv::kinesis", shard, attempt, error = %e, "not subscribed yet");
                    tokio::time::sleep(pause(attempt)).await;
                    attempt += 1;
                }
                Err(e) if self.is_gone(shard, &e).await? => return Ok(None),
                Err(e) => return Err(client_error("subscribe to a shard", &e)),
            }
        }
    }

    /// The ARN of the consumer `name`, which is registered when the stream does not have it. It stays registered.
    async fn consumer(&self, name: &str) -> Result<String> {
        if let Some(arn) = lock(&self.consumer).clone() {
            return Ok(arn);
        }
        let failed = |e: KinesisError| client_error("register its consumer", &e);
        let stream = self
            .client
            .describe_stream(&self.options.connection.stream)
            .await
            .map_err(|e| client_error("describe the stream", &e))?
            .arn;
        let give_up = Instant::now() + FAN_OUT_WAIT;
        let mut attempt = 1;
        loop {
            match self.client.describe_consumer(&stream, name).await {
                Ok(Some((arn, true))) => {
                    *lock(&self.consumer) = Some(arn.clone());
                    return Ok(arn);
                }
                Ok(Some((_, false))) => {}
                Ok(None) => self
                    .client
                    .register_consumer(&stream, name)
                    .await
                    .map_err(failed)?,
                Err(e) => return Err(failed(e)),
            }
            if Instant::now() >= give_up {
                return Err(failed(KinesisError::Timeout));
            }
            tokio::time::sleep(pause(attempt)).await;
            attempt += 1;
        }
    }

    /// Keeps a subscription for the epoch that begins at `offset`.
    pub(crate) fn park(&self, shard: &str, offset: Offset, subscription: Subscription) {
        lock(&self.parked).insert(shard.to_owned(), (offset, subscription));
    }

    /// The shard's parked subscription. One that does not go on at `offset` is closed.
    pub(crate) fn unpark(&self, shard: &str, offset: &Offset) -> Option<Subscription> {
        let (parked_at, subscription) = lock(&self.parked).remove(shard)?;
        (parked_at == *offset).then_some(subscription)
    }
}

/// Whether the service refused `start` because its clock is behind this machine's.
fn is_ahead(start: &IteratorStart, error: &KinesisError) -> bool {
    error.code() == Some("InvalidArgumentException")
        && matches!(start, IteratorStart::AtTimestamp(ms) if *ms > now_ms() - CLOCK_SKEW_MS)
}

impl StreamSource for KinesisSource {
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
            let shards = self.shared.list_shards().await?;
            Ok(shards.iter().map(|s| SplitId::new(&s.id)).collect())
        }
        .boxed()
    }

    fn initial_offset(
        &self,
        split: SplitId,
        at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        async move { Ok(self.start_offset(&split, at_query_start).await?.encode()) }.boxed()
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
        ready(unit(split, &from, to.as_ref()).map(|u| u.into_iter().collect())).boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        async move {
            let reader =
                ShardReader::open(Arc::clone(&self.shared), Arc::clone(&self.schema), &unit)
                    .await?;
            Ok(Box::new(reader) as Box<dyn SplitReader>)
        }
        .boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        // A shard is always one unit.
        match units {
            [(_, position)] => Ok(position.clone()),
            _ => Err(internal("a Kinesis shard is read by one unit")),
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

pub(crate) fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        DataType::Binary.to_arrow_field("data", true),
        DataType::String.to_arrow_field("partitionKey", true),
        DataType::String.to_arrow_field("sequenceNumber", true),
        DataType::Long.to_arrow_field("subSequenceNumber", true),
        DataType::String.to_arrow_field("shardId", true),
        DataType::String.to_arrow_field("streamName", true),
        DataType::Timestamp.to_arrow_field("approximateArrivalTimestamp", true),
    ]))
}

/// One page of a walk. Its records are read outside the `async` function, which must not hold their iterator.
struct Page<'a> {
    records: &'a [Record],
    /// The shard is closed and this is its last page.
    is_last: bool,
}

impl Page<'_> {
    /// Moves `last` over the page's records after `from`. True when the share is full and more may follow.
    fn scan(
        &self,
        shard: &Shard,
        from: &Offset,
        share: Option<u64>,
        rows: &mut u64,
        last: &mut Option<Offset>,
    ) -> Result<bool> {
        let mut new = self
            .records
            .iter()
            .filter(|r| from.is_before(&r.sequence_number))
            .peekable();
        let Some(share) = share else {
            if let Some(record) = new.next_back() {
                *last = Some(after(record));
            }
            return Ok(false);
        };
        while let Some(record) = new.next() {
            *rows += user_records(record, shard)?;
            *last = Some(after(record));
            if *rows >= share && (new.peek().is_some() || !self.is_last) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// The offset after the whole of `record`.
pub(crate) fn after(record: &Record) -> Offset {
    Offset::After {
        number: record.sequence_number.clone(),
        arrival_ms: record.arrival_ms.unwrap_or(0),
    }
}

/// What `record` of `shard` holds.
pub(crate) fn unpacked(record: &Record, shard: &Shard) -> Result<Unpacked> {
    unpack(&record.data, shard.range).map_err(|_| {
        let error = KinesisError::Protocol("a record is a malformed KPL aggregate");
        client_error("read records", &error)
    })
}

fn user_records(record: &Record, shard: &Shard) -> Result<u64> {
    Ok(match unpacked(record, shard)? {
        Unpacked::Plain => 1,
        Unpacked::Aggregate(records) => records.len() as u64,
        Unpacked::OtherShard => 0,
    })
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

pub(crate) fn now_ms() -> i64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(now.as_millis()).unwrap_or(i64::MAX)
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[cfg(test)]
mod tests;
