// SPDX-License-Identifier: Apache-2.0
//! The Kafka [`StreamSource`]: one split per topic partition, named `topic-partition` as Spark's
//! `TopicPartition` prints. A split's offset is the next Kafka offset to read; a read unit is a range
//! `[from, to)` of one partition, cut for `maxRecordsPerPartition` and, over a whole epoch, for
//! `minPartitions` as Spark's `KafkaOffsetRangeCalculator` cuts it.
//!
//! The client connects on first use. Offsets come from the admin client (`ListOffsets` at the
//! source's isolation level, so `read_committed` reads up to the last stable offset). Data loss is
//! checked where Spark checks it and reported as Spark reports it: with `failOnDataLoss` the matching
//! `KAFKA_DATA_LOSS.*` error, without it a warning and the source moves on.
//!
//! Offsets are committed to `kafka.group.id` when set, for monitoring only: never past an offset
//! already committed, and a failure is a warning (Spark commits none; Krishiv's checkpoint owns the
//! offsets either way).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_schema::{Field, Schema, SchemaRef};
use futures::future::{BoxFuture, ready};
use futures::{FutureExt, TryFutureExt};
use krafka::admin::{
    AlterConsumerGroupOffsetsOptions, DescribeTopicsOptions, ListConsumerGroupOffsetsOptions,
    ListOffsetsOptions, ListTopicsOptions, OffsetSpec, TopicPartition,
};
use krafka::error::ErrorCode;
use krafka::{Kafka, KrafkaError};
use krishiv_common::error::{
    InternalError, KafkaDataLossAddedPartitionDoesNotStartFromOffsetZero,
    KafkaDataLossInitialOffsetNotFoundForPartitions, KafkaDataLossPartitionOffsetChanged,
    KafkaDataLossPartitionsDeleted, KafkaDataLossPartitionsDeletedAndGroupIdConfigPresent,
    KrishivError, KrishivKafkaAvailableNowOffsetsLost,
};
use krishiv_exec::Result;
use krishiv_stream::{ReadLimit, ReadUnit, SplitReader, StreamSource};
use krishiv_types::stream::{SourceId, SourceOffset, SplitId};
use krishiv_types::{ArrayType, DataType, StructField, StructType};
use tokio::sync::{Mutex, OnceCell};
use tokio::time::Instant;

use crate::options::{EARLIEST, KafkaOptions, LATEST, StartingOffsets, Strategy, invalid};
use crate::ranges::{Range, at_least, cut, pieces};
use crate::reader::KafkaReader;

/// Version of a split offset: the next offset, `i64` little-endian.
const OFFSET_VERSION: u16 = 1;
/// Version of a read unit's descriptor: `from` then `to`, each `i64` little-endian.
const UNIT_VERSION: u16 = 1;
/// Spark's `ConsumerConfig.GROUP_ID_CONFIG`, named by `PARTITIONS_DELETED_AND_GROUP_ID_CONFIG_PRESENT`.
const GROUP_ID_CONFIG: &str = "group.id";
/// The most read units an epoch is cut into. Spark has no limit and runs out of driver memory.
const MAX_UNITS: i64 = 1_000_000;

/// A topic partition.
pub(crate) type Tp = (String, i32);

/// The Kafka source.
#[derive(Debug)]
pub struct KafkaSource {
    id: SourceId,
    schema: SchemaRef,
    options: KafkaOptions,
    kafka: OnceCell<Kafka>,
    /// Specific starting offsets were checked against the partitions, once per query start.
    specific_checked: OnceCell<()>,
    /// Planning or a reader found data loss and went on (`failOnDataLoss=false`).
    lost: Arc<AtomicBool>,
    /// The offsets last committed to the group, so a commit never moves one back. Locked for the whole
    /// of a commit: of two at once, the lower offset could otherwise reach the broker last.
    committed: Mutex<BTreeMap<Tp, i64>>,
    /// When the last batch went, for `minOffsetsPerTrigger`; `None` before the first, which never
    /// waits.
    last_trigger: Mutex<Option<Instant>>,
    /// The partitions last listed and when, for `partition.metadata.cache.ttl.ms`.
    listed: Mutex<Option<(Instant, Vec<Tp>)>>,
}

impl KafkaSource {
    /// A source from the reader's options; option names are case-insensitive, as in Spark. Nothing
    /// connects until the first call that needs the cluster.
    ///
    /// # Errors
    /// The errors of the option checks: `_LEGACY_ERROR_TEMP_3206`,
    /// `KRISHIV_INVALID_FORMAT_OPTION_VALUE` with Spark's message, `KRISHIV_UNSUPPORTED_FEATURE` for
    /// an option Krishiv does not take yet, `KRISHIV_KAFKA_CLIENT_ERROR` for a client option the client
    /// refuses.
    pub fn try_new(id: SourceId, options: &BTreeMap<String, String>) -> Result<Self> {
        let options = KafkaOptions::parse(options)?;
        Ok(Self {
            id,
            schema: kafka_schema(options.include_headers),
            options,
            kafka: OnceCell::new(),
            specific_checked: OnceCell::new(),
            lost: Arc::new(AtomicBool::new(false)),
            committed: Mutex::new(BTreeMap::new()),
            last_trigger: Mutex::new(None),
            listed: Mutex::new(None),
        })
    }

    async fn client(&self) -> Result<&Kafka> {
        self.kafka
            .get_or_try_init(|| async {
                let builder =
                    Kafka::builder_from_properties(&self.options.client).map_err(|e| {
                        self.options
                            .hidden
                            .client_error("apply the Kafka client options", &e)
                    })?;
                builder
                    .connect()
                    .await
                    .map_err(|e| self.options.hidden.client_error("connect", &e))
            })
            .await
    }

    /// Spark's `withRetries`: tries `fetch` up to `fetchOffset.numRetries` times with
    /// `fetchOffset.retryIntervalMs` between, then returns the last error. A failure also drops the
    /// cached partitions, so the next attempt lists them.
    async fn with_retries<T, F>(&self, fetch: impl Fn() -> F) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let mut attempt = 1;
        loop {
            let result = fetch().await;
            if result.is_err() {
                *self.listed.lock().await = None;
            }
            match result {
                Err(e) if attempt < self.options.offset_attempts => {
                    tracing::warn!(attempt, error = %e, "Error in attempt to get Kafka offsets");
                    attempt += 1;
                    tokio::time::sleep(self.options.offset_retry_interval).await;
                }
                result => return result,
            }
        }
    }

    /// The partitions the strategy reads now, sorted.
    async fn partitions(&self) -> Result<Vec<Tp>> {
        self.with_retries(|| self.describe(false)).await
    }

    /// The partitions, listed again when the last listing is `partition.metadata.cache.ttl.ms` old,
    /// or `anew` in any case; the listing is then kept.
    async fn describe(&self, anew: bool) -> Result<Vec<Tp>> {
        let Some(ttl) = self.options.partition_cache_ttl else {
            return self.discover().await;
        };
        let mut listed = self.listed.lock().await;
        if !anew
            && let Some((at, partitions)) = &*listed
            && at.elapsed() < ttl
        {
            return Ok(partitions.clone());
        }
        let partitions = self.discover().await?;
        *listed = Some((Instant::now(), partitions.clone()));
        Ok(partitions)
    }

    /// Spark's `ConsumerStrategy.retrieveAllPartitions`: a topic the cluster does not have is an
    /// error for `subscribe` and `assign`, internal topics are left out, and `assign` keeps those of
    /// its partitions that exist. `subscribePattern` reads the topics it matches now, maybe none.
    async fn discover(&self) -> Result<Vec<Tp>> {
        let (topics, assigned) = match &self.options.strategy {
            Strategy::Pattern(pattern) => {
                let all = self
                    .client()
                    .await?
                    .admin()
                    .list_topics(ListTopicsOptions::default())
                    .await
                    .map_err(|e| self.options.hidden.client_error("list the topics", &e))?;
                (pattern.select(all)?.into_iter().collect(), None)
            }
            Strategy::Subscribe(topics) => (topics.iter().cloned().collect(), None),
            Strategy::Assign(partitions) => (
                partitions.iter().map(|(topic, _)| topic.clone()).collect(),
                Some(partitions),
            ),
        };
        let topics: BTreeSet<String> = topics;
        if topics.is_empty() {
            return Ok(Vec::new());
        }
        let described = self
            .client()
            .await?
            .admin()
            .describe_topics(&topics, DescribeTopicsOptions::default())
            .await
            .map_err(|e| self.options.hidden.client_error("describe the topics", &e))?;
        let mut out = BTreeSet::new();
        for (topic, description) in described {
            let description = description.map_err(|e| {
                self.options
                    .hidden
                    .client_error(&format!("describe the topic {topic}"), &e)
            })?;
            if !description.is_internal {
                let partitions = description.partitions.iter();
                out.extend(partitions.map(|p| (topic.clone(), p.partition)));
            }
        }
        if let Some(assigned) = assigned {
            out.retain(|tp| assigned.contains(tp));
        }
        Ok(out.into_iter().collect())
    }

    /// The partitions now, and the latest offset of those also in `from` (Spark's
    /// `fetchLatestOffsets`). An offset below the known one is fetched again, as a broker with
    /// stale metadata can answer it; the last answer stands.
    async fn fetch_latest(
        &self,
        from: &BTreeMap<Tp, i64>,
    ) -> Result<(BTreeSet<Tp>, BTreeMap<Tp, i64>)> {
        let mut attempt = 1;
        loop {
            let (current, latest) = self
                .with_retries(|| async {
                    let current: BTreeSet<Tp> = self.describe(false).await?.into_iter().collect();
                    let known = from.keys().filter(|tp| current.contains(*tp)).cloned();
                    let mut latest = BTreeMap::new();
                    for (tp, offset) in self.list(known, || OffsetSpec::Latest).await? {
                        // Deleted since it was described: the next attempt sees it.
                        let offset = offset.ok_or_else(|| {
                            self.options
                                .hidden
                                .client_error("list the offsets", &format!("{} is gone", name(&tp)))
                        })?;
                        latest.insert(tp, offset);
                    }
                    Ok((current, latest))
                })
                .await?;
            let incorrect: Vec<String> = latest
                .iter()
                .filter_map(|(tp, &offset)| {
                    let known = *from.get(tp)?;
                    (offset < known).then(|| format!("({}, {known}, {offset})", name(tp)))
                })
                .collect();
            if incorrect.is_empty() || attempt >= self.options.offset_attempts {
                return Ok((current, latest));
            }
            tracing::warn!(
                "Found incorrect offsets in some partitions (partition, previous offset, fetched \
                 offset): {}",
                incorrect.join(", ")
            );
            attempt += 1;
            tokio::time::sleep(self.options.offset_retry_interval).await;
        }
    }

    /// The offset `spec` names for each partition; `None` for a partition the cluster does not have.
    async fn list(
        &self,
        partitions: impl IntoIterator<Item = Tp>,
        spec: impl Fn() -> OffsetSpec,
    ) -> Result<BTreeMap<Tp, Option<i64>>> {
        let specs: Vec<_> = partitions
            .into_iter()
            .map(|(t, p)| (TopicPartition::new(t, p), spec()))
            .collect();
        if specs.is_empty() {
            return Ok(BTreeMap::new());
        }
        let by_time = matches!(spec(), OffsetSpec::Timestamp(_));
        let options = ListOffsetsOptions::default().read_committed(self.options.read_committed);
        let listed: HashMap<_, _> = self
            .client()
            .await?
            .admin()
            .list_offsets(specs, options)
            .await
            .map_err(|e| self.options.hidden.client_error("list the offsets", &e))?;
        let mut out = BTreeMap::new();
        for (tp, offset) in listed {
            let offset = match offset {
                Ok(o) => Some(o.offset),
                Err(e) if unknown_partition(&e) => None,
                Err(e) if by_time && no_offset(&e) => Some(-1),
                Err(e) => return Err(self.options.hidden.client_error("list the offsets", &e)),
            };
            out.insert((tp.topic, tp.partition), offset);
        }
        Ok(out)
    }

    /// Spark's `failOnDataLoss`: the error, or a warning and `Ok`.
    fn data_loss(&self, message: &str, error: impl FnOnce() -> KrishivError) -> Result<()> {
        if self.options.fail_on_data_loss {
            return Err(error());
        }
        tracing::warn!(
            "{message}. Some data may have been lost because they are not available in Kafka any \
             more; either the data was aged out by Kafka or the topic may have been deleted before \
             all the data in the topic was processed. If you want your streaming query to fail on \
             such cases, set the source option \"failOnDataLoss\" to \"true\"."
        );
        self.lost.store(true, Ordering::Relaxed);
        Ok(())
    }

    /// Partitions the query reads are gone: Spark's error for it, or a warning.
    fn partitions_lost(&self, deleted: &[Tp]) -> Result<()> {
        let partitions = scala_set(deleted);
        let group = self.options.group_id.is_some();
        self.data_loss(&format!("{partitions} are gone"), || {
            if group {
                KafkaDataLossPartitionsDeletedAndGroupIdConfigPresent {
                    partitions: partitions.clone(),
                    group_id_config: GROUP_ID_CONFIG.to_owned(),
                }
                .into()
            } else {
                KafkaDataLossPartitionsDeleted {
                    partitions: partitions.clone(),
                }
                .into()
            }
        })
    }

    /// Spark's check of specific starting offsets or timestamps against the partitions read
    /// (`KafkaOffsetReaderAdmin.fetchSpecificOffsets` and `fetchSpecificTimestampBasedOffsets`).
    async fn check_specific(
        &self,
        specified: &BTreeMap<Tp, i64>,
        mismatch: impl Fn(&[Tp], &[Tp]) -> KrishivError,
    ) -> Result<()> {
        self.specific_checked
            .get_or_try_init(|| async {
                let assigned = self.partitions().await?;
                let specified: Vec<Tp> = specified.keys().cloned().collect();
                if assigned == specified {
                    return Ok(());
                }
                Err(mismatch(&specified, &assigned))
            })
            .await
            .map(|_| ())
    }

    /// The first offset of `tp` at or after `at` (milliseconds). Without one the query fails, or
    /// starts at the latest offset with `or_latest`. `option` is the option that gave the time.
    /// `None` when the partition is gone.
    async fn offset_at(
        &self,
        tp: &Tp,
        at: i64,
        or_latest: bool,
        option: &str,
    ) -> Result<Option<i64>> {
        let find = |spec: OffsetSpec| async move {
            self.with_retries(|| self.list([tp.clone()], || spec))
                .await
                .map(|listed| listed.get(tp).copied().flatten())
        };
        match find(OffsetSpec::Timestamp(at)).await? {
            Some(offset) if offset < 0 => {}
            found => return Ok(found),
        }
        if or_latest {
            return find(OffsetSpec::Latest).await;
        }
        let reason = format!(
            "No offset matched from request of topic-partition {} and timestamp {at}.",
            name(tp)
        );
        Err(invalid(option, &at.to_string(), &reason))
    }

    async fn start_offset(&self, tp: &Tp, at_query_start: bool) -> Result<i64> {
        if !at_query_start {
            return self.added_partition(tp).await;
        }
        let spec = match &self.options.starting {
            StartingOffsets::Earliest => OffsetSpec::Earliest,
            StartingOffsets::Latest => OffsetSpec::Latest,
            StartingOffsets::Specific(offsets) => {
                self.check_specific(offsets, offsets_mismatch).await?;
                match offsets.get(tp).copied().unwrap_or(LATEST) {
                    EARLIEST => OffsetSpec::Earliest,
                    LATEST => OffsetSpec::Latest,
                    offset => return Ok(offset),
                }
            }
            StartingOffsets::Timestamp { at, or_latest } => {
                let found = self.offset_at(tp, *at, *or_latest, "startingTimestamp");
                return self.initial(tp, found.await?);
            }
            StartingOffsets::ByTimestamp { at, or_latest } => {
                self.check_specific(at, timestamps_mismatch).await?;
                let Some(&at) = at.get(tp) else {
                    return Err(internal("a Kafka partition has no starting timestamp"));
                };
                let found = self.offset_at(tp, at, *or_latest, "startingOffsetsByTimestamp");
                return self.initial(tp, found.await?);
            }
        };
        let listed = self
            .with_retries(|| self.list([tp.clone()], || spec))
            .await?;
        self.initial(tp, listed.get(tp).copied().flatten())
    }

    /// The initial offset `found` for `tp`; none is data loss, and reading starts at 0.
    fn initial(&self, tp: &Tp, found: Option<i64>) -> Result<i64> {
        match found {
            Some(offset) => Ok(offset),
            None => {
                self.data_loss(
                    &format!(
                        "Cannot find initial offsets for {}",
                        scala_set(std::slice::from_ref(tp))
                    ),
                    || initial_not_found(tp),
                )?;
                Ok(0)
            }
        }
    }

    /// A partition that appeared after the query started reads from its earliest offset, which
    /// should be 0 (Spark's `KafkaMicroBatchStream`: new partitions).
    async fn added_partition(&self, tp: &Tp) -> Result<i64> {
        let listed = self
            .with_retries(|| self.list([tp.clone()], || OffsetSpec::Earliest))
            .await?;
        let Some(earliest) = listed.get(tp).copied().flatten() else {
            self.data_loss(
                &format!(
                    "Cannot find earliest offsets of {}",
                    scala_set(std::slice::from_ref(tp))
                ),
                || initial_not_found(tp),
            )?;
            return Ok(0);
        };
        if earliest != 0 {
            let name = name(tp);
            self.data_loss(
                &format!("Added partition {name} starts from {earliest} instead of 0"),
                || {
                    KafkaDataLossAddedPartitionDoesNotStartFromOffsetZero {
                        topic_partition: name.clone(),
                        start_offset: earliest.to_string(),
                    }
                    .into()
                },
            )?;
        }
        Ok(earliest)
    }

    async fn latest(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
        limit: &ReadLimit,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        let (from, until) = self.available(start).await?;
        if self.wait_for_more(limit, &from, &until).await {
            return Ok(start.clone());
        }
        Ok(encode_offsets(self.limited(limit, &from, until)))
    }

    /// `until` cut to the smaller of `maxOffsetsPerTrigger` and `limit`; not cut when `limit` reads
    /// everything available.
    fn limited(
        &self,
        limit: &ReadLimit,
        from: &BTreeMap<Tp, i64>,
        until: BTreeMap<Tp, i64>,
    ) -> BTreeMap<Tp, i64> {
        match row_limit(self.options.max_offsets_per_trigger, limit) {
            Some(max) => rate_limit(max, from, until),
            None => until,
        }
    }

    /// One batch of an `AvailableNow` run: `start` moved towards `targets` within the limit, then
    /// checked against the cluster as Spark's `verifyEndOffsetForTriggerAvailableNow` does. A
    /// partition that is gone or shorter than the batch's end is an error, also with
    /// `failOnDataLoss=false`. A split `targets` lacks stays where it is and is not checked.
    async fn latest_until(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
        limit: &ReadLimit,
        targets: &BTreeMap<SplitId, SourceOffset>,
    ) -> Result<BTreeMap<SplitId, SourceOffset>> {
        let from = decode_offsets(start)?;
        let mut until = decode_offsets(targets)?;
        until.retain(|tp, _| from.contains_key(tp));
        // As in Spark, `minOffsetsPerTrigger` holds a batch back here too: a rest below it ends the
        // run and stays for the next one.
        if self.wait_for_more(limit, &from, &until).await {
            return Ok(start.clone());
        }
        let end = self.limited(limit, &from, until);
        let (current, listed) = self.fetch_latest(&end).await?;
        if end.keys().any(|tp| !current.contains(tp)) {
            let current: Vec<Tp> = current.into_iter().collect();
            let ends: Vec<Tp> = end.into_keys().collect();
            return Err(KrishivKafkaAvailableNowOffsetsLost {
                message: format!(
                    "Some of partitions in Kafka topic(s) have been lost during running query \
                     with Trigger.AvailableNow. The error could be transient - restart your \
                     query, and report if you still see the same issue.\n\
                     topic-partitions for latest offset: {}, topic-partitions for end offset: {}",
                    scala_set(&current),
                    scala_set(&ends)
                ),
            }
            .into());
        }
        if end
            .iter()
            .any(|(tp, offset)| listed.get(tp).is_none_or(|latest| latest < offset))
        {
            return Err(KrishivKafkaAvailableNowOffsetsLost {
                message: format!(
                    "Some of partitions in Kafka topic(s) report available offset which is less \
                     than end offset during running query with Trigger.AvailableNow. The error \
                     could be transient - restart your query, and report if you still see the \
                     same issue.\n\
                     latest offset: {}, end offset: {}",
                    scala_map(&listed),
                    scala_map(&end)
                ),
            }
            .into());
        }
        let mut out = start.clone();
        out.extend(encode_offsets(end));
        Ok(out)
    }

    /// The offsets of `start` and the latest offset of each of its partitions, with the data-loss
    /// checks and without a limit. With `failOnDataLoss=false` a deleted partition is in neither.
    async fn available(
        &self,
        start: &BTreeMap<SplitId, SourceOffset>,
    ) -> Result<(BTreeMap<Tp, i64>, BTreeMap<Tp, i64>)> {
        let mut from = decode_offsets(start)?;
        let (current, listed) = self.fetch_latest(&from).await?;
        let deleted: Vec<Tp> = from
            .keys()
            .filter(|tp| !current.contains(*tp))
            .cloned()
            .collect();
        if !deleted.is_empty() {
            self.partitions_lost(&deleted)?;
            // Not failing: a deleted partition is dropped from the next offsets.
            from.retain(|tp, _| current.contains(tp));
        }
        let mut until = BTreeMap::new();
        for (tp, &begin) in &from {
            let Some(&latest) = listed.get(tp) else {
                return Err(internal("a Kafka partition has no latest offset"));
            };
            if latest < begin {
                let name = name(tp);
                self.data_loss(
                    &format!("Partition {name}'s offset was changed from {begin} to {latest}"),
                    || {
                        KafkaDataLossPartitionOffsetChanged {
                            topic_partition: name.clone(),
                            prev_offset: begin.to_string(),
                            new_offset: latest.to_string(),
                        }
                        .into()
                    },
                )?;
            }
            until.insert(tp.clone(), latest);
        }
        Ok((from, until))
    }

    /// Spark's `delayBatch`: whether a batch waits, as it has fewer than `minOffsetsPerTrigger` new
    /// offsets and the last one went less than `maxTriggerDelay` ago. A batch of everything
    /// available (`Trigger.Once`) never waits.
    async fn wait_for_more(
        &self,
        limit: &ReadLimit,
        from: &BTreeMap<Tp, i64>,
        until: &BTreeMap<Tp, i64>,
    ) -> bool {
        if limit.reads_all() {
            return false;
        }
        let Some(min) = self.options.min_offsets_per_trigger else {
            return false;
        };
        let mut last = self.last_trigger.lock().await;
        let due = last.is_none_or(|at| {
            u128::try_from(self.options.max_trigger_delay)
                .map_or(true, |delay| at.elapsed().as_millis() >= delay)
        });
        if !due {
            let new = until.iter().fold(0_i64, |new, (tp, &end)| {
                let begin = from.get(tp).copied().unwrap_or(0);
                new.saturating_add(end.saturating_sub(begin))
            });
            if new < min {
                tracing::debug!(new, min, "Delaying a batch for minOffsetsPerTrigger");
                return true;
            }
        }
        *last = Some(Instant::now());
        false
    }

    fn units(
        &self,
        split: &SplitId,
        from: &SourceOffset,
        to: Option<&SourceOffset>,
    ) -> Result<Vec<ReadUnit>> {
        let Some(to) = to else {
            return match range(split, from, None)? {
                Some((from, to)) => Ok(vec![unit(split, 0, from, to)]),
                None => Ok(Vec::new()),
            };
        };
        self.plan([(split, from, to)], None)
    }

    /// The read units of the ranges of an epoch, in the order of the ranges: Spark's `getRanges`.
    fn plan<'a>(
        &self,
        ranges: impl IntoIterator<Item = (&'a SplitId, &'a SourceOffset, &'a SourceOffset)>,
        min: Option<i32>,
    ) -> Result<Vec<ReadUnit>> {
        let mut splits = Vec::new();
        let mut whole: Vec<Range> = Vec::new();
        for (split, from, to) in ranges {
            if let Some((from, to)) = range(split, from, Some(to))? {
                whole.push((splits.len(), from, to));
                splits.push(split);
            }
        }
        let mut cuts = whole;
        if let Some(max) = self.options.max_records_per_partition {
            let parts = cuts.iter().fold(0_i64, |parts, (_, from, to)| {
                parts.saturating_add(pieces(to - from, max))
            });
            if parts > MAX_UNITS {
                let reason = format!(
                    "it cuts the records to read into {parts} parts, and Krishiv plans at most \
                     {MAX_UNITS}; set a higher value, or read less at a time with \
                     maxOffsetsPerTrigger"
                );
                return Err(invalid("maxRecordsPerPartition", &max.to_string(), &reason));
            }
            cuts = cuts
                .into_iter()
                .flat_map(|(split, from, to)| {
                    let parts = cut(from, to, max).into_iter();
                    parts.map(move |(from, to)| (split, from, to))
                })
                .collect();
        }
        if let Some(min) = min {
            cuts = at_least(i64::from(min), cuts, MAX_UNITS).ok_or_else(|| {
                let reason = format!("Krishiv plans at most {MAX_UNITS} parts; set a lower value");
                invalid("minPartitions", &min.to_string(), &reason)
            })?;
        }
        let mut next = vec![0_u32; splits.len()];
        let mut units = Vec::with_capacity(cuts.len());
        for (number, from, to) in cuts {
            let (Some(split), Some(index)) = (splits.get(number), next.get_mut(number)) else {
                return Err(internal("a Kafka read range has no partition"));
            };
            units.push(unit(split, *index, from, to));
            // At most MAX_UNITS of them.
            *index += 1;
        }
        Ok(units)
    }

    async fn open(&self, unit: ReadUnit) -> Result<Box<dyn SplitReader>> {
        let tp = parse_split(&unit.split)?;
        let (from, to) = decode_unit(&unit)?;
        let kafka = self.client().await?.clone();
        let reader = KafkaReader::open(
            kafka,
            &self.options,
            self.id,
            tp,
            from,
            to,
            Arc::clone(&self.schema),
            Arc::clone(&self.lost),
        )
        .await?;
        Ok(Box::new(reader))
    }

    /// Learn what the group has committed for the partitions this source has not committed yet, so
    /// that a restarted source never moves the group backwards.
    async fn seed_committed(
        &self,
        group: &str,
        offsets: &BTreeMap<SplitId, SourceOffset>,
        committed: &mut BTreeMap<Tp, i64>,
    ) -> Result<()> {
        let mut unknown = Vec::new();
        for split in offsets.keys() {
            let tp = parse_split(split)?;
            if !committed.contains_key(&tp) {
                unknown.push(TopicPartition::new(tp.0, tp.1));
            }
        }
        if unknown.is_empty() {
            return Ok(());
        }
        let failed = |e: &KrafkaError| {
            self.options
                .hidden
                .client_error("read the group's offsets", e)
        };
        let listed = self
            .client()
            .await?
            .admin()
            .list_consumer_group_offsets(
                group,
                ListConsumerGroupOffsetsOptions::default().partitions(unknown),
            )
            .await
            .map_err(|e| failed(&e))?;
        for (tp, answer) in listed {
            if let Some(offset) = answer.map_err(|e| failed(&e))?.offset {
                committed.insert((tp.topic.clone(), tp.partition), offset);
            }
        }
        Ok(())
    }

    async fn commit(&self, offsets: &BTreeMap<SplitId, SourceOffset>) -> Result<()> {
        let Some(group) = &self.options.group_id else {
            return Ok(());
        };
        let mut committed = self.committed.lock().await;
        if let Err(e) = self.seed_committed(group, offsets, &mut committed).await {
            tracing::warn!(error = %e, "Kafka source: reading the group's offsets failed; not committing");
            return Ok(());
        }
        let mut advance = Vec::new();
        for (split, offset) in offsets {
            let tp = parse_split(split)?;
            let offset = decode_offset(offset)?;
            if committed.get(&tp).is_none_or(|&last| offset > last) {
                advance.push((tp, offset));
            }
        }
        if advance.is_empty() {
            return Ok(());
        }
        // Until the broker answers, what the group has is not known: a commit that fails or is
        // dropped here may still have been applied, so the next one asks again.
        for (tp, _) in &advance {
            committed.remove(tp);
        }
        let request = advance
            .iter()
            .map(|((t, p), o)| (TopicPartition::new(t.clone(), *p), *o));
        let failed = |e: &KrafkaError| self.options.hidden.client_error("commit the offsets", e);
        let result = match self.client().await {
            Ok(kafka) => kafka
                .admin()
                .alter_consumer_group_offsets(
                    group,
                    request,
                    AlterConsumerGroupOffsetsOptions::default(),
                )
                .await
                .map_err(|e| failed(&e)),
            Err(e) => Err(e),
        };
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(e) => {
                tracing::warn!(error = %e, "Kafka source: committing offsets to the group failed");
                return Ok(());
            }
        };
        for (tp, offset) in advance {
            match outcome.get(&TopicPartition::new(tp.0.clone(), tp.1)) {
                Some(Ok(())) => {
                    committed.insert(tp, offset);
                }
                Some(Err(e)) => {
                    tracing::warn!(partition = %name(&tp), error = %failed(e),
                        "Kafka source: committing an offset to the group failed");
                }
                None => {}
            }
        }
        Ok(())
    }

    /// Records were lost so far: planning or a reader found data loss with `failOnDataLoss` off.
    #[must_use]
    pub fn data_lost(&self) -> bool {
        self.lost.load(Ordering::Relaxed)
    }
}

fn split_ids(partitions: &[Tp]) -> Vec<SplitId> {
    (partitions.iter())
        .map(|tp| SplitId::new(&name(tp)))
        .collect()
}

impl StreamSource for KafkaSource {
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
        !self.options.fail_on_data_loss
    }

    fn check_continuous(&self) -> Result<()> {
        let Some((option, value)) = &self.options.not_real_time else {
            return Ok(());
        };
        // Spark's text, which writes three of the names in lower case.
        let named = match *option {
            "maxOffsetsPerTrigger" | "minOffsetsPerTrigger" => (*option).to_owned(),
            other => other.to_ascii_lowercase(),
        };
        let reason = format!("{named} is not compatible with real time mode");
        Err(invalid(option, value, &reason))
    }

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        async move { Ok(split_ids(&self.partitions().await?)) }.boxed()
    }

    fn splits_now(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        async move {
            let partitions = self.with_retries(|| self.describe(true)).await?;
            Ok(split_ids(&partitions))
        }
        .boxed()
    }

    fn splits_lost(&self, splits: &BTreeMap<SplitId, SourceOffset>) -> Result<()> {
        let gone = (splits.keys())
            .map(parse_split)
            .collect::<Result<Vec<Tp>>>()?;
        if gone.is_empty() {
            return Ok(());
        }
        self.partitions_lost(&gone)
    }

    fn initial_offset(
        &self,
        split: SplitId,
        at_query_start: bool,
    ) -> BoxFuture<'_, Result<SourceOffset>> {
        async move {
            let tp = parse_split(&split)?;
            Ok(encode_offset(self.start_offset(&tp, at_query_start).await?))
        }
        .boxed()
    }

    fn latest_offset<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        self.latest(start, limit).boxed()
    }

    fn reached(&self, _split: &SplitId, at: &SourceOffset, head: &SourceOffset) -> bool {
        matches!((decode_offset(at), decode_offset(head)), (Ok(at), Ok(head)) if at >= head)
    }

    fn cut_back(&self, _split: &SplitId, at: &SourceOffset, latest: &SourceOffset) -> bool {
        matches!((decode_offset(at), decode_offset(latest)), (Ok(at), Ok(latest)) if at > latest)
    }

    fn supports_available_now(&self) -> bool {
        true
    }

    /// Without `maxOffsetsPerTrigger`: the run reads everything there is now, in limited batches.
    fn prepare_available_now<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        self.available(start)
            .map_ok(|(_, until)| encode_offsets(until))
            .boxed()
    }

    fn latest_offset_until<'a>(
        &'a self,
        start: &'a BTreeMap<SplitId, SourceOffset>,
        limit: &'a ReadLimit,
        until: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<BTreeMap<SplitId, SourceOffset>>> {
        self.latest_until(start, limit, until).boxed()
    }

    fn read_units(
        &self,
        split: SplitId,
        from: SourceOffset,
        to: Option<SourceOffset>,
    ) -> BoxFuture<'_, Result<Vec<ReadUnit>>> {
        ready(self.units(&split, &from, to.as_ref())).boxed()
    }

    fn read_epoch_units<'a>(
        &'a self,
        ranges: &'a BTreeMap<SplitId, (SourceOffset, SourceOffset)>,
    ) -> BoxFuture<'a, Result<Vec<ReadUnit>>> {
        let ranges = ranges.iter().map(|(split, (from, to))| (split, from, to));
        ready(self.plan(ranges, self.options.min_partitions)).boxed()
    }

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        self.open(unit).boxed()
    }

    fn combine_positions(
        &self,
        split: SplitId,
        units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        combined(&split, units, self.options.fail_on_data_loss).map(encode_offset)
    }

    fn committed<'a>(
        &'a self,
        offsets: &'a BTreeMap<SplitId, SourceOffset>,
    ) -> BoxFuture<'a, Result<()>> {
        self.commit(offsets).boxed()
    }

    fn committed_is_destructive(&self) -> bool {
        false
    }
}

/// Spark's Kafka schema (`KafkaRecordToRowConverter`), every column nullable; `headers` only with
/// `includeHeaders`.
pub(crate) fn kafka_columns(include_headers: bool) -> StructType {
    let columns = [
        ("key", DataType::Binary),
        ("value", DataType::Binary),
        ("topic", DataType::String),
        ("partition", DataType::Integer),
        ("offset", DataType::Long),
        ("timestamp", DataType::Timestamp),
        ("timestampType", DataType::Integer),
    ];
    let headers = include_headers.then(|| ("headers", headers_type()));
    StructType::new(
        columns
            .into_iter()
            .chain(headers)
            .map(|(name, data_type)| StructField::new(name, data_type, true)),
    )
}

/// [`kafka_columns`] as an Arrow schema.
fn kafka_schema(include_headers: bool) -> SchemaRef {
    let fields: Vec<Field> = kafka_columns(include_headers)
        .fields()
        .iter()
        .map(|f| f.data_type().to_arrow_field(f.name(), f.nullable()))
        .collect();
    Arc::new(Schema::new(fields))
}

/// `array<struct<key: string, value: binary>>`.
pub(crate) fn headers_type() -> DataType {
    DataType::Array(Arc::new(ArrayType::new(
        DataType::Struct(StructType::new([
            StructField::new("key", DataType::String, true),
            StructField::new("value", DataType::Binary, true),
        ])),
        true,
    )))
}

/// The row limit of a trigger: the smaller of `maxOffsetsPerTrigger` and the coordinator's, none
/// when the coordinator asks for everything available (`KafkaMicroBatchStream.latestOffset`:
/// "`ReadAllAvailable` has the highest priority").
fn row_limit(option: Option<i64>, limit: &ReadLimit) -> Option<i64> {
    fn rows(limit: &ReadLimit) -> Option<i64> {
        match limit {
            ReadLimit::MaxRows(n) => Some(i64::try_from(*n).unwrap_or(i64::MAX)),
            ReadLimit::Composite(limits) => limits.iter().filter_map(rows).min(),
            _ => None,
        }
    }
    if limit.reads_all() {
        return None;
    }
    match (option, rows(limit)) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// Spark's `KafkaMicroBatchStream.rateLimit`: `limit` records shared out in proportion to what each
/// partition has to read.
pub(crate) fn rate_limit(
    limit: i64,
    from: &BTreeMap<Tp, i64>,
    until: BTreeMap<Tp, i64>,
) -> BTreeMap<Tp, i64> {
    let sizes: BTreeMap<&Tp, i64> = until
        .iter()
        .filter_map(|(tp, &end)| {
            let begin = from.get(tp).copied()?;
            let size = end.saturating_sub(begin);
            (size > 0).then_some((tp, size))
        })
        .collect();
    #[expect(
        clippy::cast_precision_loss,
        reason = "Spark computes the share in doubles"
    )]
    let total: f64 = sizes.values().map(|&s| s as f64).sum();
    if total < 1.0 {
        return until;
    }
    let mut out = BTreeMap::new();
    for (tp, &end) in &until {
        let Some(&size) = sizes.get(tp) else {
            out.insert(tp.clone(), end);
            continue;
        };
        let begin = from.get(tp).copied().unwrap_or(end);
        #[expect(
            clippy::cast_precision_loss,
            reason = "Spark computes the share in doubles"
        )]
        let prorate = limit as f64 * (size as f64 / total);
        let prorate = if prorate < 1.0 {
            prorate.ceil()
        } else {
            prorate.floor()
        };
        #[expect(
            clippy::cast_possible_truncation,
            reason = "Spark's toLong of a double"
        )]
        let off = begin.saturating_add(prorate as i64);
        out.insert(tp.clone(), end.min(off));
    }
    out
}

/// `[from, to)` to read of a split, to the end of time without `to`; `None` when it is empty.
fn range(
    split: &SplitId,
    from: &SourceOffset,
    to: Option<&SourceOffset>,
) -> Result<Option<(i64, i64)>> {
    parse_split(split)?;
    let from = decode_offset(from)?;
    let to = to.map_or(Ok(i64::MAX), decode_offset)?;
    if to <= from {
        return Ok(None);
    }
    if from < 0 {
        return Err(internal("a Kafka offset to read from is negative"));
    }
    Ok(Some((from, to)))
}

fn unit(split: &SplitId, index: u32, from: i64, to: i64) -> ReadUnit {
    let mut descriptor = [0; 16];
    descriptor[..8].copy_from_slice(&from.to_le_bytes());
    descriptor[8..].copy_from_slice(&to.to_le_bytes());
    ReadUnit {
        split: split.clone(),
        index,
        version: UNIT_VERSION,
        descriptor: Arc::from(descriptor.as_slice()),
    }
}

/// Spark's error when `startingOffsets` does not name the partitions read.
fn offsets_mismatch(specified: &[Tp], assigned: &[Tp]) -> KrishivError {
    let reason = format!(
        "If startingOffsets contains specific offsets, you must specify all TopicPartitions.\n\
         Use -1 for latest, -2 for earliest, if you don't care.\n\
         Specified: {} Assigned: Set({})",
        scala_set(specified),
        names(assigned).join(", "),
    );
    invalid("startingOffsets", "...", &reason)
}

/// Spark's `KAFKA_TIMESTAMP_OFFSET_DOES_NOT_MATCH_ASSIGNED`, whose class has no SQLSTATE, as the
/// option's error.
fn timestamps_mismatch(specified: &[Tp], assigned: &[Tp]) -> KrishivError {
    let reason = format!(
        "Partitions specified for Kafka timestamp based start offsets don't match what are \
         assigned. Maybe topic partitions are created \nor deleted while the query is running, or \
         you didn't specify all the partitions.\nSpecified: {} Assigned: {}",
        scala_set(specified),
        scala_set(assigned),
    );
    invalid("startingOffsetsByTimestamp", "...", &reason)
}

/// Spark's `TopicPartition.toString`.
pub(crate) fn name((topic, partition): &Tp) -> String {
    format!("{topic}-{partition}")
}

fn names(tps: &[Tp]) -> Vec<String> {
    tps.iter().map(name).collect()
}

/// A Scala immutable `Set`'s `toString`: `Set(..)` up to 4 elements, `HashSet(..)` above. Spark's
/// order above 4 is the hash order; Krishiv's is sorted.
pub(crate) fn scala_set(tps: &[Tp]) -> String {
    let prefix = if tps.len() > 4 { "HashSet" } else { "Set" };
    format!("{prefix}({})", names(tps).join(", "))
}

/// A Scala immutable `Map`'s `toString`, as [`scala_set`] for a set.
fn scala_map(offsets: &BTreeMap<Tp, i64>) -> String {
    let prefix = if offsets.len() > 4 { "HashMap" } else { "Map" };
    let entries: Vec<String> = offsets
        .iter()
        .map(|(tp, offset)| format!("{} -> {offset}", name(tp)))
        .collect();
    format!("{prefix}({})", entries.join(", "))
}

fn decode_offsets(offsets: &BTreeMap<SplitId, SourceOffset>) -> Result<BTreeMap<Tp, i64>> {
    offsets
        .iter()
        .map(|(split, offset)| Ok((parse_split(split)?, decode_offset(offset)?)))
        .collect()
}

fn encode_offsets(offsets: BTreeMap<Tp, i64>) -> BTreeMap<SplitId, SourceOffset> {
    offsets
        .into_iter()
        .map(|(tp, offset)| (SplitId::new(&name(&tp)), encode_offset(offset)))
        .collect()
}

fn initial_not_found(tp: &Tp) -> KrishivError {
    KafkaDataLossInitialOffsetNotFoundForPartitions {
        partitions: scala_set(std::slice::from_ref(tp)),
    }
    .into()
}

pub(crate) fn parse_split(split: &SplitId) -> Result<Tp> {
    split
        .as_str()
        .rsplit_once('-')
        .and_then(|(t, p)| Some((t.to_owned(), p.parse().ok()?)))
        .ok_or_else(|| internal(&format!("not a Kafka split: {}", split.as_str())))
}

pub(crate) fn encode_offset(offset: i64) -> SourceOffset {
    SourceOffset::new(OFFSET_VERSION, &offset.to_le_bytes())
}

pub(crate) fn decode_offset(offset: &SourceOffset) -> Result<i64> {
    if offset.version != OFFSET_VERSION {
        return Err(internal(&format!(
            "Kafka offset version {} is not {OFFSET_VERSION}",
            offset.version
        )));
    }
    offset
        .bytes
        .first_chunk::<8>()
        .filter(|_| offset.bytes.len() == 8)
        .map(|b| i64::from_le_bytes(*b))
        .ok_or_else(|| internal("a Kafka offset is not 8 bytes"))
}

fn decode_unit(unit: &ReadUnit) -> Result<(i64, i64)> {
    if unit.version != UNIT_VERSION || unit.descriptor.len() != 16 {
        return Err(internal("not a Kafka read unit"));
    }
    let from = unit
        .descriptor
        .first_chunk::<8>()
        .map(|b| i64::from_le_bytes(*b));
    let to = unit
        .descriptor
        .last_chunk::<8>()
        .map(|b| i64::from_le_bytes(*b));
    from.zip(to)
        .ok_or_else(|| internal("not a Kafka read unit"))
}

/// Where a split that was read in `units` goes on: the units follow each other, so everything before
/// the first one not read to its end was read. A later unit read past its start would leave a hole
/// that one offset cannot name, which is an error.
///
/// Without `fail_on_data_loss` a unit without an end may stand before its start: its reader reads a
/// truncated log, or a topic created again, from the earliest offset.
fn combined(
    split: &SplitId,
    units: &[(ReadUnit, SourceOffset)],
    fail_on_data_loss: bool,
) -> Result<i64> {
    let wrong = |what: &str| internal(&format!("Kafka split {}: {what}", split.as_str()));
    let mut read = Vec::with_capacity(units.len());
    for (unit, position) in units {
        if unit.split != *split {
            return Err(wrong("a read unit of another split is among its own"));
        }
        let (from, to) = decode_unit(unit)?;
        let at = decode_offset(position)?;
        let started_again = !fail_on_data_loss && to == i64::MAX && at >= 0;
        if (at < from && !started_again) || at > to {
            return Err(wrong("a position lies outside its read unit"));
        }
        read.push((from, to, at));
    }
    read.sort_unstable();
    let mut read = read.into_iter();
    let (_, mut end, mut next) = read
        .next()
        .ok_or_else(|| wrong("no read unit gives the position"))?;
    for (from, to, at) in read {
        if from != end {
            return Err(wrong("the read units do not follow each other"));
        }
        if next == end {
            next = at;
        } else if at != from {
            return Err(wrong(
                "a read unit was read before the one it follows ended",
            ));
        }
        end = to;
    }
    Ok(next)
}

pub(crate) fn unknown_partition(e: &KrafkaError) -> bool {
    matches!(e, KrafkaError::UnknownTopic { .. })
        || matches!(e, KrafkaError::Broker { code, .. } if *code == ErrorCode::UnknownTopicOrPartition)
}

/// krafka's answer for a timestamp no record is at or after: the broker's offset -1, which it
/// reports as this error. The same code sent by a broker carries no such message and stays an error.
fn no_offset(e: &KrafkaError) -> bool {
    matches!(e, KrafkaError::Broker { code, message }
        if *code == ErrorCode::OffsetNotAvailable
            && message == "the broker reported no offset for this spec")
}

pub(crate) fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
