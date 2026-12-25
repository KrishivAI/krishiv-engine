// SPDX-License-Identifier: Apache-2.0
//! The Kafka [`StreamSource`]: one split per topic partition, named `topic-partition` as Spark's
//! `TopicPartition` prints. A split's offset is the next Kafka offset to read; a read unit is a range
//! `[from, to)` of one partition, cut into `maxRecordsPerPartition` pieces as Spark's
//! `KafkaOffsetRangeCalculator` cuts it.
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
    ListOffsetsOptions, OffsetSpec, TopicPartition,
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

use crate::options::{EARLIEST, KafkaOptions, LATEST, StartingOffsets, Strategy, invalid};
use crate::reader::KafkaReader;

/// Version of a split offset: the next offset, `i64` little-endian.
const OFFSET_VERSION: u16 = 1;
/// Version of a read unit's descriptor: `from` then `to`, each `i64` little-endian.
const UNIT_VERSION: u16 = 1;
/// Spark's `ConsumerConfig.GROUP_ID_CONFIG`, named by `PARTITIONS_DELETED_AND_GROUP_ID_CONFIG_PRESENT`.
const GROUP_ID_CONFIG: &str = "group.id";
/// The most read units one split is cut into. Spark has no limit and runs out of driver memory.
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
    /// `fetchOffset.retryIntervalMs` between, then returns the last error.
    async fn with_retries<T, F>(&self, fetch: impl Fn() -> F) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let mut attempt = 1;
        loop {
            match fetch().await {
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
        self.with_retries(|| self.describe()).await
    }

    /// Spark's `ConsumerStrategy.retrieveAllPartitions`: a topic the cluster does not have is an
    /// error for both strategies, internal topics are left out, and `assign` keeps those of its
    /// partitions that exist.
    async fn describe(&self) -> Result<Vec<Tp>> {
        let (topics, assigned) = match &self.options.strategy {
            Strategy::Subscribe(topics) => (topics.iter().cloned().collect(), None),
            Strategy::Assign(partitions) => (
                partitions.iter().map(|(topic, _)| topic.clone()).collect(),
                Some(partitions),
            ),
        };
        let topics: BTreeSet<String> = topics;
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
                    let current: BTreeSet<Tp> = self.describe().await?.into_iter().collect();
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

    /// Spark's check of specific starting offsets against the partitions read
    /// (`KafkaOffsetReaderAdmin.fetchSpecificOffsets`).
    async fn check_specific(&self, specified: &BTreeMap<Tp, i64>) -> Result<()> {
        self.specific_checked
            .get_or_try_init(|| async {
                let assigned = self.partitions().await?;
                let specified_set: Vec<Tp> = specified.keys().cloned().collect();
                if assigned == specified_set {
                    return Ok(());
                }
                let reason = format!(
                    "If startingOffsets contains specific offsets, you must specify all \
                     TopicPartitions.\nUse -1 for latest, -2 for earliest, if you don't care.\n\
                     Specified: {} Assigned: Set({})",
                    scala_set(&specified_set),
                    names(&assigned).join(", "),
                );
                Err(crate::options::invalid("startingOffsets", "...", &reason))
            })
            .await
            .map(|_| ())
    }

    async fn start_offset(&self, tp: &Tp, at_query_start: bool) -> Result<i64> {
        if !at_query_start {
            return self.added_partition(tp).await;
        }
        let resolved = match &self.options.starting {
            StartingOffsets::Earliest => EARLIEST,
            StartingOffsets::Latest => LATEST,
            StartingOffsets::Specific(offsets) => {
                self.check_specific(offsets).await?;
                offsets.get(tp).copied().unwrap_or(LATEST)
            }
        };
        let spec = match resolved {
            EARLIEST => OffsetSpec::Earliest,
            LATEST => OffsetSpec::Latest,
            offset => return Ok(offset),
        };
        let listed = self
            .with_retries(|| self.list([tp.clone()], || spec))
            .await?;
        match listed.get(tp).copied().flatten() {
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
        Ok(encode_offsets(self.limited(limit, &from, until)))
    }

    /// `until` cut to the smaller of `maxOffsetsPerTrigger` and `limit`.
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
            let partitions = scala_set(&deleted);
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
            })?;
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

    fn units(
        &self,
        split: &SplitId,
        from: &SourceOffset,
        to: Option<&SourceOffset>,
    ) -> Result<Vec<ReadUnit>> {
        parse_split(split)?;
        let from = decode_offset(from)?;
        let to = match to {
            Some(to) => decode_offset(to)?,
            None => i64::MAX,
        };
        if to <= from {
            return Ok(Vec::new());
        }
        if from < 0 {
            return Err(internal("a Kafka offset to read from is negative"));
        }
        if let Some(max) = self.options.max_records_per_partition
            && to != i64::MAX
            && pieces(to - from, max) > MAX_UNITS
        {
            return Err(invalid(
                "maxRecordsPerPartition",
                &max.to_string(),
                &format!(
                    "it cuts the {} records of {} into {} parts, and Krishiv plans at most \
                     {MAX_UNITS}; set a higher value, or read less at a time with \
                     maxOffsetsPerTrigger",
                    to - from,
                    split.as_str(),
                    pieces(to - from, max)
                ),
            ));
        }
        let ranges = match (self.options.max_records_per_partition, to) {
            (_, i64::MAX) | (None, _) => vec![(from, to)],
            (Some(max), _) => cut(from, to, max),
        };
        let mut units = Vec::with_capacity(ranges.len());
        for (index, (begin, end)) in ranges.into_iter().enumerate() {
            let mut descriptor = [0; 16];
            descriptor[..8].copy_from_slice(&begin.to_le_bytes());
            descriptor[8..].copy_from_slice(&end.to_le_bytes());
            units.push(ReadUnit {
                split: split.clone(),
                index: u32::try_from(index).map_err(|_| internal("too many Kafka read units"))?,
                version: UNIT_VERSION,
                descriptor: Arc::from(descriptor.as_slice()),
            });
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

    fn splits(&self) -> BoxFuture<'_, Result<Vec<SplitId>>> {
        async move {
            let partitions = self.partitions().await?;
            Ok(partitions
                .iter()
                .map(|tp| SplitId::new(&name(tp)))
                .collect())
        }
        .boxed()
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

    fn reader(&self, unit: ReadUnit) -> BoxFuture<'_, Result<Box<dyn SplitReader>>> {
        self.open(unit).boxed()
    }

    fn combine_positions(
        &self,
        _split: SplitId,
        _units: &[(ReadUnit, SourceOffset)],
    ) -> Result<SourceOffset> {
        Err(internal(
            "the Kafka source does not run in the continuous profile yet",
        ))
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

/// The row limit of a trigger: the smaller of `maxOffsetsPerTrigger` and the coordinator's.
fn row_limit(option: Option<i64>, limit: &ReadLimit) -> Option<i64> {
    fn rows(limit: &ReadLimit) -> Option<i64> {
        match limit {
            ReadLimit::MaxRows(n) => Some(i64::try_from(*n).unwrap_or(i64::MAX)),
            ReadLimit::Composite(limits) => limits.iter().filter_map(rows).min(),
            _ => None,
        }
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

/// `ceil(size / max)`, at least 1; `max` below 1 is no limit.
fn pieces(size: i64, max: i64) -> i64 {
    if max <= 0 || size <= max {
        1
    } else {
        size / max + i64::from(size % max != 0)
    }
}

/// Spark's `KafkaOffsetRangeCalculator.getDividedPartition`: `[from, to)` in `ceil(size / max)`
/// pieces, each the integer share of what is left (10 in 4 pieces: 2, 2, 3, 3).
pub(crate) fn cut(from: i64, to: i64, max: i64) -> Vec<(i64, i64)> {
    let size = to - from;
    let parts = pieces(size, max);
    let (mut out, mut begin, mut remaining) = (Vec::new(), from, size);
    for part in 0..parts {
        let step = remaining / (parts - part);
        remaining -= step;
        out.push((begin, begin + step));
        begin += step;
    }
    out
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

pub(crate) fn unknown_partition(e: &KrafkaError) -> bool {
    matches!(e, KrafkaError::UnknownTopic { .. })
        || matches!(e, KrafkaError::Broker { code, .. } if *code == ErrorCode::UnknownTopicOrPartition)
}

pub(crate) fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

#[cfg(test)]
mod tests;
