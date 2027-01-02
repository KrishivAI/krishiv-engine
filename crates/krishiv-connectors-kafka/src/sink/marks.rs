// SPDX-License-Identifier: Apache-2.0
//! The exactly-once side of [`KafkaSink`]: the progress topic, the fencing, the reading of the
//! progress marks and the transactional task writer.

use std::collections::BTreeMap;
use std::collections::hash_map::HashMap;
use std::ops::Range;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt, TryStreamExt};
use krafka::admin::{
    ConfigResource, CreateTopicsOptions, DescribeClusterOptions, DescribeConfigsOptions,
    DescribeTopicsOptions, ListOffsetsOptions, NewTopic, OffsetSpec, TopicPartition,
};
use krafka::consumer::{AutoOffsetReset, IsolationLevel};
use krafka::error::ErrorCode;
use krafka::producer::{Acks, TransactionalProducer};
use krafka::{KrafkaError, Record};
use krishiv_common::error::{KrishivError, KrishivKafkaTransactionTimeout};
use krishiv_exec::Result;
use krishiv_stream::marked::{MarkRead, MarkedSink, MarkedWriter, mark_error};
use krishiv_stream::txn_mark::{MarkKey, ProgressMark};
use krishiv_types::batch::Batch;
use krishiv_types::stream::{MarkTarget, QueryId, SinkId};
use tokio::time::Instant;

use super::{KafkaSink, Shared};
use crate::options::{FORMAT, invalid};
use crate::sink_options::{PROGRESS_READ_TIMEOUT, PROGRESS_TOPIC, SAME_TOPIC, TRANSACTION_TIMEOUT};
use crate::source::{internal, unknown_partition};

/// The producers built at the same time while the tasks are fenced.
const FENCED_AT_ONCE: usize = 16;

/// How long the marks may take to read before the log says what they wait for.
const SAY_AFTER: Duration = Duration::from_mins(1);

/// One wait for records of the progress topic.
const POLL: Duration = Duration::from_millis(200);

/// The topic setting that must be `compact`: another policy deletes the marks of idle tasks.
const CLEANUP_POLICY: &str = "cleanup.policy";

impl Shared {
    fn progress_topic(&self, query: &QueryId) -> String {
        self.options
            .progress_topic
            .clone()
            .unwrap_or_else(|| format!("krishiv-progress-{query}"))
    }

    fn failed(&self, operation: &str, e: &KrafkaError) -> KrishivError {
        self.options.hidden.client_error(operation, e)
    }

    /// Creates the progress topic when the cluster does not have it. Another start may create it
    /// at the same time.
    async fn create_progress_topic(&self, topic: &str) -> Result<()> {
        let error = |e: &KrafkaError| self.failed("create the progress topic", e);
        let mut new =
            NewTopic::new(topic, 1, self.options.progress_replication).map_err(|e| error(&e))?;
        for (name, value) in [
            (CLEANUP_POLICY, "compact".to_owned()),
            (
                "min.insync.replicas",
                self.options.progress_min_isr.to_string(),
            ),
        ] {
            new.configs.insert(name.to_owned(), value);
        }
        let created = self
            .client()
            .await?
            .admin()
            .create_topics([new], CreateTopicsOptions::default())
            .await
            .map_err(|e| error(&e))?;
        for result in created.into_values() {
            match result {
                Ok(_)
                | Err(KrafkaError::Broker {
                    code: ErrorCode::TopicAlreadyExists,
                    ..
                }) => {}
                Err(e) => return Err(error(&e)),
            }
        }
        Ok(())
    }

    /// Whether the progress topic exists. One with several partitions is refused.
    async fn has_progress_topic(&self, topic: &str) -> Result<bool> {
        let error = |e: &KrafkaError| self.failed("describe the progress topic", e);
        let described = self
            .client()
            .await?
            .admin()
            .describe_topics([topic.to_owned()], DescribeTopicsOptions::default())
            .await
            .map_err(|e| error(&e))?;
        match described.into_values().next() {
            Some(Ok(t)) if t.partitions.len() == 1 => Ok(true),
            Some(Ok(t)) => Err(invalid(
                PROGRESS_TOPIC,
                topic,
                &format!(
                    "the topic has {} partitions, a progress topic has one",
                    t.partitions.len()
                ),
            )),
            Some(Err(e)) if unknown_partition(&e) => Ok(false),
            Some(Err(e)) => Err(error(&e)),
            None => Ok(false),
        }
    }

    /// Refuses a progress topic that may lose marks.
    async fn check_cleanup_policy(&self, topic: &str) -> Result<()> {
        let policy = self
            .config(ConfigResource::topic(topic), CLEANUP_POLICY)
            .await
            .map_err(|e| self.failed("read the settings of the progress topic", &e))?;
        match policy.as_deref().map(str::trim) {
            Some("compact") => Ok(()),
            found => Err(invalid(
                PROGRESS_TOPIC,
                topic,
                &format!(
                    "a progress topic needs `{CLEANUP_POLICY}` = `compact`, this one has {}",
                    found.map_or_else(|| "none".to_owned(), |p| format!("`{p}`"))
                ),
            )),
        }
    }

    /// One setting of a topic or broker.
    async fn config(
        &self,
        resource: ConfigResource,
        name: &str,
    ) -> std::result::Result<Option<String>, KrafkaError> {
        let Ok(kafka) = self.client().await else {
            return Err(KrafkaError::closed("the client did not connect"));
        };
        let described = kafka
            .admin()
            .describe_configs([resource], DescribeConfigsOptions::default())
            .await?;
        for entries in described.into_values() {
            if let Some(entry) = entries?.into_iter().find(|e| e.name == name) {
                return Ok(entry.value);
            }
        }
        Ok(None)
    }

    /// The broker's longest transaction timeout, for an error text.
    async fn longest_timeout(&self) -> String {
        let read = async {
            let kafka = self.client().await.ok()?;
            let cluster = kafka
                .admin()
                .describe_cluster(DescribeClusterOptions::default())
                .await
                .ok()?;
            let broker = ConfigResource::broker(cluster.brokers.first()?.id);
            let value = self
                .config(broker, "transaction.max.timeout.ms")
                .await
                .ok()??;
            Some(format!("{value} ms"))
        };
        tokio::time::timeout(Duration::from_secs(10), read)
            .await
            .ok()
            .flatten()
            .unwrap_or_else(|| "an unknown time".to_owned())
    }

    /// One offset of the progress topic.
    async fn progress_offset(
        &self,
        topic: &str,
        spec: OffsetSpec,
        read_committed: bool,
    ) -> Result<i64> {
        let error = |e: &KrafkaError| self.failed("list the offsets of the progress topic", e);
        let listed: HashMap<_, _> = self
            .client()
            .await?
            .admin()
            .list_offsets(
                vec![(TopicPartition::new(topic, 0), spec)],
                ListOffsetsOptions::default().read_committed(read_committed),
            )
            .await
            .map_err(|e| error(&e))?;
        match listed.into_values().next() {
            Some(Ok(o)) => Ok(o.offset),
            Some(Err(e)) => Err(error(&e)),
            None => Err(internal("Kafka listed no offset for the progress topic")),
        }
    }

    /// Builds the producer of one transactional id, which fences every earlier one.
    async fn fence_id(&self, id: String) -> Result<(String, TransactionalProducer)> {
        let timeout = self.options.transaction_timeout;
        let built = self
            .client()
            .await?
            .producer()
            .properties(&self.options.client)
            .map_err(|e| self.failed("apply the Kafka client options", &e))?
            .acks(Acks::All)
            .transaction_timeout(timeout)
            .build_transactional(id.clone())
            .await;
        match built {
            Ok(producer) => Ok((id, producer)),
            Err(KrafkaError::Broker {
                code: ErrorCode::InvalidTransactionTimeout,
                ..
            }) => Err(invalid(
                TRANSACTION_TIMEOUT,
                &timeout.as_millis().to_string(),
                &format!(
                    "the broker allows at most {} (`transaction.max.timeout.ms`)",
                    self.longest_timeout().await
                ),
            )),
            Err(e) => Err(self.failed("fence the earlier writers of a sink task", &e)),
        }
    }

    /// Reads the progress topic to its end and keeps the newest mark of each task.
    async fn read(
        &self,
        query: &QueryId,
        sink: &SinkId,
        read: MarkRead,
    ) -> Result<Vec<ProgressMark>> {
        let topic = self.progress_topic(query);
        // The high watermark for `End`: the committed reader reaches it once every transaction
        // open below it has ended. The last stable offset for `Committed`.
        let end = self
            .progress_offset(&topic, OffsetSpec::Latest, read == MarkRead::Committed)
            .await?;
        let start = self
            .progress_offset(&topic, OffsetSpec::Earliest, false)
            .await?;
        if start >= end {
            return Ok(Vec::new());
        }
        let error = |e: &KrafkaError| self.failed("read the progress topic", e);
        let consumer = self
            .client()
            .await?
            .consumer_without_group()
            .properties(&self.options.client)
            .map_err(|e| self.failed("apply the Kafka client options", &e))?
            .auto_offset_reset(AutoOffsetReset::None)
            .enable_auto_commit(false)
            .isolation_level(IsolationLevel::ReadCommitted)
            .build()
            .await
            .map_err(|e| self.failed("create the consumer", &e))?;
        consumer
            .assign(&topic, vec![0])
            .await
            .map_err(|e| error(&e))?;
        consumer
            .seek(&topic, 0, start)
            .await
            .map_err(|e| error(&e))?;

        let mut newest = BTreeMap::new();
        let began = Instant::now();
        let mut said = false;
        loop {
            for record in consumer.poll(POLL).await.map_err(|e| error(&e))? {
                keep(&mut newest, query, sink, &record).map_err(|reason| {
                    self.options
                        .hidden
                        .client_error("read the progress topic", &reason)
                })??;
            }
            if consumer.position(&topic, 0).await.is_some_and(|p| p >= end) {
                break;
            }
            let waited = began.elapsed();
            if !said && waited >= SAY_AFTER {
                said = true;
                let stable = self
                    .progress_offset(&topic, OffsetSpec::Latest, true)
                    .await?;
                tracing::warn!(
                    topic,
                    last_stable_offset = stable,
                    end,
                    "The Kafka sink waits for an open transaction on its progress topic"
                );
            }
            if waited >= self.options.progress_read_timeout {
                let stable = self
                    .progress_offset(&topic, OffsetSpec::Latest, true)
                    .await?;
                return Err(self.options.hidden.client_error(
                    "read the progress topic",
                    &format!(
                        "the committed records of topic {topic} did not reach offset {end} within {waited:.0?}: \
                         its last stable offset is {stable}, so another producer's open transaction lies between. \
                         End that transaction, or wait longer (sink option `{PROGRESS_READ_TIMEOUT}`)"
                    ),
                ));
            }
        }
        if let Err(e) = consumer.close().await {
            tracing::debug!(error = %e, "closing the progress reader failed");
        }
        Ok(newest.into_values().collect())
    }
}

/// Keeps `record` as the newest mark of its task when it is one of (`query`, `sink`).
///
/// # Errors
/// The outer one: a record that is no mark at all. The inner one: a mark that cannot be read.
fn keep(
    newest: &mut BTreeMap<u32, ProgressMark>,
    query: &QueryId,
    sink: &SinkId,
    record: &krafka::consumer::ConsumerRecord,
) -> std::result::Result<Result<()>, String> {
    let Some(key) = record.key.as_deref().and_then(MarkKey::from_bytes) else {
        return Err(format!(
            "the record at offset {} has no key of a sink task, so something else writes to the topic",
            record.offset
        ));
    };
    if key.query_id != *query || key.sink_id != *sink {
        return Ok(Ok(()));
    }
    let Some(value) = record.value.as_deref() else {
        // A deleted mark is a missing one.
        newest.remove(&key.task);
        return Ok(Ok(()));
    };
    Ok(ProgressMark::decode(&key, value)
        .map(|mark| {
            newest.insert(key.task, mark);
        })
        .map_err(|e| mark_error(&e)))
}

impl MarkedSink for KafkaSink {
    fn target<'a>(
        &'a self,
        query: &'a QueryId,
        _sink: &'a SinkId,
    ) -> BoxFuture<'a, Result<MarkTarget>> {
        async move {
            let shared = &self.shared;
            let topic = shared.progress_topic(query);
            // Before the topic is made: with the default name only the query's id says it.
            if shared.layout.fixed_topic() == Some(topic.as_str()) {
                return Err(invalid("topic", &topic, SAME_TOPIC));
            }
            if !shared.has_progress_topic(&topic).await? {
                shared.create_progress_topic(&topic).await?;
            }
            shared.check_cleanup_policy(&topic).await?;
            let cluster = shared
                .client()
                .await?
                .admin()
                .describe_cluster(DescribeClusterOptions::default())
                .await
                .map_err(|e| shared.failed("describe the cluster", &e))?;
            Ok(MarkTarget {
                cluster: cluster.cluster_id.into(),
                topic: topic.into(),
            })
        }
        .boxed()
    }

    fn output_identity(&self) -> String {
        use std::fmt::Write as _;
        let mut identity = match self.shared.layout.fixed_topic() {
            Some(topic) => format!("{FORMAT} topic={topic:?}"),
            None => format!("{FORMAT} topic column"),
        };
        for (name, value) in &self.shared.options.partitioning {
            // Writing to a string does not fail.
            let _ = write!(identity, " {name}={value:?}");
        }
        identity
    }

    fn fence<'a>(
        &'a self,
        query: &'a QueryId,
        sink: &'a SinkId,
        _generation: u32,
        tasks: Range<u32>,
    ) -> BoxFuture<'a, Result<()>> {
        async move {
            let built: Vec<_> = futures::stream::iter(tasks)
                .map(|task| {
                    let key = MarkKey {
                        query_id: *query,
                        sink_id: sink.clone(),
                        task,
                    };
                    self.shared.fence_id(key.transactional_id())
                })
                .buffer_unordered(FENCED_AT_ONCE)
                .try_collect()
                .await?;
            self.shared
                .fenced
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .extend(built);
            Ok(())
        }
        .boxed()
    }

    fn read_marks<'a>(
        &'a self,
        query: &'a QueryId,
        sink: &'a SinkId,
        read: MarkRead,
    ) -> BoxFuture<'a, Result<Vec<ProgressMark>>> {
        self.shared.read(query, sink, read).boxed()
    }

    fn task_writer(&self, key: &MarkKey) -> Result<Box<dyn MarkedWriter>> {
        let producer = self
            .shared
            .fenced
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&key.transactional_id())
            .ok_or_else(|| {
                internal("a Kafka sink task has no fenced producer, or its writer was taken")
            })?;
        Ok(Box::new(TxnWriter {
            topic: self.shared.progress_topic(&key.query_id),
            shared: Arc::clone(&self.shared),
            producer,
            task: key.task,
            began: None,
        }))
    }
}

/// One exactly-once task's writer.
struct TxnWriter {
    shared: Arc<Shared>,
    producer: TransactionalProducer,
    /// The progress topic.
    topic: String,
    task: u32,
    /// When the open transaction began.
    began: Option<Instant>,
}

impl TxnWriter {
    fn begin(&mut self) -> Result<()> {
        if self.began.is_none() {
            self.producer
                .begin()
                .map_err(|e| self.shared.failed("begin a transaction", &e))?;
            self.began = Some(Instant::now());
        }
        Ok(())
    }

    /// The error of a failed step. The broker does not say that a transaction timed out (it
    /// answers as if the producer were fenced), so the time since `begin` decides.
    async fn error(&self, operation: &str, epoch: Option<u64>, e: &KrafkaError) -> KrishivError {
        let timeout = self.shared.options.transaction_timeout;
        match self.began.map(|b| b.elapsed()) {
            Some(elapsed) if elapsed >= timeout => KrishivKafkaTransactionTimeout {
                epoch: epoch.map_or_else(|| "in progress".to_owned(), |e| e.to_string()),
                task: self.task.to_string(),
                elapsed: format!("{} ms", elapsed.as_millis()),
                timeout: format!("{} ms", timeout.as_millis()),
                maximum: self.shared.longest_timeout().await,
            }
            .into(),
            _ => self.shared.failed(operation, e),
        }
    }
}

impl MarkedWriter for TxnWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        async move {
            let rows = self.shared.layout.rows(batch)?;
            if rows.len() == 0 {
                return Ok(());
            }
            self.begin()?;
            for row in 0..rows.len() {
                let record = rows.record(row)?;
                // A row there reads as a damaged mark, and the query could not start again.
                if record.topic == self.topic {
                    return Err(invalid("topic", &self.topic, SAME_TOPIC));
                }
                // The transaction counts the send: a failed one fails the commit.
                if let Err(e) = self.producer.enqueue(record).await {
                    return Err(self.error("write a record", None, &e).await);
                }
            }
            Ok(())
        }
        .boxed()
    }

    fn flush(&mut self) -> BoxFuture<'_, Result<()>> {
        async move {
            if self.began.is_none() {
                return Ok(());
            }
            match self.producer.flush().await {
                Ok(()) => Ok(()),
                Err(e) => Err(self.error("write a record", None, &e).await),
            }
        }
        .boxed()
    }

    fn commit<'a>(&'a mut self, mark: &'a ProgressMark) -> BoxFuture<'a, Result<()>> {
        async move {
            let value = mark.encode().map_err(|e| mark_error(&e))?;
            self.begin()?;
            let record = Record::new(self.topic.clone(), value)
                .key(mark.key.to_bytes())
                .partition(0);
            let epoch = Some(mark.epoch.0);
            if let Err(e) = self.producer.enqueue(record).await {
                return Err(self.error("write a progress mark", epoch, &e).await);
            }
            if let Err(e) = self.producer.commit().await {
                return Err(self.error("commit a transaction", epoch, &e).await);
            }
            self.began = None;
            Ok(())
        }
        .boxed()
    }
}
