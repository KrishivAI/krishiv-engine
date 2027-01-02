// SPDX-License-Identifier: Apache-2.0
//! [`KafkaSink`]: Spark's Kafka sink as a [`StreamSink`].
//!
//! Without exactly-once delivery it is Spark's: every row is sent by an idempotent producer, and a
//! checkpoint waits until the brokers have acknowledged them. An epoch that runs again sends its
//! rows again. With exactly-once delivery each sink task writes in Kafka transactions, committed
//! at the checkpoints with a progress mark as their last record (`marks.rs`; design
//! P4-kafka-transactions).

mod marks;

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};

use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use krafka::producer::{DeliveryHandle, Producer, TransactionalProducer};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_connector_sdk::{ConnectorError, Options};
use krishiv_exec::Result;
use krishiv_stream::marked::MarkedSink;
use krishiv_stream::{
    Delivery, LeftStaged, PreparedTxn, StagedCleanup, StreamCommit, StreamCommitOutcome,
    StreamSink, StreamSinkWriter, StreamTaskContext, TxnPayload,
};
use krishiv_types::StructType;
use krishiv_types::batch::Batch;
use krishiv_types::stream::{EpochId, QueryId, SinkId};
use tokio::sync::OnceCell;

use crate::AddressRule;
use crate::client::Client;
use crate::options::FORMAT;
use crate::sink_options::SinkOptions;
use crate::sink_rows::RowLayout;

/// The sends one at-least-once task leaves unanswered before it waits for the oldest.
const MAX_UNANSWERED: usize = 1 << 16;

/// Writes rows to Kafka topics: Spark 4.2's `kafka` sink with its options and columns (`value`,
/// and optionally `key`, `topic`, `headers`, `partition`).
pub struct KafkaSink {
    shared: Arc<Shared>,
    sink_id: SinkId,
}

/// What the sink and its task writers share.
struct Shared {
    options: SinkOptions,
    layout: RowLayout,
    exactly_once: bool,
    /// The egress policy its connections follow, when one is enforced.
    addresses: Option<AddressRule>,
    kafka: OnceCell<Client>,
    /// The one producer of the at-least-once writers.
    plain: OnceCell<Producer>,
    /// The fenced producers no writer has taken yet, by transactional id.
    fenced: Mutex<BTreeMap<String, TransactionalProducer>>,
}

impl std::fmt::Debug for KafkaSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaSink")
            .field("sink_id", &self.sink_id)
            .field("topic", &self.shared.options.topic)
            .field("exactly_once", &self.shared.exactly_once)
            .finish_non_exhaustive()
    }
}

impl KafkaSink {
    /// The sink `sink_id` for rows of `schema` under Spark's Kafka sink `options`. It connects at
    /// the first use.
    ///
    /// # Errors
    /// An invalid option, or a schema Spark's sink refuses.
    pub fn try_new(
        sink_id: SinkId,
        options: &BTreeMap<String, String>,
        schema: &StructType,
        exactly_once: bool,
    ) -> Result<Self> {
        Self::with_addresses(sink_id, options, schema, exactly_once, None)
    }

    /// The same sink, which connects only to the addresses the rule allows.
    pub(crate) fn with_addresses(
        sink_id: SinkId,
        options: &BTreeMap<String, String>,
        schema: &StructType,
        exactly_once: bool,
        addresses: Option<AddressRule>,
    ) -> Result<Self> {
        let options = SinkOptions::parse(options, exactly_once, &crate::factory::context())
            .map_err(|e| engine(&e))?;
        let layout = RowLayout::new(schema, options.topic.as_deref())?;
        Ok(Self {
            shared: Arc::new(Shared {
                options,
                layout,
                exactly_once,
                addresses,
                kafka: OnceCell::new(),
                plain: OnceCell::new(),
                fenced: Mutex::new(BTreeMap::new()),
            }),
            sink_id,
        })
    }
}

impl Shared {
    async fn client(&self) -> Result<&Client> {
        self.kafka
            .get_or_try_init(|| async {
                let options = &self.options;
                Client::connect(&options.client, &options.hidden, self.addresses.as_ref())
                    .await
                    .map_err(|e| engine(&e))
            })
            .await
    }

    /// `KRISHIV_KAFKA_CLIENT_ERROR`, with the option values left out of `reason`.
    fn failed(&self, operation: &str, reason: &impl std::fmt::Display) -> KrishivError {
        engine(&self.options.hidden.client_error(operation, reason))
    }

    async fn producer(&self) -> Result<&Producer> {
        self.plain
            .get_or_try_init(|| async {
                // Spark allows it too.
                if self.options.unacknowledged {
                    tracing::warn!(
                        "the Kafka sink writes with kafka.acks=0: a broker does not say whether it \
                         stored a record, so records can be lost and the sink is not at least once"
                    );
                }
                self.client()
                    .await?
                    .producer()
                    .properties(&self.options.client)
                    .map_err(|e| self.failed("apply the Kafka client options", &e))?
                    .build()
                    .await
                    .map_err(|e| self.failed("create the producer", &e))
            })
            .await
    }
}

/// The engine's error for one of this connector's. Its text already hides the option values.
fn engine(e: &ConnectorError) -> KrishivError {
    krishiv_exec::connector::krishiv_error(FORMAT, &Options::new(), e)
}

/// `INTERNAL_ERROR`.
pub(crate) fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

impl StreamSink for KafkaSink {
    fn delivery(&self) -> Delivery {
        if self.shared.exactly_once {
            Delivery::ExactlyOnce
        } else {
            Delivery::AtLeastOnceRow
        }
    }

    fn writer(&self, _ctx: &StreamTaskContext) -> Result<Box<dyn StreamSinkWriter>> {
        if self.shared.exactly_once {
            // Its rows must go through the marked writer of a fenced task.
            return Err(internal(
                "an exactly-once Kafka sink was asked for a writer without progress marks",
            ));
        }
        Ok(Box::new(PlainWriter {
            shared: Arc::clone(&self.shared),
            sink_id: self.sink_id.clone(),
            unanswered: VecDeque::new(),
        }))
    }

    fn marks(&self) -> Option<&dyn MarkedSink> {
        self.shared.exactly_once.then_some(self as &dyn MarkedSink)
    }

    // The tasks commit their transactions themselves, before the manifest.
    fn commit(
        &self,
        _key: StreamCommit,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'_, Result<StreamCommitOutcome>> {
        ready(Ok(StreamCommitOutcome::NoOp)).boxed()
    }

    // The fencing before the marks are read is this sink's recovery.
    fn recover<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _cleanup: StagedCleanup<'a>,
    ) -> BoxFuture<'a, Result<LeftStaged>> {
        ready(Ok(LeftStaged::default())).boxed()
    }

    fn abort<'a>(
        &'a self,
        _query_id: QueryId,
        _sink_id: &'a SinkId,
        _txns: Vec<PreparedTxn>,
    ) -> BoxFuture<'a, Result<()>> {
        ready(Ok(())).boxed()
    }
}

/// One at-least-once task's writer.
struct PlainWriter {
    shared: Arc<Shared>,
    sink_id: SinkId,
    /// The sends not yet known to have succeeded, oldest first.
    unanswered: VecDeque<DeliveryHandle>,
}

impl PlainWriter {
    /// Waits for the oldest sends until at most `left` are unanswered. The first error ends it.
    async fn settle(&mut self, left: usize) -> Result<()> {
        while self.unanswered.len() > left {
            let Some(oldest) = self.unanswered.pop_front() else {
                break;
            };
            let _metadata = oldest.await.map_err(|e| self.send_error(&e))?;
        }
        Ok(())
    }

    fn send_error(&self, e: &krafka::KrafkaError) -> KrishivError {
        self.shared.failed("write a record", e)
    }
}

impl StreamSinkWriter for PlainWriter {
    fn write<'a>(&'a mut self, batch: &'a Batch) -> BoxFuture<'a, Result<()>> {
        async move {
            let shared = Arc::clone(&self.shared);
            let rows = shared.layout.rows(batch)?;
            let producer = shared.producer().await?;
            for row in 0..rows.len() {
                let sent = producer.enqueue(rows.record(row)?).await;
                self.unanswered
                    .push_back(sent.map_err(|e| self.send_error(&e))?);
                self.settle(MAX_UNANSWERED).await?;
            }
            Ok(())
        }
        .boxed()
    }

    fn prepare(&mut self, epoch: EpochId) -> BoxFuture<'_, Result<PreparedTxn>> {
        async move {
            if !self.unanswered.is_empty() {
                let shared = Arc::clone(&self.shared);
                let flushed = shared.producer().await?.flush().await;
                // A failed record's own error says more than the flush.
                self.settle(0).await?;
                flushed.map_err(|e| self.send_error(&e))?;
            }
            Ok(PreparedTxn {
                sink_id: self.sink_id.clone(),
                epoch,
                generation: 0,
                format_version: 0,
                has_file_actions: false,
                payload: TxnPayload::None,
            })
        }
        .boxed()
    }
}
