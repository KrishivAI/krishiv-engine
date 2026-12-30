// SPDX-License-Identifier: Apache-2.0
//! The client: finds the broker of a topic, keeps one connection to each broker, and opens consumers and producers.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use krishiv_store::egress::EgressScope;
use rustls::ClientConfig;
use tokio::sync::mpsc;
use tokio::time::timeout;

use crate::connect::{self, Login, Node, Tls, pause, service_url};
use crate::connection::{Connection, Delivery, Receipt};
use crate::error::PulsarError;
use crate::frame::Entry;
use crate::offset::Position;
use crate::proto::base_command::Type;
use crate::proto::command_ack::AckType;
use crate::proto::command_get_topics_of_namespace::Mode;
use crate::proto::command_lookup_topic_response::LookupType;
use crate::proto::command_partitioned_topic_metadata_response::LookupType as MetadataType;
use crate::proto::command_subscribe::{InitialPosition, SubType};
use crate::proto::{
    BaseCommand, CommandAck, CommandCloseConsumer, CommandCloseProducer, CommandFlow,
    CommandGetLastMessageId, CommandGetTopicsOfNamespace, CommandLookupTopic,
    CommandPartitionedTopicMetadata, CommandProducer, CommandSend, CommandSubscribe, MessageIdData,
    Schema,
};

/// How often a request is tried.
const ATTEMPTS: u32 = 10;
/// How many brokers may send a lookup on to another one.
const REDIRECTS: u32 = 20;
/// The most partitions one topic may have; more is a damaged answer.
const LARGEST_PARTITIONS: u32 = 100_000;

/// What a client needs to connect.
#[derive(Debug, Clone)]
pub(crate) struct Settings {
    pub(crate) servers: Vec<Node>,
    /// Certificates when the connection is encrypted, none for plain text.
    pub(crate) tls: Option<Tls>,
    pub(crate) login: Login,
    pub(crate) timeout: Duration,
}

type Place = (Node, Option<String>);

/// A client of one Pulsar cluster.
pub(crate) struct Client {
    settings: Settings,
    tls: Option<Arc<ClientConfig>>,
    scope: EgressScope,
    pool: Mutex<HashMap<Place, Arc<Connection>>>,
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client")
            .field("servers", &self.settings.servers)
            .finish_non_exhaustive()
    }
}

/// Where a subscription begins.
#[derive(Debug, Clone)]
pub(crate) enum Begin {
    /// A reader without a trace on the broker, at this message or the next one there is.
    Reader(MessageIdData),
    /// A reader without a trace on the broker, at the messages published in the last so many seconds.
    Since(u64),
    /// The named durable subscription. When it does not exist it is made at the topic's start.
    Durable(String),
}

impl Client {
    pub(crate) fn new(settings: Settings, scope: EgressScope) -> Result<Self, PulsarError> {
        let tls = match &settings.tls {
            Some(tls) => Some(Arc::new(tls.config()?)),
            None => None,
        };
        Ok(Self {
            settings,
            tls,
            scope,
            pool: Mutex::default(),
        })
    }

    fn pool(&self) -> MutexGuard<'_, HashMap<Place, Arc<Connection>>> {
        self.pool.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `operation` until it succeeds, fails for good, or was tried often enough.
    pub(crate) async fn retry<T, F: Future<Output = Result<T, PulsarError>>>(
        &self,
        mut operation: impl FnMut() -> F,
    ) -> Result<T, PulsarError> {
        let mut attempt = 1;
        loop {
            match operation().await {
                Err(e) if e.is_transient() && attempt < ATTEMPTS => {
                    tracing::debug!(error = %e, detail = e.log_detail(), attempt, "a Pulsar request is tried again");
                    tokio::time::sleep(pause(attempt)).await;
                    attempt += 1;
                }
                other => return other,
            }
        }
    }

    /// The open connection to `place`, or a new one.
    async fn connection(&self, place: &Place) -> Result<Arc<Connection>, PulsarError> {
        if let Some(open) = self.pool().get(place).filter(|c| !c.is_closed()) {
            return Ok(Arc::clone(open));
        }
        let limit = self.settings.timeout;
        let stream = timeout(
            limit,
            connect::open(&place.0, self.tls.as_ref(), &self.scope),
        )
        .await
        .map_err(|_| PulsarError::Timeout)??;
        let new = Connection::start(stream, &self.settings.login, place.1.clone(), limit).await?;
        let new = Arc::new(new);
        let mut pool = self.pool();
        // Another task may have been faster. Its connection stays, and this one closes.
        if let Some(open) = pool.get(place).filter(|c| !c.is_closed()) {
            return Ok(Arc::clone(open));
        }
        pool.insert(place.clone(), Arc::clone(&new));
        Ok(new)
    }

    /// A connection to any of the configured servers, and the server.
    async fn any(&self) -> Result<(Arc<Connection>, &Node), PulsarError> {
        let mut last = PulsarError::Closed;
        for (at, server) in self.settings.servers.iter().enumerate() {
            match self.connection(&(server.clone(), None)).await {
                Ok(connection) => return Ok((connection, server)),
                // A server that may come back later is a reason to try again, whatever the others say.
                Err(e) if at == 0 || !last.is_transient() => last = e,
                Err(_) => {}
            }
        }
        Err(last)
    }

    /// A connection to the broker that serves `topic`.
    async fn broker(&self, topic: &str) -> Result<Arc<Connection>, PulsarError> {
        const BAD: PulsarError = PulsarError::Protocol("a lookup's answer names no broker");
        let (mut connection, server) = self.any().await?;
        let mut authoritative = false;
        for _ in 0..REDIRECTS {
            let answer = connection
                .request(|request_id| BaseCommand {
                    r#type: Type::Lookup as i32,
                    lookup_topic: Some(CommandLookupTopic {
                        topic: topic.to_owned(),
                        request_id,
                        authoritative: Some(authoritative),
                        ..CommandLookupTopic::default()
                    }),
                    ..BaseCommand::default()
                })
                .await?
                .lookup_topic_response
                .ok_or(BAD)?;
            let url = if self.tls.is_some() {
                &answer.broker_service_url_tls
            } else {
                &answer.broker_service_url
            };
            let (nodes, tls) = url.as_deref().and_then(service_url).ok_or(BAD)?;
            let broker = nodes.into_iter().next().ok_or(BAD)?;
            if tls != self.tls.is_some() {
                return Err(PulsarError::Protocol(
                    "a lookup's answer changes between TLS and plain text",
                ));
            }
            let place = if answer.proxy_through_service_url() {
                (server.clone(), Some(broker.to_string()))
            } else {
                (broker, None)
            };
            connection = self.connection(&place).await?;
            match answer.response() {
                LookupType::Connect => return Ok(connection),
                LookupType::Redirect => authoritative = answer.authoritative(),
                LookupType::Failed => return Err(BAD),
            }
        }
        Err(PulsarError::Protocol("a lookup was sent on too often"))
    }

    /// The number of partitions of `topic`; 0 for a topic without partitions.
    ///
    /// With `create`, a broker whose settings allow it makes a topic that does not exist.
    pub(crate) async fn partitions(&self, topic: &str, create: bool) -> Result<u32, PulsarError> {
        const BAD: PulsarError =
            PulsarError::Protocol("an answer about a topic names no number of partitions");
        self.retry(|| async {
            let (connection, _) = self.any().await?;
            let answer = connection
                .request(|request_id| BaseCommand {
                    r#type: Type::PartitionedMetadata as i32,
                    partition_metadata: Some(CommandPartitionedTopicMetadata {
                        topic: topic.to_owned(),
                        request_id,
                        metadata_auto_creation_enabled: Some(create),
                        ..CommandPartitionedTopicMetadata::default()
                    }),
                    ..BaseCommand::default()
                })
                .await?
                .partition_metadata_response
                .ok_or(BAD)?;
            if answer.response() == MetadataType::Failed {
                return Err(BAD);
            }
            answer
                .partitions
                .filter(|n| *n <= LARGEST_PARTITIONS)
                .ok_or(BAD)
        })
        .await
    }

    /// The persistent topics of `namespace`, each partition by itself.
    pub(crate) async fn topics(&self, namespace: &str) -> Result<Vec<String>, PulsarError> {
        self.retry(|| async {
            let (connection, _) = self.any().await?;
            connection
                .request(|request_id| BaseCommand {
                    r#type: Type::GetTopicsOfNamespace as i32,
                    get_topics_of_namespace: Some(CommandGetTopicsOfNamespace {
                        request_id,
                        namespace: namespace.to_owned(),
                        mode: Some(Mode::Persistent as i32),
                        ..CommandGetTopicsOfNamespace::default()
                    }),
                    ..BaseCommand::default()
                })
                .await?
                .get_topics_of_namespace_response
                .map(|answer| answer.topics)
                .ok_or(PulsarError::Protocol("an answer has no list of topics"))
        })
        .await
    }

    /// Subscribes to `topic`. At most `permits` messages wait here; with 0 the broker sends none.
    pub(crate) async fn subscribe(
        &self,
        topic: &str,
        begin: &Begin,
        permits: u32,
    ) -> Result<Consumer, PulsarError> {
        self.retry(|| self.subscribe_once(topic, begin, permits))
            .await
    }

    async fn subscribe_once(
        &self,
        topic: &str,
        begin: &Begin,
        permits: u32,
    ) -> Result<Consumer, PulsarError> {
        let connection = self.broker(topic).await?;
        let id = connection.next_id();
        // One entry can hold more messages than are asked for, but never fewer than one.
        let room = usize::try_from(permits).unwrap_or(usize::MAX) + 8;
        let consumer = Consumer {
            deliveries: connection.add_consumer(id, room),
            connection,
            id,
            permits,
            used: 0,
        };
        // The broker forgets a subscription that is not durable when its consumer goes.
        let reader = || format!("krishiv-reader-{:016x}", connect::random());
        let rollback = match begin {
            Begin::Since(seconds) => Some(*seconds),
            _ => None,
        };
        let (subscription, durable, start) = match begin {
            Begin::Reader(start) => (reader(), false, Some(start.clone())),
            Begin::Since(_) => (reader(), false, Some(Position::BEGINNING.start())),
            Begin::Durable(name) => (name.clone(), true, None),
        };
        consumer
            .connection
            .request(|request_id| BaseCommand {
                r#type: Type::Subscribe as i32,
                subscribe: Some(CommandSubscribe {
                    topic: topic.to_owned(),
                    subscription,
                    sub_type: SubType::Exclusive as i32,
                    consumer_id: id,
                    request_id,
                    durable: Some(durable),
                    start_message_id: start,
                    start_message_rollback_duration_sec: rollback,
                    initial_position: Some(InitialPosition::Earliest as i32),
                    force_topic_creation: Some(false),
                    ..CommandSubscribe::default()
                }),
                ..BaseCommand::default()
            })
            .await?;
        consumer.flow(permits)?;
        Ok(consumer)
    }

    /// Opens a producer for `topic`, which is a topic without partitions or one partition.
    pub(crate) async fn produce(
        &self,
        topic: &str,
        schema: Option<&Schema>,
    ) -> Result<Producer, PulsarError> {
        let connection = self.broker(topic).await?;
        let id = connection.next_id();
        let mut producer = Producer {
            receipts: connection.add_producer(id),
            connection,
            id,
            name: String::new(),
            schema_version: None,
        };
        let answer = producer
            .connection
            .request(|request_id| BaseCommand {
                r#type: Type::Producer as i32,
                producer: Some(CommandProducer {
                    topic: topic.to_owned(),
                    producer_id: id,
                    request_id,
                    schema: schema.cloned(),
                    user_provided_producer_name: Some(false),
                    ..CommandProducer::default()
                }),
                ..BaseCommand::default()
            })
            .await?
            .producer_success
            .ok_or(PulsarError::Protocol("a producer got no name"))?;
        producer.schema_version = answer.schema_version.filter(|version| !version.is_empty());
        producer.name = answer.producer_name;
        Ok(producer)
    }
}

/// A subscription to one topic. The broker closes it when it is dropped.
pub(crate) struct Consumer {
    connection: Arc<Connection>,
    id: u64,
    deliveries: mpsc::Receiver<Delivery>,
    permits: u32,
    /// The messages delivered since the last request for more.
    used: u32,
}

impl std::fmt::Debug for Consumer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Consumer")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

impl Consumer {
    fn flow(&self, permits: u32) -> Result<(), PulsarError> {
        if permits == 0 {
            return Ok(());
        }
        self.connection.send(&BaseCommand {
            r#type: Type::Flow as i32,
            flow: Some(CommandFlow {
                consumer_id: self.id,
                message_permits: permits,
            }),
            ..BaseCommand::default()
        })
    }

    /// The next delivery. A caller may drop the future: nothing is lost.
    pub(crate) async fn recv(&mut self) -> Delivery {
        self.deliveries.recv().await.unwrap_or(Delivery::Closed)
    }

    /// Tells the consumer that an entry of `messages` messages was taken, so that the broker sends more in time.
    pub(crate) fn taken(&mut self, messages: u32) -> Result<(), PulsarError> {
        self.used = self.used.saturating_add(messages.max(1));
        if self.used.saturating_mul(2) >= self.permits {
            self.flow(self.used)?;
            self.used = 0;
        }
        Ok(())
    }

    /// The id of the topic's last message. Its ledger is `u64::MAX` when the topic has none.
    pub(crate) async fn last_message(&self) -> Result<MessageIdData, PulsarError> {
        self.connection
            .request(|request_id| BaseCommand {
                r#type: Type::GetLastMessageId as i32,
                get_last_message_id: Some(CommandGetLastMessageId {
                    consumer_id: self.id,
                    request_id,
                }),
                ..BaseCommand::default()
            })
            .await?
            .get_last_message_id_response
            .map(|answer| answer.last_message_id)
            .ok_or(PulsarError::Protocol("an answer has no last message"))
    }

    /// Tells the broker that everything up to and with this entry may go.
    pub(crate) async fn acknowledge(&self, ledger: u64, entry: u64) -> Result<(), PulsarError> {
        self.connection
            .request(|request_id| BaseCommand {
                r#type: Type::Ack as i32,
                ack: Some(CommandAck {
                    consumer_id: self.id,
                    ack_type: AckType::Cumulative as i32,
                    message_id: vec![MessageIdData {
                        ledger_id: ledger,
                        entry_id: entry,
                        ..MessageIdData::default()
                    }],
                    request_id: Some(request_id),
                    ..CommandAck::default()
                }),
                ..BaseCommand::default()
            })
            .await
            .map(drop)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.deliveries.is_closed()
    }
}

impl Drop for Consumer {
    fn drop(&mut self) {
        self.connection.remove_consumer(self.id);
        let close = |request_id| BaseCommand {
            r#type: Type::CloseConsumer as i32,
            close_consumer: Some(CommandCloseConsumer {
                consumer_id: self.id,
                request_id,
                ..CommandCloseConsumer::default()
            }),
            ..BaseCommand::default()
        };
        // Nobody waits for the answer. On a closed connection the consumer is gone already.
        let _ = self.connection.send(&close(self.connection.next_id()));
    }
}

/// A producer of one topic. The broker closes it when it is dropped.
pub(crate) struct Producer {
    connection: Arc<Connection>,
    id: u64,
    receipts: mpsc::UnboundedReceiver<Receipt>,
    /// The name the broker gave it.
    pub(crate) name: String,
    /// The version of the schema it writes.
    pub(crate) schema_version: Option<bytes::Bytes>,
}

impl Producer {
    /// Queues an entry of `messages` messages. Its receipt has the entry's sequence id.
    pub(crate) fn send(&self, entry: Entry, messages: u32, chunk: bool) -> Result<(), PulsarError> {
        let command = BaseCommand {
            r#type: Type::Send as i32,
            send: Some(CommandSend {
                producer_id: self.id,
                sequence_id: entry.metadata.sequence_id,
                num_messages: Some(i32::try_from(messages).unwrap_or(i32::MAX)),
                is_chunk: chunk.then_some(true),
                ..CommandSend::default()
            }),
            ..BaseCommand::default()
        };
        self.connection.send_message(&command, entry)
    }

    /// The next receipt.
    pub(crate) async fn receipt(&mut self) -> Receipt {
        self.receipts.recv().await.unwrap_or(Receipt::Closed)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.connection.is_closed()
    }

    /// The largest message the broker takes.
    pub(crate) fn max_message(&self) -> usize {
        self.connection.max_message()
    }
}

impl Drop for Producer {
    fn drop(&mut self) {
        self.connection.remove_producer(self.id);
        let close = |request_id| BaseCommand {
            r#type: Type::CloseProducer as i32,
            close_producer: Some(CommandCloseProducer {
                producer_id: self.id,
                request_id,
                ..CommandCloseProducer::default()
            }),
            ..BaseCommand::default()
        };
        let _ = self.connection.send(&close(self.connection.next_id()));
    }
}
