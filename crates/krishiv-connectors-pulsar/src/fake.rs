// SPDX-License-Identifier: Apache-2.0
//! A small Pulsar broker for the tests: it keeps its topics in memory and speaks the binary protocol on a local port.

use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

use bytes::{Bytes, BytesMut};
use krishiv_store::egress::{EgressPolicy, EgressScope, PrivateAddresses, ProviderEndpoints};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};

use crate::entries::now_ms;
use crate::frame::{Entry, Frame, command, message_head, take};
use crate::proto::base_command::Type;
use crate::proto::command_lookup_topic_response::LookupType;
use crate::proto::{
    BaseCommand, CommandAckResponse, CommandConnected, CommandError,
    CommandGetLastMessageIdResponse, CommandGetTopicsOfNamespaceResponse,
    CommandLookupTopicResponse, CommandMessage, CommandPartitionedTopicMetadataResponse,
    CommandPong, CommandProducer, CommandProducerSuccess, CommandSend, CommandSendError,
    CommandSendReceipt, CommandSubscribe, CommandSuccess, MessageIdData, MessageMetadata, Schema,
};

const MAX_MESSAGE: usize = 5 * 1024 * 1024;

/// `Metadata error`, which goes away.
pub(crate) const METADATA_ERROR: i32 = 1;
const AUTHENTICATION_ERROR: i32 = 3;
const TOPIC_NOT_FOUND: i32 = 11;

type At = (u64, u64);

/// A topic without partitions, or one partition.
#[derive(Default)]
pub(crate) struct Topic {
    pub(crate) entries: BTreeMap<At, Entry>,
    /// Where the next entry goes.
    pub(crate) next: At,
    /// The durable subscriptions: the last entry each has acknowledged.
    pub(crate) holds: BTreeMap<String, Option<At>>,
    /// No more messages come.
    pub(crate) ended: bool,
}

impl Topic {
    /// Stores one entry and tells where.
    pub(crate) fn push(&mut self, entry: Entry) -> At {
        let at = self.next;
        self.entries.insert(at, entry);
        self.next.1 += 1;
        at
    }

    /// Further entries go into a new ledger.
    pub(crate) fn roll(&mut self) {
        self.next = (self.next.0 + 10, 0);
    }

    fn last(&self) -> MessageIdData {
        let (ledger_id, entry_id) = match self.entries.keys().next_back() {
            Some(at) => *at,
            None => (u64::MAX, u64::MAX),
        };
        MessageIdData {
            ledger_id,
            entry_id,
            ..MessageIdData::default()
        }
    }
}

struct Reader {
    connection: u64,
    out: UnboundedSender<Out>,
    id: u64,
    topic: String,
    subscription: String,
    next: At,
    permits: u32,
    told_end: bool,
}

#[derive(Default)]
pub(crate) struct Broker {
    pub(crate) topics: BTreeMap<String, Topic>,
    /// How many partitions a topic has. Each partition is a topic of its own.
    pub(crate) partitions: BTreeMap<String, u32>,
    /// The only token that is let in, if there is one.
    pub(crate) token: Option<String>,
    /// The next answers to requests of a type are these errors.
    pub(crate) refuse: VecDeque<(Type, i32)>,
    /// The connection breaks after so many more delivered entries, once.
    pub(crate) break_after: Option<usize>,
    /// So many more entries are stored, but the connection breaks in place of the receipt.
    pub(crate) lose_receipts: usize,
    /// The types of all requests, in order.
    pub(crate) requests: Vec<Type>,
    /// The entries that producers sent, with the topic of each.
    pub(crate) sent: Vec<(String, CommandSend)>,
    /// The schemas producers named.
    pub(crate) schemas: Vec<Option<Schema>>,
    readers: Vec<Reader>,
    producers: BTreeMap<(u64, u64), String>,
    connections: u64,
}

impl Broker {
    /// Makes a topic without partitions, or returns the one there is. Its first ledger is 5.
    pub(crate) fn topic(&mut self, name: &str) -> &mut Topic {
        self.topics.entry(full(name)).or_insert_with(|| Topic {
            next: (5, 0),
            ..Topic::default()
        })
    }

    pub(crate) fn partitioned(&mut self, name: &str, partitions: u32) {
        self.partitions.insert(full(name), partitions);
        for partition in 0..partitions {
            self.topic(&format!("{name}-partition-{partition}"));
        }
    }

    pub(crate) fn count(&self, kind: Type) -> usize {
        self.requests.iter().filter(|k| **k == kind).count()
    }

    /// Sends every reader what it may have.
    fn pump(&mut self) {
        let mut broken = Vec::new();
        for reader in &mut self.readers {
            let Some(topic) = self.topics.get(&reader.topic) else {
                continue;
            };
            while reader.permits > 0 && !broken.contains(&reader.connection) {
                let Some((at, entry)) = topic.entries.range(reader.next..).next() else {
                    break;
                };
                if self.break_after == Some(0) {
                    self.break_after = None;
                    broken.push(reader.connection);
                    let _ = reader.out.send(Out::Break);
                    break;
                }
                self.break_after = self.break_after.map(|n| n - 1);
                let messages = entry.metadata.num_messages_in_batch.unwrap_or(1);
                reader.permits = reader.permits.saturating_sub(messages.unsigned_abs());
                reader.next = (at.0, at.1 + 1);
                let head = BaseCommand {
                    message: Some(CommandMessage {
                        consumer_id: reader.id,
                        message_id: id(*at),
                        ..CommandMessage::default()
                    }),
                    ..kind(Type::Message)
                };
                let _ = reader.out.send(Out::Bytes(message_head(&head, entry)));
                let _ = reader.out.send(Out::Bytes(entry.payload.clone()));
            }
            let rest = topic.entries.range(reader.next..).next().is_some();
            if topic.ended && !rest && !reader.told_end {
                reader.told_end = true;
                let end = BaseCommand {
                    reached_end_of_topic: Some(crate::proto::CommandReachedEndOfTopic {
                        consumer_id: reader.id,
                    }),
                    ..kind(Type::ReachedEndOfTopic)
                };
                let _ = reader.out.send(Out::Bytes(command(&end)));
            }
        }
        self.readers.retain(|r| !broken.contains(&r.connection));
    }

    fn gone(&mut self, connection: u64) {
        self.readers.retain(|r| r.connection != connection);
        self.producers.retain(|(c, _), _| *c != connection);
    }

    fn subscribe(
        &mut self,
        connection: u64,
        out: &UnboundedSender<Out>,
        ask: CommandSubscribe,
    ) -> BaseCommand {
        let Some(topic) = self.topics.get_mut(&ask.topic) else {
            return refused(ask.request_id, TOPIC_NOT_FOUND);
        };
        let next = if ask.durable == Some(true) {
            let hold = topic.holds.entry(ask.subscription.clone()).or_default();
            hold.map_or((0, 0), |(ledger, entry)| (ledger, entry + 1))
        } else if let Some(seconds) = ask.start_message_rollback_duration_sec {
            let since = now_ms().saturating_sub(seconds * 1000);
            let mut young = topic.entries.iter();
            young
                .find(|(_, e)| e.metadata.publish_time >= since)
                .map_or(topic.next, |(at, _)| *at)
        } else {
            match ask.start_message_id {
                Some(start) if start.ledger_id != u64::MAX => (start.ledger_id, start.entry_id),
                _ => (0, 0),
            }
        };
        self.readers.push(Reader {
            connection,
            out: out.clone(),
            id: ask.consumer_id,
            topic: ask.topic,
            subscription: ask.subscription,
            next,
            permits: 0,
            told_end: false,
        });
        success(ask.request_id)
    }

    fn produce(&mut self, connection: u64, ask: CommandProducer) -> BaseCommand {
        if !self.topics.contains_key(&ask.topic) {
            return refused(ask.request_id, TOPIC_NOT_FOUND);
        }
        self.producers
            .insert((connection, ask.producer_id), ask.topic);
        self.schemas.push(ask.schema.clone());
        BaseCommand {
            producer_success: Some(CommandProducerSuccess {
                request_id: ask.request_id,
                producer_name: format!("fake-{connection}-{}", ask.producer_id),
                last_sequence_id: Some(-1),
                schema_version: ask.schema.map(|_| Bytes::from_static(&[7])),
                producer_ready: Some(true),
                ..CommandProducerSuccess::default()
            }),
            ..kind(Type::ProducerSuccess)
        }
    }

    /// None: the connection breaks.
    fn send(&mut self, connection: u64, ask: CommandSend, rest: Bytes) -> Option<BaseCommand> {
        let topic = self.producers.get(&(connection, ask.producer_id))?.clone();
        if let Some(error) = self.refusal(Type::Send) {
            return Some(BaseCommand {
                send_error: Some(CommandSendError {
                    producer_id: ask.producer_id,
                    sequence_id: ask.sequence_id,
                    error,
                    message: "the server's own words".to_owned(),
                    ..CommandSendError::default()
                }),
                ..kind(Type::SendError)
            });
        }
        let entry = Entry::decode(rest).unwrap();
        let at = self.topics.get_mut(&topic)?.push(entry);
        let (producer_id, sequence_id) = (ask.producer_id, ask.sequence_id);
        self.sent.push((topic, ask));
        if self.lose_receipts > 0 {
            self.lose_receipts -= 1;
            return None;
        }
        Some(BaseCommand {
            send_receipt: Some(CommandSendReceipt {
                producer_id,
                sequence_id,
                message_id: Some(id(at)),
                ..CommandSendReceipt::default()
            }),
            ..kind(Type::SendReceipt)
        })
    }

    fn refusal(&mut self, asked: Type) -> Option<i32> {
        let (next, error) = *self.refuse.front()?;
        (next == asked).then(|| {
            self.refuse.pop_front();
            error
        })
    }

    /// The answer to one frame, if it gets one. `Err`: the connection breaks.
    #[expect(clippy::too_many_lines, reason = "one arm for each command")]
    fn answer(
        &mut self,
        connection: u64,
        out: &UnboundedSender<Out>,
        address: &str,
        frame: Frame,
    ) -> Result<Option<BaseCommand>, ()> {
        let Frame { command: ask, rest } = frame;
        let asked = Type::try_from(ask.r#type).map_err(|_| ())?;
        self.requests.push(asked);
        if asked != Type::Send
            && let Some(request) = request_id(&ask)
            && let Some(error) = self.refusal(asked)
        {
            return Ok(Some(refused(request, error)));
        }
        let answer = match asked {
            Type::Connect => {
                let connect = ask.connect.unwrap();
                let given = connect.auth_data.unwrap_or_default();
                if self.token.as_ref().is_some_and(|t| t.as_bytes() != given) {
                    // The broker's request id for an error before the connection is up.
                    return Ok(Some(refused(u64::MAX, AUTHENTICATION_ERROR)));
                }
                BaseCommand {
                    connected: Some(CommandConnected {
                        server_version: "fake".to_owned(),
                        protocol_version: Some(21),
                        max_message_size: i32::try_from(MAX_MESSAGE).ok(),
                        ..CommandConnected::default()
                    }),
                    ..kind(Type::Connected)
                }
            }
            Type::Ping => BaseCommand {
                pong: Some(CommandPong::default()),
                ..kind(Type::Pong)
            },
            Type::Lookup => BaseCommand {
                lookup_topic_response: Some(CommandLookupTopicResponse {
                    broker_service_url: Some(address.to_owned()),
                    response: Some(LookupType::Connect as i32),
                    request_id: ask.lookup_topic.unwrap().request_id,
                    authoritative: Some(true),
                    ..CommandLookupTopicResponse::default()
                }),
                ..kind(Type::LookupResponse)
            },
            Type::PartitionedMetadata => {
                let ask = ask.partition_metadata.unwrap();
                let partitions = self.partitions.get(&ask.topic).copied();
                if partitions.is_none() && ask.metadata_auto_creation_enabled() {
                    self.topic(&ask.topic);
                }
                if partitions.is_none() && !self.topics.contains_key(&ask.topic) {
                    return Ok(Some(refused(ask.request_id, TOPIC_NOT_FOUND)));
                }
                BaseCommand {
                    partition_metadata_response: Some(CommandPartitionedTopicMetadataResponse {
                        partitions: Some(partitions.unwrap_or(0)),
                        request_id: ask.request_id,
                        response: Some(0),
                        ..CommandPartitionedTopicMetadataResponse::default()
                    }),
                    ..kind(Type::PartitionedMetadataResponse)
                }
            }
            Type::GetTopicsOfNamespace => {
                let ask = ask.get_topics_of_namespace.unwrap();
                let start = format!("persistent://{}/", ask.namespace);
                let names = self.topics.keys().filter(|t| t.starts_with(&start));
                BaseCommand {
                    get_topics_of_namespace_response: Some(CommandGetTopicsOfNamespaceResponse {
                        request_id: ask.request_id,
                        topics: names.cloned().collect(),
                        ..CommandGetTopicsOfNamespaceResponse::default()
                    }),
                    ..kind(Type::GetTopicsOfNamespaceResponse)
                }
            }
            Type::Subscribe => self.subscribe(connection, out, ask.subscribe.unwrap()),
            Type::Flow => {
                let flow = ask.flow.unwrap();
                if let Some(reader) = self.reader(connection, flow.consumer_id) {
                    reader.permits += flow.message_permits;
                }
                return Ok(None);
            }
            Type::GetLastMessageId => {
                let ask = ask.get_last_message_id.unwrap();
                let Some(reader) = self.reader(connection, ask.consumer_id) else {
                    return Err(());
                };
                let topic = reader.topic.clone();
                let Some(topic) = self.topics.get(&topic) else {
                    return Ok(Some(refused(ask.request_id, TOPIC_NOT_FOUND)));
                };
                BaseCommand {
                    get_last_message_id_response: Some(CommandGetLastMessageIdResponse {
                        last_message_id: topic.last(),
                        request_id: ask.request_id,
                        ..CommandGetLastMessageIdResponse::default()
                    }),
                    ..kind(Type::GetLastMessageIdResponse)
                }
            }
            Type::Ack => {
                let ack = ask.ack.unwrap();
                let Some(reader) = self.reader(connection, ack.consumer_id) else {
                    return Err(());
                };
                let (topic, name) = (reader.topic.clone(), reader.subscription.clone());
                let to = (ack.message_id[0].ledger_id, ack.message_id[0].entry_id);
                if let Some(topic) = self.topics.get_mut(&topic) {
                    topic.holds.insert(name, Some(to));
                }
                BaseCommand {
                    ack_response: Some(CommandAckResponse {
                        consumer_id: ack.consumer_id,
                        request_id: ack.request_id,
                        ..CommandAckResponse::default()
                    }),
                    ..kind(Type::AckResponse)
                }
            }
            Type::Unsubscribe => {
                let ask = ask.unsubscribe.unwrap();
                let Some(reader) = self.reader(connection, ask.consumer_id) else {
                    return Err(());
                };
                let (topic, name) = (reader.topic.clone(), reader.subscription.clone());
                if let Some(topic) = self.topics.get_mut(&topic) {
                    topic.holds.remove(&name);
                }
                success(ask.request_id)
            }
            Type::CloseConsumer => {
                let ask = ask.close_consumer.unwrap();
                self.readers
                    .retain(|r| (r.connection, r.id) != (connection, ask.consumer_id));
                success(ask.request_id)
            }
            Type::Producer => self.produce(connection, ask.producer.unwrap()),
            Type::Send => {
                let answer = self.send(connection, ask.send.unwrap(), rest);
                return answer.map(Some).ok_or(());
            }
            Type::CloseProducer => {
                let ask = ask.close_producer.unwrap();
                self.producers.remove(&(connection, ask.producer_id));
                success(ask.request_id)
            }
            other => panic!("the fake broker does not know {other:?}"),
        };
        Ok(Some(answer))
    }

    fn reader(&mut self, connection: u64, id: u64) -> Option<&mut Reader> {
        self.readers
            .iter_mut()
            .find(|r| (r.connection, r.id) == (connection, id))
    }
}

enum Out {
    Bytes(Bytes),
    Break,
}

fn kind(kind: Type) -> BaseCommand {
    BaseCommand {
        r#type: kind as i32,
        ..BaseCommand::default()
    }
}

fn success(request_id: u64) -> BaseCommand {
    BaseCommand {
        success: Some(CommandSuccess {
            request_id,
            ..CommandSuccess::default()
        }),
        ..kind(Type::Success)
    }
}

fn refused(request_id: u64, error: i32) -> BaseCommand {
    BaseCommand {
        error: Some(CommandError {
            request_id,
            error,
            message: "the server's own words".to_owned(),
        }),
        ..kind(Type::Error)
    }
}

fn request_id(ask: &BaseCommand) -> Option<u64> {
    None.or(ask.lookup_topic.as_ref().map(|c| c.request_id))
        .or(ask.partition_metadata.as_ref().map(|c| c.request_id))
        .or(ask.get_topics_of_namespace.as_ref().map(|c| c.request_id))
        .or(ask.subscribe.as_ref().map(|c| c.request_id))
        .or(ask.get_last_message_id.as_ref().map(|c| c.request_id))
        .or(ask.producer.as_ref().map(|c| c.request_id))
}

fn id((ledger_id, entry_id): At) -> MessageIdData {
    MessageIdData {
        ledger_id,
        entry_id,
        ..MessageIdData::default()
    }
}

/// `orders` as the broker names it.
pub(crate) fn full(name: &str) -> String {
    if name.contains("://") {
        name.to_owned()
    } else {
        format!("persistent://public/default/{name}")
    }
}

/// An entry with one message that is not batched, published at `publish_ms`.
pub(crate) fn single(value: &str, publish_ms: u64) -> Entry {
    Entry {
        metadata: MessageMetadata {
            producer_name: "test".to_owned(),
            publish_time: publish_ms,
            uncompressed_size: u32::try_from(value.len()).ok(),
            ..MessageMetadata::default()
        },
        payload: Bytes::copy_from_slice(value.as_bytes()),
    }
}

pub(crate) struct Fake {
    broker: Arc<Mutex<Broker>>,
    pub(crate) url: String,
}

impl Fake {
    pub(crate) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("pulsar://{}", listener.local_addr().unwrap());
        let broker = Arc::new(Mutex::new(Broker::default()));
        let (shared, address) = (Arc::clone(&broker), url.clone());
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                tokio::spawn(serve(stream, Arc::clone(&shared), address.clone()));
            }
        });
        Self { broker, url }
    }

    pub(crate) fn broker(&self) -> MutexGuard<'_, Broker> {
        self.broker.lock().unwrap()
    }

    /// Adds messages that are not batched to a topic, all published now.
    pub(crate) fn add(&self, topic: &str, values: &[&str]) {
        let mut broker = self.broker();
        for value in values {
            broker.topic(topic).push(single(value, now_ms()));
        }
        broker.pump();
    }

    /// The options that reach this broker, and `more`.
    pub(crate) fn options(&self, more: &[(&str, &str)]) -> BTreeMap<String, String> {
        [("serviceUrl", self.url.as_str()), ("tls", "false")]
            .iter()
            .chain(more)
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }
}

/// Lets connections to this computer through.
pub(crate) fn scope() -> EgressScope {
    let policy = EgressPolicy::new(
        PrivateAddresses::Allow,
        Vec::new(),
        ProviderEndpoints::default(),
    );
    Arc::new(policy).scope(Vec::<String>::new())
}

async fn serve(stream: TcpStream, broker: Arc<Mutex<Broker>>, address: String) {
    let connection = {
        let mut broker = broker.lock().unwrap();
        broker.connections += 1;
        broker.connections
    };
    let (mut from, mut to) = stream.into_split();
    let (out, mut waiting) = unbounded_channel();
    let writer = async move {
        while let Some(Out::Bytes(bytes)) = waiting.recv().await {
            if to.write_all(&bytes).await.is_err() {
                break;
            }
        }
    };
    let reader = async {
        let mut buffer = BytesMut::new();
        loop {
            while let Some(frame) = take(&mut buffer, MAX_MESSAGE).unwrap() {
                let mut broker = broker.lock().unwrap();
                match broker.answer(connection, &out, &address, frame) {
                    Ok(Some(answer)) => {
                        let _ = out.send(Out::Bytes(command(&answer)));
                    }
                    Ok(None) => {}
                    Err(()) => {
                        let _ = out.send(Out::Break);
                        return;
                    }
                }
                broker.pump();
            }
            match from.read_buf(&mut buffer).await {
                Ok(n) if n > 0 => {}
                _ => return,
            }
        }
    };
    tokio::select! {
        () = writer => {}
        () = reader => {}
    }
    broker.lock().unwrap().gone(connection);
}
