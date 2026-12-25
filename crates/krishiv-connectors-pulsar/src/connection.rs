// SPDX-License-Identifier: Apache-2.0
//! One connection to a broker, shared by its consumers and producers.
//!
//! One task writes and one reads. A command goes into a queue without waiting, so a caller that is dropped never
//! leaves half a frame on the wire. When either task ends, everything that waits on the connection gets
//! [`PulsarError::Closed`], and the client opens a new one.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _, ReadHalf, WriteHalf};
use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;
use tokio::time::timeout;

use crate::connect::{Login, Stream};
use crate::error::PulsarError;
use crate::frame::{self, Entry, Frame};
use crate::proto::base_command::Type;
use crate::proto::{
    AuthData, BaseCommand, CommandAuthResponse, CommandConnect, CommandPing, CommandPong,
    FeatureFlags, MessageIdData, ServerError,
};

/// The newest version of the protocol this client knows.
const PROTOCOL_VERSION: i32 = 21;
const CLIENT_VERSION: &str = concat!("krishiv-", env!("CARGO_PKG_VERSION"));
/// The largest message of a broker that names no limit.
const DEFAULT_MAX_MESSAGE: usize = 5 * 1024 * 1024;
/// The largest message this client takes, whatever the broker says.
const LARGEST_MAX_MESSAGE: usize = 256 * 1024 * 1024;
/// After this silence the client asks for a sign of life, and after another such silence it gives up.
const SILENCE: Duration = Duration::from_secs(30);

/// What a consumer gets.
#[derive(Debug)]
pub(crate) enum Delivery {
    /// An entry of the topic, not decoded yet.
    Entry { id: MessageIdData, rest: Bytes },
    /// The topic was terminated and everything was delivered.
    EndOfTopic,
    /// The broker closed the consumer, or the connection is gone.
    Closed,
}

/// What a producer gets.
#[derive(Debug)]
pub(crate) enum Receipt {
    /// The broker has the message.
    Stored(u64),
    /// The broker refused the message.
    Refused(PulsarError),
    /// The broker closed the producer, or the connection is gone.
    Closed,
}

#[derive(Default)]
struct State {
    pending: HashMap<u64, oneshot::Sender<Result<BaseCommand, PulsarError>>>,
    consumers: HashMap<u64, mpsc::Sender<Delivery>>,
    producers: HashMap<u64, mpsc::UnboundedSender<Receipt>>,
    closed: bool,
}

struct Shared {
    state: Mutex<State>,
    out: mpsc::UnboundedSender<(Bytes, Bytes)>,
    login: Login,
    max_message: AtomicUsize,
}

/// An open connection. Its tasks end when it is dropped.
pub(crate) struct Connection {
    shared: Arc<Shared>,
    tasks: [AbortHandle; 2],
    ids: AtomicU64,
    timeout: Duration,
}

impl Drop for Connection {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

/// Forgets a request whose caller went away.
struct Waiting<'a>(&'a Shared, u64);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.state().pending.remove(&self.1);
    }
}

impl Connection {
    /// Says hello on `stream` and logs in. `proxy_to` is the broker a proxy forwards to.
    pub(crate) async fn start(
        stream: Box<dyn Stream>,
        login: &Login,
        proxy_to: Option<String>,
        limit: Duration,
    ) -> Result<Self, PulsarError> {
        let (reader, writer) = tokio::io::split(stream);
        let (out, queue) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            state: Mutex::default(),
            out,
            login: login.clone(),
            max_message: AtomicUsize::new(DEFAULT_MAX_MESSAGE),
        });
        let (method, data) = shared.credentials();
        let connect = CommandConnect {
            client_version: CLIENT_VERSION.to_owned(),
            auth_method_name: Some(method.to_owned()),
            auth_data: data,
            protocol_version: Some(PROTOCOL_VERSION),
            proxy_to_broker_url: proxy_to,
            feature_flags: Some(FeatureFlags {
                supports_auth_refresh: Some(true),
                ..FeatureFlags::default()
            }),
            ..CommandConnect::default()
        };
        let (hello, answer) = oneshot::channel();
        let read = tokio::spawn(read(Arc::clone(&shared), reader, hello));
        let write = tokio::spawn(write(Arc::clone(&shared), writer, queue));
        let connection = Self {
            shared,
            tasks: [read.abort_handle(), write.abort_handle()],
            ids: AtomicU64::new(0),
            timeout: limit,
        };
        connection.send(&BaseCommand {
            r#type: Type::Connect as i32,
            connect: Some(connect),
            ..BaseCommand::default()
        })?;
        timeout(limit, answer)
            .await
            .map_err(|_| PulsarError::Timeout)?
            .unwrap_or(Err(PulsarError::Closed))?;
        Ok(connection)
    }

    /// A number no other request, consumer or producer of this connection has.
    pub(crate) fn next_id(&self) -> u64 {
        self.ids.fetch_add(1, Ordering::Relaxed)
    }

    /// The largest message the broker takes.
    pub(crate) fn max_message(&self) -> usize {
        self.shared.max_message.load(Ordering::Relaxed)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.shared.state().closed
    }

    /// Queues `command`.
    pub(crate) fn send(&self, command: &BaseCommand) -> Result<(), PulsarError> {
        self.shared.send(frame::command(command), Bytes::new())
    }

    /// Queues `command` with a message.
    pub(crate) fn send_message(
        &self,
        command: &BaseCommand,
        entry: Entry,
    ) -> Result<(), PulsarError> {
        self.shared
            .send(frame::message_head(command, &entry), entry.payload)
    }

    /// Sends the command that `build` makes for a request id, and waits for its answer.
    pub(crate) async fn request(
        &self,
        build: impl FnOnce(u64) -> BaseCommand,
    ) -> Result<BaseCommand, PulsarError> {
        let id = self.next_id();
        let (sender, answer) = oneshot::channel();
        {
            let mut state = self.shared.state();
            if state.closed {
                return Err(PulsarError::Closed);
            }
            state.pending.insert(id, sender);
        }
        let _waiting = Waiting(&self.shared, id);
        self.send(&build(id))?;
        timeout(self.timeout, answer)
            .await
            .map_err(|_| PulsarError::Timeout)?
            .unwrap_or(Err(PulsarError::Closed))
    }

    /// The deliveries of the consumer `id`, of which at most `room` wait. A broker that sends more broke the protocol.
    pub(crate) fn add_consumer(&self, id: u64, room: usize) -> mpsc::Receiver<Delivery> {
        let (sender, receiver) = mpsc::channel(room);
        let mut state = self.shared.state();
        // Without a sender the receiver ends at once, which reads as closed.
        if !state.closed {
            state.consumers.insert(id, sender);
        }
        receiver
    }

    pub(crate) fn remove_consumer(&self, id: u64) {
        self.shared.state().consumers.remove(&id);
    }

    /// The receipts of the producer `id`.
    pub(crate) fn add_producer(&self, id: u64) -> mpsc::UnboundedReceiver<Receipt> {
        let (sender, receiver) = mpsc::unbounded_channel();
        let mut state = self.shared.state();
        if !state.closed {
            state.producers.insert(id, sender);
        }
        receiver
    }

    pub(crate) fn remove_producer(&self, id: u64) {
        self.shared.state().producers.remove(&id);
    }
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn send(&self, head: Bytes, payload: Bytes) -> Result<(), PulsarError> {
        if self.state().closed {
            return Err(PulsarError::Closed);
        }
        self.out
            .send((head, payload))
            .map_err(|_| PulsarError::Closed)
    }

    /// The name of the login's method and its data.
    fn credentials(&self) -> (&'static str, Option<Bytes>) {
        match &self.login {
            Login::Nobody => ("none", None),
            Login::Token(token) => {
                let token = Bytes::copy_from_slice(token.expose_secret().as_bytes());
                ("token", Some(token))
            }
            Login::Certificate => ("tls", None),
        }
    }

    /// Tells everybody that the connection is gone. The senders are dropped, which ends the receivers.
    fn close(&self) {
        let mut state = self.state();
        state.closed = true;
        state.pending.clear();
        state.consumers.clear();
        state.producers.clear();
    }

    /// Acts on one frame. An error ends the connection.
    fn receive(&self, Frame { command, rest }: Frame) -> Result<(), PulsarError> {
        const EMPTY: PulsarError = PulsarError::Protocol("a command has no content");
        let kind = Type::try_from(command.r#type).ok();
        match kind {
            Some(Type::Ping) => {
                let pong = BaseCommand {
                    r#type: Type::Pong as i32,
                    pong: Some(CommandPong {}),
                    ..BaseCommand::default()
                };
                return self.send(frame::command(&pong), Bytes::new());
            }
            Some(Type::Message) => {
                let message = command.message.ok_or(EMPTY)?;
                let delivery = Delivery::Entry {
                    id: message.message_id,
                    rest,
                };
                return self.deliver(message.consumer_id, delivery);
            }
            Some(Type::ReachedEndOfTopic) => {
                let id = command.reached_end_of_topic.ok_or(EMPTY)?.consumer_id;
                return self.deliver(id, Delivery::EndOfTopic);
            }
            Some(Type::CloseConsumer) => {
                let id = command.close_consumer.ok_or(EMPTY)?.consumer_id;
                self.state().consumers.remove(&id);
            }
            Some(Type::CloseProducer) => {
                let id = command.close_producer.ok_or(EMPTY)?.producer_id;
                self.state().producers.remove(&id);
            }
            Some(Type::SendReceipt) => {
                let receipt = command.send_receipt.ok_or(EMPTY)?;
                self.receipt(receipt.producer_id, Receipt::Stored(receipt.sequence_id));
            }
            Some(Type::SendError) => {
                let refused = command.send_error.ok_or(EMPTY)?;
                let error = PulsarError::service(refused.error, refused.message);
                self.receipt(refused.producer_id, Receipt::Refused(error));
            }
            Some(Type::AuthChallenge) => {
                let (method, data) = self.credentials();
                let answer = BaseCommand {
                    r#type: Type::AuthResponse as i32,
                    auth_response: Some(CommandAuthResponse {
                        client_version: Some(CLIENT_VERSION.to_owned()),
                        response: Some(AuthData {
                            auth_method_name: Some(method.to_owned()),
                            auth_data: data,
                        }),
                        protocol_version: Some(PROTOCOL_VERSION),
                    }),
                    ..BaseCommand::default()
                };
                return self.send(frame::command(&answer), Bytes::new());
            }
            // The topic moved to another cluster. Closing makes the client look the topic up again.
            Some(Type::TopicMigrated) => return Err(PulsarError::Closed),
            _ => {
                if let Some((id, answer)) = answer_of(command)
                    && let Some(waiting) = self.state().pending.remove(&id)
                {
                    let _ = waiting.send(answer);
                }
            }
        }
        Ok(())
    }

    fn deliver(&self, consumer: u64, delivery: Delivery) -> Result<(), PulsarError> {
        match self.state().consumers.get(&consumer) {
            Some(sender) => match sender.try_send(delivery) {
                Err(mpsc::error::TrySendError::Full(_)) => Err(PulsarError::Protocol(
                    "a consumer got more messages than it asked for",
                )),
                _ => Ok(()),
            },
            // It was closed a moment ago.
            None => Ok(()),
        }
    }

    fn receipt(&self, producer: u64, receipt: Receipt) {
        if let Some(sender) = self.state().producers.get(&producer) {
            let _ = sender.send(receipt);
        }
    }
}

/// The request that `command` answers, and the answer; none for a command that answers nothing yet.
fn answer_of(command: BaseCommand) -> Option<(u64, Result<BaseCommand, PulsarError>)> {
    let (id, error) = match Type::try_from(command.r#type).ok()? {
        Type::Success => (command.success.as_ref()?.request_id, None),
        Type::Error => {
            let e = command.error.as_ref()?;
            (e.request_id, Some((e.error, e.message.clone())))
        }
        Type::ProducerSuccess => {
            let success = command.producer_success.as_ref()?;
            // The broker says so when it queued the producer. Another answer follows when it is ready.
            if !success.producer_ready() {
                return None;
            }
            (success.request_id, None)
        }
        Type::PartitionedMetadataResponse => {
            let r = command.partition_metadata_response.as_ref()?;
            (r.request_id, failure(r.error, r.message.as_ref()))
        }
        Type::LookupResponse => {
            let r = command.lookup_topic_response.as_ref()?;
            (r.request_id, failure(r.error, r.message.as_ref()))
        }
        Type::AckResponse => {
            let r = command.ack_response.as_ref()?;
            (r.request_id?, failure(r.error, r.message.as_ref()))
        }
        Type::GetLastMessageIdResponse => (
            command.get_last_message_id_response.as_ref()?.request_id,
            None,
        ),
        Type::GetTopicsOfNamespaceResponse => (
            command
                .get_topics_of_namespace_response
                .as_ref()?
                .request_id,
            None,
        ),
        _ => return None,
    };
    Some(match error {
        Some((code, message)) => (id, Err(PulsarError::service(code, message))),
        None => (id, Ok(command)),
    })
}

fn failure(code: Option<i32>, message: Option<&String>) -> Option<(i32, String)> {
    code.map(|code| (code, message.cloned().unwrap_or_default()))
}

async fn write(
    shared: Arc<Shared>,
    mut stream: WriteHalf<Box<dyn Stream>>,
    mut queue: mpsc::UnboundedReceiver<(Bytes, Bytes)>,
) {
    while let Some((head, payload)) = queue.recv().await {
        let written = async {
            stream.write_all(&head).await?;
            stream.write_all(&payload).await?;
            // More to write means that the flush can wait.
            if queue.is_empty() {
                stream.flush().await?;
            }
            Ok::<_, std::io::Error>(())
        };
        if let Err(e) = written.await {
            tracing::debug!(error = %e, "a write to a Pulsar broker failed");
            break;
        }
    }
    shared.close();
}

async fn read(
    shared: Arc<Shared>,
    mut stream: ReadHalf<Box<dyn Stream>>,
    hello: oneshot::Sender<Result<(), PulsarError>>,
) {
    let mut hello = Some(hello);
    let error = match read_frames(&shared, &mut stream, &mut hello).await {
        Ok(()) => PulsarError::Closed,
        Err(e) => e,
    };
    tracing::debug!(%error, detail = error.log_detail(), "a connection to a Pulsar broker ended");
    shared.close();
    if let Some(hello) = hello {
        let _ = hello.send(Err(error));
    }
}

async fn read_frames(
    shared: &Shared,
    stream: &mut ReadHalf<Box<dyn Stream>>,
    hello: &mut Option<oneshot::Sender<Result<(), PulsarError>>>,
) -> Result<(), PulsarError> {
    let mut buffer = BytesMut::with_capacity(64 * 1024);
    let mut asked = false;
    loop {
        while let Some(frame) =
            frame::take(&mut buffer, shared.max_message.load(Ordering::Relaxed))?
        {
            let Some(waiting) = hello.take() else {
                shared.receive(frame)?;
                continue;
            };
            match Type::try_from(frame.command.r#type) {
                Ok(Type::Connected) => {
                    let limit = frame.command.connected.and_then(|c| c.max_message_size);
                    if let Some(limit) = limit
                        .and_then(|limit| usize::try_from(limit).ok())
                        .filter(|limit| *limit > 0)
                    {
                        let limit = limit.min(LARGEST_MAX_MESSAGE);
                        shared.max_message.store(limit, Ordering::Relaxed);
                    }
                    let _ = waiting.send(Ok(()));
                }
                Ok(Type::Error) => {
                    let e = frame.command.error.unwrap_or_default();
                    // Some brokers give a refused login another code while they load.
                    *hello = Some(waiting);
                    return Err(PulsarError::service(e.error, e.message));
                }
                Ok(Type::AuthChallenge) => {
                    *hello = Some(waiting);
                    shared.receive(frame)?;
                }
                _ => {
                    *hello = Some(waiting);
                    return Err(PulsarError::service(
                        ServerError::UnknownError as i32,
                        "the broker did not say hello",
                    ));
                }
            }
        }
        match timeout(SILENCE, stream.read_buf(&mut buffer)).await {
            Ok(Ok(0)) => return Ok(()),
            Ok(Ok(_)) => asked = false,
            Ok(Err(e)) => return Err(PulsarError::transport(&e)),
            Err(_) if asked => return Err(PulsarError::Timeout),
            Err(_) => {
                asked = true;
                let ping = BaseCommand {
                    r#type: Type::Ping as i32,
                    ping: Some(CommandPing {}),
                    ..BaseCommand::default()
                };
                shared.send(frame::command(&ping), Bytes::new())?;
            }
        }
    }
}
