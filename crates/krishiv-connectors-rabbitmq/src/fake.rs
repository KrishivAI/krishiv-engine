// SPDX-License-Identifier: Apache-2.0
//! A `RabbitMQ` server in memory, for the tests: queues over AMQP and streams over the stream
//! protocol, each on its own port, with faults at a chosen request. It uses the crate's own codecs;
//! `amqp/tests.rs`, `stream/tests.rs` and `stream/chunk/tests.rs` compare their bytes with the
//! protocols.

use std::collections::{BTreeMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use bytes::{BufMut as _, Bytes, BytesMut};
use krishiv_store::egress::{EgressPolicy, EgressScope, PrivateAddresses, ProviderEndpoints};
use tokio::io::AsyncReadExt as _;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

use crate::amqp::{self, FRAME_OVERHEAD, GREETING, Header, Method, Properties, Reply};
use crate::broker::halves;
use crate::error::{reply, response};
use crate::stream::{self, Answer, Begin, Request};

/// The largest AMQP frame: small, so that the tests see bodies in several frames.
const FRAME: u32 = 4_096;
/// The login that the server takes, as `PLAIN` sends it.
const LOGIN: &[u8] = b"\0guest\0secret";
/// How often a connection looks for something to send.
const TICK: Duration = Duration::from_millis(2);

/// A request that a fault can hit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Login,
    Consume,
    Publish,
    Ack,
    Metadata,
    Partitions,
    Subscribe,
    Stats,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Fault {
    /// The connection ends and the request has no effect.
    Lost,
    /// The server refuses with this code. For a publish, 0 is a nack.
    Code(u16),
}

/// A message in a queue, or one that was published.
#[derive(Debug, Clone, Default, PartialEq)]
pub(crate) struct Message {
    pub(crate) exchange: String,
    pub(crate) routing_key: String,
    pub(crate) properties: Properties,
    pub(crate) body: Bytes,
    pub(crate) redelivered: bool,
}

#[derive(Debug, Clone)]
struct Stored {
    first: u64,
    next: u64,
    time: i64,
    /// None for a tracking chunk, which is never delivered.
    bytes: Option<Bytes>,
}

#[derive(Debug, Default)]
struct Log {
    chunks: Vec<Stored>,
    next: u64,
}

#[derive(Default)]
pub(crate) struct State {
    pub(crate) queues: BTreeMap<String, VecDeque<Message>>,
    /// The queue behind each named exchange.
    pub(crate) exchanges: BTreeMap<String, String>,
    /// Every message that reached a queue, in order.
    pub(crate) published: Vec<Message>,
    streams: BTreeMap<String, Log>,
    super_streams: BTreeMap<String, Vec<String>>,
    /// The address that the server gives for the leader of a stream; its own when None.
    pub(crate) leader: Option<(String, u32)>,
    pub(crate) connections: u64,
    pub(crate) unacknowledged: usize,
    faults: VecDeque<(Kind, Fault)>,
    /// Goes up when every connection has to end.
    cuts: u64,
    /// What happens once requests are answered, in this order: each waits for one request of its kind.
    after: VecDeque<(Kind, Then)>,
    /// Run before the next request of their kind is answered.
    before: VecDeque<(Kind, Then)>,
}

type Then = Box<dyn FnOnce(&mut State) + Send>;

impl State {
    /// Drops the first chunks of `stream`.
    pub(crate) fn trim(&mut self, stream: &str, chunks: usize) {
        if let Some(log) = self.streams.get_mut(stream) {
            log.chunks.drain(..chunks);
        }
    }

    fn fault_at(&mut self, kind: Kind) -> Option<Fault> {
        let at = self.faults.iter().position(|(of, _)| *of == kind)?;
        self.faults.remove(at).map(|(_, fault)| fault)
    }
}

type Shared = Arc<Mutex<State>>;

fn lock(state: &Shared) -> MutexGuard<'_, State> {
    state.lock().expect("no test panics with the state")
}

pub(crate) struct Fake {
    amqp: SocketAddr,
    stream: SocketAddr,
    state: Shared,
    task: JoinHandle<()>,
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.task.abort();
        self.cut();
    }
}

/// A scope that lets a connection go to this machine.
pub(crate) fn scope() -> EgressScope {
    let policy = EgressPolicy::new(
        PrivateAddresses::Allow,
        Vec::new(),
        ProviderEndpoints::default(),
    );
    Arc::new(policy).scope(Vec::<String>::new())
}

fn map(first: [(&str, String); 4], more: &[(&str, &str)]) -> BTreeMap<String, String> {
    let more = more.iter().map(|(key, value)| (*key, (*value).to_owned()));
    first
        .into_iter()
        .chain(more)
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
}

impl Fake {
    pub(crate) async fn start() -> Self {
        let amqp = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let stream = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let state = Shared::default();
        let addresses = (
            amqp.local_addr().expect("bound"),
            stream.local_addr().expect("bound"),
        );
        let shared = Arc::clone(&state);
        let task = tokio::spawn(async move {
            loop {
                let (socket, queues) = tokio::select! {
                    socket = amqp.accept() => (socket, true),
                    socket = stream.accept() => (socket, false),
                };
                let Ok((socket, _)) = socket else { continue };
                let state = Arc::clone(&shared);
                lock(&state).connections += 1;
                if queues {
                    tokio::spawn(serve_amqp(socket, state));
                } else {
                    tokio::spawn(serve_stream(socket, state, addresses.1));
                }
            }
        });
        Self {
            amqp: addresses.0,
            stream: addresses.1,
            state,
            task,
        }
    }

    /// The options of a connection over AMQP.
    pub(crate) fn options(&self, more: &[(&str, &str)]) -> BTreeMap<String, String> {
        let login = [
            ("url", format!("amqp://{}", self.amqp)),
            ("username", "guest".to_owned()),
            ("password", "secret".to_owned()),
            ("tls", "false".to_owned()),
        ];
        map(login, more)
    }

    /// The options of a connection over the stream protocol.
    pub(crate) fn stream_options(&self, more: &[(&str, &str)]) -> BTreeMap<String, String> {
        let login = [
            ("url", format!("rabbitmq-stream://{}", self.stream)),
            ("username", "guest".to_owned()),
            ("password", "secret".to_owned()),
            ("tls", "false".to_owned()),
        ];
        map(login, more)
    }

    pub(crate) fn state(&self) -> MutexGuard<'_, State> {
        lock(&self.state)
    }

    /// The next request of this kind has the fault.
    pub(crate) fn fault(&self, kind: Kind, fault: Fault) {
        self.state().faults.push_back((kind, fault));
    }

    /// Whether every fault has happened.
    pub(crate) fn faultless(&self) -> bool {
        self.state().faults.is_empty()
    }

    /// Ends every connection.
    pub(crate) fn cut(&self) {
        self.state().cuts += 1;
    }

    pub(crate) async fn until(&self, what: &str, done: impl Fn(&Self) -> bool) {
        for _ in 0..1000 {
            if done(self) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("not in time: {what}");
    }

    pub(crate) fn queue(&self, name: &str) {
        self.state().queues.entry(name.to_owned()).or_default();
    }

    /// Puts a message with this body in the queue.
    pub(crate) fn offer(&self, queue: &str, body: &str) {
        let message = Message {
            routing_key: queue.to_owned(),
            body: Bytes::copy_from_slice(body.as_bytes()),
            ..Message::default()
        };
        self.offer_message(queue, message);
    }

    pub(crate) fn offer_message(&self, queue: &str, message: Message) {
        self.state()
            .queues
            .entry(queue.to_owned())
            .or_default()
            .push_back(message);
    }

    /// Messages that wait in the queue or are with a consumer.
    pub(crate) fn left(&self) -> usize {
        let state = self.state();
        state.queues.values().map(VecDeque::len).sum::<usize>() + state.unacknowledged
    }

    pub(crate) fn stream(&self, name: &str) {
        self.state().streams.entry(name.to_owned()).or_default();
    }

    pub(crate) fn delete(&self, name: &str) {
        self.state().streams.remove(name);
    }

    pub(crate) fn super_stream(&self, name: &str, partitions: &[&str]) {
        for partition in partitions {
            self.stream(partition);
        }
        let partitions = partitions.iter().map(|&name| name.to_owned()).collect();
        self.state()
            .super_streams
            .insert(name.to_owned(), partitions);
    }

    /// Adds a chunk with these messages, stored at `time`.
    pub(crate) fn append(&self, stream: &str, time: i64, messages: &[Bytes]) {
        append(&mut self.state(), stream, time, messages);
    }

    /// Runs `then` once the next request of this kind is answered, after everything that was set up before.
    pub(crate) fn after(&self, kind: Kind, then: impl FnOnce(&mut State) + Send + 'static) {
        self.state().after.push_back((kind, Box::new(then)));
    }

    /// Runs `then` before the next request of this kind is answered: what was sent before it is already out.
    pub(crate) fn before(&self, kind: Kind, then: impl FnOnce(&mut State) + Send + 'static) {
        self.state().before.push_back((kind, Box::new(then)));
    }

    /// Once the next request of this kind is answered, the stream is another one with these messages.
    pub(crate) fn swap_after(&self, kind: Kind, stream: &str, time: i64, messages: Vec<Bytes>) {
        let stream = stream.to_owned();
        self.after(kind, move |state| {
            state.streams.remove(&stream);
            append(state, &stream, time, &messages);
        });
    }

    /// Adds a tracking chunk, which uses up an offset.
    pub(crate) fn track(&self, stream: &str, time: i64) {
        let mut state = self.state();
        let log = state.streams.entry(stream.to_owned()).or_default();
        let first = log.next;
        log.next += 1;
        log.chunks.push(Stored {
            first,
            next: log.next,
            time,
            bytes: None,
        });
    }

    /// Drops the first chunks, as retention does.
    pub(crate) fn trim(&self, stream: &str, chunks: usize) {
        self.state().trim(stream, chunks);
    }
}

fn append(state: &mut State, stream: &str, time: i64, messages: &[Bytes]) {
    let log = state.streams.entry(stream.to_owned()).or_default();
    let first = log.next;
    log.next += messages.len() as u64;
    let bytes = Some(chunk(first, time, messages));
    log.chunks.push(Stored {
        first,
        next: log.next,
        time,
        bytes,
    });
}

/// A message of a stream as AMQP 1.0 with only a body.
pub(crate) fn record(body: &str) -> Bytes {
    let mut out = BytesMut::new();
    out.put_slice(&[0x00, 0x53, 0x75, 0xb0]);
    out.put_u32(u32::try_from(body.len()).expect("short"));
    out.put_slice(body.as_bytes());
    out.freeze()
}

/// A chunk of single messages.
pub(crate) fn chunk(first: u64, time: i64, messages: &[Bytes]) -> Bytes {
    let mut data = BytesMut::new();
    for message in messages {
        data.put_u32(u32::try_from(message.len()).expect("short"));
        data.put_slice(message);
    }
    raw_chunk(0, first, time, (messages.len(), messages.len()), &data)
}

/// A chunk with this type, `(entries, records)` and data.
pub(crate) fn raw_chunk(
    kind: u8,
    first: u64,
    time: i64,
    count: (usize, usize),
    data: &[u8],
) -> Bytes {
    let mut crc = flate2::Crc::new();
    crc.update(data);
    let mut out = BytesMut::new();
    out.put_slice(&[0x51, kind]);
    out.put_u16(u16::try_from(count.0).expect("few"));
    out.put_u32(u32::try_from(count.1).expect("few"));
    out.put_i64(time);
    out.put_u64(1);
    out.put_u64(first);
    out.put_u32(crc.sum());
    out.put_u32(u32::try_from(data.len()).expect("short"));
    out.put_u32(0);
    out.put_u32(0);
    out.put_slice(data);
    out.freeze()
}

/// What a connection does after a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum After {
    Go,
    /// Sends what is ready and ends.
    Finish,
    /// Ends at once.
    Drop,
}

struct AmqpSession {
    state: Shared,
    out: Vec<amqp::Frame>,
    /// Bytes of a body in one frame.
    piece: usize,
    prefetch: usize,
    queue: Option<(String, String)>,
    delivered: u64,
    unacknowledged: BTreeMap<u64, (String, Message)>,
    /// The publish that waits for its header and body.
    publish: Option<(Message, bool, Option<u64>)>,
    published: u64,
    /// Confirms that wait for the next tick. They go out last first.
    confirms: Vec<Method>,
}

impl AmqpSession {
    fn method(&mut self, method: Method) {
        self.out.push(amqp::Frame::Method(1, method));
    }

    fn content(&mut self, properties: Properties, body: &Bytes) {
        self.out.push(amqp::Frame::Header(
            1,
            Header {
                size: body.len() as u64,
                properties,
            },
        ));
        for piece in body.chunks(self.piece) {
            self.out.push(amqp::Frame::Body(1, body.slice_ref(piece)));
        }
    }

    fn refuse(&mut self, code: u16) -> After {
        // The text has to stay out of every error.
        self.method(Method::ChannelClose(Reply {
            code,
            text: "server text".to_owned(),
        }));
        After::Go
    }

    fn handle(&mut self, frame: amqp::Frame) -> After {
        match frame {
            amqp::Frame::Method(_, method) => self.on_method(method),
            amqp::Frame::Header(_, header) => {
                let Some((message, _, size)) = &mut self.publish else {
                    return After::Drop;
                };
                message.properties = header.properties;
                *size = Some(header.size);
                self.publish_when_whole()
            }
            amqp::Frame::Body(_, bytes) => {
                let Some((message, ..)) = &mut self.publish else {
                    return After::Drop;
                };
                message.body = [&message.body[..], &bytes[..]].concat().into();
                self.publish_when_whole()
            }
            amqp::Frame::Heartbeat => After::Go,
        }
    }

    fn on_method(&mut self, method: Method) -> After {
        match method {
            Method::StartOk {
                mechanism,
                response,
                ..
            } => {
                let fault = lock(&self.state).fault_at(Kind::Login);
                let code = match fault {
                    Some(Fault::Code(code)) => code,
                    Some(_) => return After::Drop,
                    None if mechanism == "PLAIN" && response == LOGIN => {
                        let tune = Method::Tune {
                            channels: 2_047,
                            frame: FRAME,
                            heartbeat: 60,
                        };
                        self.out.push(amqp::Frame::Method(0, tune));
                        return After::Go;
                    }
                    None => reply::ACCESS_REFUSED,
                };
                let close = Method::Close(Reply {
                    code,
                    text: "server text".to_owned(),
                });
                self.out.push(amqp::Frame::Method(0, close));
            }
            Method::TuneOk { frame, .. } => self.piece = frame as usize - FRAME_OVERHEAD,
            Method::Open { .. } => self.out.push(amqp::Frame::Method(0, Method::OpenOk)),
            Method::Close(_) => {
                self.out.push(amqp::Frame::Method(0, Method::CloseOk));
                return After::Finish;
            }
            Method::CloseOk => return After::Drop,
            Method::ChannelOpen => self.method(Method::ChannelOpenOk),
            Method::ChannelClose(_) => self.method(Method::ChannelCloseOk),
            Method::Qos { prefetch } => {
                self.prefetch = usize::from(prefetch);
                self.method(Method::QosOk);
            }
            Method::ConfirmSelect => self.method(Method::ConfirmSelectOk),
            Method::Consume { queue, tag } => {
                let (fault, known) = {
                    let mut state = lock(&self.state);
                    (
                        state.fault_at(Kind::Consume),
                        state.queues.contains_key(&queue),
                    )
                };
                match fault {
                    Some(Fault::Code(code)) => return self.refuse(code),
                    Some(_) => return After::Drop,
                    None if !known => return self.refuse(reply::NOT_FOUND),
                    None => {}
                }
                self.queue = Some((queue, tag.clone()));
                self.method(Method::ConsumeOk { tag });
            }
            Method::Publish {
                exchange,
                routing_key,
                mandatory,
            } => {
                let message = Message {
                    exchange,
                    routing_key,
                    ..Message::default()
                };
                self.publish = Some((message, mandatory, None));
            }
            Method::Ack { delivery, multiple } => return self.acknowledge(delivery, multiple),
            _ => {}
        }
        After::Go
    }

    fn acknowledge(&mut self, delivery: u64, multiple: bool) -> After {
        let fault = lock(&self.state).fault_at(Kind::Ack);
        match fault {
            Some(Fault::Code(code)) => return self.refuse(code),
            Some(Fault::Lost) => return After::Drop,
            _ => {}
        }
        if !self.unacknowledged.contains_key(&delivery) {
            return self.refuse(reply::PRECONDITION_FAILED);
        }
        let before = self.unacknowledged.len();
        self.unacknowledged.retain(|at, _| {
            if multiple {
                *at > delivery
            } else {
                *at != delivery
            }
        });
        lock(&self.state).unacknowledged -= before - self.unacknowledged.len();
        if fault.is_some() {
            After::Drop
        } else {
            After::Go
        }
    }

    fn publish_when_whole(&mut self) -> After {
        let Some((message, _, Some(size))) = &self.publish else {
            return After::Go;
        };
        if (message.body.len() as u64) < *size {
            return After::Go;
        }
        let Some((message, mandatory, _)) = self.publish.take() else {
            return After::Go;
        };
        self.published += 1;
        let delivery = self.published;
        let fault = lock(&self.state).fault_at(Kind::Publish);
        match fault {
            Some(Fault::Lost) => return After::Drop,
            Some(Fault::Code(0)) => {
                self.confirms.push(Method::Nack {
                    delivery,
                    multiple: false,
                });
                return After::Go;
            }
            Some(Fault::Code(code)) => return self.refuse(code),
            _ => {}
        }
        let queue = {
            let mut state = lock(&self.state);
            let queue = if message.exchange.is_empty() {
                Some(message.routing_key.clone())
            } else {
                state.exchanges.get(&message.exchange).cloned()
            };
            let Some(queue) = queue else {
                drop(state);
                return self.refuse(reply::NOT_FOUND);
            };
            match state.queues.get_mut(&queue) {
                Some(messages) => {
                    messages.push_back(message.clone());
                    state.published.push(message.clone());
                    true
                }
                None => false,
            }
        };
        if !queue && mandatory {
            self.method(Method::Return(Reply {
                code: reply::NO_ROUTE,
                text: "server text".to_owned(),
            }));
            self.content(message.properties, &message.body);
        }
        self.confirms.push(Method::Ack {
            delivery,
            multiple: false,
        });
        if fault.is_some() {
            After::Drop
        } else {
            After::Go
        }
    }

    /// Confirms, and sends messages while the consumer has room.
    fn tick(&mut self) {
        while let Some(confirm) = self.confirms.pop() {
            self.method(confirm);
        }
        let Some((queue, _)) = self.queue.clone() else {
            return;
        };
        while self.prefetch == 0 || self.unacknowledged.len() < self.prefetch {
            let message = {
                let mut state = lock(&self.state);
                let Some(message) = state.queues.get_mut(&queue).and_then(VecDeque::pop_front)
                else {
                    return;
                };
                state.unacknowledged += 1;
                message
            };
            self.delivered += 1;
            self.method(Method::Deliver {
                delivery: self.delivered,
                redelivered: message.redelivered,
                exchange: message.exchange.clone(),
                routing_key: message.routing_key.clone(),
            });
            self.content(message.properties.clone(), &message.body);
            self.unacknowledged
                .insert(self.delivered, (queue.clone(), message));
        }
    }
}

impl Drop for AmqpSession {
    /// The messages without an acknowledgement go back to the front of their queue.
    fn drop(&mut self) {
        let mut state = lock(&self.state);
        for (_, (queue, mut message)) in std::mem::take(&mut self.unacknowledged).into_iter().rev()
        {
            message.redelivered = true;
            state.unacknowledged -= 1;
            state.queues.entry(queue).or_default().push_front(message);
        }
    }
}

async fn serve_amqp(mut socket: TcpStream, state: Shared) {
    let mut greeting = [0; 8];
    if socket.read_exact(&mut greeting).await.is_err() || &greeting != GREETING {
        return;
    }
    let cuts = lock(&state).cuts;
    let (mut reader, mut writer) = halves::<amqp::Frame>(Box::new(socket));
    let mut session = AmqpSession {
        state: Arc::clone(&state),
        out: vec![amqp::Frame::Method(
            0,
            Method::Start {
                mechanisms: "PLAIN EXTERNAL".to_owned(),
            },
        )],
        piece: 1,
        prefetch: 0,
        queue: None,
        delivered: 0,
        unacknowledged: BTreeMap::new(),
        publish: None,
        published: 0,
        confirms: Vec::new(),
    };
    let mut after = After::Go;
    loop {
        for frame in std::mem::take(&mut session.out) {
            writer.put(&frame).expect("a frame that fits");
        }
        if writer.flush().await.is_err() || after == After::Finish {
            return;
        }
        after = tokio::select! {
            frame = reader.read() => match frame {
                Ok(frame) => session.handle(frame),
                Err(_) => return,
            },
            () = tokio::time::sleep(TICK) => {
                session.tick();
                After::Go
            }
        };
        if after == After::Drop || lock(&state).cuts != cuts {
            return;
        }
    }
}

struct Subscribed {
    stream: String,
    /// The offset from which the next chunk starts.
    next: u64,
    credit: u16,
}

struct StreamSession {
    state: Shared,
    address: SocketAddr,
    out: Vec<stream::Frame>,
    subscriptions: BTreeMap<u8, Subscribed>,
}

impl StreamSession {
    fn handle(&mut self, frame: stream::Frame) -> After {
        match frame {
            stream::Frame::Request(number, request) => self.on_request(number, request),
            stream::Frame::Credit {
                subscription,
                credit,
            } => {
                match self.subscriptions.get_mut(&subscription) {
                    Some(subscribed) => subscribed.credit += credit,
                    None => self.out.push(stream::Frame::CreditRefused { code: 4 }),
                }
                After::Go
            }
            _ => After::Go,
        }
    }

    fn on_request(&mut self, number: u32, request: Request) -> After {
        let kind = match &request {
            Request::SaslAuthenticate { .. } => Some(Kind::Login),
            Request::Metadata { .. } => Some(Kind::Metadata),
            Request::Partitions { .. } => Some(Kind::Partitions),
            Request::Subscribe { .. } => Some(Kind::Subscribe),
            Request::Stats { .. } => Some(Kind::Stats),
            _ => None,
        };
        let key = request.key();
        let fault = kind.and_then(|kind| lock(&self.state).fault_at(kind));
        if let Some(fault) = fault {
            let Fault::Code(code) = fault else {
                return After::Drop;
            };
            let answer = if kind == Some(Kind::Metadata) {
                Answer::Leader(None)
            } else {
                Answer::Nothing
            };
            self.out
                .push(stream::Frame::Answer(number, key, code, answer));
            return After::Go;
        }
        let login = matches!(request, Request::SaslAuthenticate { .. });
        let close = matches!(request, Request::Close { .. });
        let mut state = lock(&self.state);
        if state
            .before
            .front()
            .is_some_and(|(of, _)| Some(*of) == kind)
            && let Some((_, then)) = state.before.pop_front()
        {
            then(&mut state);
        }
        drop(state);
        let (code, answer) = self.answer(request);
        let mut state = lock(&self.state);
        if state.after.front().is_some_and(|(of, _)| Some(*of) == kind)
            && let Some((_, then)) = state.after.pop_front()
        {
            then(&mut state);
        }
        drop(state);
        self.out
            .push(stream::Frame::Answer(number, key, code, answer));
        if login && code == response::OK {
            self.out.push(stream::Frame::Tune {
                frame: 1 << 20,
                heartbeat: 60,
            });
        }
        if close { After::Finish } else { After::Go }
    }

    fn answer(&mut self, request: Request) -> (u16, Answer) {
        let state = lock(&self.state);
        match request {
            Request::PeerProperties(_) | Request::Open { .. } | Request::Close { .. } => {
                (response::OK, Answer::Nothing)
            }
            Request::SaslHandshake => (
                response::OK,
                Answer::Mechanisms(vec!["PLAIN".to_owned(), "EXTERNAL".to_owned()]),
            ),
            Request::SaslAuthenticate {
                mechanism,
                response,
            } => {
                let known = mechanism == "PLAIN" && response == LOGIN;
                (
                    if known {
                        response::OK
                    } else {
                        response::AUTHENTICATION
                    },
                    Answer::Nothing,
                )
            }
            Request::Metadata { stream } => {
                if !state.streams.contains_key(&stream) {
                    return (response::NO_STREAM, Answer::Leader(None));
                }
                let own = (
                    self.address.ip().to_string(),
                    u32::from(self.address.port()),
                );
                (
                    response::OK,
                    Answer::Leader(Some(state.leader.clone().unwrap_or(own))),
                )
            }
            Request::Partitions { super_stream } => match state.super_streams.get(&super_stream) {
                Some(partitions) => (response::OK, Answer::Streams(partitions.clone())),
                None => (response::NO_STREAM, Answer::Streams(Vec::new())),
            },
            Request::Stats { stream } => {
                let Some(log) = state.streams.get(&stream) else {
                    return (response::NO_STREAM, Answer::Stats(Vec::new()));
                };
                let offset = |chunk: Option<&Stored>| {
                    chunk.map_or(-1, |chunk| i64::try_from(chunk.first).expect("small"))
                };
                let first = ("first_chunk_id".to_owned(), offset(log.chunks.first()));
                let last = ("committed_chunk_id".to_owned(), offset(log.chunks.last()));
                (response::OK, Answer::Stats(vec![first, last]))
            }
            Request::Subscribe {
                subscription,
                stream,
                begin,
                credit,
            } => {
                let Some(log) = state.streams.get(&stream) else {
                    return (response::NO_STREAM, Answer::Nothing);
                };
                let user = |chunk: &&Stored| chunk.bytes.is_some();
                let next = match begin {
                    Begin::First => Some(0),
                    Begin::Last => log.chunks.iter().rfind(user).map(|chunk| chunk.first),
                    // An offset past the end is the end, without an error.
                    Begin::Offset(offset) => Some(offset.min(log.next)),
                    Begin::Time(time) => log
                        .chunks
                        .iter()
                        .filter(user)
                        .find(|chunk| chunk.time >= time)
                        .map(|chunk| chunk.first),
                };
                let next = next.unwrap_or(log.next);
                drop(state);
                self.subscriptions.insert(
                    subscription,
                    Subscribed {
                        stream,
                        next,
                        credit,
                    },
                );
                (response::OK, Answer::Nothing)
            }
        }
    }

    /// Sends the chunks that there is credit for.
    fn tick(&mut self) {
        let state = lock(&self.state);
        let out = &mut self.out;
        self.subscriptions.retain(|&subscription, subscribed| {
            let Some(log) = state.streams.get(&subscribed.stream) else {
                out.push(stream::Frame::Changed {
                    code: response::NOT_AVAILABLE,
                });
                return false;
            };
            for stored in &log.chunks {
                let Some(chunk) = stored
                    .bytes
                    .as_ref()
                    .filter(|_| stored.next > subscribed.next)
                else {
                    continue;
                };
                if subscribed.credit == 0 {
                    break;
                }
                subscribed.credit -= 1;
                subscribed.next = stored.next;
                out.push(stream::Frame::Deliver {
                    subscription,
                    chunk: chunk.clone(),
                });
            }
            true
        });
    }
}

async fn serve_stream(socket: TcpStream, state: Shared, address: SocketAddr) {
    let cuts = lock(&state).cuts;
    let (mut reader, mut writer) = halves::<stream::Frame>(Box::new(socket));
    let mut session = StreamSession {
        state: Arc::clone(&state),
        address,
        out: Vec::new(),
        subscriptions: BTreeMap::new(),
    };
    let mut after = After::Go;
    loop {
        // The chunks that are there go out before the next request is answered, as in the server.
        session.tick();
        for frame in std::mem::take(&mut session.out) {
            writer.put(&frame).expect("a frame that fits");
        }
        if writer.flush().await.is_err() || after == After::Finish {
            return;
        }
        after = tokio::select! {
            frame = reader.read() => match frame {
                Ok(frame) => session.handle(frame),
                Err(_) => return,
            },
            () = tokio::time::sleep(TICK) => After::Go,
        };
        if after == After::Drop || lock(&state).cuts != cuts {
            return;
        }
    }
}
