// SPDX-License-Identifier: Apache-2.0
//! The settings on the wire, the pool with more peers than sockets, and
//! streams stopped by message, over real servers on loopback.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use futures::future::join_all;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, stream};
use krishiv_common::config::Config;
use krishiv_common::error::ErrorClass;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Handle;
use tokio::sync::watch;
use tonic::{Request, Response, Status, Streaming};

use super::*;

/// The size of an answer, and what it uses of the credit.
const ANSWER: u64 = 1000;
const CREDIT: u8 = 0;
const STOP: u8 = 46;

/// What a stream asks a [`Holder`] for, as the first byte of its first
/// message.
const COUNT: u8 = b'n';
const GATED: u8 = b'g';
const SILENT: u8 = b's';
const LATE: u8 = b'l';

fn message(kind: u8, n: u64) -> FlightData {
    let mut meta = vec![kind];
    meta.extend_from_slice(&n.to_le_bytes());
    FlightData {
        app_metadata: meta.into(),
        ..FlightData::default()
    }
}

fn read(data: &FlightData) -> (u8, u64) {
    let meta = &data.app_metadata;
    (meta[0], u64::from_le_bytes(meta[1..9].try_into().unwrap()))
}

#[derive(Debug, Default)]
struct Seen {
    connections: AtomicUsize,
    /// Response streams dropped before their end: reset on the wire.
    unfinished: AtomicUsize,
    /// Answers that are being made.
    answering: AtomicUsize,
}

/// Counts down when dropped.
struct Count(Arc<Seen>);

impl Drop for Count {
    fn drop(&mut self) {
        self.0.answering.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Counts a response that was not polled to its end.
struct Ending(Arc<Seen>, bool);

impl Ending {
    /// Notes whether `next` is the end of the response.
    fn saw<T>(&mut self, next: &std::task::Poll<Option<Result<T, Status>>>) {
        self.1 |= matches!(next, std::task::Poll::Ready(None | Some(Err(_))));
    }
}

impl Drop for Ending {
    fn drop(&mut self) {
        if !self.1 {
            self.0.unfinished.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// A holder of rows that serves `DoExchange` with [`serve_stream`].
#[derive(Debug, Clone)]
struct Holder {
    seen: Arc<Seen>,
    gate: watch::Receiver<bool>,
    /// The credit a gated stream has seen while its gate is closed.
    unused: Arc<watch::Sender<u64>>,
}

impl Holder {
    fn answers(
        self,
        kind: u8,
        n: u64,
        credit: Credit,
    ) -> impl futures::Stream<Item = Result<FlightData, Status>> + Send + 'static {
        self.seen.answering.fetch_add(1, Ordering::SeqCst);
        let count = Count(Arc::clone(&self.seen));
        let gated = kind == GATED;
        let ready = async move {
            let mut gate = self.gate.clone();
            while gated && !*gate.borrow() {
                self.unused.send_replace(credit.available());
                tokio::select! {
                    _ = gate.changed() => {}
                    () = tokio::time::sleep(Duration::from_millis(5)) => {}
                }
            }
            (credit, 0, count)
        };
        stream::once(ready).flat_map(move |from| {
            stream::unfold(from, move |(mut credit, i, count)| async move {
                if i == n || !credit.take(ANSWER).await {
                    return None;
                }
                let answer = FlightData {
                    data_body: vec![7_u8; 1000].into(),
                    ..FlightData::default()
                };
                Some((Ok(answer), (credit, i + 1, count)))
            })
        })
    }
}

type Out<T> = BoxStream<'static, Result<T, Status>>;

fn no<T>() -> Result<T, Status> {
    Err(Status::unimplemented("not served"))
}

#[tonic::async_trait]
impl FlightService for Holder {
    type HandshakeStream = Out<HandshakeResponse>;
    type ListFlightsStream = Out<FlightInfo>;
    type DoGetStream = Out<FlightData>;
    type DoPutStream = Out<PutResult>;
    type DoExchangeStream = Out<FlightData>;
    type DoActionStream = Out<arrow_flight::Result>;
    type ListActionsStream = Out<ActionType>;

    async fn do_exchange(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        let mut requests = request.into_inner();
        let first = requests
            .message()
            .await?
            .ok_or_else(|| Status::invalid_argument("empty"))?;
        let (kind, n) = read(&first);
        match kind {
            // Neither answers nor reads.
            SILENT => {
                let silent = stream::pending().map(move |x| {
                    let _ = &requests;
                    x
                });
                return Ok(Response::new(silent.boxed()));
            }
            LATE => tokio::time::sleep(Duration::from_millis(300)).await,
            _ => {}
        }
        let holder = self.clone();
        let answers = serve_stream(
            requests,
            |data: FlightData| match read(&data) {
                (CREDIT, bytes) => Ok(ReaderMessage::Credit(bytes)),
                (STOP, _) => Ok(ReaderMessage::Stop),
                (kind, _) => Err(Status::invalid_argument(format!("kind {kind}"))),
            },
            |credit| holder.answers(kind, n, credit),
        );
        let mut ending = Ending(Arc::clone(&self.seen), false);
        let end = stream::poll_fn({
            let mut answers = answers;
            move |cx| {
                let next = answers.poll_next_unpin(cx);
                ending.saw(&next);
                next
            }
        });
        Ok(Response::new(end.boxed()))
    }

    async fn handshake(
        &self,
        _: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        no()
    }
    async fn list_flights(
        &self,
        _: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        no()
    }
    async fn get_flight_info(
        &self,
        _: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        no()
    }
    async fn poll_flight_info(
        &self,
        _: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        no()
    }
    async fn get_schema(
        &self,
        _: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        no()
    }
    async fn do_get(&self, _: Request<Ticket>) -> Result<Response<Self::DoGetStream>, Status> {
        no()
    }
    async fn do_put(
        &self,
        _: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        no()
    }
    async fn do_action(
        &self,
        _: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        no()
    }
    async fn list_actions(
        &self,
        _: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        no()
    }
}

/// A served [`Holder`].
struct Peer {
    address: Arc<str>,
    seen: Arc<Seen>,
    gate: watch::Sender<bool>,
    unused: watch::Receiver<u64>,
}

async fn peer() -> Peer {
    let config = Config::new();
    let incoming = bind("127.0.0.1:0".parse().unwrap(), &config).await.unwrap();
    let address = incoming.local_addr().unwrap().to_string().into();
    let seen = Arc::new(Seen::default());
    let (gate, closed) = watch::channel(false);
    let (unused, credit) = watch::channel(0);
    let holder = Holder {
        seen: Arc::clone(&seen),
        gate: closed,
        unused: Arc::new(unused),
    };
    let counted = Arc::clone(&seen);
    let incoming = incoming.inspect(move |_| {
        counted.connections.fetch_add(1, Ordering::SeqCst);
    });
    tokio::spawn(
        profile()
            .server()
            .add_service(FlightServiceServer::new(holder))
            .serve_with_incoming(incoming),
    );
    Peer {
        address,
        seen,
        gate,
        unused: credit,
    }
}

fn profile() -> HttpProfile {
    HttpProfile::from_config(&Config::new()).unwrap()
}

fn pool(per_peer: usize, limit: usize, idle: Duration) -> ConnectionPool {
    let config = PoolConfig {
        per_peer,
        idle_timeout: idle,
        limit,
    };
    ConnectionPool::new(profile(), config, Handle::current())
}

const LONG: Duration = Duration::from_mins(1);

type Exchange = ExchangeStream<FlightData, FlightData>;

async fn open_held(
    pool: &ConnectionPool,
    address: &Arc<str>,
    (kind, n): (u8, u64),
    held: Box<dyn std::any::Any + Send>,
) -> Result<Exchange, Status> {
    let connection = pool
        .connection(address)
        .await
        .map_err(|e| Status::unavailable(e.to_string()))?;
    ExchangeStream::open(
        connection,
        message(kind, n),
        |channel, requests| {
            async move {
                let answer = FlightServiceClient::new(channel)
                    .do_exchange(requests)
                    .await?;
                Ok(answer.into_inner().boxed())
            }
            .boxed()
        },
        |reason| message(STOP, reason as u64),
        held,
    )
    .await
}

async fn open(pool: &ConnectionPool, address: &Arc<str>, kind: u8, n: u64) -> Exchange {
    open_held(pool, address, (kind, n), Box::new(()))
        .await
        .unwrap()
}

/// Reads `n` answers with credit for one at a time.
async fn read_all(pool: &ConnectionPool, address: &Arc<str>, n: u64) {
    let mut s = open(pool, address, COUNT, n).await;
    for _ in 0..n {
        s.send(message(CREDIT, ANSWER)).await;
        s.recv().await.unwrap().unwrap();
    }
    assert!(s.recv().await.is_none(), "the end after {n} answers");
}

/// Waits until `done`, at most 30 s.
async fn until(what: &str, done: impl Fn() -> bool) {
    let start = std::time::Instant::now();
    while !done() {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "waited for {what}"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

#[test]
fn values_http2_does_not_allow_are_refused() {
    let refused = |key: &str, value: &str| {
        let mut c = Config::new();
        c.set(key, value).unwrap();
        let e = HttpProfile::from_config(&c).unwrap_err().to_string();
        assert!(e.contains(key), "{e}");
    };
    refused("krishiv.cluster.http2.streamWindow", "1k");
    refused("krishiv.cluster.http2.connectionWindow", "2g");
    // Below the stream window.
    refused("krishiv.cluster.http2.connectionWindow", "1m");
    refused("krishiv.cluster.http2.maxFrameSize", "1k");
    refused("krishiv.cluster.http2.maxFrameSize", "16m");
}

#[test]
fn the_socket_share_follows_the_workers_and_leaves_descriptors() {
    assert_eq!(socket_share(1, 1, 1 << 20), 1);
    assert_eq!(socket_share(1, 20, 1 << 20), 19);
    assert_eq!(socket_share(2, 20, 1 << 20), 38);
    // 1,024 descriptors: half is 512, 64 for the store, both directions.
    assert_eq!(socket_share(1, 1000, 1024), 224);
    assert_eq!(socket_share(1, 1000, 64), 1);
}

#[tokio::test]
async fn a_node_port_without_identity_is_loopback_only() {
    let any = "0.0.0.0:0".parse().unwrap();
    let mut config = Config::new();
    let refused = bind(any, &config).await.err().unwrap();
    assert_eq!(refused.error_class(), ErrorClass::KrishivClusterInsecure);
    bind("127.0.0.1:0".parse().unwrap(), &config).await.unwrap();
    config.set("krishiv.cluster.allowInsecure", "true").unwrap();
    bind(any, &config).await.unwrap();
}

/// The `SETTINGS` values and the connection's `WINDOW_UPDATE` a peer sends
/// first.
async fn first_frames(io: &mut TcpStream) -> (BTreeMap<u16, u32>, u32) {
    let (mut settings, mut window) = (None, None);
    while settings.is_none() || window.is_none() {
        let mut head = [0_u8; 9];
        io.read_exact(&mut head).await.unwrap();
        let len = u32::from_be_bytes([0, head[0], head[1], head[2]]);
        let mut body = vec![0_u8; len as usize];
        io.read_exact(&mut body).await.unwrap();
        let stream = u32::from_be_bytes(head[5..9].try_into().unwrap());
        match (head[3], head[4], stream) {
            // SETTINGS, not an acknowledgement.
            (4, 0, 0) => {
                let values = body.chunks(6).map(|c| {
                    (
                        u16::from_be_bytes([c[0], c[1]]),
                        u32::from_be_bytes([c[2], c[3], c[4], c[5]]),
                    )
                });
                settings = Some(values.collect());
            }
            (8, _, 0) => window = Some(u32::from_be_bytes(body[..4].try_into().unwrap())),
            _ => {}
        }
    }
    (settings.unwrap(), window.unwrap())
}

const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
const EMPTY_SETTINGS: &[u8] = &[0, 0, 0, 4, 0, 0, 0, 0, 0];
/// What a connection window of 64 MiB adds to HTTP/2's first 64 KiB - 1.
const WINDOW_ADDED: u32 = (64 << 20) - 65_535;

/// The settings are read off the wire: a library that changes a default, or
/// drops one of ours, fails here.
#[tokio::test]
async fn both_ends_send_the_settings_of_the_profile() {
    let peer = peer().await;
    let mut io = TcpStream::connect(&*peer.address).await.unwrap();
    io.write_all(PREFACE).await.unwrap();
    io.write_all(EMPTY_SETTINGS).await.unwrap();
    let (settings, window) = first_frames(&mut io).await;
    let of_server = BTreeMap::from([(3, 1024), (4, 8 << 20), (5, 256 << 10), (6, 16 << 10)]);
    assert_eq!((settings, window), (of_server, WINDOW_ADDED));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let connect =
        tokio::spawn(async move { profile().endpoint(&address).unwrap().connect().await });
    let (mut io, _) = listener.accept().await.unwrap();
    let mut preface = [0_u8; 24];
    io.read_exact(&mut preface).await.unwrap();
    assert_eq!(preface, PREFACE);
    io.write_all(EMPTY_SETTINGS).await.unwrap();
    let (settings, window) = first_frames(&mut io).await;
    // 2: a client takes no pushed streams.
    let of_client = BTreeMap::from([(2, 0), (4, 8 << 20), (5, 256 << 10), (6, 16 << 10)]);
    assert_eq!((settings, window), (of_client, WINDOW_ADDED));
    drop(connect.await.unwrap().unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn more_peers_than_sockets_wait_and_never_fail() {
    let peers = join_all((0..12).map(|_| peer())).await;
    for per_peer in [1, 2] {
        let pool = pool(per_peer, 4, LONG);
        let most = Arc::new(AtomicUsize::new(0));
        let fetches = peers.iter().cycle().take(12 * 8).map(|p| {
            let (pool, address, most) = (pool.clone(), Arc::clone(&p.address), Arc::clone(&most));
            tokio::spawn(async move {
                read_all(&pool, &address, 5).await;
                most.fetch_max(pool.stats().connections, Ordering::SeqCst);
            })
        });
        for fetch in fetches.collect::<Vec<_>>() {
            fetch.await.unwrap();
        }
        assert!(most.load(Ordering::SeqCst) <= 4);
        until("the last stream", || pool.stats().streams == 0).await;
        assert_eq!(pool.stats().stream_resets, 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_gets_a_second_connection_only_for_a_second_stream() {
    let peer = peer().await;
    let pool = pool(2, 8, LONG);
    read_all(&pool, &peer.address, 2).await;
    read_all(&pool, &peer.address, 2).await;
    assert_eq!(pool.stats().connections, 1, "the idle one is used again");
    let mut open_streams = Vec::new();
    for _ in 0..4 {
        open_streams.push(open(&pool, &peer.address, GATED, 1).await);
    }
    let stats = pool.stats();
    assert_eq!((stats.connections, stats.streams), (2, 4));
    assert_eq!(peer.seen.connections.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_connections_close_but_not_one_whose_stream_waits() {
    let (idle, waiting) = (peer().await, peer().await);
    let pool = pool(1, 8, Duration::from_millis(200));
    read_all(&pool, &idle.address, 2).await;
    let mut blocked = open(&pool, &waiting.address, GATED, 1).await;
    assert_eq!(pool.stats().connections, 2);
    until("the idle connection to close", || {
        pool.stats().connections == 1
    })
    .await;
    // Several idle timeouts more, without credit or answers.
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(pool.stats().connections, 1);
    waiting.gate.send_replace(true);
    blocked.send(message(CREDIT, ANSWER)).await;
    blocked.recv().await.unwrap().unwrap();
    assert!(blocked.recv().await.is_none());
    until("the other to close", || pool.stats().connections == 0).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_limit_follows_the_workers_while_tasks_read() {
    let peers = join_all((0..20).map(|_| peer())).await;
    let pool = pool(1, socket_share(1, 3, 1 << 20), LONG);
    let readers: Vec<_> = (0..40)
        .map(|i| {
            let pool = pool.clone();
            let addresses: Vec<_> = peers.iter().map(|p| Arc::clone(&p.address)).collect();
            tokio::spawn(async move {
                for round in 0..10 {
                    read_all(&pool, &addresses[(i + round * 7) % 20], 3).await;
                }
            })
        })
        .collect();
    for workers in [20, 3, 20, 3] {
        tokio::time::sleep(Duration::from_millis(50)).await;
        pool.set_limit(socket_share(1, workers, 1 << 20));
    }
    for reader in readers {
        reader.await.unwrap();
    }
    until("the lowered limit", || pool.stats().connections <= 2).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_that_does_not_answer_gives_its_place_back() {
    let gone = {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        Arc::from(listener.local_addr().unwrap().to_string())
    };
    let peer = peer().await;
    let pool = pool(1, 1, LONG);
    assert!(matches!(
        pool.connection(&gone).await,
        Err(PoolError::Connect { .. })
    ));
    read_all(&pool, &peer.address, 1).await;
}

/// Sets its flag when dropped.
struct Flag(Arc<AtomicUsize>);

impl Drop for Flag {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dropped_stream_ends_by_message_and_keeps_its_reservation_until_then() {
    let peer = peer().await;
    let pool = pool(1, 1, LONG);
    let returned = Arc::new(AtomicUsize::new(0));
    let held = Box::new(Flag(Arc::clone(&returned)));
    let mut s = open_held(&pool, &peer.address, (COUNT, u64::MAX), held)
        .await
        .unwrap();
    s.send(message(CREDIT, 50 * ANSWER)).await;
    s.recv().await.unwrap().unwrap();
    assert_eq!(peer.seen.answering.load(Ordering::SeqCst), 1);
    drop(s);
    until("the reservation", || returned.load(Ordering::SeqCst) == 1).await;
    until("the pool", || pool.stats().streams == 0).await;
    assert_eq!(peer.seen.answering.load(Ordering::SeqCst), 0);
    // A caller that gives up before the call is answered.
    let late = open(&pool, &peer.address, LATE, u64::MAX);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), late)
            .await
            .is_err()
    );
    assert_eq!(pool.stats().streams, 1);
    until("the late call", || pool.stats().streams == 0).await;
    assert_eq!(peer.seen.unfinished.load(Ordering::SeqCst), 0);
    assert_eq!(pool.stats().stream_resets, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_holder_that_does_not_end_a_stopped_stream_is_reset_and_counted() {
    let peer = peer().await;
    let pool = pool(1, 1, LONG);
    open(&pool, &peer.address, SILENT, 0)
        .await
        .stop(CancelReason::Failed);
    until("the reset", || pool.stats().streams == 0).await;
    assert_eq!(pool.stats().stream_resets, 1);
    // The connection is still good.
    read_all(&pool, &peer.address, 2).await;
    assert_eq!(peer.seen.connections.load(Ordering::SeqCst), 1);
}

/// 256 streams of 8 queries on one connection; 4 queries are cancelled
/// while they read, 100 times.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_storm_of_cancels_leaves_the_connection_to_the_other_queries() {
    let peer = peer().await;
    let pool = pool(1, 1, LONG);
    for _ in 0..100 {
        let streams: Vec<_> = (0..256)
            .map(|i| {
                let (pool, address) = (pool.clone(), Arc::clone(&peer.address));
                tokio::spawn(async move {
                    if i % 8 < 4 {
                        read_all(&pool, &address, 4).await;
                    } else {
                        let mut s = open(&pool, &address, COUNT, u64::MAX).await;
                        s.send(message(CREDIT, 8 * ANSWER)).await;
                        s.recv().await.unwrap().unwrap();
                    }
                })
            })
            .collect();
        for s in streams {
            s.await.unwrap();
        }
    }
    until("the cancelled streams", || pool.stats().streams == 0).await;
    assert_eq!(peer.seen.connections.load(Ordering::SeqCst), 1, "a GOAWAY");
    assert_eq!(peer.seen.unfinished.load(Ordering::SeqCst), 0);
    assert_eq!(pool.stats().stream_resets, 0);
}

/// Readers grant credit in many small messages while the holder's disk
/// hangs. HTTP/2 ends a connection with too many unread ones; the holder
/// must have read them all before it can answer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_messages_are_read_while_the_answers_are_blocked() {
    const MESSAGES: u64 = 200_000;
    let mut peer = peer().await;
    let pool = pool(1, 1, LONG);
    let mut s = open(&pool, &peer.address, GATED, 3).await;
    for _ in 0..MESSAGES {
        s.send(message(CREDIT, 1)).await;
    }
    let all = peer.unused.wait_for(|n| *n == MESSAGES);
    tokio::time::timeout(Duration::from_secs(30), all)
        .await
        .expect("the credit is read while the answers are blocked")
        .unwrap();
    peer.gate.send_replace(true);
    for _ in 0..3 {
        s.recv().await.unwrap().unwrap();
    }
    assert!(s.recv().await.is_none());
    assert_eq!(peer.seen.connections.load(Ordering::SeqCst), 1);
}
