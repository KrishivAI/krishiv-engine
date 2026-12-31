// SPDX-License-Identifier: Apache-2.0
//! Rows between processes: Arrow Flight `DoGet` from the outputs a worker holds, and the exchange a task reads and
//! writes through.
//!
//! One `DoGet` carries every map partition a worker holds for one reduce partition. Each message names its map
//! partition, and an explicit end message closes each one, so a stream that stops early is an error and never a
//! short result.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use arrow_schema::SchemaRef;
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use krishiv_exec::exchange::{
    Exchange, ExchangeFrame, ExchangeReader, ExchangeWriter, MapOutputId,
};
use krishiv_exec::physical::ExchangeId;
use krishiv_shuffle::frame::{self, HEADER_BYTES, batch_body};
use krishiv_shuffle::stream_flight::{StreamExchangeService, StreamInputs};
use krishiv_shuffle::{LocalShuffle, codec};
use prost::Message as _;
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio::sync::{Notify, mpsc};
use tokio::task::AbortHandle;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Code, Request, Response, Status, Streaming};

use crate::messages::{self, LostOutput, MAX_MESSAGE, Node, NodeServer};
use crate::net::{Net, Objects};
use crate::{Result, internal, version};

/// How many messages one `DoGet` holds before the reader takes them.
const STREAM_DEPTH: usize = 2;

/// The bytes one stream may have in flight.
const STREAM_WINDOW: u32 = 1 << 20;

/// The bytes one connection may have in flight: no limit but the streams' own, so a slow stream never holds back
/// the others on its connection.
const CONNECTION_WINDOW: u32 = (1 << 31) - 1;

/// The bytes a task may hold of map outputs it does not read yet. The reader whose turn it is always gets its rows.
const AHEAD: usize = 16 << 20;

/// How often a stream of map outputs is opened without one new message before its outputs count as lost.
const FETCH_TRIES: u32 = 3;

/// How long a stream of map outputs may stay silent.
const FETCH_SILENCE: Duration = Duration::from_secs(60);

/// What one `DoGet` asks for: map outputs of a query, or the rows of a finished query when `result_key` is set.
#[derive(Clone, PartialEq, prost::Message)]
pub struct RowTicket {
    /// The query.
    #[prost(uint64, tag = "1")]
    pub query: u64,
    /// The exchange.
    #[prost(uint64, tag = "2")]
    pub exchange: u64,
    /// The attempt of the stage that wrote it.
    #[prost(uint32, tag = "3")]
    pub stage_attempt: u32,
    /// The reduce partition.
    #[prost(uint32, tag = "4")]
    pub reduce: u32,
    /// The map partitions, in the order they are sent.
    #[prost(message, repeated, tag = "5")]
    pub maps: Vec<MapPart>,
    /// The key a query was submitted under; empty for map outputs.
    #[prost(string, tag = "6")]
    pub result_key: String,
    /// The version of the reader; the messages of the stream are of none above it.
    #[prost(uint32, tag = "7")]
    pub version: u32,
}

/// One map partition and the task attempt whose output the leader recorded.
#[derive(Clone, Copy, PartialEq, prost::Message)]
pub struct MapPart {
    /// The map partition.
    #[prost(uint32, tag = "1")]
    pub map: u32,
    /// The committed attempt.
    #[prost(uint32, tag = "2")]
    pub attempt: u32,
}

/// Bytes of an object that hold whole frames of one map partition for one reduce partition.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Extent {
    /// The object.
    #[prost(string, tag = "1")]
    pub key: String,
    /// Its first byte in the object.
    #[prost(uint64, tag = "2")]
    pub offset: u64,
    /// How many bytes.
    #[prost(uint64, tag = "3")]
    pub length: u64,
}

/// What a message of a `DoGet` stream carries: rows of one map partition, the place of its rows, or its end.
#[derive(Clone, PartialEq, prost::Message)]
struct FrameHead {
    #[prost(uint32, tag = "1")]
    map: u32,
    #[prost(bool, tag = "2")]
    end: bool,
    /// Set by [`stamped`].
    #[prost(uint32, tag = "3")]
    version: u32,
    /// How the body is compressed, as in a shuffle frame.
    #[prost(uint32, tag = "4")]
    compression: u32,
    /// Where all rows of the partition are, instead of a body.
    #[prost(message, optional, tag = "5")]
    extent: Option<Extent>,
}

impl FrameHead {
    fn new(map: u32, end: bool) -> Self {
        Self {
            map,
            end,
            version: 0,
            compression: 0,
            extent: None,
        }
    }
}

/// `message` with the version it is written in. Whoever makes the rows need not know who reads them.
fn stamped(mut message: FlightData, version: u32) -> FlightData {
    let stamp = FrameHead {
        version,
        ..FrameHead::new(0, false)
    };
    // Encoded messages that follow each other read as one, and `stamp` holds nothing but the version.
    let mut head = message.app_metadata.to_vec();
    head.extend(stamp.encode_to_vec());
    message.app_metadata = head.into();
    message
}

/// Where a `DoGet` stream's messages go.
pub type RowSender = mpsc::Sender<std::result::Result<FlightData, Status>>;

/// Rows of `map` as one stream message.
pub fn rows_message(
    map: u32,
    batch: &arrow_array::RecordBatch,
) -> std::result::Result<FlightData, Status> {
    let body = batch_body(batch).map_err(|e| Status::internal(format!("a batch: {e}")))?;
    Ok(FlightData {
        app_metadata: FrameHead::new(map, false).encode_to_vec().into(),
        data_body: body.into(),
        ..FlightData::default()
    })
}

/// The end of `map`.
#[must_use]
pub fn end_message(map: u32) -> FlightData {
    FlightData {
        app_metadata: FrameHead::new(map, true).encode_to_vec().into(),
        ..FlightData::default()
    }
}

/// What a process answers a `DoGet` with.
pub trait RowSource: Send + Sync + 'static {
    /// Sends what `ticket` asks for; an error goes to the reader as the stream's last item.
    fn get(&self, ticket: RowTicket, tx: RowSender) -> BoxFuture<'static, ()>;
}

/// A status about one map partition, which [`Broken::of`] reads back.
fn map_status(code: Code, text: String, map: u32) -> Status {
    Status::with_details(code, text, Bytes::copy_from_slice(&map.to_le_bytes()))
}

/// Sends the map outputs `ticket` names from `shuffle`, or where they are in `objects`; waits for `delay` before each message, for tests.
pub async fn send_outputs(
    shuffle: &LocalShuffle,
    objects: &Objects,
    net: &Net,
    ticket: &RowTicket,
    tx: &RowSender,
    delay: Duration,
) -> std::result::Result<(), Status> {
    let exchange = ExchangeId(ticket.exchange);
    let committed = shuffle.committed(exchange, ticket.stage_attempt);
    for part in &ticket.maps {
        if committed.get(&part.map) != Some(&part.attempt) {
            let text = format!(
                "exchange {} attempt {}: map partition {} attempt {} is not held here",
                ticket.exchange, ticket.stage_attempt, part.map, part.attempt
            );
            return Err(map_status(Code::FailedPrecondition, text, part.map));
        }
    }
    for part in &ticket.maps {
        let failed = |e| {
            let text = format!("map partition {}: {e}", part.map);
            map_status(Code::DataLoss, text, part.map)
        };
        let output = (
            ticket.exchange,
            ticket.stage_attempt,
            part.map,
            part.attempt,
        );
        if let Some(extent) = objects.extent(output, ticket.reduce) {
            let head = FrameHead {
                extent: (extent.length > 0).then_some(extent),
                ..FrameHead::new(part.map, false)
            };
            for message in [
                head.extent.is_some().then(|| FlightData {
                    app_metadata: head.encode_to_vec().into(),
                    ..FlightData::default()
                }),
                Some(end_message(part.map)),
            ]
            .into_iter()
            .flatten()
            {
                if tx.send(Ok(message)).await.is_err() {
                    return Ok(());
                }
            }
            continue;
        }
        if net.stores() {
            // An attempt that lost to another has no object; the experiments must not miss that.
            crate::events::emit(
                "read_without_object",
                serde_json::json!({ "query": ticket.query, "map": part.map }),
            );
        }
        let mut reader = shuffle
            .raw_reader(exchange, ticket.stage_attempt, part.map, ticket.reduce)
            .map_err(failed)?;
        while let Some(frame) = reader.next_frame().map_err(failed)? {
            let head = FrameHead {
                compression: frame.compression.into(),
                ..FrameHead::new(part.map, false)
            };
            // The body as it is kept: nothing is decoded or compressed again to send it.
            let message = FlightData {
                app_metadata: head.encode_to_vec().into(),
                data_body: Bytes::from(frame.bytes).slice(HEADER_BYTES..),
                ..FlightData::default()
            };
            net.send(message.data_body.len()).await;
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            if tx.send(Ok(message)).await.is_err() {
                return Ok(());
            }
        }
        if tx.send(Ok(end_message(part.map))).await.is_err() {
            return Ok(());
        }
    }
    Ok(())
}

/// Serves the control calls and `DoGet` on `listener` until `stop` resolves.
pub(crate) async fn serve(
    listener: TcpListener,
    node: impl Node,
    rows: Arc<dyn RowSource>,
    streams: StreamInputs,
    stop: impl Future<Output = ()>,
) -> Result<()> {
    let node = NodeServer::new(node)
        .max_decoding_message_size(MAX_MESSAGE)
        .max_encoding_message_size(MAX_MESSAGE);
    let flight = FlightServiceServer::new(RowService {
        rows,
        streams: StreamExchangeService::new(streams),
    })
    .max_decoding_message_size(MAX_MESSAGE)
    .max_encoding_message_size(MAX_MESSAGE);
    Server::builder()
        .initial_connection_window_size(CONNECTION_WINDOW)
        .http2_keepalive_interval(Some(Duration::from_secs(2)))
        .http2_keepalive_timeout(Some(Duration::from_secs(3)))
        .add_service(node)
        .add_service(flight)
        .serve_with_incoming_shutdown(TcpIncoming::from(listener).with_nodelay(Some(true)), stop)
        .await
        .map_err(|e| internal(format!("the server: {e}")))
}

/// The Flight service of a process: `DoGet` for stored rows, `DoExchange` for the pipelined exchanges its tasks read.
struct RowService {
    streams: StreamExchangeService,
    rows: Arc<dyn RowSource>,
}

type ServerStream<T> = BoxStream<'static, std::result::Result<T, Status>>;

fn unimplemented<T>(method: &str) -> std::result::Result<T, Status> {
    Err(Status::unimplemented(format!("{method} is not served")))
}

#[tonic::async_trait]
impl FlightService for RowService {
    type HandshakeStream = ServerStream<HandshakeResponse>;
    type ListFlightsStream = ServerStream<FlightInfo>;
    type DoGetStream = ServerStream<FlightData>;
    type DoPutStream = ServerStream<PutResult>;
    type DoExchangeStream = ServerStream<FlightData>;
    type DoActionStream = ServerStream<arrow_flight::Result>;
    type ListActionsStream = ServerStream<ActionType>;

    async fn do_exchange(
        &self,
        request: Request<Streaming<FlightData>>,
    ) -> std::result::Result<Response<Self::DoExchangeStream>, Status> {
        self.streams.do_exchange(request).await
    }

    async fn handshake(
        &self,
        _: Request<Streaming<HandshakeRequest>>,
    ) -> std::result::Result<Response<Self::HandshakeStream>, Status> {
        unimplemented("Handshake")
    }

    async fn list_flights(
        &self,
        _: Request<Criteria>,
    ) -> std::result::Result<Response<Self::ListFlightsStream>, Status> {
        unimplemented("ListFlights")
    }

    async fn get_flight_info(
        &self,
        _: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<FlightInfo>, Status> {
        unimplemented("GetFlightInfo")
    }

    async fn poll_flight_info(
        &self,
        _: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<PollInfo>, Status> {
        unimplemented("PollFlightInfo")
    }

    async fn get_schema(
        &self,
        _: Request<FlightDescriptor>,
    ) -> std::result::Result<Response<SchemaResult>, Status> {
        unimplemented("GetSchema")
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> std::result::Result<Response<Self::DoGetStream>, Status> {
        let ticket = RowTicket::decode(request.into_inner().ticket)
            .map_err(|e| Status::invalid_argument(format!("the ticket: {e}")))?;
        let version = version::readable("a ticket", ticket.version)
            .map(version::answer)
            .map_err(Status::failed_precondition)?;
        let (tx, rx) = mpsc::channel(STREAM_DEPTH);
        tokio::spawn(self.rows.get(ticket, tx));
        let rows = futures::stream::unfold(rx, move |mut rx| async move {
            let item = rx.recv().await?;
            Some((item.map(|message| stamped(message, version)), rx))
        });
        Ok(Response::new(Box::pin(rows)))
    }

    async fn do_put(
        &self,
        _: Request<Streaming<FlightData>>,
    ) -> std::result::Result<Response<Self::DoPutStream>, Status> {
        unimplemented("DoPut")
    }

    async fn do_action(
        &self,
        _: Request<Action>,
    ) -> std::result::Result<Response<Self::DoActionStream>, Status> {
        unimplemented("DoAction")
    }

    async fn list_actions(
        &self,
        _: Request<Empty>,
    ) -> std::result::Result<Response<Self::ListActionsStream>, Status> {
        unimplemented("ListActions")
    }
}

/// Connections to the other processes, one per address, driven by the runtime this was made on.
#[derive(Debug)]
pub struct Peers {
    runtime: Handle,
    channels: Mutex<HashMap<String, Channel>>,
    /// What was read from each worker, and how long the readers waited for it, since the last look.
    reads: Mutex<BTreeMap<u64, (u64, Duration)>>,
    /// The network map outputs go over.
    pub(crate) net: Net,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Peers {
    /// No connections yet; `runtime` will drive them, whichever thread asks for one.
    #[must_use]
    pub fn new(runtime: Handle) -> Self {
        Self {
            runtime,
            channels: Mutex::new(HashMap::new()),
            reads: Mutex::default(),
            net: Net::default(),
        }
    }

    /// The same connections with map outputs going over `net`.
    #[must_use]
    pub(crate) fn with_net(self, net: Net) -> Self {
        Self { net, ..self }
    }

    /// The bytes read from each worker since the last call, and how long the readers waited for them.
    pub(crate) fn take_reads(&self) -> BTreeMap<u64, (u64, Duration)> {
        std::mem::take(&mut *lock(&self.reads))
    }

    /// The shared connection to `address` (`host:port`), opened on its first use.
    pub fn channel(&self, address: &str) -> Result<Channel> {
        let mut channels = lock(&self.channels);
        if let Some(channel) = channels.get(address) {
            return Ok(channel.clone());
        }
        let endpoint = Endpoint::from_shared(format!("http://{address}"))
            .map_err(|e| internal(format!("the address {address}: {e}")))?
            .connect_timeout(Duration::from_secs(3))
            .tcp_nodelay(true)
            .http2_keep_alive_interval(Duration::from_secs(2))
            .keep_alive_timeout(Duration::from_secs(3))
            .initial_stream_window_size(STREAM_WINDOW)
            .initial_connection_window_size(CONNECTION_WINDOW);
        let _runtime = self.runtime.enter();
        let channel = endpoint.connect_lazy();
        channels.insert(address.to_owned(), channel.clone());
        Ok(channel)
    }
}

/// The map output of one partition, as the leader recorded it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Output {
    stage_attempt: u32,
    attempt: u32,
    worker: u64,
    address: Arc<str>,
}

/// Where the map outputs a stage reads are, by exchange and map partition.
#[derive(Debug, Default)]
pub struct Outputs(HashMap<u64, BTreeMap<u32, Output>>);

impl Outputs {
    /// From the locations and worker addresses of a stage's message.
    pub fn new(locations: &[messages::Locations], peers: &[messages::Peer]) -> Result<Self> {
        let peers: HashMap<u64, Arc<str>> = peers
            .iter()
            .map(|p| (p.worker, Arc::from(p.address.as_str())))
            .collect();
        let mut outputs = HashMap::new();
        for exchange in locations {
            let mut maps = BTreeMap::new();
            for map in &exchange.maps {
                let address = peers
                    .get(&map.worker)
                    .ok_or_else(|| internal(format!("no address for worker {}", map.worker)))?;
                maps.insert(
                    map.map,
                    Output {
                        stage_attempt: map.stage_attempt,
                        attempt: map.attempt,
                        worker: map.worker,
                        address: Arc::clone(address),
                    },
                );
            }
            outputs.insert(exchange.exchange, maps);
        }
        Ok(Self(outputs))
    }
}

/// The key of one shared stream: exchange, stage attempt, reduce partition, worker.
type StreamKey = (u64, u32, u32, u64);

/// The exchange of one task (or of the root stage, on the leader): writes to this process's own outputs, reads each
/// map partition from the worker the leader recorded for it.
pub struct TaskExchange {
    /// This worker's id and outputs; none on the leader, which writes no map output.
    pub(crate) local: Option<(u64, Arc<LocalShuffle>)>,
    pub(crate) query: u64,
    pub(crate) outputs: Arc<Outputs>,
    pub(crate) peers: Arc<Peers>,
    streams: Mutex<HashMap<StreamKey, Arc<PeerStream>>>,
    ahead: Arc<Ahead>,
    fetches: Mutex<Vec<AbortHandle>>,
    lost: LostSlot,
}

/// The first map output that could not be read, of all the tasks that share this.
pub type SharedLoss = Arc<Mutex<Option<LostOutput>>>;

/// Where a reader notes the map output it could not read.
#[derive(Debug, Clone, Default)]
struct LostSlot {
    /// The first one of the task.
    own: SharedLoss,
    /// The first one of the tasks that share their broadcast tables: one task reads the input of a table, and the
    /// others get only the text of its error.
    shared: SharedLoss,
}

/// The bytes a task holds of map outputs no reader took yet.
#[derive(Debug, Default)]
struct Ahead {
    held: AtomicUsize,
    freed: Notify,
}

impl Ahead {
    fn add(&self, bytes: usize) {
        self.held.fetch_add(bytes, Ordering::Relaxed);
    }

    fn free(&self, bytes: usize) {
        self.held.fetch_sub(bytes, Ordering::Relaxed);
        self.freed.notify_waiters();
    }

    /// Resolves once there is room for more.
    async fn room(&self) {
        loop {
            let mut freed = std::pin::pin!(self.freed.notified());
            // Registered before the look at the count, so that a release in between is not missed.
            freed.as_mut().enable();
            if self.held.load(Ordering::Relaxed) < AHEAD {
                return;
            }
            freed.await;
        }
    }
}

impl TaskExchange {
    /// An exchange with no stream open yet; what it cannot read is noted in `shared` too.
    #[must_use]
    pub fn new(
        local: Option<(u64, Arc<LocalShuffle>)>,
        query: u64,
        outputs: Arc<Outputs>,
        peers: Arc<Peers>,
        shared: SharedLoss,
    ) -> Self {
        Self {
            local,
            query,
            outputs,
            peers,
            streams: Mutex::new(HashMap::new()),
            ahead: Arc::default(),
            fetches: Mutex::default(),
            lost: LostSlot {
                own: SharedLoss::default(),
                shared,
            },
        }
    }

    /// The first map output that could not be read, if one could not.
    #[must_use]
    pub fn lost(&self) -> Option<LostOutput> {
        *lock(&self.lost.own)
    }

    /// A stream of `maps`, which all come from the worker and stage attempt of `output`.
    fn open(
        &self,
        exchange: ExchangeId,
        reduce: u32,
        output: &Output,
        maps: Vec<MapPart>,
    ) -> Result<Arc<PeerStream>> {
        let ticket = RowTicket {
            query: self.query,
            exchange: exchange.0,
            stage_attempt: output.stage_attempt,
            reduce,
            maps,
            result_key: String::new(),
            version: version::active(),
        };
        let channel = self.peers.channel(&output.address)?;
        let mut stream = PeerStream::new(channel, ticket, &output.address);
        stream.ahead = Arc::clone(&self.ahead);
        stream.held_by = Some((output.worker, self.lost.clone()));
        stream.peers = Some(Arc::clone(&self.peers));
        Ok(Arc::new(stream))
    }

    /// The shared stream that carries `output`. The first call for a reduce partition opens the streams of every
    /// worker that holds a part of it, and they fill up side by side within [`AHEAD`].
    fn shared(
        &self,
        exchange: ExchangeId,
        reduce: u32,
        maps: &BTreeMap<u32, Output>,
        output: &Output,
    ) -> Result<Arc<PeerStream>> {
        let key = |o: &Output| (exchange.0, o.stage_attempt, reduce, o.worker);
        let mut streams = lock(&self.streams);
        if let Some(stream) = streams.get(&key(output)) {
            return Ok(Arc::clone(stream));
        }
        let own = (self.local.as_ref())
            .filter(|_| !self.peers.net.stores())
            .map(|(worker, _)| *worker);
        let mut groups: BTreeMap<StreamKey, (&Output, Vec<MapPart>)> = BTreeMap::new();
        for (&map, o) in maps.iter().filter(|(_, o)| Some(o.worker) != own) {
            let (_, parts) = groups.entry(key(o)).or_insert_with(|| (o, Vec::new()));
            parts.push(part(map, o));
        }
        for (key, (o, parts)) in groups {
            let stream = self.open(exchange, reduce, o, parts)?;
            let fetch = self.peers.runtime.spawn(Arc::clone(&stream).fetch());
            lock(&self.fetches).push(fetch.abort_handle());
            streams.insert(key, stream);
        }
        streams
            .get(&key(output))
            .cloned()
            .ok_or_else(|| internal("a map output without a stream"))
    }
}

impl Drop for TaskExchange {
    fn drop(&mut self) {
        for fetch in lock(&self.fetches).drain(..) {
            fetch.abort();
        }
    }
}

impl fmt::Debug for TaskExchange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskExchange")
            .field("query", &self.query)
            .field("worker", &self.local.as_ref().map(|(id, _)| id))
            .finish_non_exhaustive()
    }
}

impl Exchange for TaskExchange {
    fn writer(
        &self,
        output: MapOutputId,
        partitions: u32,
        schema: SchemaRef,
    ) -> Result<Box<dyn ExchangeWriter>> {
        match &self.local {
            Some((_, shuffle)) => shuffle.writer(output, partitions, schema),
            None => Err(internal("the leader writes no map output")),
        }
    }

    fn reader(
        &self,
        exchange: ExchangeId,
        // Each map partition was recorded with the stage attempt that wrote it.
        _: u32,
        map: u32,
        reduce: u32,
    ) -> Result<Box<dyn ExchangeReader>> {
        let missing = || {
            internal(format!(
                "no recorded output of exchange {}, map partition {map}",
                exchange.0
            ))
        };
        let maps = self.outputs.0.get(&exchange.0).ok_or_else(missing)?;
        let output = maps.get(&map).ok_or_else(missing)?;
        if let Some((worker, shuffle)) = &self.local
            && *worker == output.worker
            && !self.peers.net.stores()
        {
            let lost = LostOutput {
                exchange: exchange.0,
                stage_attempt: output.stage_attempt,
                worker: *worker,
                map: Some(map),
            };
            let reader = shuffle
                .reader(exchange, output.stage_attempt, map, reduce)
                .inspect_err(|_| note(&self.lost, lost))?;
            return Ok(Box::new(LocalReader {
                reader,
                lost,
                slot: self.lost.clone(),
            }));
        }
        let shared = self.shared(exchange, reduce, maps, output)?;
        // A partition read twice gets a stream of its own: the shared one hands each message out once.
        let stream = if shared.take(map) {
            shared
        } else {
            let own = self.open(exchange, reduce, output, vec![part(map, output)])?;
            own.take(map);
            own
        };
        Ok(Box::new(PeerReader { stream, map }))
    }
}

fn part(map: u32, output: &Output) -> MapPart {
    MapPart {
        map,
        attempt: output.attempt,
    }
}

/// Keeps the first output that could not be read.
fn note(slot: &LostSlot, lost: LostOutput) {
    lock(&slot.own).get_or_insert(lost);
    lock(&slot.shared).get_or_insert(lost);
}

/// Reads one map partition of this process, and notes it when it cannot be read.
struct LocalReader {
    reader: Box<dyn ExchangeReader>,
    lost: LostOutput,
    slot: LostSlot,
}

impl ExchangeReader for LocalReader {
    fn next(&mut self) -> BoxFuture<'_, Result<ExchangeFrame>> {
        Box::pin(async move {
            let frame = self.reader.next().await;
            frame.inspect_err(|_| note(&self.slot, self.lost))
        })
    }
}

/// The messages of one map partition that arrived while another partition's reader held the stream.
#[derive(Default)]
struct Queue {
    bodies: VecDeque<Body>,
    /// Rows messages that arrived, over every time the stream was opened.
    received: u64,
    /// How many of them the open stream will repeat.
    repeats: u64,
    taken: bool,
    ended: bool,
    abandoned: bool,
}

/// The rows of one frame as they came.
struct Body {
    compression: u8,
    bytes: Bytes,
}

/// The state of a `DoGet`.
enum Wire {
    Unopened,
    Open(Box<Streaming<FlightData>>),
    Failed(Broken),
}

/// Why a stream broke.
#[derive(Clone)]
struct Broken {
    text: String,
    /// The map partition, when the other side named one.
    map: Option<u32>,
    /// Whether opening the stream again may help.
    again: bool,
    /// Whether the other side answered with the query's own error, and did not just go away.
    answered: bool,
}

impl Broken {
    fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            map: None,
            again: true,
            answered: false,
        }
    }

    fn of(status: &Status) -> Self {
        let named = matches!(status.code(), Code::DataLoss | Code::FailedPrecondition);
        let map = <[u8; 4]>::try_from(status.details()).map(u32::from_le_bytes);
        Self {
            text: status_text(status),
            map: map.ok().filter(|_| named),
            again: !named,
            answered: matches!(status.code(), Code::Aborted | Code::NotFound),
        }
    }
}

/// One `DoGet`, shared by the readers of the map partitions it carries. Whichever reader needs a message pulls the
/// next one off the wire and leaves it in the queue of the partition it belongs to.
///
/// A stream of map outputs that breaks is opened again for the partitions still missing. The output of one attempt
/// never changes, so the messages that arrived before come again first, in the same order, and are skipped.
pub struct PeerStream {
    channel: Channel,
    ticket: RowTicket,
    address: String,
    wire: tokio::sync::Mutex<Wire>,
    queues: Mutex<BTreeMap<u32, Queue>>,
    ahead: Arc<Ahead>,
    /// The worker that holds the map outputs, and where to note that they cannot be read. None for the rows of a
    /// result: the other side hands them out once, so that stream is never opened again.
    held_by: Option<(u64, LostSlot)>,
    /// Where to count what was read.
    peers: Option<Arc<Peers>>,
}

/// What a reader finds in its queue.
enum Queued {
    Body(Body),
    End,
    Nothing,
}

impl std::fmt::Debug for PeerStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeerStream")
            .field("address", &self.address)
            .field("ticket", &self.ticket)
            .finish_non_exhaustive()
    }
}

impl PeerStream {
    /// A stream that opens on its first read.
    #[must_use]
    pub fn new(channel: Channel, ticket: RowTicket, address: &str) -> Self {
        let queues = ticket.maps.iter().map(|m| (m.map, Queue::default()));
        Self {
            queues: Mutex::new(queues.collect()),
            channel,
            ticket,
            address: address.to_owned(),
            wire: tokio::sync::Mutex::new(Wire::Unopened),
            ahead: Arc::default(),
            held_by: None,
            peers: None,
        }
    }

    /// Whether `map` is on this stream and had no reader until now.
    fn take(&self, map: u32) -> bool {
        lock(&self.queues)
            .get_mut(&map)
            .is_some_and(|q| !std::mem::replace(&mut q.taken, true))
    }

    fn queued(&self, map: u32) -> Queued {
        match lock(&self.queues).get_mut(&map) {
            Some(queue) => match queue.bodies.pop_front() {
                Some(body) => {
                    self.ahead.free(body.bytes.len());
                    Queued::Body(body)
                }
                None if queue.ended => Queued::End,
                None => Queued::Nothing,
            },
            None => Queued::End,
        }
    }

    /// Whether the stream failed with an answer of the other side, which another try would only repeat.
    pub(crate) async fn answered(&self) -> bool {
        matches!(&*self.wire.lock().await, Wire::Failed(broken) if broken.answered)
    }

    /// The next rows of `map`; `None` at its end.
    pub async fn next(&self, map: u32) -> Result<Option<arrow_array::RecordBatch>> {
        loop {
            let mut found = self.queued(map);
            if matches!(found, Queued::Nothing) {
                let mut wire = self.wire.lock().await;
                // Another reader may have queued this partition's message while this one waited for the wire.
                found = self.queued(map);
                if matches!(found, Queued::Nothing) {
                    if let Err(broken) = self.pull(&mut wire).await {
                        return Err(self.unreadable(&broken.text, broken.map));
                    }
                    continue;
                }
            }
            return match found {
                Queued::Body(body) => codec::rows(body.compression, &body.bytes)
                    .map(Some)
                    .map_err(|e| self.unreadable(&e.to_string(), Some(map))),
                Queued::End | Queued::Nothing => Ok(None),
            };
        }
    }

    /// The error of a reader, noted as a lost output when this stream carries map outputs.
    fn unreadable(&self, text: &str, map: Option<u32>) -> krishiv_common::error::KrishivError {
        if let Some((worker, slot)) = &self.held_by {
            note(
                slot,
                LostOutput {
                    exchange: self.ticket.exchange,
                    stage_attempt: self.ticket.stage_attempt,
                    worker: *worker,
                    map,
                },
            );
        }
        internal(format!("rows from {}: {text}", self.address))
    }

    /// Fills the queues before their readers ask, while the task has room. A failure is left for the reader.
    async fn fetch(self: Arc<Self>) {
        loop {
            self.ahead.room().await;
            let mut wire = self.wire.lock().await;
            let wanted = lock(&self.queues)
                .values()
                .any(|q| !q.ended && !q.abandoned);
            if !wanted || self.pull(&mut wire).await.is_err() {
                return;
            }
        }
    }

    /// Takes one new message off the wire and queues it; opens the stream again when it breaks.
    async fn pull(&self, wire: &mut Wire) -> std::result::Result<(), Broken> {
        let mut tries = 0;
        loop {
            match self.message(wire).await {
                Ok((head, bodies)) => {
                    let mut new = head.end && self.end(head.map);
                    for body in bodies {
                        new |= self.queue(head.map, body);
                    }
                    if new {
                        return Ok(());
                    }
                }
                Err(broken) => {
                    tries += 1;
                    if self.held_by.is_none() || !broken.again || tries >= FETCH_TRIES {
                        *wire = Wire::Failed(broken.clone());
                        return Err(broken);
                    }
                    *wire = Wire::Unopened;
                    tokio::time::sleep(Duration::from_millis(100) * tries).await;
                }
            }
        }
    }

    /// Notes the end of a map partition.
    fn end(&self, map: u32) -> bool {
        if let Some(queue) = lock(&self.queues).get_mut(&map) {
            queue.ended = true;
        }
        true
    }

    /// Queues the rows of a frame; false when it repeats one that arrived before.
    fn queue(&self, map: u32, body: Body) -> bool {
        let mut queues = lock(&self.queues);
        let Some(queue) = queues.get_mut(&map) else {
            return true;
        };
        if queue.repeats > 0 {
            queue.repeats -= 1;
            return false;
        } else {
            queue.received += 1;
            if !queue.abandoned {
                self.ahead.add(body.bytes.len());
                queue.bodies.push_back(body);
            }
        }
        true
    }

    /// Opens the stream for the partitions still missing.
    async fn connect(&self) -> std::result::Result<Streaming<FlightData>, Broken> {
        let mut ticket = self.ticket.clone();
        if self.held_by.is_some() {
            let queues = lock(&self.queues);
            let missing = |q: &Queue| !q.ended && !q.abandoned;
            ticket
                .maps
                .retain(|part| queues.get(&part.map).is_some_and(missing));
        }
        let mut client =
            FlightServiceClient::new(self.channel.clone()).max_decoding_message_size(MAX_MESSAGE);
        let stream = client
            .do_get(Ticket::new(ticket.encode_to_vec()))
            .await
            .map_err(|s| Broken::of(&s))?;
        for queue in lock(&self.queues).values_mut() {
            queue.repeats = queue.received;
        }
        Ok(stream.into_inner())
    }

    /// The next message, with the rows it names read from the object store.
    async fn message(
        &self,
        wire: &mut Wire,
    ) -> std::result::Result<(FrameHead, Vec<Body>), Broken> {
        let start = Instant::now();
        let next = async {
            if matches!(wire, Wire::Unopened) {
                *wire = Wire::Open(Box::new(self.connect().await?));
            }
            match wire {
                Wire::Open(stream) => stream.message().await.map_err(|s| Broken::of(&s)),
                Wire::Failed(broken) => Err(Broken {
                    again: false,
                    ..broken.clone()
                }),
                Wire::Unopened => Err(Broken::new("the stream did not open")),
            }
        };
        let data = if self.held_by.is_some() {
            tokio::time::timeout(FETCH_SILENCE, next)
                .await
                .map_err(|_| Broken::new("no message for a minute"))?
        } else {
            // A result has no rows before the query is nearly done.
            next.await
        };
        let data = data?
            .ok_or_else(|| Broken::new("the stream stopped before the end of a map partition"))?;
        let head = FrameHead::decode(data.app_metadata.as_ref())
            .map_err(|e| Broken::new(format!("a message without its head: {e}")))?;
        version::readable("a row message", head.version).map_err(Broken::new)?;
        let compression = u8::try_from(head.compression)
            .map_err(|_| Broken::new(format!("a codec {}", head.compression)))?;
        let mut bytes = data.data_body;
        let mut bodies = Vec::new();
        if let (Some(extent), Some(peers)) = (&head.extent, &self.peers) {
            let get = tokio::time::timeout(FETCH_SILENCE, peers.net.get(extent));
            bytes = get
                .await
                .map_err(|_| Broken::new(format!("{}: no answer for a minute", extent.key)))?
                .map_err(|e| Broken::new(format!("{}: {e}", extent.key)))?;
            bodies = frames(&bytes, head.map, self.ticket.reduce)
                .map_err(|e| Broken::new(format!("{}: {e}", extent.key)))?;
        } else if !head.end {
            if let Some(peers) = &self.peers {
                peers.net.receive(bytes.len()).await;
            }
            bodies.push(Body {
                compression,
                bytes: bytes.clone(),
            });
        }
        if let (Some((worker, _)), Some(peers)) = (&self.held_by, &self.peers) {
            let mut reads = lock(&peers.reads);
            let (count, time) = reads.entry(*worker).or_default();
            *count += bytes.len() as u64;
            *time += start.elapsed();
        }
        Ok((head, bodies))
    }
}

/// The bodies of the frames in `bytes`, which all are rows of `map` for `reduce`.
fn frames(bytes: &Bytes, map: u32, reduce: u32) -> std::result::Result<Vec<Body>, String> {
    let mut bodies = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        let length = frame::body_len(&bytes[at..]).map_err(|e| e.to_string())?;
        let end = at + HEADER_BYTES + length;
        let whole = bytes.get(at..end).ok_or("a frame that is cut off")?;
        let (header, _) = frame::decode(whole).map_err(|e| e.to_string())?;
        if (header.map, header.reduce) != (map, reduce) {
            return Err(format!(
                "a frame of {}/{} instead of {map}/{reduce}",
                header.map, header.reduce
            ));
        }
        bodies.push(Body {
            compression: header.compression,
            bytes: bytes.slice(at + HEADER_BYTES..end),
        });
        at = end;
    }
    Ok(bodies)
}

/// A status as one line.
pub(crate) fn status_text(status: &Status) -> String {
    format!("{:?}: {}", status.code(), status.message())
}

/// Reads one map partition off a [`PeerStream`].
struct PeerReader {
    stream: Arc<PeerStream>,
    map: u32,
}

impl ExchangeReader for PeerReader {
    fn next(&mut self) -> BoxFuture<'_, Result<ExchangeFrame>> {
        Box::pin(async move {
            Ok(match self.stream.next(self.map).await? {
                Some(batch) => ExchangeFrame::Data(batch),
                None => ExchangeFrame::End,
            })
        })
    }
}

impl Drop for PeerReader {
    fn drop(&mut self) {
        if let Some(queue) = lock(&self.stream.queues).get_mut(&self.map) {
            queue.abandoned = true;
            let held = queue.bodies.drain(..).map(|body| body.bytes.len()).sum();
            self.stream.ahead.free(held);
        }
    }
}
