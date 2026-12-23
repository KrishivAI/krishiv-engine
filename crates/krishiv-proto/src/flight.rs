// SPDX-License-Identifier: Apache-2.0
//! Rows between processes: Arrow Flight `DoGet` from the outputs a worker holds, and the exchange a task reads and
//! writes through.
//!
//! One `DoGet` carries every map partition a worker holds for one reduce partition. Each message names its map
//! partition, and an explicit end message closes each one, so a stream that stops early is an error and never a
//! short result.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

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
use krishiv_shuffle::LocalShuffle;
use krishiv_shuffle::frame::{batch_body, body_batch};
use prost::Message as _;
use tokio::net::TcpListener;
use tokio::runtime::Handle;
use tokio::sync::mpsc;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request, Response, Status, Streaming};

use crate::messages::{self, MAX_MESSAGE, Node, NodeServer};
use crate::{Result, internal};

/// How many messages one `DoGet` holds before the reader takes them.
const STREAM_DEPTH: usize = 2;

/// The bytes one stream may have in flight.
const STREAM_WINDOW: u32 = 1 << 20;

/// The bytes one connection may have in flight: no limit but the streams' own, so a slow stream never holds back
/// the others on its connection.
const CONNECTION_WINDOW: u32 = (1 << 31) - 1;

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

/// What a message of a `DoGet` stream carries: rows of one map partition, or its end.
#[derive(Clone, Copy, PartialEq, prost::Message)]
struct FrameHead {
    #[prost(uint32, tag = "1")]
    map: u32,
    #[prost(bool, tag = "2")]
    end: bool,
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
        app_metadata: FrameHead { map, end: false }.encode_to_vec().into(),
        data_body: body.into(),
        ..FlightData::default()
    })
}

/// The end of `map`.
#[must_use]
pub fn end_message(map: u32) -> FlightData {
    FlightData {
        app_metadata: FrameHead { map, end: true }.encode_to_vec().into(),
        ..FlightData::default()
    }
}

/// What a process answers a `DoGet` with.
pub trait RowSource: Send + Sync + 'static {
    /// Sends what `ticket` asks for; an error goes to the reader as the stream's last item.
    fn get(&self, ticket: RowTicket, tx: RowSender) -> BoxFuture<'static, ()>;
}

/// Sends the map outputs `ticket` names from `shuffle`.
pub async fn send_outputs(
    shuffle: &LocalShuffle,
    ticket: &RowTicket,
    tx: &RowSender,
) -> std::result::Result<(), Status> {
    let exchange = ExchangeId(ticket.exchange);
    let committed = shuffle.committed(exchange, ticket.stage_attempt);
    for part in &ticket.maps {
        if committed.get(&part.map) != Some(&part.attempt) {
            return Err(Status::failed_precondition(format!(
                "exchange {} attempt {}: map partition {} attempt {} is not held here",
                ticket.exchange, ticket.stage_attempt, part.map, part.attempt
            )));
        }
    }
    for part in &ticket.maps {
        let failed = |e| Status::data_loss(format!("map partition {}: {e}", part.map));
        let mut reader = shuffle
            .reader(exchange, ticket.stage_attempt, part.map, ticket.reduce)
            .map_err(failed)?;
        loop {
            let message = match reader.next().await.map_err(failed)? {
                ExchangeFrame::Data(batch) => rows_message(part.map, &batch)?,
                ExchangeFrame::End => break,
            };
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
    stop: impl Future<Output = ()>,
) -> Result<()> {
    let node = NodeServer::new(node)
        .max_decoding_message_size(MAX_MESSAGE)
        .max_encoding_message_size(MAX_MESSAGE);
    let flight = FlightServiceServer::new(RowService { rows })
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

/// The Flight service of a process: only `DoGet`.
struct RowService {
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
        _: Request<Streaming<FlightData>>,
    ) -> std::result::Result<Response<Self::DoExchangeStream>, Status> {
        unimplemented("DoExchange")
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
        let (tx, rx) = mpsc::channel(STREAM_DEPTH);
        tokio::spawn(self.rows.get(ticket, tx));
        let rows = futures::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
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
        }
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
    attempt: u32,
    worker: u64,
    address: Arc<str>,
}

/// Where the map outputs a stage reads are.
#[derive(Debug, Default)]
pub struct Outputs(HashMap<(u64, u32), BTreeMap<u32, Output>>);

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
                        attempt: map.attempt,
                        worker: map.worker,
                        address: Arc::clone(address),
                    },
                );
            }
            outputs.insert((exchange.exchange, exchange.stage_attempt), maps);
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
}

impl TaskExchange {
    /// An exchange with no stream open yet.
    #[must_use]
    pub fn new(
        local: Option<(u64, Arc<LocalShuffle>)>,
        query: u64,
        outputs: Arc<Outputs>,
        peers: Arc<Peers>,
    ) -> Self {
        Self {
            local,
            query,
            outputs,
            peers,
            streams: Mutex::new(HashMap::new()),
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
        stage_attempt: u32,
        map: u32,
        reduce: u32,
    ) -> Result<Box<dyn ExchangeReader>> {
        let missing = || {
            internal(format!(
                "no recorded output of exchange {} attempt {stage_attempt}, map partition {map}",
                exchange.0
            ))
        };
        let maps = self
            .outputs
            .0
            .get(&(exchange.0, stage_attempt))
            .ok_or_else(missing)?;
        let output = maps.get(&map).ok_or_else(missing)?;
        if let Some((worker, shuffle)) = &self.local
            && *worker == output.worker
        {
            return shuffle.reader(exchange, stage_attempt, map, reduce);
        }
        let open = |maps: Vec<MapPart>| -> Result<Arc<PeerStream>> {
            let ticket = RowTicket {
                query: self.query,
                exchange: exchange.0,
                stage_attempt,
                reduce,
                maps,
                result_key: String::new(),
            };
            let channel = self.peers.channel(&output.address)?;
            Ok(Arc::new(PeerStream::new(channel, ticket, &output.address)))
        };
        let shared = {
            let mut streams = lock(&self.streams);
            let key = (exchange.0, stage_attempt, reduce, output.worker);
            if let Some(stream) = streams.get(&key) {
                Arc::clone(stream)
            } else {
                let held = maps.iter().filter(|(_, o)| o.worker == output.worker);
                let stream = open(held.map(|(&map, o)| part(map, o)).collect())?;
                streams.insert(key, Arc::clone(&stream));
                stream
            }
        };
        // A partition read twice gets a stream of its own: the shared one hands each message out once.
        let stream = if shared.take(map) {
            shared
        } else {
            let own = open(vec![part(map, output)])?;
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

/// The messages of one map partition that arrived while another partition's reader held the stream.
#[derive(Default)]
struct Queue {
    bodies: VecDeque<Bytes>,
    taken: bool,
    ended: bool,
    abandoned: bool,
}

/// The state of a `DoGet`.
enum Wire {
    Unopened,
    Open(Box<Streaming<FlightData>>),
    Failed(String),
}

/// One `DoGet`, shared by the readers of the map partitions it carries. Whichever reader needs a message pulls the
/// next one off the wire and leaves it in the queue of the partition it belongs to.
pub struct PeerStream {
    channel: Channel,
    ticket: RowTicket,
    address: String,
    wire: tokio::sync::Mutex<Wire>,
    queues: Mutex<BTreeMap<u32, Queue>>,
}

/// What a reader finds in its queue.
enum Queued {
    Body(Bytes),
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
                Some(body) => Queued::Body(body),
                None if queue.ended => Queued::End,
                None => Queued::Nothing,
            },
            None => Queued::End,
        }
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
                    self.pull(&mut wire).await?;
                    continue;
                }
            }
            return match found {
                Queued::Body(body) => body_batch(&body)
                    .map(Some)
                    .map_err(|e| internal(format!("rows from {}: {e}", self.address))),
                Queued::End | Queued::Nothing => Ok(None),
            };
        }
    }

    /// Takes one message off the wire and queues it.
    async fn pull(&self, wire: &mut Wire) -> Result<()> {
        match self.message(wire).await {
            Ok((head, body)) => {
                if let Some(queue) = lock(&self.queues).get_mut(&head.map) {
                    if head.end {
                        queue.ended = true;
                    } else if !queue.abandoned {
                        queue.bodies.push_back(body);
                    }
                }
                Ok(())
            }
            Err(error) => {
                let failed = internal(format!("rows from {}: {error}", self.address));
                *wire = Wire::Failed(error);
                Err(failed)
            }
        }
    }

    async fn message(&self, wire: &mut Wire) -> std::result::Result<(FrameHead, Bytes), String> {
        if matches!(wire, Wire::Unopened) {
            let mut client = FlightServiceClient::new(self.channel.clone())
                .max_decoding_message_size(MAX_MESSAGE);
            let ticket = Ticket::new(self.ticket.encode_to_vec());
            let stream = client.do_get(ticket).await.map_err(|s| status_text(&s))?;
            *wire = Wire::Open(Box::new(stream.into_inner()));
        }
        let stream = match wire {
            Wire::Open(stream) => stream,
            Wire::Failed(error) => return Err(error.clone()),
            Wire::Unopened => return Err("the stream did not open".to_owned()),
        };
        let data = stream
            .message()
            .await
            .map_err(|s| status_text(&s))?
            .ok_or("the stream stopped before the end of a map partition")?;
        let head = FrameHead::decode(data.app_metadata.as_ref())
            .map_err(|e| format!("a message without its head: {e}"))?;
        Ok((head, data.data_body))
    }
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
            queue.bodies.clear();
        }
    }
}
