// SPDX-License-Identifier: Apache-2.0
//! The remote stream channel over Arrow Flight `DoExchange` (0.4 S0 §1.3,
//! S1): one `DoExchange` call per input (query, generation, edge, from,
//! to). Internal: no stability promise (ADR 0026).
//!
//! A [`WireMessage`] is one `FlightData`: `meta` is its `app_metadata`,
//! `body` its `data_body`; `data_header` stays empty (the body is a whole
//! Arrow IPC stream, [`stream_wire`]). The sender's first message (`Hello`)
//! carries the input's [`StreamInputKey`] as a command descriptor.
//!
//! - **Receiving host.** It registers each remote input's
//!   [`BridgedInput`] in its [`StreamInputs`] and serves
//!   [`StreamExchangeService`]. A call takes the input of its key out of
//!   the registry and runs [`bridge`] over the call; the bridge is polled by
//!   the response stream, so a cancelled call drops the input and the
//!   receiver fails the epoch. A key that is not registered (or already
//!   taken) fails the call with `NOT_FOUND`.
//! - **Sending host.** [`connect`] opens the call and returns a
//!   [`RemoteSender`].
//! - **Close.** The bridge ends the response once it queued `End`; the
//!   sender reads until then ([`RemoteSender`]'s close rule), so the call
//!   completes cleanly on both sides.
//! - **Message size.** Credit bounds every `Data` message but an oversized
//!   row's, so neither side caps the decoded message size
//!   ([`MAX_MESSAGE_BYTES`]); the receiver's reservation still charges it.
//! - **Not yet mountable.** The service checks no caller: whoever knows an
//!   input's key can take it and feed it rows. Nothing mounts it yet; before
//!   a worker does (S3), it must require the cluster's worker
//!   authentication and cap the message size at what a configured largest
//!   row still passes (S1 review finding 6, recorded in the S0 design).
//!
//! [`stream_wire`]: crate::stream_wire

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::flight_service_client::FlightServiceClient;
use arrow_flight::flight_service_server::{FlightService, FlightServiceServer};
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use futures::channel::mpsc;
use futures::future::BoxFuture;
use futures::stream::{self, BoxStream};
use futures::{SinkExt as _, StreamExt as _};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::exchange::stream::{BridgedInput, StreamChannelConfig};
use krishiv_types::stream::{EdgeId, QueryId};
use tonic::transport::Channel;
use tonic::{Request, Response, Status, Streaming};

use crate::stream_remote::{RemoteSender, WireRx, WireTx, bridge};
use crate::stream_wire::WireMessage;

type Result<T> = std::result::Result<T, KrishivError>;

/// The largest message either side decodes: unbounded, see the module docs.
pub const MAX_MESSAGE_BYTES: usize = usize::MAX;

/// The version of [`StreamInputKey`]'s encoding.
const KEY_VERSION: u8 = 1;
/// Version, query, generation, edge, from, to.
const KEY_LEN: usize = 1 + 16 + 4 + 4 + 4 + 4;

fn internal(message: String) -> KrishivError {
    InternalError { message }.into()
}

/// The input a `DoExchange` call carries: input `from` of task `to` on
/// `edge`, in one generation of one query (S0 §5).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StreamInputKey {
    /// The streaming query.
    pub query: QueryId,
    /// The query's generation: a restored run opens new calls, and a call
    /// of an older generation finds no input. `u32`, as in S0's acks.
    pub generation: u32,
    /// The exchange edge.
    pub edge: EdgeId,
    /// The sending task's partition.
    pub from: u32,
    /// The receiving task's partition.
    pub to: u32,
}

impl StreamInputKey {
    /// The command bytes: `[1, query u128, generation u32, edge u32, from
    /// u32, to u32]`, little-endian.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(KEY_LEN);
        out.push(KEY_VERSION);
        out.extend_from_slice(&self.query.0.to_le_bytes());
        out.extend_from_slice(&self.generation.to_le_bytes());
        out.extend_from_slice(&self.edge.0.to_le_bytes());
        out.extend_from_slice(&self.from.to_le_bytes());
        out.extend_from_slice(&self.to.to_le_bytes());
        out
    }

    /// Reads [`encode`](Self::encode)'s bytes; `None` for any other.
    #[must_use]
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        if bytes.len() != KEY_LEN || bytes[0] != KEY_VERSION {
            return None;
        }
        let query = u128::from_le_bytes(bytes[1..17].try_into().ok()?);
        let generation = u32::from_le_bytes(bytes[17..21].try_into().ok()?);
        let u32_at = |at: usize| -> Option<u32> {
            Some(u32::from_le_bytes(bytes[at..at + 4].try_into().ok()?))
        };
        Some(Self {
            query: QueryId(query),
            generation,
            edge: EdgeId(u32_at(21)?),
            from: u32_at(25)?,
            to: u32_at(29)?,
        })
    }

    fn descriptor(&self) -> FlightDescriptor {
        FlightDescriptor::new_cmd(self.encode())
    }

    fn from_descriptor(descriptor: Option<&FlightDescriptor>) -> Option<Self> {
        let d = descriptor?;
        if d.r#type != DescriptorType::Cmd as i32 {
            return None;
        }
        Self::decode(&d.cmd)
    }
}

fn to_flight(msg: WireMessage) -> FlightData {
    FlightData {
        app_metadata: msg.meta.into(),
        data_body: msg.body.into(),
        ..FlightData::default()
    }
}

fn from_flight(data: FlightData) -> WireMessage {
    WireMessage {
        meta: data.app_metadata.into(),
        body: data.data_body.into(),
    }
}

fn status_error(what: &str, status: &Status) -> KrishivError {
    internal(format!(
        "stream exchange: {what}: {} ({})",
        status.message(),
        status.code()
    ))
}

/// How the receiving host words a call for an input it does not hold.
const NO_INPUT: &str = "waits for a call";

/// Whether [`connect`] failed because the receiving host has no such input:
/// not registered yet, taken already, or dropped with its query. A caller
/// that may come before the receiver tries again.
#[must_use]
pub fn no_such_input(error: &KrishivError) -> bool {
    error.to_string().contains(NO_INPUT)
}

/// Sends `FlightData` into a call's request or response stream. The first
/// message carries `descriptor`, if any.
struct FlightTx<T> {
    tx: mpsc::Sender<T>,
    descriptor: Option<FlightDescriptor>,
    wrap: fn(FlightData) -> T,
}

impl<T: Send> WireTx for FlightTx<T> {
    fn send(&mut self, msg: WireMessage) -> BoxFuture<'_, Result<()>> {
        let mut data = to_flight(msg);
        data.flight_descriptor = self.descriptor.take();
        let item = (self.wrap)(data);
        Box::pin(async move {
            self.tx
                .send(item)
                .await
                .map_err(|_| internal("stream exchange: the call is closed".to_owned()))
        })
    }
}

/// Reads `FlightData` from a call; `first` is a message already read.
struct FlightRx {
    first: Option<WireMessage>,
    stream: BoxStream<'static, std::result::Result<FlightData, Status>>,
}

impl WireRx for FlightRx {
    fn recv(&mut self) -> BoxFuture<'_, Result<Option<WireMessage>>> {
        Box::pin(async move {
            if let Some(msg) = self.first.take() {
                return Ok(Some(msg));
            }
            match self.stream.next().await {
                Some(Ok(data)) => Ok(Some(from_flight(data))),
                Some(Err(status)) => Err(status_error("the call failed", &status)),
                None => Ok(None),
            }
        })
    }
}

/// The receiving host's remote inputs that wait for their sender's call.
#[derive(Debug, Clone, Default)]
pub struct StreamInputs {
    inner: Arc<Mutex<HashMap<StreamInputKey, BridgedInput>>>,
}

impl StreamInputs {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<StreamInputKey, BridgedInput>> {
        // A panic while holding the lock leaves the map whole (every
        // operation is one insert or remove).
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Registers the input `key` names, for the call that will carry it.
    ///
    /// # Errors
    /// `key` is registered already.
    pub fn register(&self, key: StreamInputKey, input: BridgedInput) -> Result<()> {
        let mut map = self.lock();
        if map.contains_key(&key) {
            return Err(internal(format!(
                "stream exchange: input {key:?} is registered already"
            )));
        }
        map.insert(key, input);
        Ok(())
    }

    /// Drops every input of `query` that no call took yet, in every
    /// generation up to `generation`, so their receivers fail the epoch;
    /// returns how many.
    pub fn drop_until(&self, query: QueryId, generation: u32) -> usize {
        let mut map = self.lock();
        let before = map.len();
        map.retain(|k, _| k.query != query || k.generation > generation);
        before - map.len()
    }

    /// How many inputs wait for a call.
    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().len()
    }

    /// Whether no input waits for a call.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    fn take(&self, key: &StreamInputKey) -> Option<BridgedInput> {
        self.lock().remove(key)
    }
}

/// The receiving host's Flight service: `DoExchange` only, every other
/// method is `UNIMPLEMENTED`.
#[derive(Debug, Clone)]
pub struct StreamExchangeService {
    inputs: StreamInputs,
}

impl StreamExchangeService {
    /// A service over `inputs`.
    #[must_use]
    pub fn new(inputs: StreamInputs) -> Self {
        Self { inputs }
    }

    /// The tonic server for this service, decoding messages of any size.
    #[must_use]
    pub fn into_server(self) -> FlightServiceServer<Self> {
        FlightServiceServer::new(self).max_decoding_message_size(MAX_MESSAGE_BYTES)
    }
}

/// Runs one call: reads the key off the first message, takes its input and
/// bridges it, sending the bridge's messages into `tx`.
async fn serve_call(
    inputs: StreamInputs,
    mut incoming: Streaming<FlightData>,
    tx: mpsc::Sender<std::result::Result<FlightData, Status>>,
) -> std::result::Result<(), Status> {
    let first = match incoming.next().await {
        Some(Ok(first)) => first,
        Some(Err(status)) => return Err(status),
        None => return Err(Status::invalid_argument("stream exchange: an empty call")),
    };
    let key =
        StreamInputKey::from_descriptor(first.flight_descriptor.as_ref()).ok_or_else(|| {
            Status::invalid_argument("stream exchange: the first message names no input")
        })?;
    let input = inputs.take(&key).ok_or_else(|| {
        Status::not_found(format!("stream exchange: no input {key:?} {NO_INPUT}"))
    })?;
    let tx = FlightTx {
        tx,
        descriptor: None,
        wrap: Ok,
    };
    let rx = FlightRx {
        first: Some(from_flight(first)),
        stream: incoming.boxed(),
    };
    bridge(input, Box::new(tx), Box::new(rx), key.from)
        .await
        .map_err(|e| Status::internal(e.to_string()))
}

type ServerStream<T> = BoxStream<'static, std::result::Result<T, Status>>;

fn unimplemented<T>(method: &str) -> std::result::Result<T, Status> {
    Err(Status::unimplemented(format!(
        "stream exchange: {method} is not served"
    )))
}

#[tonic::async_trait]
impl FlightService for StreamExchangeService {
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
        let (tx, rx) = mpsc::channel(1);
        let run = serve_call(self.inputs.clone(), request.into_inner(), tx);
        // The bridge runs while the response is polled: its messages, then
        // its error, if any. A dropped response (a cancelled call) drops it.
        let outcome = stream::once(run).filter_map(|r| async move { r.err().map(Err) });
        let out = stream::select(rx, outcome);
        Ok(Response::new(out.boxed()))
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
        _: Request<Ticket>,
    ) -> std::result::Result<Response<Self::DoGetStream>, Status> {
        unimplemented("DoGet")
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

/// Opens input `key.from` of task `key.to` on the receiving host `channel`
/// points at, with the receiver's budgets: the sending task's
/// [`RemoteSender`].
///
/// # Errors
/// The call or the handshake failed (the receiving host has no such input,
/// or is unreachable).
pub async fn connect(
    channel: Channel,
    key: StreamInputKey,
    config: StreamChannelConfig,
) -> Result<RemoteSender> {
    let mut client = FlightServiceClient::new(channel).max_decoding_message_size(MAX_MESSAGE_BYTES);
    let (tx, requests) = mpsc::channel(1);
    let response = client
        .do_exchange(requests)
        .await
        .map_err(|s| status_error("DoExchange", &s))?;
    let tx = FlightTx {
        tx,
        descriptor: Some(key.descriptor()),
        wrap: std::convert::identity,
    };
    let rx = FlightRx {
        first: None,
        stream: response.into_inner().boxed(),
    };
    RemoteSender::connect(Box::new(tx), Box::new(rx), key.from, config).await
}

#[cfg(test)]
mod tests;
