// SPDX-License-Identifier: Apache-2.0
//! An in-process Pub/Sub service over real gRPC connections, with one queue that every subscription name reads.
//!
//! It leases messages as the service does: a message is given to one stream, and comes back when it is refused or when
//! its deadline has passed. It is built on the same message types as the client, so it cannot find a wrong field number;
//! `tests/real_server.rs` runs against another implementation.

use std::collections::{BTreeMap, VecDeque};
use std::convert::Infallible;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures::FutureExt as _;
use futures::future::BoxFuture;
use futures::stream::{BoxStream, StreamExt as _, unfold};
use krishiv_store::egress::{EgressPolicy, EgressScope, PrivateAddresses, ProviderEndpoints};
use tokio::task::JoinHandle;
use tonic::body::Body;
use tonic::server::{Grpc, NamedService};
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Code, Request, Response, Status, Streaming};
use tonic_prost::ProstCodec;
use tower::{Service, service_fn};

use crate::client::method;
use crate::proto::{
    AcknowledgeRequest, Empty, ModifyAckDeadlineRequest, PublishRequest, PublishResponse,
    PubsubMessage, ReceivedMessage, StreamingPullRequest, StreamingPullResponse,
};

/// Text of the server that no error may show.
pub(crate) const SERVER_TEXT: &str = "text-of-the-server";

/// What goes wrong with the next call of a method.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Fault {
    /// The call is refused and does nothing.
    Code(Code),
    /// The call is done, and its answer is lost.
    Lost,
    /// A publish answer lacks an id.
    Short,
}

#[derive(Debug)]
struct Lease {
    message: PubsubMessage,
    until: Instant,
}

#[derive(Debug, Default)]
pub(crate) struct State {
    queue: VecDeque<PubsubMessage>,
    leases: BTreeMap<String, Lease>,
    faults: Vec<(&'static str, Fault)>,
    /// Streams opened before the last cut end.
    cuts: u64,
    last: u64,
    /// The delivery attempt that every message says; zero is what a subscription without a dead-letter topic sends.
    pub(crate) attempt: i32,
    /// The requests that wrote something, in the order of their arrival.
    pub(crate) published: Vec<PublishRequest>,
    /// The first request of each stream.
    pub(crate) streams: Vec<StreamingPullRequest>,
    /// The routing header of each call.
    pub(crate) routes: Vec<String>,
}

impl State {
    fn fault(&mut self, method: &str) -> Option<Fault> {
        let at = self.faults.iter().position(|(m, _)| *m == method)?;
        Some(self.faults.remove(at).1)
    }

    fn next(&mut self) -> u64 {
        self.last += 1;
        self.last
    }

    fn release(&mut self, expired: impl Fn(&Lease) -> bool) {
        let ids: Vec<String> = self
            .leases
            .iter()
            .filter(|(_, l)| expired(l))
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            if let Some(lease) = self.leases.remove(&id) {
                self.queue.push_back(lease.message);
            }
        }
    }

    /// Leases up to 10 messages.
    fn pull(&mut self, seconds: u64) -> Vec<ReceivedMessage> {
        let now = Instant::now();
        self.release(|lease| lease.until <= now);
        let mut given = Vec::new();
        while given.len() < 10 {
            let Some(message) = self.queue.pop_front() else {
                break;
            };
            let ack_id = format!("ack-{}", self.next());
            let until = now + Duration::from_secs(seconds);
            self.leases.insert(
                ack_id.clone(),
                Lease {
                    message: message.clone(),
                    until,
                },
            );
            given.push(ReceivedMessage {
                ack_id,
                message: Some(message),
                delivery_attempt: self.attempt,
            });
        }
        given
    }
}

type Shared = Arc<Mutex<State>>;

fn locked(state: &Shared) -> MutexGuard<'_, State> {
    state.lock().unwrap()
}

pub(crate) struct Fake {
    state: Shared,
    port: u16,
    task: JoinHandle<()>,
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Fake {
    #[expect(clippy::unused_async, reason = "it needs a running runtime")]
    pub(crate) async fn start() -> Self {
        let incoming = TcpIncoming::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let port = incoming.local_addr().unwrap().port();
        let state = Shared::default();
        let server = Server::builder()
            .add_service(Api::<true>(Arc::clone(&state)))
            .add_service(Api::<false>(Arc::clone(&state)))
            .serve_with_incoming(incoming);
        let task = tokio::spawn(async move { server.await.unwrap() });
        Self { state, port, task }
    }

    /// Options that name this server, and `more`.
    pub(crate) fn options(&self, more: &[(&str, &str)]) -> BTreeMap<String, String> {
        let endpoint = format!("http://127.0.0.1:{}", self.port);
        let all = [("endpoint", endpoint.as_str()), ("projectId", "project-1")];
        let all = all.into_iter().chain(more.iter().copied());
        all.map(|(k, v)| (k.to_owned(), v.to_owned())).collect()
    }

    pub(crate) fn state(&self) -> MutexGuard<'_, State> {
        locked(&self.state)
    }

    pub(crate) fn fault(&self, method: &'static str, fault: Fault) {
        self.state().faults.push((method, fault));
    }

    /// Whether every fault has happened.
    pub(crate) fn faultless(&self) -> bool {
        self.state().faults.is_empty()
    }

    /// Puts a message on the subscription's queue.
    pub(crate) fn offer(&self, message: PubsubMessage) {
        let mut state = self.state();
        let message_id = state.next().to_string();
        let publish_time = Some(prost_types::Timestamp {
            seconds: 1_800_000_000,
            nanos: 5_000,
        });
        state.queue.push_back(PubsubMessage {
            message_id,
            publish_time,
            ..message
        });
    }

    /// Ends every open stream.
    pub(crate) fn cut(&self) {
        self.state().cuts += 1;
    }

    /// Lets every deadline pass.
    pub(crate) fn expire(&self) {
        self.state().release(|_| true);
    }

    /// The messages that are not acknowledged, given out or not.
    pub(crate) fn unacknowledged(&self) -> usize {
        let state = self.state();
        state.queue.len() + state.leases.len()
    }

    /// The messages that are given out.
    pub(crate) fn leased(&self) -> usize {
        self.state().leases.len()
    }

    pub(crate) async fn until(&self, what: &str, done: impl Fn(&Self) -> bool) {
        for _ in 0..1_000 {
            if done(self) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("waited too long for {what}");
    }
}

/// Egress rules that allow the loopback address.
pub(crate) fn scope() -> EgressScope {
    let policy = EgressPolicy::new(
        PrivateAddresses::Allow,
        Vec::new(),
        ProviderEndpoints::default(),
    );
    Arc::new(policy).scope(Vec::<String>::new())
}

/// The publisher service, or the subscriber service.
#[derive(Clone)]
struct Api<const PUBLISHER: bool>(Shared);

impl NamedService for Api<true> {
    const NAME: &'static str = "google.pubsub.v1.Publisher";
}

impl NamedService for Api<false> {
    const NAME: &'static str = "google.pubsub.v1.Subscriber";
}

/// Runs a call, with the fault that waits for its method.
fn done<A>(state: &Shared, method: &str, call: impl FnOnce(&mut State) -> A) -> Result<A, Status> {
    let mut state = locked(state);
    match state.fault(method) {
        Some(Fault::Code(code)) => Err(Status::new(code, SERVER_TEXT)),
        Some(Fault::Lost) => {
            call(&mut state);
            Err(Status::unavailable(SERVER_TEXT))
        }
        Some(Fault::Short) | None => Ok(call(&mut state)),
    }
}

fn publish(state: &Shared, request: PublishRequest) -> Result<Response<PublishResponse>, Status> {
    // The service refuses a request with several ordering keys.
    let mut keys = request.messages.iter().map(|m| &m.ordering_key);
    if let Some(first) = keys.next()
        && keys.any(|key| key != first)
    {
        return Err(Status::invalid_argument(SERVER_TEXT));
    }
    let short = matches!(locked(state).faults.first(), Some((_, Fault::Short)));
    done(state, method::PUBLISH, |state| {
        let count = request.messages.len() - usize::from(short);
        let message_ids = (0..count).map(|_| state.next().to_string()).collect();
        state.published.push(request);
        Response::new(PublishResponse { message_ids })
    })
}

type Pulls = BoxStream<'static, Result<StreamingPullResponse, Status>>;

async fn pull(
    state: Shared,
    mut requests: Streaming<StreamingPullRequest>,
) -> Result<Response<Pulls>, Status> {
    let first = requests.message().await?;
    let first = first.ok_or_else(|| Status::invalid_argument(SERVER_TEXT))?;
    let seconds = u64::try_from(first.stream_ack_deadline_seconds).unwrap();
    let cuts = done(&state, method::STREAMING_PULL, |state| {
        state.streams.push(first);
        state.cuts
    })?;
    // `requests` is held: the client's half stays open as long as the stream does.
    let pulls = unfold(Some((state, requests)), move |open| async move {
        let (state, requests) = open?;
        loop {
            {
                let mut now = locked(&state);
                if now.cuts != cuts {
                    return Some((Err(Status::unavailable(SERVER_TEXT)), None));
                }
                let received_messages = now.pull(seconds);
                if !received_messages.is_empty() {
                    drop(now);
                    let answer = StreamingPullResponse { received_messages };
                    return Some((Ok(answer), Some((state, requests))));
                }
            }
            tokio::time::sleep(Duration::from_millis(3)).await;
        }
    });
    Ok(Response::new(pulls.boxed()))
}

impl<const PUBLISHER: bool> Service<http::Request<Body>> for Api<PUBLISHER> {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<'static, Result<Self::Response, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let state = Arc::clone(&self.0);
        if let Some(route) = request.headers().get("x-goog-request-params") {
            let route = route.to_str().unwrap().to_owned();
            locked(&state).routes.push(route);
        }
        let path = request.uri().path().to_owned();
        async move {
            let answer = match path.as_str() {
                method::PUBLISH => {
                    let call = service_fn(move |request: Request<PublishRequest>| {
                        std::future::ready(publish(&state, request.into_inner()))
                    });
                    // The service takes larger requests than tonic does by default.
                    Grpc::new(ProstCodec::default())
                        .max_decoding_message_size(10_000_000)
                        .unary(call, request)
                        .await
                }
                method::ACKNOWLEDGE => {
                    let call = service_fn(move |request: Request<AcknowledgeRequest>| {
                        std::future::ready(done(&state, method::ACKNOWLEDGE, |state| {
                            for id in request.into_inner().ack_ids {
                                state.leases.remove(&id);
                            }
                            Response::new(Empty {})
                        }))
                    });
                    Grpc::new(ProstCodec::default()).unary(call, request).await
                }
                method::MODIFY_ACK_DEADLINE => {
                    let call = service_fn(move |request: Request<ModifyAckDeadlineRequest>| {
                        std::future::ready(done(&state, method::MODIFY_ACK_DEADLINE, |state| {
                            let request = request.into_inner();
                            let seconds = u64::try_from(request.ack_deadline_seconds).unwrap();
                            for id in &request.ack_ids {
                                if let Some(lease) = state.leases.get_mut(id) {
                                    lease.until = Instant::now() + Duration::from_secs(seconds);
                                }
                            }
                            Response::new(Empty {})
                        }))
                    });
                    Grpc::new(ProstCodec::default()).unary(call, request).await
                }
                method::STREAMING_PULL => {
                    let call =
                        service_fn(move |request: Request<Streaming<StreamingPullRequest>>| {
                            pull(Arc::clone(&state), request.into_inner())
                        });
                    Grpc::new(ProstCodec::default())
                        .streaming(call, request)
                        .await
                }
                _ => Status::unimplemented("").into_http(),
            };
            Ok(answer)
        }
        .boxed()
    }
}
