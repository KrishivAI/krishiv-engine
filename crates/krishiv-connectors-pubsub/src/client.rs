// SPDX-License-Identifier: Apache-2.0
//! The gRPC client: one HTTP/2 connection, opened on first use and again after a failure.

use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use futures::Stream;
use http::uri::PathAndQuery;
use hyper_util::rt::TokioIo;
use krishiv_store::egress::EgressScope;
use tonic::client::Grpc;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{Channel, Endpoint, Uri};
use tonic::{Request, Streaming};
use tonic_prost::ProstCodec;

use crate::auth::{Auth, Login};
use crate::connect::{self, Node};
use crate::error::PubsubError;
use crate::proto::{StreamingPullRequest, StreamingPullResponse};

/// The methods this client calls.
pub(crate) mod method {
    pub(crate) const PUBLISH: &str = "/google.pubsub.v1.Publisher/Publish";
    pub(crate) const STREAMING_PULL: &str = "/google.pubsub.v1.Subscriber/StreamingPull";
    pub(crate) const ACKNOWLEDGE: &str = "/google.pubsub.v1.Subscriber/Acknowledge";
    pub(crate) const MODIFY_ACK_DEADLINE: &str = "/google.pubsub.v1.Subscriber/ModifyAckDeadline";
}

/// The largest answer read. One pull response holds many messages of up to 10 MB.
const LARGEST_ANSWER: usize = 64 << 20;
/// An idle connection is checked this often, and is lost without an answer in the same time.
const KEEP_ALIVE: Duration = Duration::from_secs(30);

/// Where the service is and how to talk to it.
#[derive(Debug, Clone)]
pub(crate) struct Settings {
    pub(crate) node: Node,
    pub(crate) tls: bool,
    pub(crate) login: Login,
    /// The longest wait for one answer, and for one connection.
    pub(crate) timeout: Duration,
    /// How long failures that can pass are retried.
    pub(crate) reconnect: Duration,
}

/// What a request is about: the field that names it, and the name. The service routes by it.
pub(crate) type Route<'a> = (&'static str, &'a str);

/// The service.
#[derive(Debug)]
pub(crate) struct Service {
    settings: Settings,
    scope: EgressScope,
    auth: Auth,
    /// Made on first use, because making it needs a running tokio runtime.
    channel: OnceLock<Channel>,
}

impl Service {
    pub(crate) fn new(settings: Settings, scope: EgressScope) -> Self {
        Self {
            auth: Auth::new(settings.login.clone(), scope.clone()),
            settings,
            scope,
            channel: OnceLock::new(),
        }
    }

    pub(crate) fn settings(&self) -> &Settings {
        &self.settings
    }

    fn channel(&self) -> Result<Channel, PubsubError> {
        if let Some(channel) = self.channel.get() {
            return Ok(channel.clone());
        }
        let unusable = |e: tonic::transport::Error| PubsubError::Client {
            reason: "the endpoint cannot be used",
            detail: e.to_string(),
        };
        let node = self.settings.node.clone();
        // The connector below does the TLS, so the address stays `http`; the origin is what the
        // server sees.
        let origin = format!(
            "{}://{node}",
            if self.settings.tls { "https" } else { "http" }
        );
        let origin: Uri = origin
            .parse()
            .map_err(|_| PubsubError::client("the endpoint cannot be used"))?;
        let endpoint = Endpoint::from_shared(format!("http://{node}"))
            .and_then(|e| e.user_agent(concat!("krishiv/", env!("CARGO_PKG_VERSION"))))
            .map_err(unusable)?
            .origin(origin)
            .http2_keep_alive_interval(KEEP_ALIVE)
            .keep_alive_timeout(KEEP_ALIVE)
            .keep_alive_while_idle(true);
        let tls = if self.settings.tls {
            Some(Arc::new(connect::tls()?))
        } else {
            None
        };
        let (scope, timeout) = (self.scope.clone(), self.settings.timeout);
        let connector = tower::service_fn(move |_: Uri| {
            let (node, tls, scope) = (node.clone(), tls.clone(), scope.clone());
            async move {
                tokio::time::timeout(timeout, connect::open(&node, tls.as_ref(), &scope))
                    .await
                    .map_err(|_| PubsubError::Timeout)
                    .and_then(|opened| opened)
                    .map(TokioIo::new)
            }
        });
        Ok(self
            .channel
            .get_or_init(|| endpoint.connect_with_connector_lazy(connector))
            .clone())
    }

    /// The client and the metadata of one request, once the connection takes it.
    async fn prepare(&self, route: Route<'_>) -> Result<(Grpc<Channel>, Metadata), PubsubError> {
        let bearer = self.auth.bearer().await?;
        let (key, name) = route;
        let routing = MetadataValue::try_from(format!("{key}={}", percent_encoded(name)))
            .map_err(|_| PubsubError::client("the name cannot be sent in a header"))?;
        let mut grpc = Grpc::new(self.channel()?).max_decoding_message_size(LARGEST_ANSWER);
        grpc.ready()
            .await
            .map_err(|e| PubsubError::status(&tonic::Status::from_error(e.into())))?;
        Ok((grpc, Metadata { bearer, routing }))
    }

    /// Sends one request and waits for its answer, in the time the settings give.
    pub(crate) async fn call<Q, A>(
        &self,
        method: &'static str,
        route: Route<'_>,
        request: Q,
    ) -> Result<A, PubsubError>
    where
        Q: prost::Message + 'static,
        A: prost::Message + Default + 'static,
    {
        let answer = async {
            let (mut grpc, metadata) = self.prepare(route).await?;
            grpc.unary(
                metadata.request(request),
                PathAndQuery::from_static(method),
                ProstCodec::<Q, A>::default(),
            )
            .await
            .map(tonic::Response::into_inner)
            .map_err(|status| PubsubError::status(&status))
        };
        tokio::time::timeout(self.settings.timeout, answer)
            .await
            .map_err(|_| PubsubError::Timeout)?
    }

    /// As [`Service::call`], again after a failure that can pass, until the reconnect time is over.
    pub(crate) async fn call_until_done<Q, A>(
        &self,
        method: &'static str,
        route: Route<'_>,
        request: Q,
    ) -> Result<A, PubsubError>
    where
        Q: prost::Message + Clone + 'static,
        A: prost::Message + Default + 'static,
    {
        let started = Instant::now();
        let mut attempt = 0;
        loop {
            match self.call(method, route, request.clone()).await {
                Err(e) if e.is_transient() && started.elapsed() < self.settings.reconnect => {
                    attempt += 1;
                    tracing::debug!(
                        method,
                        attempt,
                        error = %e,
                        detail = e.log_detail(),
                        "a Pub/Sub request failed and is sent again"
                    );
                    tokio::time::sleep(connect::pause(attempt)).await;
                }
                done => return done,
            }
        }
    }

    /// Opens a pull stream. The server may answer only with its first message, so this has no
    /// time limit.
    pub(crate) async fn pull(
        &self,
        subscription: &str,
        requests: impl Stream<Item = StreamingPullRequest> + Send + 'static,
    ) -> Result<Streaming<StreamingPullResponse>, PubsubError> {
        let ready = self.prepare(("subscription", subscription));
        let (mut grpc, metadata) = tokio::time::timeout(self.settings.timeout, ready)
            .await
            .map_err(|_| PubsubError::Timeout)??;
        grpc.streaming(
            metadata.request(requests),
            PathAndQuery::from_static(method::STREAMING_PULL),
            ProstCodec::<StreamingPullRequest, StreamingPullResponse>::default(),
        )
        .await
        .map(tonic::Response::into_inner)
        .map_err(|status| PubsubError::status(&status))
    }
}

/// The metadata of one request.
struct Metadata {
    bearer: Option<MetadataValue<Ascii>>,
    routing: MetadataValue<Ascii>,
}

impl Metadata {
    fn request<T>(self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        let metadata = request.metadata_mut();
        metadata.insert("x-goog-request-params", self.routing);
        if let Some(bearer) = self.bearer {
            metadata.insert("authorization", bearer);
        }
        request
    }
}

/// `name` with every byte outside the unreserved characters of a URL percent-encoded.
fn percent_encoded(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 8);
    for b in name.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            out.push(char::from(b));
        } else {
            out.push('%');
            for digit in [b >> 4, b & 15] {
                out.extend(char::from_digit(u32::from(digit), 16).map(|c| c.to_ascii_uppercase()));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_is_encoded_for_the_routing_header() {
        assert_eq!(
            percent_encoded("projects/p-1/topics/a_b~c.d+e%"),
            "projects%2Fp-1%2Ftopics%2Fa_b~c.d%2Be%25"
        );
    }
}
