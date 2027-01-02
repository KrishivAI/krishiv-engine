// SPDX-License-Identifier: Apache-2.0
//! The HTTP side of the client (design P3-lakehouse §5.6): one thread per client runs a current-thread Tokio
//! runtime with an async `reqwest` client, and a call blocks the caller until its answer or its deadline.
//!
//! Why a thread of its own: the `Catalog` trait is synchronous, `reqwest::blocking` panics when it is built or used
//! inside a runtime, and a `Runtime` panics when it is dropped inside one. Here nothing runtime-shaped is ever
//! touched by the caller: it sends a job over a channel and waits on a plain `std` channel with a timeout, so the
//! deadline is exact (a server that trickles bytes is cut at the deadline, not at a per-read timeout) and dropping
//! the client from any thread only closes the channel.
//!
//! Every request goes through the egress policy client (design P3-T067 §5.2, krishiv-store's
//! `PolicyConnector::catalog_client`; no `reqwest::Client` is built here): the egress resolver, no redirect
//! followed (a 3xx is an error naming the catalog), no proxy from the environment (only the admin's egress proxy),
//! `https` only unless the declaration allows `http`, and the request's host checked before it is sent (an address
//! literal never reaches the resolver). On top: `Accept-Encoding: identity` and a refusal of any other
//! `Content-Encoding` (so no body is ever decompressed: the byte limit counts what the parser sees), and a body
//! capped at the response limit while it is read.

use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

#[cfg(feature = "iceberg-rest")]
use crate::sigv4;
use krishiv_common::secret::{SecretString, wipe};
use krishiv_store::PolicyConnector;
#[cfg(feature = "iceberg-rest")]
use reqwest::header::HeaderName;
use reqwest::header::{
    ACCEPT, ACCEPT_ENCODING, AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE, HeaderValue,
};
use url::Url;

use super::error::{HttpError, HttpLimit};

/// One request.
#[derive(Debug)]
pub(crate) struct Request {
    pub(crate) post: bool,
    /// A `PUT`; `post` and `delete` must not be set.
    pub(crate) put: bool,
    /// A `DELETE` (no body); `post` and `put` must not be set.
    pub(crate) delete: bool,
    pub(crate) url: Url,
    pub(crate) bearer: Option<SecretString>,
    /// An `application/x-www-form-urlencoded` body (a token request: it carries the client secret).
    pub(crate) form: Option<SecretString>,
    /// An `application/json` body (a commit request); `post` or `put` must be set.
    pub(crate) json: Option<Vec<u8>>,
    pub(crate) headers: Vec<(&'static str, String)>,
    /// Headers a catalog named for this request, their values secret.
    pub(crate) named_headers: Vec<(String, SecretString)>,
}

impl Request {
    pub(crate) fn get(url: Url) -> Self {
        Self {
            post: false,
            put: false,
            delete: false,
            url,
            bearer: None,
            form: None,
            json: None,
            headers: Vec::new(),
            named_headers: Vec::new(),
        }
    }
}

/// A response that arrived whole, within the limits.
#[derive(Debug)]
pub(crate) struct Response {
    pub(crate) status: u16,
    /// `Retry-After` in delta-seconds (an HTTP date is ignored).
    #[cfg_attr(
        not(feature = "iceberg-rest"),
        expect(
            dead_code,
            reason = "read by Iceberg REST commits; Unity's commits (UC-7) read it next"
        )
    )]
    pub(crate) retry_after: Option<Duration>,
    /// Whether `Cache-Control` says `private`.
    #[cfg_attr(
        not(feature = "session"),
        expect(dead_code, reason = "only the remote signer reads it")
    )]
    pub(crate) cache_private: bool,
    pub(crate) body: Vec<u8>,
}

/// A request that got no whole answer, and whether any of it may have reached the server.
#[derive(Debug)]
pub(crate) struct SendFailure {
    pub(crate) error: HttpError,
    /// `false` only when the request provably never left: refused by the egress policy, a
    /// request that could not be built, a connection that was never made, a deadline passed
    /// before sending. Everything else (a timeout, a reset, an answer refused while read) may
    /// have been delivered.
    #[cfg_attr(
        not(feature = "iceberg-rest"),
        expect(
            dead_code,
            reason = "read by Iceberg REST commits; Unity's commits (UC-7) read it next"
        )
    )]
    pub(crate) sent: bool,
}

impl SendFailure {
    fn unsent(error: HttpError) -> Self {
        Self { error, sent: false }
    }

    fn sent(error: HttpError) -> Self {
        Self { error, sent: true }
    }
}

struct Job {
    request: Request,
    deadline: Instant,
    reply: mpsc::SyncSender<Result<Response, SendFailure>>,
}

/// The HTTP client of one catalog.
#[derive(Debug)]
pub(crate) struct Transport {
    jobs: tokio::sync::mpsc::UnboundedSender<Job>,
}

/// Extra time the caller waits past the deadline for the job's own timeout to answer, before it gives up itself.
const REPLY_GRACE: Duration = Duration::from_millis(500);

impl Transport {
    /// Starts the client thread, named `thread`; requests go out on `connector`'s catalog client.
    #[cfg(any(feature = "unity", feature = "lance-namespace"))]
    pub(crate) fn start(
        thread: &str,
        connector: &PolicyConnector,
        allow_http: bool,
        timeout: Duration,
        max_bytes: usize,
    ) -> Result<Self, HttpError> {
        Self::start_with(thread, connector, allow_http, timeout, max_bytes, None)
    }

    /// Starts the client thread, named `thread`, signing every request with `signer` when one is given.
    pub(crate) fn start_with(
        thread: &str,
        connector: &PolicyConnector,
        allow_http: bool,
        timeout: Duration,
        max_bytes: usize,
        signer: Option<Signer>,
    ) -> Result<Self, HttpError> {
        // Built here, outside any runtime: the policy client needs none to be built, and an error is
        // the caller's at once.
        let client = connector
            .catalog_client(
                timeout,
                allow_http,
                concat!("krishiv/", env!("CARGO_PKG_VERSION")),
            )
            .map_err(|e| HttpError::Client {
                no_tls_roots: krishiv_store::is_missing_tls_roots(&e),
                detail: e.to_string(),
            })?;
        let connector = connector.clone();
        let (jobs, mut rx) = tokio::sync::mpsc::unbounded_channel::<Job>();
        let (ready_tx, ready_rx) = mpsc::sync_channel::<Result<(), HttpError>>(1);
        thread::Builder::new()
            .name(thread.to_owned())
            .spawn(move || {
                let runtime = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(r) => r,
                    Err(e) => {
                        let _ = ready_tx.send(Err(HttpError::Transport(format!("runtime: {e}"))));
                        return;
                    }
                };
                let _ = ready_tx.send(Ok(()));
                runtime.block_on(async move {
                    while let Some(job) = rx.recv().await {
                        let client = client.clone();
                        let connector = connector.clone();
                        let signer = signer.clone();
                        tokio::spawn(async move {
                            let deadline = tokio::time::Instant::from_std(job.deadline);
                            let result = tokio::time::timeout_at(
                                deadline,
                                send(&client, &connector, signer.as_ref(), job.request, max_bytes),
                            )
                            .await
                            .unwrap_or(Err(SendFailure::sent(HttpError::Timeout)));
                            // The caller may have stopped waiting: nothing to do then.
                            let _ = job.reply.send(result);
                        });
                    }
                });
            })
            .map_err(|e| HttpError::Transport(format!("client thread: {e}")))?;
        ready_rx.recv().map_err(|_| {
            HttpError::Transport("the client thread stopped while starting".to_owned())
        })??;
        Ok(Self { jobs })
    }

    /// Sends `request` and waits for the whole response until `deadline`.
    pub(crate) fn call(&self, request: Request, deadline: Instant) -> Result<Response, HttpError> {
        self.call_tracked(request, deadline).map_err(|f| f.error)
    }

    /// [`Self::call`], saying on a failure whether the request may have reached the server (a
    /// commit is never sent twice after one that may have).
    pub(crate) fn call_tracked(
        &self,
        request: Request,
        deadline: Instant,
    ) -> Result<Response, SendFailure> {
        let now = Instant::now();
        if deadline <= now {
            return Err(SendFailure::unsent(HttpError::Timeout));
        }
        let (reply, answer) = mpsc::sync_channel(1);
        self.jobs
            .send(Job {
                request,
                deadline,
                reply,
            })
            .map_err(|_| {
                SendFailure::unsent(HttpError::Transport(
                    "the client thread has stopped".to_owned(),
                ))
            })?;
        match answer.recv_timeout(
            deadline
                .saturating_duration_since(now)
                .saturating_add(REPLY_GRACE),
        ) {
            Ok(result) => result,
            Err(mpsc::RecvTimeoutError::Timeout) => Err(SendFailure::sent(HttpError::Timeout)),
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(SendFailure::sent(
                HttpError::Transport("the client thread has stopped".to_owned()),
            )),
        }
    }
}

fn transport_error(e: reqwest::Error) -> HttpError {
    if e.is_timeout() {
        return HttpError::Timeout;
    }
    // The egress resolver's refusal (a name that resolves to no allowed address) is the policy's, not
    // a connection failure.
    if let Some(refusal) = krishiv_store::egress::EgressRefusal::find_in(&e) {
        return HttpError::Egress(refusal);
    }
    // The detail goes to the log only; the URL is left out all the same (its query names the warehouse).
    let e = e.without_url();
    HttpError::Transport(
        std::error::Error::source(&e).map_or_else(|| e.to_string(), |s| format!("{e}: {s}")),
    )
}

/// `Retry-After` as delta-seconds; an HTTP date (or anything else) is ignored.
fn cache_private(response: &reqwest::Response) -> bool {
    response
        .headers()
        .get_all(reqwest::header::CACHE_CONTROL)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|directive| directive.trim().eq_ignore_ascii_case("private"))
}

fn retry_after(response: &reqwest::Response) -> Option<Duration> {
    response
        .headers()
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
}

/// The AWS credentials every request of a transport is signed with (SigV4).
#[cfg(feature = "iceberg-rest")]
#[derive(Clone)]
pub(crate) struct Signer {
    pub(crate) region: String,
    pub(crate) service: String,
    pub(crate) access_key_id: String,
    pub(crate) secret: SecretString,
    pub(crate) session_token: Option<SecretString>,
}

#[cfg(feature = "iceberg-rest")]
impl std::fmt::Debug for Signer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Signer")
            .field("region", &self.region)
            .field("service", &self.service)
            .finish_non_exhaustive()
    }
}

/// No request signing without the Iceberg REST catalog.
#[cfg(not(feature = "iceberg-rest"))]
#[derive(Debug, Clone)]
pub(crate) enum Signer {}

#[cfg(feature = "iceberg-rest")]
impl Signer {
    /// The headers that sign one request.
    fn headers(
        &self,
        method: &str,
        url: &Url,
        body: &[u8],
    ) -> Result<Vec<(HeaderName, HeaderValue)>, HttpError> {
        let date = sigv4::now_amz_date();
        let host = match (url.host_str(), url.port()) {
            (Some(host), Some(port)) => format!("{host}:{port}"),
            (host, _) => host.unwrap_or_default().to_owned(),
        };
        let mut pairs: Vec<(String, String)> = url
            .query_pairs()
            .map(|(name, value)| (encode(&name), encode(&value)))
            .collect();
        pairs.sort();
        let query: Vec<String> = pairs.iter().map(|(n, v)| format!("{n}={v}")).collect();
        let token = self.session_token.as_ref().map(SecretString::expose_secret);
        let signed: Vec<(&str, &str)> = token
            .iter()
            .map(|token| ("x-amz-security-token", *token))
            .collect();
        let path = canonical_path(&self.service, url.path());
        let authorization = sigv4::Signing {
            method,
            path: &path,
            query: &query.join("&"),
            host: &host,
            service: &self.service,
            region: &self.region,
            date: &date,
            headers: &signed,
            body,
            access_key_id: &self.access_key_id,
            secret_access_key: self.secret.expose_secret(),
        }
        .authorization();
        let mut out = Vec::new();
        for (name, value) in [
            ("x-amz-date", date.as_str()),
            ("authorization", authorization.as_str()),
        ]
        .into_iter()
        .chain(signed.iter().copied())
        {
            let mut value = HeaderValue::from_str(value).map_err(|_invalid| {
                HttpError::Protocol("a signing value is not a valid HTTP header".to_owned())
            })?;
            value.set_sensitive(true);
            out.push((HeaderName::from_static(name), value));
        }
        Ok(out)
    }
}

/// The path SigV4 signs: every service but S3 encodes the already encoded segments again.
#[cfg(feature = "iceberg-rest")]
fn canonical_path(service: &str, path: &str) -> String {
    if service == "s3" {
        return path.to_owned();
    }
    path.split('/').map(encode).collect::<Vec<_>>().join("/")
}

/// Percent-encodes all but the unreserved characters, as SigV4 reads a query.
#[cfg(feature = "iceberg-rest")]
fn encode(value: &str) -> String {
    value
        .bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(b).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

async fn send(
    client: &reqwest::Client,
    connector: &PolicyConnector,
    signer: Option<&Signer>,
    request: Request,
    max_bytes: usize,
) -> Result<Response, SendFailure> {
    let Request {
        post,
        put,
        delete,
        url,
        bearer,
        form,
        json,
        headers,
        named_headers,
    } = request;
    // An address literal never reaches the egress resolver: checked here, before anything is sent. The
    // message never names the address.
    connector
        .check_request_host(url.host_str().unwrap_or_default())
        .map_err(|refusal| SendFailure::unsent(HttpError::Egress(refusal)))?;
    let mut builder = if post {
        client.post(url)
    } else if put {
        client.put(url)
    } else if delete {
        client.delete(url)
    } else {
        client.get(url)
    }
    .header(ACCEPT, "application/json")
    .header(ACCEPT_ENCODING, "identity");
    for (name, value) in headers {
        builder = builder.header(name, value);
    }
    for (name, value) in named_headers {
        let mut value = HeaderValue::from_str(value.expose_secret()).map_err(|_| {
            SendFailure::unsent(HttpError::Protocol(
                "a header the catalog named is not a valid value".to_owned(),
            ))
        })?;
        value.set_sensitive(true);
        builder = builder.header(name, value);
    }
    if let Some(token) = bearer {
        let mut text = format!("Bearer {}", token.expose_secret());
        let value = HeaderValue::from_str(&text);
        wipe(&mut text);
        let mut value = value.map_err(|_| {
            SendFailure::unsent(HttpError::Protocol(
                "the token is not a valid header value".to_owned(),
            ))
        })?;
        value.set_sensitive(true);
        builder = builder.header(AUTHORIZATION, value);
    }
    if let Some(form) = form {
        builder = builder
            .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
            .body(form.expose_secret().to_owned());
    }
    if let Some(json) = json {
        builder = builder.header(CONTENT_TYPE, "application/json").body(json);
    }
    #[cfg_attr(
        not(feature = "iceberg-rest"),
        expect(unused_mut, reason = "only request signing changes it")
    )]
    let mut built = builder
        .build()
        .map_err(|e| SendFailure::unsent(transport_error(e)))?;
    #[cfg(feature = "iceberg-rest")]
    if let Some(signer) = signer {
        let body = built.body().and_then(|b| b.as_bytes()).unwrap_or_default();
        let headers = signer
            .headers(built.method().as_str(), built.url(), body)
            .map_err(SendFailure::unsent)?;
        for (name, value) in headers {
            built.headers_mut().insert(name, value);
        }
    }
    #[cfg(not(feature = "iceberg-rest"))]
    let _ = signer;
    let mut response = client.execute(built).await.map_err(|e| {
        // Only a request that was never built or never connected provably did not leave.
        if e.is_builder() || e.is_connect() {
            SendFailure::unsent(transport_error(e))
        } else {
            SendFailure::sent(transport_error(e))
        }
    })?;
    let status = response.status().as_u16();
    if (300..400).contains(&status) {
        return Err(SendFailure::sent(HttpError::Redirect(status)));
    }
    let retry_after = retry_after(&response);
    let cache_private = cache_private(&response);
    if let Some(encoding) = response.headers().get(CONTENT_ENCODING) {
        let identity = encoding
            .to_str()
            .is_ok_and(|e| e.trim().eq_ignore_ascii_case("identity"));
        if !identity {
            return Err(SendFailure::sent(HttpError::Protocol(
                "a compressed response (Content-Encoding) although identity was asked for"
                    .to_owned(),
            )));
        }
    }
    if response
        .content_length()
        .is_some_and(|n| usize::try_from(n).map_or(true, |n| n > max_bytes))
    {
        return Err(SendFailure::sent(HttpError::Limit(HttpLimit::Bytes)));
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| SendFailure::sent(transport_error(e)))?
    {
        if body.len().saturating_add(chunk.len()) > max_bytes {
            return Err(SendFailure::sent(HttpError::Limit(HttpLimit::Bytes)));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Response {
        status,
        retry_after,
        cache_private,
        body,
    })
}

#[cfg(all(test, feature = "iceberg-rest"))]
mod tests {
    use super::canonical_path;

    #[test]
    fn s3_signs_the_path_as_sent_and_other_services_encode_it_again() {
        assert_eq!(canonical_path("s3", "/a%1F/b"), "/a%1F/b");
        assert_eq!(canonical_path("glue", "/a%1F/b"), "/a%251F/b");
        assert_eq!(canonical_path("execute-api", "/v1/ns"), "/v1/ns");
    }
}
