// SPDX-License-Identifier: Apache-2.0
//! The HTTP side of the client: signed AWS JSON 1.1 calls over the store crate's policy client.
//!
//! Redirects are not followed, `https` is required unless the caller allows `http`, no response is decompressed, and
//! a body is capped while it is read. A call that fails for a passing reason is sent again with a growing pause.

use std::fmt;
use std::hash::{BuildHasher, Hasher, RandomState};
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use krishiv_aws::sigv4::{Signing, now_amz_date};
use krishiv_common::secret::SecretString;
use krishiv_store::PolicyConnector;
use krishiv_store::egress::EgressRefusal;
use reqwest::header::{ACCEPT_ENCODING, CONTENT_ENCODING, HeaderValue};
use serde_json::Value;
use url::Url;

use crate::error::KinesisError;
use crate::subscription::Subscription;

const CONTENT_TYPE: &str = "application/x-amz-json-1.1";
/// `GetRecords` returns at most 10 MB of data, 4/3 of that in base64, besides the partition keys.
const MAX_RESPONSE_BYTES: usize = 32 << 20;
/// The documented answers nest five levels deep.
const MAX_JSON_DEPTH: usize = 32;
const FIRST_PAUSE: Duration = Duration::from_millis(200);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);
/// The service ends a subscription after five minutes; this limit only catches one that never ends.
const LONGEST_SUBSCRIPTION: Duration = Duration::from_secs(330);

/// One set of AWS credentials.
#[derive(Clone)]
pub struct Credentials {
    /// The access key id.
    pub access_key_id: String,
    /// The secret access key.
    pub secret_access_key: SecretString,
    /// The session token of temporary credentials.
    pub session_token: Option<SecretString>,
}

/// Names no key: neither the secrets nor the access key id.
impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials").finish_non_exhaustive()
    }
}

/// Where the client gets its credentials.
pub trait CredentialsProvider: fmt::Debug + Send + Sync {
    /// The credentials for the next request. Called before every request, so an implementation keeps what it has
    /// until it is about to expire. `refused` is true when the service just refused the last ones as expired.
    ///
    /// # Errors
    /// The reason, which goes to the log.
    fn credentials(&self, refused: bool) -> BoxFuture<'_, Result<Credentials, String>>;
}

/// Credentials that never change.
impl CredentialsProvider for Credentials {
    fn credentials(&self, _refused: bool) -> BoxFuture<'_, Result<Credentials, String>> {
        Box::pin(std::future::ready(Ok(self.clone())))
    }
}

/// How a client reaches the service.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// The AWS region, for the signature and the default endpoint.
    pub region: String,
    /// The endpoint, when it is not the region's public one.
    pub endpoint: Option<String>,
    /// Whether `endpoint` may be `http`.
    pub allow_http: bool,
    /// How long one request may take.
    pub request_timeout: Duration,
    /// How often one call is sent at most.
    pub attempts: u32,
}

impl ClientConfig {
    /// The public endpoint of `region`, 30 seconds for a request, 5 attempts.
    #[must_use]
    pub fn new(region: impl Into<String>) -> Self {
        Self {
            region: region.into(),
            endpoint: None,
            allow_http: false,
            request_timeout: Duration::from_secs(30),
            attempts: 5,
        }
    }

    fn url(&self) -> Result<Url, KinesisError> {
        let plain = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-';
        if self.region.is_empty() || !self.region.bytes().all(plain) {
            return Err(KinesisError::Config("the region is not an AWS region name"));
        }
        let default;
        let text = match &self.endpoint {
            Some(endpoint) => endpoint,
            None => {
                let suffix = if self.region.starts_with("cn-") {
                    "amazonaws.com.cn"
                } else {
                    "amazonaws.com"
                };
                default = format!("https://kinesis.{}.{suffix}", self.region);
                &default
            }
        };
        let url =
            Url::parse(text).map_err(|_| KinesisError::Config("the endpoint is not a URL"))?;
        match url.scheme() {
            "https" => {}
            "http" if self.allow_http => {}
            "http" => {
                return Err(KinesisError::Config(
                    "the endpoint is http, which has to be allowed",
                ));
            }
            _ => return Err(KinesisError::Config("the endpoint is not an https URL")),
        }
        let bare = url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none()
            && url.username().is_empty()
            && url.password().is_none();
        if !bare || url.host_str().is_none() {
            return Err(KinesisError::Config(
                "the endpoint has more than a host and a port",
            ));
        }
        Ok(url)
    }
}

/// A client of the Kinesis Data Streams API. The calls are in [`crate::api`].
#[derive(Debug, Clone)]
pub struct KinesisClient {
    http: reqwest::Client,
    connector: PolicyConnector,
    credentials: Arc<dyn CredentialsProvider>,
    url: Url,
    host: String,
    region: String,
    attempts: u32,
    request_timeout: Duration,
    allow_http: bool,
}

impl KinesisClient {
    /// Builds the client; nothing is sent yet.
    ///
    /// # Errors
    /// [`KinesisError::Config`] for a region or endpoint that cannot be used, [`KinesisError::Client`] when the
    /// HTTP client cannot be built.
    pub fn new(
        config: &ClientConfig,
        connector: &PolicyConnector,
        credentials: Arc<dyn CredentialsProvider>,
    ) -> Result<Self, KinesisError> {
        let url = config.url()?;
        let http = http_client(connector, config.request_timeout, config.allow_http, false)?;
        let name = url.host_str().unwrap_or_default();
        let host = url
            .port()
            .map_or_else(|| name.to_owned(), |port| format!("{name}:{port}"));
        Ok(Self {
            http,
            connector: connector.clone(),
            credentials,
            host,
            url,
            region: config.region.clone(),
            attempts: config.attempts.max(1),
            request_timeout: config.request_timeout,
            allow_http: config.allow_http,
        })
    }

    /// Calls `action` until it answers, fails for good, or was sent as often as the configuration allows.
    pub(crate) async fn call(&self, action: &str, body: &Value) -> Result<Value, KinesisError> {
        let body = body.to_string();
        let mut attempt = 1;
        let mut refused = false;
        loop {
            let error = match self.send(action, &body, refused).await {
                Ok(answer) => return Ok(answer),
                Err(e) => e,
            };
            // New credentials are worth one try, not every attempt.
            let renew = error.is_expired_credentials() && !refused;
            let again = attempt < self.attempts && (error.is_transient() || renew);
            tracing::warn!(
                target: "krishiv::kinesis",
                action,
                attempt,
                again,
                error = %error,
                detail = shortened(error.log_detail()).as_str(),
                "a Kinesis call failed"
            );
            if !again {
                return Err(error);
            }
            refused = renew;
            if !renew {
                tokio::time::sleep(pause(attempt)).await;
            }
            attempt += 1;
        }
    }

    /// Calls `SubscribeToShard` once, or twice when the first credentials had expired.
    ///
    /// The subscription has a connection of its own: on a shared one, events that wait to be read would use up the
    /// flow-control window of every other call. It is the one call that offers HTTP/2, which the service streams
    /// events over.
    pub(crate) async fn open_subscription(
        &self,
        body: &Value,
    ) -> Result<Subscription, KinesisError> {
        let http = http_client(&self.connector, self.request_timeout, self.allow_http, true)?;
        let body = body.to_string();
        let mut refused = false;
        loop {
            let request = self
                .request(&http, "SubscribeToShard", &body, refused)
                .await?
                .timeout(LONGEST_SUBSCRIPTION);
            let response = tokio::time::timeout(self.request_timeout, request.send())
                .await
                .map_err(|_| KinesisError::Timeout)?
                .map_err(transport_error)?;
            if response.status().is_success() && !is_encoded(&response) {
                return Ok(Subscription::new(http, response));
            }
            let error = tokio::time::timeout(self.request_timeout, read(response))
                .await
                .map_err(|_| KinesisError::Timeout)?
                .err()
                .unwrap_or(KinesisError::Protocol("it is not an event stream"));
            if refused || !error.is_expired_credentials() {
                return Err(error);
            }
            refused = true;
        }
    }

    async fn send(&self, action: &str, body: &str, refused: bool) -> Result<Value, KinesisError> {
        let request = self.request(&self.http, action, body, refused).await?;
        read(request.send().await.map_err(transport_error)?).await
    }

    /// The signed request of a call.
    async fn request(
        &self,
        http: &reqwest::Client,
        action: &str,
        body: &str,
        refused: bool,
    ) -> Result<reqwest::RequestBuilder, KinesisError> {
        self.connector
            .check_request_host(self.url.host_str().unwrap_or_default())
            .map_err(KinesisError::Egress)?;
        let credentials = self
            .credentials
            .credentials(refused)
            .await
            .map_err(|detail| KinesisError::Credentials { detail })?;
        let target = format!("Kinesis_20131202.{action}");
        let date = now_amz_date();
        let token = credentials
            .session_token
            .as_ref()
            .map(SecretString::expose_secret);
        let mut headers = vec![
            ("content-type", CONTENT_TYPE),
            ("x-amz-target", target.as_str()),
        ];
        headers.extend(token.map(|token| ("x-amz-security-token", token)));
        let authorization = Signing {
            method: "POST",
            host: &self.host,
            service: "kinesis",
            region: &self.region,
            date: &date,
            headers: &headers,
            body: body.as_bytes(),
            access_key_id: &credentials.access_key_id,
            secret_access_key: credentials.secret_access_key.expose_secret(),
        }
        .authorization();
        headers.push(("x-amz-date", &date));
        headers.push(("authorization", &authorization));
        let mut request = http
            .post(self.url.clone())
            .header(ACCEPT_ENCODING, "identity")
            .body(body.to_owned());
        for (name, value) in headers {
            let mut value =
                HeaderValue::from_str(value).map_err(|_| KinesisError::Credentials {
                    detail: format!("the {name} header has characters HTTP does not allow"),
                })?;
            value.set_sensitive(matches!(name, "authorization" | "x-amz-security-token"));
            request = request.header(name, value);
        }
        Ok(request)
    }
}

/// A client that offers HTTP/2 besides HTTP/1.1 when `http2`.
fn http_client(
    connector: &PolicyConnector,
    timeout: Duration,
    allow_http: bool,
    http2: bool,
) -> Result<reqwest::Client, KinesisError> {
    let agent = concat!("krishiv/", env!("CARGO_PKG_VERSION"));
    let client = if http2 {
        connector.http2_client(timeout, allow_http, agent)
    } else {
        connector.catalog_client(timeout, allow_http, agent)
    };
    client.map_err(|e| KinesisError::Client {
        no_tls_roots: krishiv_store::is_missing_tls_roots(&e),
        detail: e.to_string(),
    })
}

fn is_encoded(response: &reqwest::Response) -> bool {
    response
        .headers()
        .get(CONTENT_ENCODING)
        .is_some_and(|e| !e.as_bytes().eq_ignore_ascii_case(b"identity"))
}

async fn read(mut response: reqwest::Response) -> Result<Value, KinesisError> {
    let status = response.status().as_u16();
    if (300..400).contains(&status) {
        return Err(KinesisError::Protocol("a redirect, which is not followed"));
    }
    if is_encoded(&response) {
        return Err(KinesisError::Protocol(
            "it is compressed, which was not asked for",
        ));
    }
    let error_type = response
        .headers()
        .get("x-amzn-errortype")
        .and_then(|v| v.to_str().ok())
        .map(error_code);
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(transport_error)? {
        if body.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
            return Err(KinesisError::Protocol("it is too large"));
        }
        body.extend_from_slice(&chunk);
    }
    let json = if body.is_empty() {
        Some(Value::Null)
    } else {
        parse_json(&body)
    };
    if (200..300).contains(&status) {
        return json.ok_or(KinesisError::Protocol("it is not JSON"));
    }
    // An error from something in between, such as a load balancer, need not be JSON.
    let json = json.unwrap_or(Value::Null);
    let text = |names: [&str; 2]| names.iter().find_map(|n| json.get(*n)?.as_str());
    Err(KinesisError::Service {
        status,
        code: text(["__type", "code"]).map(error_code).or(error_type),
        message: text(["message", "Message"]).map(shortened),
    })
}

/// The name in `com.amazonaws.kinesis#Name:http://...`, cut to what an error code can be.
pub(crate) fn error_code(text: &str) -> String {
    let text = text.split(':').next().unwrap_or_default();
    let name = text.rsplit('#').next().unwrap_or_default();
    name.chars()
        .filter(char::is_ascii_alphanumeric)
        .take(100)
        .collect()
}

fn shortened(text: &str) -> String {
    text.chars().take(300).collect()
}

pub(crate) fn transport_error(e: reqwest::Error) -> KinesisError {
    if e.is_timeout() {
        return KinesisError::Timeout;
    }
    if let Some(refusal) = EgressRefusal::find_in(&e) {
        return KinesisError::Egress(refusal);
    }
    let e = e.without_url();
    let detail =
        std::error::Error::source(&e).map_or_else(|| e.to_string(), |s| format!("{e}: {s}"));
    KinesisError::Transport { detail }
}

/// The pause after failed attempt `attempt` (from 1): doubling, and between half and all of that, so that readers
/// that were throttled together do not come back together.
pub(crate) fn pause(attempt: u32) -> Duration {
    let full = FIRST_PAUSE
        .saturating_mul(1 << (attempt - 1).min(10))
        .min(LONGEST_PAUSE);
    // A new `RandomState` is seeded differently each time.
    let random = u32::try_from(RandomState::new().build_hasher().finish() % 1000).unwrap_or(0);
    full / 2 + full * random / 2000
}

/// The JSON of a body or an event, unless it nests too deeply.
pub(crate) fn parse_json(json: &[u8]) -> Option<Value> {
    if depth_within(json, MAX_JSON_DEPTH) {
        serde_json::from_slice(json).ok()
    } else {
        None
    }
}

/// Whether a JSON text nests no deeper than `max`, so that the parser cannot recurse past it.
fn depth_within(json: &[u8], max: usize) -> bool {
    let (mut depth, mut in_string, mut escaped) = (0_usize, false, false);
    for &b in json {
        match b {
            _ if escaped => escaped = false,
            b'\\' if in_string => escaped = true,
            b'"' => in_string = !in_string,
            _ if in_string => {}
            b'{' | b'[' => {
                depth += 1;
                if depth > max {
                    return false;
                }
            }
            b'}' | b']' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    fn url(change: impl FnOnce(&mut ClientConfig)) -> Result<String, KinesisError> {
        let mut config = ClientConfig::new("eu-west-1");
        change(&mut config);
        config.url().map(String::from)
    }

    #[test]
    fn debug_output_names_no_key() {
        let shown = format!("{:?}", crate::fake::keys("AKIDEXAMPLE"));
        assert_eq!(shown, "Credentials { .. }");
    }

    #[test]
    fn the_endpoint_is_the_regions_unless_given() {
        assert_eq!(
            url(|_| ()).unwrap(),
            "https://kinesis.eu-west-1.amazonaws.com/"
        );
        assert_eq!(
            url(|c| c.region = "cn-north-1".to_owned()).unwrap(),
            "https://kinesis.cn-north-1.amazonaws.com.cn/"
        );
        assert_eq!(
            url(|c| c.endpoint = Some("https://vpce.example:8443".to_owned())).unwrap(),
            "https://vpce.example:8443/"
        );
    }

    #[test]
    fn an_endpoint_that_would_be_misread_is_refused() {
        for region in ["", "eu west", "x.evil.example/"] {
            assert!(url(|c| c.region = region.to_owned()).is_err(), "{region}");
        }
        for endpoint in [
            "http://localhost:4568",
            "ftp://host",
            "kinesis",
            "https://user:pw@host",
            "https://host/path",
            "https://host/?q",
        ] {
            let result = url(|c| c.endpoint = Some(endpoint.to_owned()));
            assert!(result.is_err(), "{endpoint}");
        }
        let local = |c: &mut ClientConfig| {
            c.endpoint = Some("http://localhost:4568".to_owned());
            c.allow_http = true;
        };
        assert_eq!(url(local).unwrap(), "http://localhost:4568/");
    }

    #[test]
    fn error_codes_lose_their_namespace_and_url() {
        assert_eq!(
            error_code("com.amazonaws.kinesis.v20131202#ExpiredIteratorException"),
            "ExpiredIteratorException"
        );
        assert_eq!(
            error_code("AccessDeniedException:http://internal.amazon.com/coral/"),
            "AccessDeniedException"
        );
    }

    #[test]
    fn pauses_grow_to_a_limit() {
        for (attempt, full) in [(1, 200), (2, 400), (3, 800), (6, 5000), (u32::MAX, 5000)] {
            let p = pause(attempt);
            let full = Duration::from_millis(full);
            assert!(full / 2 <= p && p <= full, "{attempt}: {p:?}");
        }
    }

    #[test]
    fn depth_ignores_brackets_in_strings() {
        assert!(depth_within(br#"{"a":"[[[\"[["}"#, 1));
        assert!(depth_within(b"[[],[]]", 2));
        assert!(!depth_within(b"[[[]]]", 2));
    }
}
