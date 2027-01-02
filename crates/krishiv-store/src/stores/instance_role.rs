// SPDX-License-Identifier: Apache-2.0
//! S3 credentials from the EC2 instance role, asked for only when nothing else is configured.
//!
//! Outside EC2 there is no instance metadata service: object_store's retries of it take over a
//! minute and its error names an address, not the missing credentials. [`InstanceRole`] asks with a
//! short retry budget until the role has answered once, and decides by what object_store would
//! retry (5xx, 429 and 408; `client/retry.rs`):
//! - no answer at all (every try failed to connect or timed out): `Unauthenticated` (which the I/O
//!   scheduler does not retry) naming the settings;
//! - a refusal (any other error status, such as a 404 on the role listing of an instance without a
//!   profile, or a 403 of a disabled service): `Unauthenticated` naming the settings and saying
//!   the service has no role to give, without a second ask;
//! - a retryable error (a throttle, a 5xx, an interrupted response): the service exists, so the
//!   role is asked again with the store's own retry budget, as are all calls after the first
//!   answer: a busy metadata service on EC2 gets the same retries as without this provider. A 200
//!   whose body is not a role (another service on the metadata address answering every path with
//!   a page) falls here too, and its error is object_store's parse error.
//!
//! First asks run one at a time, each from clearing the status to reading it, so one caller never
//! reads another's status (a refusal's body arrives after its status).
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, AwsCredential};
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
    ReqwestConnector,
};
use object_store::{ClientOptions, CredentialProvider, RetryConfig};

use super::{S3_ACCESS_KEY, S3_SECRET_KEY};
use crate::http_clients::SharedHttpClients;

/// Retries of the metadata service before the first answer (it connects within one second or not
/// at all).
const FIRST_RETRIES: usize = 2;
/// The retry budget of the first ask. A service that accepts the connection and never answers (a
/// container on EC2 with hop limit 1) is bounded by the client's request timeout (30 s by
/// default) instead: its first try alone uses up these 5 s.
const FIRST_RETRY_TIMEOUT: Duration = Duration::from_secs(5);

/// Whether `builder` has no credential of its own, so object_store asks the instance metadata
/// service (the order of `AmazonS3Builder::build`).
pub(super) fn applies(builder: &AmazonS3Builder) -> bool {
    use AmazonS3ConfigKey as Key;
    let set = |key: Key| builder.get_config_value(&key).is_some();
    !(set(Key::AccessKeyId)
        || set(Key::SecretAccessKey)
        || (set(Key::WebIdentityTokenFile) && set(Key::RoleArn))
        || set(Key::ContainerCredentialsRelativeUri)
        || (set(Key::ContainerCredentialsFullUri) && set(Key::ContainerAuthorizationTokenFile)))
}

type Provider = Arc<dyn CredentialProvider<Credential = AwsCredential>>;

/// The instance role of an S3 store without other credentials.
pub(super) struct InstanceRole {
    bucket: String,
    /// What a failure says is not configured.
    unconfigured: String,
    /// Asked until the first answer.
    first: Provider,
    /// The status of the last answer `first`'s requests got (0 before any).
    last_status: Arc<AtomicU16>,
    /// Asked after it, with the store's retry budget.
    after: Provider,
    answered: AtomicBool,
    /// Held by a first ask from clearing `last_status` to reading it.
    asking: tokio::sync::Mutex<()>,
}

impl fmt::Debug for InstanceRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InstanceRole")
            .field("bucket", &self.bucket)
            .finish_non_exhaustive()
    }
}

impl InstanceRole {
    /// The instance role `builder` would use. `clients` is the connector `builder` was given, if
    /// any (the builder does not return it).
    ///
    /// # Errors
    /// What the builder refuses.
    pub(super) fn new(
        builder: &AmazonS3Builder,
        bucket: &str,
        clients: Option<&SharedHttpClients>,
    ) -> object_store::Result<Self> {
        let quick = RetryConfig {
            max_retries: FIRST_RETRIES,
            retry_timeout: FIRST_RETRY_TIMEOUT,
            ..RetryConfig::default()
        };
        let last_status = Arc::new(AtomicU16::new(0));
        let inner: Arc<dyn HttpConnector> = match clients {
            Some(clients) => Arc::new(clients.clone()),
            None => Arc::new(ReqwestConnector::default()),
        };
        let watched = Watched {
            inner,
            last_status: Arc::clone(&last_status),
        };
        let provider = |b: AmazonS3Builder| b.build().map(|s| Arc::clone(s.credentials()));
        Ok(Self {
            bucket: bucket.to_owned(),
            unconfigured: format!(
                "no S3 credentials are configured (`{S3_ACCESS_KEY}` and `{S3_SECRET_KEY}`, or the \
                 AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY environment variables)"
            ),
            first: provider(
                builder
                    .clone()
                    .with_retry(quick)
                    .with_http_connector(watched),
            )?,
            last_status,
            after: provider(builder.clone())?,
            answered: AtomicBool::new(false),
            asking: tokio::sync::Mutex::new(()),
        })
    }
}

#[async_trait]
impl CredentialProvider for InstanceRole {
    type Credential = AwsCredential;

    async fn get_credential(&self) -> object_store::Result<Arc<AwsCredential>> {
        if self.answered.load(Ordering::Acquire) {
            return self.after.get_credential().await;
        }
        let asking = self.asking.lock().await;
        // An ask that held the lock before this one may have had the answer.
        if self.answered.load(Ordering::Acquire) {
            drop(asking);
            return self.after.get_credential().await;
        }
        // A status left by an earlier failed ask must not decide this one.
        self.last_status.store(0, Ordering::Release);
        let first = self.first.get_credential().await;
        let status = self.last_status.load(Ordering::Acquire);
        drop(asking);
        let credential = match first {
            Ok(credential) => credential,
            Err(e) if unreachable(&e) => {
                return Err(self.missing("no EC2 instance metadata service answered", &e));
            }
            Err(e) if refused(status) => {
                return Err(self.missing(
                    &format!(
                        "the EC2 instance metadata service has no role to give (it answered \
                         {status})"
                    ),
                    &e,
                ));
            }
            // A retryable error: the service exists, so it gets the store's budget.
            Err(_) => self.after.get_credential().await?,
        };
        self.answered.store(true, Ordering::Release);
        Ok(credential)
    }
}

impl InstanceRole {
    /// The same role for a client that is not an S3 store: a failure starts with `unconfigured`.
    pub(super) fn naming(mut self, unconfigured: String) -> Self {
        self.unconfigured = unconfigured;
        self
    }

    /// The error of a store with no credential: names the settings, then `why` and `cause`.
    fn missing(&self, why: &str, cause: &object_store::Error) -> object_store::Error {
        object_store::Error::Unauthenticated {
            path: self.bucket.clone(),
            source: format!("{} and {why}: {cause}", self.unconfigured).into(),
        }
    }
}

/// Whether an answer with `status` is final: an error status object_store does not retry (only
/// 5xx, 429 and 408 are; 0 is no answer).
fn refused(status: u16) -> bool {
    (300..500).contains(&status) && status != 408 && status != 429
}

/// A connector that keeps the status of the last answer its clients got.
#[derive(Debug)]
struct Watched {
    inner: Arc<dyn HttpConnector>,
    last_status: Arc<AtomicU16>,
}

impl HttpConnector for Watched {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(WatchedClient {
            inner: self.inner.connect(options)?,
            last_status: Arc::clone(&self.last_status),
        }))
    }
}

#[derive(Debug)]
struct WatchedClient {
    inner: HttpClient,
    last_status: Arc<AtomicU16>,
}

#[async_trait]
impl HttpService for WatchedClient {
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let response = self.inner.execute(req).await?;
        self.last_status
            .store(response.status().as_u16(), Ordering::Release);
        Ok(response)
    }
}

/// Whether `e` failed because nothing answered: its cause is a connect failure or a timeout, not
/// an answer of the metadata service.
fn unreachable(e: &object_store::Error) -> bool {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(e);
    while let Some(c) = cause {
        if let Some(http) = c.downcast_ref::<HttpError>() {
            return matches!(http.kind(), HttpErrorKind::Connect | HttpErrorKind::Timeout);
        }
        cause = c.source();
    }
    false
}

#[cfg(test)]
pub(super) mod tests {
    use std::sync::Mutex;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    const ROLE: &str = r#"{"AccessKeyId":"ASIAROLE","SecretAccessKey":"s","Token":"t",
        "Code":"Success","Expiration":"2099-01-01T00:00:00Z"}"#;

    /// A metadata service with one role that answers its first `throttled` requests with a 503;
    /// returns its address and the request lines it saw.
    pub(in crate::stores) async fn metadata_service(
        throttled: usize,
    ) -> (String, Arc<Mutex<Vec<String>>>) {
        metadata_service_with(move |n, _| {
            if n <= throttled {
                "503 Service Unavailable"
            } else {
                "200 OK"
            }
        })
        .await
    }

    /// A metadata service with one role whose status for the `n`th request (from 1) with request
    /// line `line` is `status(n, line)`.
    pub(in crate::stores) async fn metadata_service_with(
        status: impl Fn(usize, &str) -> &'static str + Send + 'static,
    ) -> (String, Arc<Mutex<Vec<String>>>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buf = [0u8; 4096];
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = socket.read(&mut buf).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    request.extend_from_slice(&buf[..n]);
                }
                let text = String::from_utf8_lossy(&request).into_owned();
                let line = text.lines().next().unwrap_or_default().to_owned();
                let body = if line.starts_with("PUT ") {
                    "token"
                } else if line.contains("security-credentials/ ") {
                    "role"
                } else {
                    ROLE
                };
                let status = {
                    let mut log = log.lock().unwrap();
                    let status = status(log.len() + 1, &line);
                    log.push(line);
                    status
                };
                let body = if status == "200 OK" { body } else { "" };
                let response = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
                let _ = socket.shutdown().await;
            }
        });
        (endpoint, seen)
    }

    fn builder(endpoint: &str) -> AmazonS3Builder {
        AmazonS3Builder::new()
            .with_bucket_name("b")
            .with_metadata_endpoint(endpoint)
    }

    #[test]
    fn it_applies_only_without_another_credential() {
        use AmazonS3ConfigKey as Key;
        let with = |pairs: &[(Key, &str)]| {
            pairs
                .iter()
                .fold(AmazonS3Builder::new(), |b, (k, v)| b.with_config(*k, *v))
        };
        for (pairs, expected) in [
            (vec![], true),
            (vec![(Key::AccessKeyId, "k")], false),
            (vec![(Key::SecretAccessKey, "s")], false),
            (vec![(Key::WebIdentityTokenFile, "f")], true),
            (vec![(Key::RoleArn, "r")], true),
            (
                vec![(Key::WebIdentityTokenFile, "f"), (Key::RoleArn, "r")],
                false,
            ),
            (vec![(Key::ContainerCredentialsRelativeUri, "/u")], false),
            (vec![(Key::ContainerCredentialsFullUri, "http://u")], true),
            (
                vec![
                    (Key::ContainerCredentialsFullUri, "http://u"),
                    (Key::ContainerAuthorizationTokenFile, "f"),
                ],
                false,
            ),
        ] {
            assert_eq!(applies(&with(&pairs)), expected, "{pairs:?}");
        }
    }

    #[tokio::test]
    async fn no_metadata_service_names_the_settings() {
        // A port nothing listens on.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        drop(listener);
        let role = InstanceRole::new(&builder(&endpoint), "b", None).unwrap();
        assert!(format!("{role:?}").contains("InstanceRole"));
        let e = role.get_credential().await.unwrap_err();
        assert!(
            matches!(e, object_store::Error::Unauthenticated { .. }),
            "{e}"
        );
        let text = e.to_string();
        for part in [
            "no S3 credentials are configured",
            "fs.s3a.access.key",
            "AWS_ACCESS_KEY_ID",
        ] {
            assert!(text.contains(part), "{text}");
        }
        assert!(
            text.contains("after 2 retries"),
            "the short budget ran: {text}"
        );
    }

    #[tokio::test]
    async fn a_role_is_used_and_then_asked_with_the_stores_own_budget() {
        let (endpoint, seen) = metadata_service(0).await;
        let role = InstanceRole::new(&builder(&endpoint), "b", None).unwrap();
        for _ in 0..3 {
            let credential = role.get_credential().await.unwrap();
            assert_eq!(credential.key_id, "ASIAROLE");
        }
        // One round for the first answer and one for the store's own provider, which caches it.
        let tokens = seen
            .lock()
            .unwrap()
            .iter()
            .filter(|l| l.starts_with("PUT "))
            .count();
        assert_eq!(tokens, 2);
    }

    #[tokio::test]
    async fn a_throttled_metadata_service_gets_the_stores_own_budget() {
        // Three 503s use up the short budget (one try and 2 retries) of the first ask.
        let (endpoint, seen) = metadata_service(FIRST_RETRIES + 1).await;
        let role = InstanceRole::new(&builder(&endpoint), "b", None).unwrap();
        let credential = role.get_credential().await.unwrap();
        assert_eq!(credential.key_id, "ASIAROLE");
        let seen = seen.lock().unwrap();
        let tokens = seen.iter().filter(|l| l.starts_with("PUT ")).count();
        assert_eq!(tokens, FIRST_RETRIES + 2, "{seen:?}");
    }

    /// An instance without a profile (404 on the role listing) and a disabled service (403 on
    /// the token `PUT`; object_store falls back to IMDSv1 only when asked to) both name the settings
    /// after one round of requests.
    #[tokio::test]
    async fn a_refusing_metadata_service_names_the_settings() {
        for (refuse, expected) in [("security-credentials/ ", "404"), ("PUT ", "403")] {
            let (endpoint, seen) = metadata_service_with(move |_, line| {
                if line.contains(refuse) {
                    if refuse == "PUT " {
                        "403 Forbidden"
                    } else {
                        "404 Not Found"
                    }
                } else if line.contains("security-credentials/ ") {
                    "404 Not Found"
                } else {
                    "200 OK"
                }
            })
            .await;
            let role = InstanceRole::new(&builder(&endpoint), "b", None).unwrap();
            let e = role.get_credential().await.unwrap_err();
            assert!(
                matches!(e, object_store::Error::Unauthenticated { .. }),
                "{e}"
            );
            let text = e.to_string();
            for part in [
                "no S3 credentials are configured",
                "fs.s3a.access.key",
                "has no role to give",
                expected,
            ] {
                assert!(text.contains(part), "{text}");
            }
            let seen = seen.lock().unwrap();
            let tokens = seen.iter().filter(|l| l.starts_with("PUT ")).count();
            assert_eq!(tokens, 1, "no second ask: {seen:?}");
        }
    }

    /// Two first asks at once on an instance without a profile: the second starts while the
    /// first waits for the body of its 404, and both name the settings after one round each.
    #[tokio::test]
    async fn concurrent_first_asks_of_a_refusing_service_name_the_settings() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let log = Arc::clone(&seen);
        tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let log = Arc::clone(&log);
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let mut buf = [0u8; 4096];
                    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                        let n = socket.read(&mut buf).await.unwrap();
                        if n == 0 {
                            return;
                        }
                        request.extend_from_slice(&buf[..n]);
                    }
                    let text = String::from_utf8_lossy(&request).into_owned();
                    let line = text.lines().next().unwrap_or_default().to_owned();
                    log.lock().unwrap().push(line.clone());
                    if line.starts_with("PUT ") {
                        let response = "HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\ntoken";
                        socket.write_all(response.as_bytes()).await.unwrap();
                    } else {
                        // The status at once, the body 300 ms later.
                        let head = "HTTP/1.1 404 Not Found\r\nContent-Length: 4\r\nConnection: close\r\n\r\n";
                        socket.write_all(head.as_bytes()).await.unwrap();
                        socket.flush().await.unwrap();
                        tokio::time::sleep(Duration::from_millis(300)).await;
                        socket.write_all(b"nope").await.unwrap();
                    }
                    let _ = socket.shutdown().await;
                });
            }
        });
        let role = Arc::new(InstanceRole::new(&builder(&endpoint), "b", None).unwrap());
        let a = tokio::spawn({
            let role = Arc::clone(&role);
            async move { role.get_credential().await }
        });
        tokio::time::sleep(Duration::from_millis(150)).await;
        let b = role.get_credential().await;
        for e in [a.await.unwrap().unwrap_err(), b.unwrap_err()] {
            assert!(
                matches!(e, object_store::Error::Unauthenticated { .. }),
                "{e}"
            );
            let text = e.to_string();
            for part in ["fs.s3a.access.key", "has no role to give", "404"] {
                assert!(text.contains(part), "{text}");
            }
        }
        let seen = seen.lock().unwrap();
        let tokens = seen.iter().filter(|l| l.starts_with("PUT ")).count();
        assert_eq!(tokens, 2, "one round each: {seen:?}");
    }
}
