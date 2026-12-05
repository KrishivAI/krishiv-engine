// SPDX-License-Identifier: Apache-2.0
//! S3 credentials from the EC2 instance role, asked for only when nothing else is configured.
//!
//! Outside EC2 there is no instance metadata service: object_store's retries of it take over a
//! minute and its error names an address, not the missing credentials. [`InstanceRole`] asks with a
//! short retry budget until the role has answered once. When no service answered at all (every try
//! failed to connect or timed out) it fails as `Unauthenticated` (which the I/O scheduler does not
//! retry) naming the settings. A service that answers with an error (a throttle, a 5xx) exists, so
//! the role is asked again with the store's own retry budget, as are all calls after the first
//! answer: a busy metadata service on EC2 gets the same retries as without this provider.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, AwsCredential};
use object_store::client::{HttpError, HttpErrorKind};
use object_store::{CredentialProvider, RetryConfig};

use super::{S3_ACCESS_KEY, S3_SECRET_KEY};

/// Retries of the metadata service before the first answer (it connects within one second or not
/// at all).
const FIRST_RETRIES: usize = 2;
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
    /// Asked until the first answer.
    first: Provider,
    /// Asked after it, with the store's retry budget.
    after: Provider,
    answered: AtomicBool,
}

impl fmt::Debug for InstanceRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InstanceRole")
            .field("bucket", &self.bucket)
            .finish_non_exhaustive()
    }
}

impl InstanceRole {
    /// The instance role `builder` would use.
    ///
    /// # Errors
    /// What the builder refuses.
    pub(super) fn new(builder: &AmazonS3Builder, bucket: &str) -> object_store::Result<Self> {
        let quick = RetryConfig {
            max_retries: FIRST_RETRIES,
            retry_timeout: FIRST_RETRY_TIMEOUT,
            ..RetryConfig::default()
        };
        let provider = |b: AmazonS3Builder| b.build().map(|s| Arc::clone(s.credentials()));
        Ok(Self {
            bucket: bucket.to_owned(),
            first: provider(builder.clone().with_retry(quick))?,
            after: provider(builder.clone())?,
            answered: AtomicBool::new(false),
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
        let credential = match self.first.get_credential().await {
            Ok(credential) => credential,
            Err(e) if unreachable(&e) => {
                return Err(object_store::Error::Unauthenticated {
                    path: self.bucket.clone(),
                    source: format!(
                        "no S3 credentials are configured (`{S3_ACCESS_KEY}` and `{S3_SECRET_KEY}`, \
                         or the AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY environment variables) \
                         and no EC2 instance metadata service answered: {e}"
                    )
                    .into(),
                });
            }
            // The service answered, with an error: it exists, so it gets the store's budget.
            Err(_) => self.after.get_credential().await?,
        };
        self.answered.store(true, Ordering::Release);
        Ok(credential)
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
mod tests {
    use std::sync::Mutex;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    const ROLE: &str = r#"{"AccessKeyId":"ASIAROLE","SecretAccessKey":"s","Token":"t",
        "Code":"Success","Expiration":"2099-01-01T00:00:00Z"}"#;

    /// A metadata service with one role that answers its first `throttled` requests with a 503;
    /// returns its address and the request lines it saw.
    async fn metadata_service(throttled: usize) -> (String, Arc<Mutex<Vec<String>>>) {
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
                    log.push(line);
                    if log.len() <= throttled {
                        "503 Service Unavailable"
                    } else {
                        "200 OK"
                    }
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
        let role = InstanceRole::new(&builder(&endpoint), "b").unwrap();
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
        let role = InstanceRole::new(&builder(&endpoint), "b").unwrap();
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
        let role = InstanceRole::new(&builder(&endpoint), "b").unwrap();
        let credential = role.get_credential().await.unwrap();
        assert_eq!(credential.key_id, "ASIAROLE");
        let seen = seen.lock().unwrap();
        let tokens = seen.iter().filter(|l| l.starts_with("PUT ")).count();
        assert_eq!(tokens, FIRST_RETRIES + 2, "{seen:?}");
    }
}
