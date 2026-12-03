// SPDX-License-Identifier: Apache-2.0
//! S3 credentials from the EC2 instance role, asked for only when nothing else is configured.
//!
//! Outside EC2 there is no instance metadata service: object_store's retries of it take over a
//! minute and its error names an address, not the missing credentials. [`InstanceRole`] asks with a
//! short retry budget until the role has answered once and fails as `Unauthenticated` (which the
//! I/O scheduler does not retry) naming the settings and the cause. That holds for any failure of
//! the first answer, a busy service included: the short budget is the price of failing fast. After
//! the first answer the store's own retry budget applies, so a busy metadata service never fails a
//! query that already has a role.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey, AwsCredential};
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
        let credential = self.first.get_credential().await.map_err(|e| {
            object_store::Error::Unauthenticated {
                path: self.bucket.clone(),
                source: format!(
                    "no S3 credentials are configured (`{S3_ACCESS_KEY}` and `{S3_SECRET_KEY}`, or \
                     the AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY environment variables) and \
                     the EC2 instance metadata service gave none: {e}"
                )
                .into(),
            }
        })?;
        self.answered.store(true, Ordering::Release);
        Ok(credential)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    const ROLE: &str = r#"{"AccessKeyId":"ASIAROLE","SecretAccessKey":"s","Token":"t",
        "Code":"Success","Expiration":"2099-01-01T00:00:00Z"}"#;

    /// A metadata service with one role; returns its address and the request lines it saw.
    async fn metadata_service() -> (String, Arc<Mutex<Vec<String>>>) {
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
                log.lock().unwrap().push(line);
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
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
        let (endpoint, seen) = metadata_service().await;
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
}
