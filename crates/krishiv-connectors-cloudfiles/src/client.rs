// SPDX-License-Identifier: Apache-2.0
//! Signed calls of the SQS JSON protocol, with retries.
//!
//! It does what the client of `krishiv-connectors-kinesis` does; the two can become one in `krishiv-aws` once both are on
//! main.

use std::fmt;
use std::sync::Arc;

use futures::future::BoxFuture;
use krishiv_aws::sigv4::{Signing, now_amz_date};
use krishiv_common::secret::SecretString;
use krishiv_store::PolicyConnector;
use reqwest::header::{ACCEPT_ENCODING, HeaderValue};
use serde_json::Value;

use crate::address::{Address, SqsSettings};
use crate::error::QueueError;
use crate::json;
use crate::transport::{self, AGENT, shortened, transport_error};

const CONTENT_TYPE: &str = "application/x-amz-json-1.0";

/// What a request is signed with.
#[derive(Clone)]
pub struct Credentials {
    /// The id of the access key.
    pub access_key_id: String,
    /// The secret of the access key.
    pub secret_access_key: SecretString,
    /// The token of temporary credentials.
    pub session_token: Option<SecretString>,
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials").finish_non_exhaustive()
    }
}

/// Where credentials come from: those of AWS, or those of another service as `C`.
pub trait CredentialsProvider<C = Credentials>: fmt::Debug + Send + Sync {
    /// The credentials to sign the next request with; new ones when `refused`, because the service refused the last. An
    /// error goes to the log.
    fn credentials(&self, refused: bool) -> BoxFuture<'_, Result<C, String>>;
}

impl CredentialsProvider for Credentials {
    fn credentials(&self, _refused: bool) -> BoxFuture<'_, Result<Credentials, String>> {
        Box::pin(std::future::ready(Ok(self.clone())))
    }
}

/// A client of one queue's service.
#[derive(Clone)]
pub(crate) struct Client {
    http: reqwest::Client,
    connector: PolicyConnector,
    credentials: Arc<dyn CredentialsProvider>,
    address: Address,
    host: String,
    attempts: u32,
}

impl Client {
    /// Builds the client; nothing is sent yet.
    pub(crate) fn new(
        address: Address,
        settings: &SqsSettings,
        connector: &PolicyConnector,
        credentials: Arc<dyn CredentialsProvider>,
    ) -> Result<Self, QueueError> {
        let http = connector
            .catalog_client(settings.request_timeout, settings.allow_http, AGENT)
            .map_err(|e| QueueError::Client {
                detail: e.to_string(),
            })?;
        Ok(Self {
            http,
            connector: connector.clone(),
            credentials,
            host: address.host(),
            address,
            attempts: settings.attempts.max(1),
        })
    }

    /// Calls `action` until it answers, fails for good, or was sent as often as the settings allow.
    pub(crate) async fn call(&self, action: &str, body: &Value) -> Result<Value, QueueError> {
        let body = body.to_string();
        transport::with_retries(action, self.attempts, |refused| {
            self.send(action, &body, refused)
        })
        .await
    }

    async fn send(&self, action: &str, body: &str, refused: bool) -> Result<Value, QueueError> {
        let request = self.request(action, body, refused).await?;
        read(request.send().await.map_err(transport_error)?).await
    }

    /// The signed request of a call.
    async fn request(
        &self,
        action: &str,
        body: &str,
        refused: bool,
    ) -> Result<reqwest::RequestBuilder, QueueError> {
        let url = &self.address.endpoint;
        self.connector
            .check_request_host(url.host_str().unwrap_or_default())
            .map_err(QueueError::Egress)?;
        let credentials = self
            .credentials
            .credentials(refused)
            .await
            .map_err(|detail| QueueError::Credentials { detail })?;
        let target = format!("AmazonSQS.{action}");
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
            service: "sqs",
            region: &self.address.region,
            date: &date,
            headers: &headers,
            body: body.as_bytes(),
            access_key_id: &credentials.access_key_id,
            secret_access_key: credentials.secret_access_key.expose_secret(),
        }
        .authorization();
        headers.push(("x-amz-date", &date));
        headers.push(("authorization", &authorization));
        let mut request = self
            .http
            .post(url.clone())
            .header(ACCEPT_ENCODING, "identity")
            .body(body.to_owned());
        for (name, value) in headers {
            let mut value = HeaderValue::from_str(value).map_err(|_| QueueError::Credentials {
                detail: format!("the {name} header has characters HTTP does not allow"),
            })?;
            value.set_sensitive(matches!(name, "authorization" | "x-amz-security-token"));
            request = request.header(name, value);
        }
        Ok(request)
    }
}

async fn read(response: reqwest::Response) -> Result<Value, QueueError> {
    let answer = transport::read(response).await?;
    let json = if answer.body.is_empty() {
        Some(Value::Null)
    } else {
        json::parse(&answer.body)
    };
    if answer.is_success() {
        return json.ok_or(QueueError::Protocol("it is not JSON"));
    }
    let error_type = answer
        .headers
        .get("x-amzn-errortype")
        .and_then(|v| v.to_str().ok())
        .map(error_code);
    // An error from something in between, such as a load balancer, need not be JSON.
    Err(refusal(
        answer.status,
        error_type,
        &json.unwrap_or(Value::Null),
    ))
}

/// The error of an answer that is not a success.
fn refusal(status: u16, error_type: Option<String>, json: &Value) -> QueueError {
    let text = |names: [&str; 2]| names.iter().find_map(|n| json.get(*n)?.as_str());
    let code = text(["__type", "code"]).map(error_code).or(error_type);
    // About a wrong signature, the service quotes the request it expected, session token included.
    let quotes_request = code.as_deref().is_some_and(|c| c.contains("Signature"));
    QueueError::Service {
        status,
        code,
        message: (!quotes_request)
            .then(|| text(["message", "Message"]).map(shortened))
            .flatten(),
    }
}

/// The name in `com.amazonaws.sqs#Name:http://...`, cut to what an error code can be.
fn error_code(text: &str) -> String {
    let text = text.split(':').next().unwrap_or_default();
    let name = text.rsplit('#').next().unwrap_or_default();
    name.chars()
        .filter(char::is_ascii_alphanumeric)
        .take(100)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_output_names_no_key() {
        let shown = format!("{:?}", crate::fake::keys("AKIDEXAMPLE"));
        assert_eq!(shown, "Credentials { .. }");
    }

    /// "The Canonical String for this request should have been ...", with the headers that were signed.
    #[test]
    fn the_text_about_a_wrong_signature_is_not_kept() {
        for code in ["SignatureDoesNotMatch", "InvalidSignatureException"] {
            let json = serde_json::json!({"__type": code, "message": "x-amz-security-token:T"});
            assert_eq!(refusal(403, None, &json).log_detail(), "", "{code}");
            let json = serde_json::json!({"message": "x-amz-security-token:T"});
            let error = refusal(403, Some(code.to_owned()), &json);
            assert_eq!(error.log_detail(), "", "{code}");
        }
        let json = serde_json::json!({"__type": "AccessDenied", "message": "no permission"});
        assert_eq!(refusal(403, None, &json).log_detail(), "no permission");
    }

    #[test]
    fn error_codes_lose_their_namespace_and_url() {
        assert_eq!(
            error_code("com.amazonaws.sqs#QueueDoesNotExist"),
            "QueueDoesNotExist"
        );
        assert_eq!(
            error_code("AccessDeniedException:http://internal.amazon.com/coral/"),
            "AccessDeniedException"
        );
    }
}
