// SPDX-License-Identifier: Apache-2.0
//! Calls to the Azure queue service: authorized, checked against the egress rules and retried.

use std::sync::Arc;

use krishiv_store::PolicyConnector;
use reqwest::Method;
use reqwest::header::{ACCEPT_ENCODING, HeaderValue};
use url::Url;

use super::address::AzureSettings;
use super::auth::{AzureCredentials, VERSION, authorize};
use super::xml;
use crate::client::CredentialsProvider;
use crate::error::QueueError;
use crate::transport::{self, AGENT, Answer, shortened, transport_error, with_retries};

#[derive(Debug)]
pub(crate) struct Client {
    http: reqwest::Client,
    connector: PolicyConnector,
    credentials: Arc<dyn CredentialsProvider<AzureCredentials>>,
    account: String,
    attempts: u32,
}

impl Client {
    pub(crate) fn new(
        account: String,
        settings: &AzureSettings,
        connector: &PolicyConnector,
        credentials: Arc<dyn CredentialsProvider<AzureCredentials>>,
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
            account,
            attempts: settings.attempts,
        })
    }

    /// Sends a request without a body and gives the answer of a success.
    pub(crate) async fn call(
        &self,
        action: &str,
        method: &Method,
        url: &Url,
    ) -> Result<Answer, QueueError> {
        with_retries(action, self.attempts, |refused| {
            self.send(method, url, refused)
        })
        .await
    }

    async fn send(&self, method: &Method, url: &Url, refused: bool) -> Result<Answer, QueueError> {
        self.connector
            .check_request_host(url.host_str().unwrap_or_default())
            .map_err(QueueError::Egress)?;
        let credentials = self
            .credentials
            .credentials(refused)
            .await
            .map_err(|detail| QueueError::Credentials { detail })?;
        let unusable = |detail: &str| QueueError::Credentials {
            detail: detail.to_owned(),
        };
        let date = chrono::Utc::now()
            .format("%a, %d %b %Y %H:%M:%S GMT")
            .to_string();
        let mut url = url.clone();
        let authorization = authorize(
            &credentials,
            method.as_str(),
            &mut url,
            &self.account,
            &date,
        )
        .map_err(unusable)?;
        let mut request = self
            .http
            .request(method.clone(), url)
            .header(ACCEPT_ENCODING, "identity")
            .header("x-ms-date", date)
            .header("x-ms-version", VERSION);
        if let Some(value) = authorization {
            let mut value = HeaderValue::from_str(&value).map_err(|_| {
                unusable("the authorization header has characters HTTP does not allow")
            })?;
            value.set_sensitive(true);
            request = request.header("authorization", value);
        }
        let answer = transport::read(request.send().await.map_err(transport_error)?).await?;
        if answer.is_success() {
            Ok(answer)
        } else {
            Err(refusal(&answer))
        }
    }
}

/// The error of an answer that is not a success. Its code is in a header and in the body.
fn refusal(answer: &Answer) -> QueueError {
    // An error from something in between, such as a proxy, need not be XML.
    let body = xml::parse(&answer.body).unwrap_or_default();
    let code = answer
        .headers
        .get("x-ms-error-code")
        .and_then(|v| v.to_str().ok())
        .or_else(|| body.child("Code"))
        .map(|code| {
            code.chars()
                .filter(char::is_ascii_alphanumeric)
                .take(100)
                .collect()
        });
    // The message of an authentication failure quotes what was signed and the signature.
    let secret = matches!(
        code.as_deref(),
        Some("AuthenticationFailed" | "InvalidAuthenticationInfo")
    );
    let message = body.child("Message").filter(|_| !secret).map(shortened);
    QueueError::Service {
        status: answer.status,
        code,
        message,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_authentication_failure_carries_no_message() {
        let message = |code: &str| {
            let answer = Answer {
                status: 403,
                headers: Default::default(),
                body: format!("<Error><Code>{code}</Code><Message>sig=abc</Message></Error>")
                    .into_bytes(),
            };
            match refusal(&answer) {
                QueueError::Service { message, .. } => message,
                _ => None,
            }
        };
        assert_eq!(message("AuthenticationFailed"), None);
        assert_eq!(message("InvalidAuthenticationInfo"), None);
        assert!(message("QueueNotFound").is_some());
    }
}
