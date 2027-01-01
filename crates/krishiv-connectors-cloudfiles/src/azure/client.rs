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
use crate::transport::{self, AGENT, Answer, for_log, transport_error, with_retries};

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

    /// Like [`Self::call`], but sends the request a single time: for what may fail without harm.
    pub(crate) async fn call_once(
        &self,
        action: &str,
        method: &Method,
        url: &Url,
    ) -> Result<Answer, QueueError> {
        with_retries(action, 1, |refused| self.send(method, url, refused)).await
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

/// A code without anything that no code has.
fn plain(code: &str) -> String {
    code.chars()
        .filter(char::is_ascii_alphanumeric)
        .take(100)
        .collect()
}

/// The error of an answer that is not a success. Its code is in a header and in the body.
fn refusal(answer: &Answer) -> QueueError {
    // An error from something in between, such as a proxy, need not be XML.
    let body = xml::parse(&answer.body).unwrap_or_default();
    let code = answer
        .headers
        .get("x-ms-error-code")
        .and_then(|v| v.to_str().ok())
        .map(plain)
        .filter(|code| !code.is_empty())
        .or_else(|| body.child("Code").map(plain));
    // The message of an authentication failure quotes what was signed and the signature.
    let secret = matches!(answer.status, 401 | 403)
        || matches!(
            code.as_deref(),
            Some("AuthenticationFailed" | "InvalidAuthenticationInfo")
        );
    let message = body.child("Message").filter(|_| !secret).map(for_log);
    QueueError::Service {
        status: answer.status,
        code,
        message,
    }
}

#[cfg(test)]
mod tests {
    use reqwest::header::HeaderMap;

    use super::*;

    fn refused(status: u16, header: Option<&'static str>, code: &str) -> (String, Option<String>) {
        let mut headers = HeaderMap::new();
        if let Some(value) = header {
            headers.insert("x-ms-error-code", HeaderValue::from_static(value));
        }
        let body = format!("<Error><Code>{code}</Code><Message>quoted</Message></Error>");
        match refusal(&Answer::new(status, headers, body.into_bytes())) {
            QueueError::Service { code, message, .. } => (code.unwrap_or_default(), message),
            e => panic!("{e}"),
        }
    }

    #[test]
    fn an_authentication_failure_carries_no_message() {
        for (status, code) in [
            (403, "AuthenticationFailed"),
            (400, "AuthenticationFailed"),
            (400, "InvalidAuthenticationInfo"),
            (401, "Other"),
            (403, "AuthorizationFailure"),
        ] {
            assert_eq!(refused(status, None, code), (code.to_owned(), None));
        }
        assert!(refused(404, None, "QueueNotFound").1.is_some());
    }

    #[test]
    fn a_header_without_a_code_does_not_hide_the_one_of_the_body() {
        for header in ["", " ", "--"] {
            let (code, message) = refused(400, Some(header), "AuthenticationFailed");
            assert_eq!((code.as_str(), message), ("AuthenticationFailed", None));
        }
        assert_eq!(refused(400, Some("InHeader"), "InBody").0, "InHeader");
    }
}
