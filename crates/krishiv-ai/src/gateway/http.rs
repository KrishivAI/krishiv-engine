// SPDX-License-Identifier: Apache-2.0
//! The gateway's HTTP transport: the OpenAI HTTP API with a query's token and the query id header.
//!
//! The bodies are written and read by `sarathi-provider` (ADR 0072). The request is sent from here, because the
//! engine needs the gateway's own error body (a spent budget and a rate limit are both status 429) and a header that
//! that crate's client does not send.

use std::fmt;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use krishiv_ai_sdk::{
    CallContext, Capabilities, CompleteBatch, Completion, EmbedBatch, Embedding, ModelRef, Outcome,
    ProviderError, ProviderErrorKind, TokenBatch,
};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue, RETRY_AFTER};
use sarathi_provider::wire::embeddings::EmbeddingsRequest;
use sarathi_provider::wire::error::TranslateError;
use sarathi_provider::wire::provider::{HttpRequest, ProviderKind, Target};
use sarathi_provider::wire::{classify, embeddings, provider};
use url::Url;

use super::{GatewayToken, GatewayTransport, QUERY_ID_HEADER, response_error};
use crate::http::{chat_request, completion, embedding_rows, openai_capabilities, response_format};

/// How long a connection to the gateway may take to open.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// How long the gateway may send nothing. It ends a call that has no deadline of its own.
const IDLE_TIMEOUT: Duration = Duration::from_mins(5);

/// Sends a [`GatewayProvider`](super::GatewayProvider)'s calls to one gateway over HTTP.
///
/// It sends each request once, only to the declared address: it follows no redirect and uses no proxy.
pub struct HttpTransport {
    url: String,
    client: reqwest::Client,
}

impl HttpTransport {
    /// A transport for the gateway at `url`, the address of a checked declaration. It does not connect.
    ///
    /// # Errors
    ///
    /// [`ProviderErrorKind::Unavailable`] when the HTTP client cannot be built.
    pub fn new(url: &Url) -> Result<Self, ProviderError> {
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .https_only(url.scheme() == "https")
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(IDLE_TIMEOUT)
            .build()
            .map_err(|e| send_error(e, &[]))?;
        Ok(Self {
            url: url.as_str().trim_end_matches('/').to_owned(),
            client,
        })
    }

    fn target(&self, model: &ModelRef, token: &GatewayToken) -> Target {
        Target::new(
            ProviderKind::OpenAi,
            self.url.as_str(),
            Some(token.expose().to_owned()),
            model.model.as_str(),
        )
    }

    /// Sends `request` once and returns the body of a successful answer with its status.
    async fn send(
        &self,
        request: HttpRequest,
        token: &GatewayToken,
        cx: &CallContext,
    ) -> Result<(u16, Vec<u8>), ProviderError> {
        let secrets = [token.expose()];
        let mut call = self
            .client
            .post(request.url)
            .headers(headers(&request.headers, &cx.query_id)?)
            .body(request.body);
        match cx.remaining(Instant::now()) {
            Some(left) if left.is_zero() => {
                return Err(ProviderError::new(
                    ProviderErrorKind::Timeout,
                    "the time limit passed before the request was sent",
                    &[],
                ));
            }
            Some(left) => call = call.timeout(left),
            None => {}
        }
        let mut response = call.send().await.map_err(|e| send_error(e, &secrets))?;
        let status = response.status().as_u16();
        let retry_after = response
            .headers()
            .get(RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(classify::parse_retry_after)
            .map(Duration::from_secs);
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| send_error(e, &secrets))?
        {
            if chunk.len() > cx.max_response_bytes.saturating_sub(body.len()) {
                return Err(ProviderError::new(
                    ProviderErrorKind::ResponseTooLarge,
                    &format!(
                        "the AI gateway's answer is larger than the limit of {} bytes",
                        cx.max_response_bytes
                    ),
                    &[],
                ));
            }
            body.extend_from_slice(&chunk);
        }
        if (200..300).contains(&status) && !holds_an_error(&body) {
            Ok((status, body))
        } else {
            Err(response_error(status, &body, retry_after, &secrets))
        }
    }
}

impl fmt::Debug for HttpTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpTransport")
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl GatewayTransport for HttpTransport {
    fn capabilities(&self, _model: &ModelRef) -> Capabilities {
        openai_capabilities()
    }

    async fn complete(
        &self,
        batch: &CompleteBatch,
        token: &GatewayToken,
        cx: &CallContext,
    ) -> Result<Vec<Outcome<Completion>>, ProviderError> {
        let schema = response_format(&batch.params)?;
        let target = self.target(&batch.model, token);
        let mut answers = Vec::with_capacity(batch.prompts.len());
        for prompt in &batch.prompts {
            let request =
                chat_request(&batch.model, &batch.params, schema.as_ref(), prompt.clone());
            let request = provider::build_request(&target, &request.inner)
                .map_err(|e| translate_error(&e, token))?;
            // A failure is this prompt's own: the answers already paid for are kept.
            answers.push(
                self.send(request, token, cx)
                    .await
                    .and_then(|(status, body)| {
                        let answer = provider::parse_response(ProviderKind::OpenAi, status, &body);
                        completion(answer.map_err(|e| translate_error(&e, token))?)
                    }),
            );
        }
        Ok(answers)
    }

    async fn embed(
        &self,
        batch: &EmbedBatch,
        token: &GatewayToken,
        cx: &CallContext,
    ) -> Result<Vec<Outcome<Embedding>>, ProviderError> {
        if batch.texts.is_empty() {
            return Ok(Vec::new());
        }
        let request = EmbeddingsRequest::new(batch.model.model.as_str(), batch.texts.clone());
        let message = embeddings::build_request(&self.target(&batch.model, token), &request)
            .map_err(|e| translate_error(&e, token))?;
        let (status, body) = self.send(message, token, cx).await?;
        let answer = embeddings::parse_response(status, &body, &request)
            .map_err(|e| translate_error(&e, token))?;
        embedding_rows(answer, batch.texts.len(), batch.model.dimension)
    }

    async fn count_tokens(
        &self,
        _batch: &TokenBatch,
        _token: &GatewayToken,
        _cx: &CallContext,
    ) -> Result<Vec<u32>, ProviderError> {
        Err(ProviderError::new(
            ProviderErrorKind::Unsupported,
            "the AI gateway does not count tokens",
            &[],
        ))
    }
}

/// The request's headers and the query id. A value is never named in the error: one of them is the token.
fn headers(pairs: &[(String, String)], query_id: &str) -> Result<HeaderMap, ProviderError> {
    let mut all = HeaderMap::with_capacity(pairs.len() + 1);
    let pairs = pairs.iter().map(|(n, v)| (n.as_str(), v.as_str()));
    for (name, value) in pairs.chain([(QUERY_ID_HEADER, query_id)]) {
        let header = HeaderName::from_bytes(name.as_bytes())
            .ok()
            .zip(HeaderValue::from_str(value).ok());
        let Some((header, mut value)) = header else {
            return Err(ProviderError::new(
                ProviderErrorKind::InvalidRequest,
                &format!("the value of the request header {name} is not valid"),
                &[],
            ));
        };
        value.set_sensitive(header == reqwest::header::AUTHORIZATION);
        all.insert(header, value);
    }
    Ok(all)
}

/// Whether a successful answer is an error after all: a gateway that fails late has already sent its status.
fn holds_an_error(body: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(body)
        .is_ok_and(|body| body.get("error").is_some_and(serde_json::Value::is_object))
}

fn send_error(error: reqwest::Error, secrets: &[&str]) -> ProviderError {
    if error.is_timeout() {
        return ProviderError::new(
            ProviderErrorKind::Timeout,
            "the AI gateway did not answer in time",
            &[],
        );
    }
    let error = error.without_url();
    // The cause ("connection refused", a certificate's fault) is only in the sources.
    let mut text = format!("the request to the AI gateway failed: {error}");
    let mut source = std::error::Error::source(&error);
    while let Some(cause) = source {
        text = format!("{text}: {cause}");
        source = cause.source();
    }
    ProviderError::new(ProviderErrorKind::Unavailable, &text, secrets)
}

fn translate_error(error: &TranslateError, token: &GatewayToken) -> ProviderError {
    let kind = match error {
        TranslateError::InvalidRequest(_) => ProviderErrorKind::InvalidRequest,
        TranslateError::Unsupported(_) => ProviderErrorKind::Unsupported,
        _ => ProviderErrorKind::InvalidResponse,
    };
    ProviderError::new(kind, &error.to_string(), &[token.expose()])
}

#[cfg(test)]
mod tests;
