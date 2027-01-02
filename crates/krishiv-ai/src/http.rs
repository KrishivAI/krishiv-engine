// SPDX-License-Identifier: Apache-2.0
//! The provider for servers that speak the OpenAI HTTP API (`local` and `openai-compatible`).
//!
//! The requests are made by the `sarathi-provider` crate (ADR 0072). This file maps the engine's calls and errors
//! to that crate's and holds the engine's rules: one HTTP request for each prompt, one for each batch of texts to
//! embed, no retry (the caller retries), the call's deadline and size limit, and a credential that is read when the
//! request is made and never shown.

use std::fmt;
use std::sync::{Mutex, PoisonError};
use std::time::Instant;

use async_trait::async_trait;
use krishiv_ai_sdk::{
    CallContext, Capabilities, CompleteBatch, CompleteParams, Completion, EmbedBatch, Embedding,
    ModelProvider, ModelRef, Outcome, ProviderError, ProviderErrorKind, TokenBatch, TokenUsage,
    check_rows,
};
use krishiv_common::secret::SecretString;
use sarathi_provider::types::{ChatResponse, FinishReason, Usage};
use sarathi_provider::{
    ChatRequest, Client, EmbeddingsRequest, Error, ErrorKind, ResponseFormat, Target,
};
use serde_json::{Map, Value};

use crate::config::{PROVIDER_PREFIX, ProviderDecl, is_loopback};

/// The most texts one embedding request holds: the limit of OpenAI's API, which other servers follow or exceed.
const MAX_INPUTS: usize = 2048;

/// The name sent with a JSON schema; the API requires one.
const SCHEMA_NAME: &str = "answer";

/// The member that holds the answer when the schema's root is not an object, which the API requires.
const WRAPPED: &str = "value";

/// A shorter start of a secret at the end of a message tells nothing: keys begin with common words.
const LEAST_CUT: usize = 4;

/// How `sarathi-provider` begins the message of an answer over the size limit. It has no error kind of its own for
/// that; `an_answer_over_the_limit_is_too_large` fails if the text changes.
const TOO_LARGE: &str = "the response is larger than the limit of";

/// A [`ModelProvider`] for one declared server with the OpenAI HTTP API.
///
/// The declaration's credential is resolved at each call, on the machine that sends the request. The HTTP client,
/// with its open connections, is kept while the credential stays the same. It follows no redirects.
pub struct HttpProvider {
    id: String,
    declaration: ProviderDecl,
    client: Mutex<Option<Connected>>,
}

/// A client and the credential it was made with.
struct Connected {
    credential: Option<SecretString>,
    client: Client,
}

/// What one call needs: the client with the call's limits, and the credential to remove from error texts.
struct Call {
    client: Client,
    credential: Option<SecretString>,
}

impl HttpProvider {
    /// The provider `id` as declared. No request is made and the credential is not read yet.
    pub fn new(id: impl Into<String>, declaration: ProviderDecl) -> Self {
        Self {
            id: id.into(),
            declaration,
            client: Mutex::new(None),
        }
    }

    /// The declaration this provider was made from.
    pub fn declaration(&self) -> &ProviderDecl {
        &self.declaration
    }

    fn credential(&self) -> Result<Option<SecretString>, ProviderError> {
        let Some(reference) = &self.declaration.credential else {
            return Ok(None);
        };
        let key = format!("{PROVIDER_PREFIX}{}.credential", self.id);
        // The cause names a file or a variable of the server, which a user of the query must not learn.
        reference.resolve(&key).map(Some).map_err(|_| {
            ProviderError::new(
                ProviderErrorKind::Authentication,
                &format!("the credential that {key} refers to cannot be read"),
                &[],
            )
        })
    }

    /// The client for the credential's present value.
    fn client(&self, credential: Option<&SecretString>) -> Result<Client, ProviderError> {
        let present = credential.map(SecretString::expose_secret);
        let mut held = self.client.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(connected) = &*held {
            let made_with = connected
                .credential
                .as_ref()
                .map(SecretString::expose_secret);
            if made_with == present {
                return Ok(connected.client.clone());
            }
        }
        let url = &self.declaration.url;
        // The declaration refuses this when it is parsed, but its fields can be changed afterwards.
        if present.is_some() && url.scheme() != "https" && !is_loopback(url) {
            return Err(ProviderError::new(
                ProviderErrorKind::InvalidRequest,
                "a credential is sent only over https or to this machine",
                &[],
            ));
        }
        let url = url.as_str().trim_end_matches('/');
        let target = Target::openai_compatible(url, present.unwrap_or_default());
        // Plain HTTP carries a credential only to this machine: checked above.
        let client =
            Client::new_allowing_http(target).map_err(|e| provider_error(&e, credential))?;
        *held = Some(Connected {
            credential: credential.cloned(),
            client: client.clone(),
        });
        Ok(client)
    }

    fn call(&self, cx: &CallContext) -> Result<Call, ProviderError> {
        let credential = self.credential()?;
        let client = self
            .client(credential.as_ref())?
            .with_max_response_bytes(cx.max_response_bytes);
        Ok(Call { client, credential })
    }
}

impl fmt::Debug for HttpProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpProvider")
            .field("id", &self.id)
            .field("url", &self.declaration.url.as_str())
            .finish_non_exhaustive()
    }
}

impl Call {
    /// The client limited to the time the call has left; an error when it has none.
    fn client(&self, cx: &CallContext) -> Result<Client, ProviderError> {
        let client = self.client.clone();
        match cx.remaining(Instant::now()) {
            None => Ok(client),
            Some(left) if left.is_zero() => Err(ProviderError::new(
                ProviderErrorKind::Timeout,
                "the time limit passed before the request was sent",
                &[],
            )),
            Some(left) => Ok(client.with_timeout(left)),
        }
    }

    fn error(&self, error: &Error) -> ProviderError {
        provider_error(error, self.credential.as_ref())
    }

    async fn complete(
        &self,
        request: ChatRequest,
        cx: &CallContext,
    ) -> Result<Completion, ProviderError> {
        let answer = self.client(cx)?.chat(request).await;
        Ok(completion(answer.map_err(|e| self.error(&e))?))
    }
}

#[async_trait]
impl ModelProvider for HttpProvider {
    fn id(&self) -> &str {
        &self.id
    }

    fn capabilities(&self, _model: &ModelRef) -> Capabilities {
        let mut can = Capabilities::default();
        can.complete = true;
        can.embed = true;
        can.json_schema = true;
        can.max_rows = Some(MAX_INPUTS);
        can
    }

    async fn complete(
        &self,
        batch: CompleteBatch,
        cx: &CallContext,
    ) -> Result<Vec<Outcome<Completion>>, ProviderError> {
        refuse_version(&batch.model)?;
        let (schema, wrapped) = response_format(&batch.params)?;
        let call = self.call(cx)?;
        let mut answers = Vec::with_capacity(batch.prompts.len());
        for prompt in batch.prompts {
            let request = chat_request(&batch.model, &batch.params, schema.as_ref(), prompt);
            let mut answer = call.complete(request, cx).await;
            if wrapped && let Ok(completion) = &mut answer {
                unwrap_value(completion);
            }
            answers.push(answer);
        }
        Ok(answers)
    }

    async fn embed(
        &self,
        batch: EmbedBatch,
        cx: &CallContext,
    ) -> Result<Vec<Outcome<Embedding>>, ProviderError> {
        refuse_version(&batch.model)?;
        let rows = batch.texts.len();
        if rows == 0 {
            return Ok(Vec::new());
        }
        let call = self.call(cx)?;
        // The declared dimension is not sent: many servers refuse a request that has `dimensions`.
        let request = EmbeddingsRequest::new(batch.model.model.as_str(), batch.texts);
        let answer = call.client(cx)?.embed(request).await;
        let answer = answer.map_err(|e| call.error(&e))?;
        let mut input = answer.prompt_tokens.map(u64::from);
        let answers = answer
            .vectors
            .into_iter()
            .map(|values| {
                let usage = TokenUsage {
                    input: input.take(),
                    output: None,
                };
                Ok(Embedding::new(values, usage))
            })
            .collect();
        // The executor checks the dimension, after it has counted the tokens.
        check_rows(rows, answers)
    }

    async fn count_tokens(
        &self,
        _batch: TokenBatch,
        _cx: &CallContext,
    ) -> Result<Vec<u32>, ProviderError> {
        Err(ProviderError::new(
            ProviderErrorKind::Unsupported,
            "the OpenAI HTTP API does not count tokens",
            &[],
        ))
    }
}

/// The API has no field for a version, and an answer must not be taken for one of a version that was not asked.
fn refuse_version(model: &ModelRef) -> Result<(), ProviderError> {
    if model.version.is_none() {
        return Ok(());
    }
    Err(ProviderError::new(
        ProviderErrorKind::InvalidRequest,
        "the OpenAI HTTP API has no model version: leave `version` out and name the version in `model`",
        &[],
    ))
}

/// The response format to send, and whether the schema was wrapped into an object.
fn response_format(
    params: &CompleteParams,
) -> Result<(Option<ResponseFormat>, bool), ProviderError> {
    let Some(text) = &params.json_schema else {
        return Ok((None, false));
    };
    let mut schema: Value = serde_json::from_str(text).map_err(|_| {
        ProviderError::new(
            ProviderErrorKind::InvalidRequest,
            "the JSON schema of the answer is not valid JSON",
            &[],
        )
    })?;
    let wrapped = schema.get("type").and_then(Value::as_str) != Some("object");
    if wrapped {
        schema = wrap(schema);
    }
    // `strict` is left out: servers that know it refuse schemas with optional members, and the engine checks the
    // answer itself.
    let format = ResponseFormat::JsonSchema {
        name: SCHEMA_NAME.to_owned(),
        schema,
        strict: None,
        description: None,
    };
    Ok((Some(format), wrapped))
}

/// `schema` as the one required member of an object. Its definitions stay at the root, where `$ref` looks for them.
fn wrap(mut schema: Value) -> Value {
    let mut root = Map::new();
    if let Some(members) = schema.as_object_mut() {
        for key in ["$defs", "definitions"] {
            if let Some(definitions) = members.remove(key) {
                root.insert(key.to_owned(), definitions);
            }
        }
    }
    root.insert("type".to_owned(), "object".into());
    root.insert(
        "properties".to_owned(),
        Value::Object(Map::from_iter([(WRAPPED.to_owned(), schema)])),
    );
    root.insert("required".to_owned(), vec![Value::from(WRAPPED)].into());
    root.insert("additionalProperties".to_owned(), false.into());
    Value::Object(root)
}

/// The JSON text of the wrapped member. An answer without that member stays as it is, for the caller to judge:
/// a server may ignore the schema. One with that member and more is no answer.
fn unwrap_value(completion: &mut Completion) {
    let Ok(Value::Object(mut members)) = serde_json::from_str(&completion.text) else {
        return;
    };
    let alone = members.len() == 1;
    let Some(value) = members.remove(WRAPPED) else {
        return;
    };
    if alone {
        completion.text = value.to_string();
    } else {
        completion.unusable = Some("the answer has members beside the one that was asked for");
    }
}

fn chat_request(
    model: &ModelRef,
    params: &CompleteParams,
    schema: Option<&ResponseFormat>,
    prompt: String,
) -> ChatRequest {
    let mut request = ChatRequest::new(model.model.as_str());
    if let Some(system) = &params.system {
        request = request.system(system.as_str());
    }
    request = request.user(prompt);
    if let Some(most) = params.max_tokens {
        request = request.max_tokens(most);
    }
    if let Some(temperature) = params.temperature {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "a temperature is a small number; f32 is what the request type holds"
        )]
        let temperature = temperature as f32;
        request = request.temperature(temperature);
    }
    if let Some(schema) = schema {
        request = request.response_format(schema.clone());
    }
    request
}

/// An answer that cannot be used is returned all the same, marked, so that its tokens are counted.
fn completion(answer: ChatResponse) -> Completion {
    // No request offers tools, so a call of one is no answer, also beside a text.
    let unusable = if answer.finish_reason == Some(FinishReason::ContentFilter) {
        Some("the provider's content filter withheld the answer")
    } else if answer.finish_reason == Some(FinishReason::ToolCalls) || !answer.tool_calls.is_empty()
    {
        Some("the provider answered with a tool call, and no tool was offered")
    } else {
        None
    };
    let usage = answer.usage.as_ref().map(token_usage).unwrap_or_default();
    let mut completion = Completion::new(answer.content, usage);
    completion.model_version = Some(answer.model).filter(|m| !m.is_empty());
    completion.unusable = unusable;
    completion
}

/// The input tokens include those read from and written to the provider's cache.
fn token_usage(usage: &Usage) -> TokenUsage {
    TokenUsage {
        input: usage.input_volume(),
        output: usage.output_tokens.map(u64::from),
    }
}

fn provider_error(error: &Error, credential: Option<&SecretString>) -> ProviderError {
    let kind = match error.kind {
        ErrorKind::Auth | ErrorKind::Permission => ProviderErrorKind::Authentication,
        ErrorKind::NotFound
        | ErrorKind::InvalidRequest
        | ErrorKind::ContextOverflow
        | ErrorKind::Refusal => ProviderErrorKind::InvalidRequest,
        ErrorKind::RateLimited => ProviderErrorKind::RateLimited,
        ErrorKind::Upstream | ErrorKind::Network | ErrorKind::CircuitOpen => {
            ProviderErrorKind::Unavailable
        }
        ErrorKind::Timeout => ProviderErrorKind::Timeout,
        ErrorKind::Malformed if error.message.starts_with(TOO_LARGE) => {
            ProviderErrorKind::ResponseTooLarge
        }
        _ => ProviderErrorKind::InvalidResponse,
    };
    let secrets: Vec<&str> = credential
        .map(SecretString::expose_secret)
        .into_iter()
        .collect();
    let message = without_cut_secret(&error.message, &secrets);
    let mapped = ProviderError::new(kind, message, &secrets);
    match error.retry_after {
        Some(wait) => mapped.with_retry_after(wait),
        None => mapped,
    }
}

/// `message` without the start of a secret at its end. `sarathi-provider` cuts a body that is no JSON before
/// anything removes secrets from it, and a secret that the cut went through is not found by its full text.
/// The message's length tells nothing: a whole secret removed before the end has made it shorter than the cut.
fn without_cut_secret<'a>(message: &'a str, secrets: &[&str]) -> &'a str {
    let kept = secrets.iter().find_map(|secret| {
        let mut starts = secret.char_indices().rev().map(|(at, _)| at);
        let longest = starts.find(|at| *at >= LEAST_CUT && message.ends_with(&secret[..*at]))?;
        message.get(..message.len() - longest)
    });
    kept.unwrap_or(message)
}

#[cfg(test)]
#[path = "http_tests.rs"]
mod tests;
