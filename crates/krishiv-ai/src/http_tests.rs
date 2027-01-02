// SPDX-License-Identifier: Apache-2.0
//! Tests of the HTTP provider against the fake model server.

use std::io::{Seek, SeekFrom, Write};
use std::time::Duration;

use serde_json::{Value, json};

use super::*;
use crate::config::{AiDeclarations, LOCAL};
use crate::testing::{DIMENSION, FakeModelServer, Reply, vector};

const LIMIT: usize = 1 << 20;

fn provider(url: &str, credential: Option<&str>) -> HttpProvider {
    let mut settings = vec![("krishiv.ai.provider.local.url", url)];
    if let Some(credential) = credential {
        settings.push(("krishiv.ai.provider.local.credential", credential));
    }
    let declared = AiDeclarations::parse(settings).unwrap();
    HttpProvider::new(LOCAL, declared.provider(LOCAL).unwrap().clone())
}

fn cx() -> CallContext {
    CallContext::new("q1", LIMIT)
}

fn model() -> ModelRef {
    ModelRef::new("m", "vendor/model-1")
}

fn prompts(texts: &[&str]) -> CompleteBatch {
    let texts = texts.iter().map(|t| (*t).to_owned()).collect();
    CompleteBatch::new(model(), texts, CompleteParams::default())
}

fn texts(texts: &[&str]) -> EmbedBatch {
    EmbedBatch::new(model(), texts.iter().map(|t| (*t).to_owned()).collect())
}

/// The error of the only prompt of a completion that `reply` answers.
async fn failure(reply: Reply) -> ProviderError {
    let server = FakeModelServer::with_script(move |_, _| reply.clone()).unwrap();
    let answers = provider(&server.url(), None)
        .complete(prompts(&["a"]), &cx())
        .await
        .unwrap();
    assert_eq!(
        server.request_count(),
        1,
        "the provider must not retry by itself"
    );
    answers.into_iter().next().unwrap().unwrap_err()
}

/// Why the only answer to a prompt cannot be used, and the tokens it still reports.
async fn unusable(reply: String) -> (&'static str, Option<u64>) {
    let server = FakeModelServer::with_script(move |_, _| Reply::Json(200, reply.clone())).unwrap();
    let answers = provider(&server.url(), None)
        .complete(prompts(&["a"]), &cx())
        .await
        .unwrap();
    let answer = answers[0].as_ref().unwrap();
    (answer.unusable.unwrap(), answer.usage.input)
}

#[tokio::test]
async fn each_prompt_is_one_request_in_order() {
    let server = FakeModelServer::start().unwrap();
    let mut batch = prompts(&["one", "two"]);
    batch.params.system = Some("be brief".to_owned());
    batch.params.max_tokens = Some(7);
    batch.params.temperature = Some(0.5);
    batch.params.json_schema = Some(r#"{"type":"object"}"#.to_owned());
    let answers = provider(&server.url(), None)
        .complete(batch, &cx())
        .await
        .unwrap();
    let answers: Vec<_> = answers.into_iter().map(|a| a.unwrap().text).collect();
    assert_eq!(answers, ["echo: one", "echo: two"]);

    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[1].texts(), ["two"]);
    assert_eq!(requests[0].target, "/v1/chat/completions");
    let sent = requests[0].json();
    assert_eq!(sent["model"], "vendor/model-1");
    assert_eq!(
        sent["messages"][0],
        json!({"role": "system", "content": "be brief"})
    );
    assert_eq!(sent["temperature"], 0.5);
    assert_eq!(
        sent["response_format"],
        json!({"type": "json_schema",
               "json_schema": {"name": "answer", "schema": {"type": "object"}}})
    );
    assert!(
        sent["max_tokens"] == 7 || sent["max_completion_tokens"] == 7,
        "{sent}"
    );
}

#[tokio::test]
async fn one_failed_prompt_leaves_the_others() {
    let server = FakeModelServer::with_script(|_, request| {
        if request.texts() == ["bad"] {
            Reply::Json(400, r#"{"error":{"message":"no"}}"#.to_owned())
        } else {
            Reply::Answer
        }
    })
    .unwrap();
    let answers = provider(&server.url(), None)
        .complete(prompts(&["a", "bad", "c"]), &cx())
        .await
        .unwrap();
    assert_eq!(answers[0].as_ref().unwrap().text, "echo: a");
    let error = answers[1].as_ref().unwrap_err();
    assert_eq!(error.kind(), ProviderErrorKind::InvalidRequest);
    assert_eq!(answers[2].as_ref().unwrap().text, "echo: c");
}

#[tokio::test]
async fn usage_and_model_version_come_from_the_answer() {
    let body = json!({
        "id": "1", "object": "chat.completion", "created": 1, "model": "model-1-2026",
        "choices": [{"index": 0, "finish_reason": "stop",
                     "message": {"role": "assistant", "content": "hi"}}],
        "usage": {"prompt_tokens": 11, "completion_tokens": 3, "total_tokens": 14}
    });
    let server =
        FakeModelServer::with_script(move |_, _| Reply::Json(200, body.to_string())).unwrap();
    let answers = provider(&server.url(), None)
        .complete(prompts(&["a"]), &cx())
        .await
        .unwrap();
    let answer = answers[0].as_ref().unwrap();
    assert_eq!(answer.text, "hi");
    assert_eq!(answer.model_version.as_deref(), Some("model-1-2026"));
    assert_eq!(
        (answer.usage.input, answer.usage.output),
        (Some(11), Some(3))
    );
}

#[tokio::test]
async fn a_withheld_answer_is_an_error() {
    let body = json!({
        "id": "1", "object": "chat.completion", "created": 1, "model": "m",
        "choices": [{"index": 0, "finish_reason": "content_filter",
                     "message": {"role": "assistant", "content": ""}}]
    });
    let (why, _) = unusable(body.to_string()).await;
    assert!(why.contains("content filter"), "{why}");
}

#[tokio::test]
async fn a_schema_that_is_not_json_sends_nothing() {
    let server = FakeModelServer::start().unwrap();
    let mut batch = prompts(&["a"]);
    batch.params.json_schema = Some("{".to_owned());
    let error = provider(&server.url(), None)
        .complete(batch, &cx())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ProviderErrorKind::InvalidRequest);
    assert_eq!(server.request_count(), 0);
}

#[tokio::test]
async fn a_batch_of_texts_is_one_request() {
    let server = FakeModelServer::start().unwrap();
    let provider = provider(&server.url(), None);
    let mut batch = texts(&["x", "y"]);
    batch.model.dimension = Some(DIMENSION);
    let rows = provider.embed(batch, &cx()).await.unwrap();
    assert_eq!(rows[0].as_ref().unwrap().values, vector("x"));
    assert_eq!(rows[1].as_ref().unwrap().values, vector("y"));
    // The request's tokens are counted once.
    assert_eq!(rows[1].as_ref().unwrap().usage.input, None);
    assert_eq!(server.request_count(), 1);
    let sent = server.requests()[0].json();
    assert_eq!(sent["model"], "vendor/model-1");
    assert!(sent.get("dimensions").is_none(), "{sent}");

    assert!(provider.embed(texts(&[]), &cx()).await.unwrap().is_empty());
    assert_eq!(server.request_count(), 1, "no texts, no request");
}

#[tokio::test]
async fn statuses_have_their_error_kind() {
    use ProviderErrorKind as Kind;
    for (status, kind) in [
        (400, Kind::InvalidRequest),
        (401, Kind::Authentication),
        (403, Kind::Authentication),
        (404, Kind::InvalidRequest),
        (429, Kind::RateLimited),
        (500, Kind::Unavailable),
        (503, Kind::Unavailable),
    ] {
        let error = failure(Reply::Json(status, "{}".to_owned())).await;
        assert_eq!(error.kind(), kind, "{status}: {error}");
    }
    let error = failure(Reply::Json(200, "not json".to_owned())).await;
    assert_eq!(error.kind(), Kind::InvalidResponse);
}

#[tokio::test]
async fn the_wait_a_server_asks_for_is_kept() {
    let error = failure(Reply::RetryAfter(429, 3)).await;
    assert_eq!(error.kind(), ProviderErrorKind::RateLimited);
    assert_eq!(error.retry_after(), Some(Duration::from_secs(3)));
}

#[tokio::test]
async fn an_answer_over_the_limit_is_too_large() {
    for declared in [true, false] {
        let error = failure(Reply::Oversized {
            bytes: LIMIT + 1,
            declared,
        })
        .await;
        assert_eq!(
            error.kind(),
            ProviderErrorKind::ResponseTooLarge,
            "{declared}: {error}"
        );
    }
}

#[tokio::test]
async fn a_server_that_is_down_is_unavailable() {
    let server = FakeModelServer::start().unwrap();
    let url = server.url();
    drop(server);
    let answers = provider(&url, None)
        .complete(prompts(&["a"]), &cx())
        .await
        .unwrap();
    let error = answers[0].as_ref().unwrap_err();
    assert_eq!(error.kind(), ProviderErrorKind::Unavailable);
}

#[tokio::test]
async fn the_deadline_ends_a_call() {
    let server =
        FakeModelServer::with_script(|_, _| Reply::Stall(Duration::from_secs(20))).unwrap();
    let provider = provider(&server.url(), None);
    let started = Instant::now();
    let soon = cx().with_deadline(started + Duration::from_millis(200));
    let answers = provider
        .complete(prompts(&["a", "b"]), &soon)
        .await
        .unwrap();
    for answer in &answers {
        let error = answer.as_ref().unwrap_err();
        assert_eq!(error.kind(), ProviderErrorKind::Timeout);
    }
    assert!(started.elapsed() < Duration::from_secs(10));
    // The time was gone before the second prompt's turn.
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn without_a_credential_no_authorization_is_sent() {
    let server = FakeModelServer::start().unwrap();
    provider(&server.url(), None)
        .complete(prompts(&["a"]), &cx())
        .await
        .unwrap();
    assert_eq!(server.requests()[0].header("authorization"), None);
}

#[tokio::test]
async fn a_credential_is_read_at_each_call() {
    let server = FakeModelServer::start().unwrap();
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(b"first-key\n").unwrap();
    let reference = format!("file:{}", file.path().display());
    let provider = provider(&server.url(), Some(&reference));
    provider.complete(prompts(&["a"]), &cx()).await.unwrap();

    file.as_file().set_len(0).unwrap();
    file.seek(SeekFrom::Start(0)).unwrap();
    file.write_all(b"second-key\n").unwrap();
    provider.complete(prompts(&["b"]), &cx()).await.unwrap();

    let sent: Vec<_> = server
        .requests()
        .iter()
        .map(|r| r.header("authorization").unwrap().to_owned())
        .collect();
    assert_eq!(sent, ["Bearer first-key", "Bearer second-key"]);
    let shown = format!("{provider:?}");
    assert!(!shown.contains("key"), "{shown}");
}

#[tokio::test]
async fn a_credential_is_never_in_an_error() {
    let server = FakeModelServer::with_script(|_, _| Reply::EchoCredential).unwrap();
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(b"very-secret-key").unwrap();
    let reference = format!("file:{}", file.path().display());
    let answers = provider(&server.url(), Some(&reference))
        .complete(prompts(&["a"]), &cx())
        .await
        .unwrap();
    assert_eq!(
        server.requests()[0].header("authorization"),
        Some("Bearer very-secret-key")
    );
    let error = answers[0].as_ref().unwrap_err();
    let shown = format!("{error} {error:?}");
    assert!(!shown.contains("very-secret-key"), "{shown}");
}

#[tokio::test]
async fn an_unreadable_credential_sends_nothing_and_names_only_its_setting() {
    let server = FakeModelServer::start().unwrap();
    let provider = provider(&server.url(), Some("file:/nonexistent/model-key"));
    let error = provider.complete(prompts(&["a"]), &cx()).await.unwrap_err();
    assert_eq!(error.kind(), ProviderErrorKind::Authentication);
    let text = error.message();
    assert!(
        text.contains("krishiv.ai.provider.local.credential"),
        "{text}"
    );
    assert!(!text.contains("nonexistent"), "{text}");
    assert_eq!(server.request_count(), 0);
}

/// A chat answer whose message is `message`.
fn chat(message: &Value) -> String {
    json!({
        "id": "1", "object": "chat.completion", "created": 1, "model": "m",
        "choices": [{"index": 0, "finish_reason": "stop", "message": message}]
    })
    .to_string()
}

#[tokio::test]
async fn a_root_that_is_no_object_is_wrapped_and_unwrapped() {
    for (schema, value) in [
        (json!({"type": "string", "enum": ["a", "b"]}), json!("a")),
        (json!({"type": "boolean"}), json!(true)),
        (
            json!({"type": "array", "items": {"type": "string"}}),
            json!(["x"]),
        ),
    ] {
        let content = json!({"value": value}).to_string();
        let body = chat(&json!({"role": "assistant", "content": content}));
        let server =
            FakeModelServer::with_script(move |_, _| Reply::Json(200, body.clone())).unwrap();
        let mut batch = prompts(&["a"]);
        batch.params.json_schema = Some(schema.to_string());
        let answers = provider(&server.url(), None)
            .complete(batch, &cx())
            .await
            .unwrap();
        assert_eq!(answers[0].as_ref().unwrap().text, value.to_string());
        let sent = server.requests()[0].json();
        let sent = &sent["response_format"]["json_schema"]["schema"];
        assert_eq!(sent["type"], "object");
        assert_eq!(sent["required"], json!(["value"]));
        assert_eq!(sent["properties"]["value"], schema);
    }
}

#[tokio::test]
async fn a_wrapped_answer_of_another_shape_is_unchanged() {
    let server = FakeModelServer::start().unwrap();
    let mut batch = prompts(&["a"]);
    batch.params.json_schema = Some(r#"{"type":"string"}"#.to_owned());
    let answers = provider(&server.url(), None)
        .complete(batch, &cx())
        .await
        .unwrap();
    assert_eq!(answers[0].as_ref().unwrap().text, "echo: a");
}

#[tokio::test]
async fn a_tool_call_is_no_answer() {
    let call = json!({"id": "c", "type": "function", "function": {"name": "f", "arguments": "{}"}});
    for (finish, content, calls) in [
        ("stop", Value::Null, json!([call])),
        ("stop", json!("text"), json!([call])),
        ("tool_calls", Value::Null, json!([])),
    ] {
        let body = json!({
            "id": "1", "object": "chat.completion", "created": 1, "model": "m",
            "choices": [{"index": 0, "finish_reason": finish,
                         "message": {"role": "assistant", "content": content, "tool_calls": calls}}],
            "usage": {"prompt_tokens": 11, "completion_tokens": 3, "total_tokens": 14}
        });
        let (why, input) = unusable(body.to_string()).await;
        assert!(why.contains("tool call"), "{why}");
        assert_eq!(input, Some(11));
    }
}

#[tokio::test]
async fn a_wrapped_answer_with_more_members_is_no_answer() {
    let message = json!({"role": "assistant", "content": r#"{"value":["x"],"note":"y"}"#});
    let server =
        FakeModelServer::with_script(move |_, _| Reply::Json(200, chat(&message))).unwrap();
    let mut batch = prompts(&["a"]);
    batch.params.json_schema = Some(r#"{"type":"array","items":{"type":"string"}}"#.to_owned());
    let answers = provider(&server.url(), None)
        .complete(batch, &cx())
        .await
        .unwrap();
    assert!(answers[0].as_ref().unwrap().unusable.is_some());
}

/// The executor counts the tokens and then refuses the vector, so the provider must hand both on.
#[tokio::test]
async fn a_vector_of_another_dimension_keeps_its_tokens() {
    let body = json!({
        "object": "list", "model": "m",
        "data": [{"object": "embedding", "index": 0, "embedding": [1.0]}],
        "usage": {"prompt_tokens": 11, "total_tokens": 11}
    });
    let server =
        FakeModelServer::with_script(move |_, _| Reply::Json(200, body.to_string())).unwrap();
    let mut batch = texts(&["a"]);
    batch.model.dimension = Some(DIMENSION);
    let rows = provider(&server.url(), None)
        .embed(batch, &cx())
        .await
        .unwrap();
    assert_eq!(rows[0].as_ref().unwrap().usage.input, Some(11));
}

#[tokio::test]
async fn a_pinned_version_sends_nothing() {
    let server = FakeModelServer::start().unwrap();
    let provider = provider(&server.url(), None);
    let mut complete = prompts(&["a"]);
    complete.model.version = Some("2".to_owned());
    let mut embed = texts(&["a"]);
    embed.model.version = Some("2".to_owned());
    for error in [
        provider.complete(complete, &cx()).await.unwrap_err(),
        provider.embed(embed, &cx()).await.unwrap_err(),
    ] {
        assert_eq!(error.kind(), ProviderErrorKind::InvalidRequest);
        assert!(error.message().contains("`model`"), "{error}");
    }
    assert_eq!(server.request_count(), 0);
}

#[tokio::test]
async fn a_credential_cut_through_is_removed() {
    let credential = "very-secret-key";
    // A whole echo first, which the client replaces with a shorter text, then one that its cut at 500 goes through.
    let body = format!(
        "{credential}{}{credential}",
        "x".repeat(500 - 8 - credential.len())
    );
    let server = FakeModelServer::with_script(move |_, _| Reply::Json(400, body.clone())).unwrap();
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(credential.as_bytes()).unwrap();
    let reference = format!("file:{}", file.path().display());
    let answers = provider(&server.url(), Some(&reference))
        .complete(prompts(&["a"]), &cx())
        .await
        .unwrap();
    let error = answers[0].as_ref().unwrap_err();
    assert!(error.message().contains("xxx"), "{error}");
    assert!(!error.message().contains("very-se"), "{error}");
}

#[tokio::test]
async fn a_changed_address_gets_no_credential() {
    let server = FakeModelServer::start().unwrap();
    let mut file = tempfile::NamedTempFile::new().unwrap();
    file.write_all(b"key").unwrap();
    let reference = format!("file:{}", file.path().display());
    let mut provider = provider(&server.url(), Some(&reference));
    provider.declaration.url = "http://model.invalid/v1".parse().unwrap();
    let error = provider.complete(prompts(&["a"]), &cx()).await.unwrap_err();
    assert_eq!(error.kind(), ProviderErrorKind::InvalidRequest);
    assert!(error.message().contains("https"), "{error}");
}
