// SPDX-License-Identifier: Apache-2.0
//! Tests of the gateway's HTTP transport against the fake model server.

use krishiv_ai_sdk::CompleteParams;

use super::*;
use crate::testing::{DIMENSION, FakeModelServer, Reply, vector};

const TOKEN: &str = "query-token-7f3a";

fn token() -> GatewayToken {
    GatewayToken::new(TOKEN.to_owned(), Instant::now(), Duration::from_mins(5)).unwrap()
}

fn cx() -> CallContext {
    CallContext::new("q1", 1 << 20)
}

fn transport(server: &FakeModelServer) -> HttpTransport {
    HttpTransport::new(&Url::parse(&server.url()).unwrap()).unwrap()
}

fn model() -> ModelRef {
    ModelRef::new("m", "vendor/model-1")
}

fn prompts(texts: &[&str]) -> CompleteBatch {
    let texts = texts.iter().map(|t| (*t).to_owned()).collect();
    CompleteBatch::new(model(), texts, CompleteParams::default())
}

/// The error of the only prompt of a completion that `reply` answers; the request is sent once.
async fn failure(reply: Reply, cx: &CallContext) -> ProviderError {
    let server = FakeModelServer::with_script(move |_, _| reply.clone()).unwrap();
    let answers = transport(&server)
        .complete(&prompts(&["a"]), &token(), cx)
        .await;
    assert_eq!(server.request_count(), 1, "the transport must not retry");
    answers.unwrap().into_iter().next().unwrap().unwrap_err()
}

fn refusal(status: u16, class: &str) -> Reply {
    Reply::Json(
        status,
        format!(
            r#"{{"error":{{"message":"no","krishiv_error_class":"KRISHIV_GATEWAY_{class}"}}}}"#
        ),
    )
}

#[tokio::test]
async fn a_request_carries_the_token_and_the_query_id() {
    let server = FakeModelServer::start().unwrap();
    let answers = transport(&server)
        .complete(&prompts(&["one", "two"]), &token(), &cx())
        .await
        .unwrap();
    assert!(answers.iter().all(Result::is_ok), "{answers:?}");
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    for request in &requests {
        let bearer = format!("Bearer {TOKEN}");
        assert_eq!(request.header("authorization"), Some(bearer.as_str()));
        assert_eq!(request.header(QUERY_ID_HEADER), Some("q1"));
        assert_eq!(request.json()["model"], "vendor/model-1");
    }
}

#[tokio::test]
async fn a_batch_of_texts_is_one_request() {
    let server = FakeModelServer::start().unwrap();
    let mut batch = EmbedBatch::new(model(), vec!["a".to_owned(), "b".to_owned()]);
    batch.model.dimension = Some(DIMENSION);
    let answers = transport(&server)
        .embed(&batch, &token(), &cx())
        .await
        .unwrap();
    let vectors: Vec<_> = answers.into_iter().map(|a| a.unwrap().values).collect();
    assert_eq!(vectors, [vector("a"), vector("b")]);
    assert_eq!(server.request_count(), 1);

    batch.texts.clear();
    let none = transport(&server).embed(&batch, &token(), &cx()).await;
    assert!(none.unwrap().is_empty());
    assert_eq!(server.request_count(), 1);
}

#[tokio::test]
async fn the_gateways_class_tells_a_spent_budget_from_a_rate_limit() {
    use ProviderErrorKind as K;
    for (status, class, kind) in [
        (429, "BUDGET_EXCEEDED", K::InvalidRequest),
        (429, "RATE_LIMITED", K::RateLimited),
        (401, "UNAUTHENTICATED", K::Authentication),
        // The status was already sent when the gateway failed.
        (200, "PROVIDER_ERROR", K::Unavailable),
    ] {
        let error = failure(refusal(status, class), &cx()).await;
        assert_eq!(error.kind(), kind, "{class}: {error}");
    }
}

#[tokio::test]
async fn a_refused_prompt_keeps_the_other_answers() {
    let server = FakeModelServer::with_script(|n, _| {
        if n == 1 {
            refusal(400, "GUARDRAIL_BLOCKED")
        } else {
            Reply::Answer
        }
    })
    .unwrap();
    let answers = transport(&server)
        .complete(&prompts(&["a", "b", "c"]), &token(), &cx())
        .await
        .unwrap();
    let failed = answers.iter().filter(|a| a.is_err()).count();
    assert_eq!((answers.len(), failed), (3, 1));
}

#[tokio::test]
async fn an_answer_over_the_limit_is_refused() {
    for declared in [true, false] {
        let reply = Reply::Oversized {
            bytes: 4096,
            declared,
        };
        let error = failure(reply, &CallContext::new("q1", 1024)).await;
        assert_eq!(error.kind(), ProviderErrorKind::ResponseTooLarge, "{error}");
    }
}

#[tokio::test]
async fn a_silent_gateway_ends_at_the_deadline() {
    let limit = Instant::now() + Duration::from_millis(300);
    let error = failure(
        Reply::Stall(Duration::from_secs(30)),
        &cx().with_deadline(limit),
    )
    .await;
    assert_eq!(error.kind(), ProviderErrorKind::Timeout, "{error}");
}

#[tokio::test]
async fn nothing_is_sent_after_the_deadline() {
    let server = FakeModelServer::start().unwrap();
    let late = cx().with_deadline(Instant::now());
    let answers = transport(&server)
        .complete(&prompts(&["a"]), &token(), &late)
        .await
        .unwrap();
    let error = answers.into_iter().next().unwrap().unwrap_err();
    assert_eq!(error.kind(), ProviderErrorKind::Timeout);
    assert_eq!(server.request_count(), 0);
}

#[tokio::test]
async fn the_token_is_never_shown() {
    let error = failure(Reply::EchoCredential, &cx()).await;
    assert!(!format!("{error} {error:?}").contains(TOKEN), "{error}");

    let bad = GatewayToken::new("a\nb".to_owned(), Instant::now(), Duration::from_mins(5));
    if let Some(bad) = bad {
        let server = FakeModelServer::start().unwrap();
        let answers = transport(&server)
            .complete(&prompts(&["a"]), &bad, &cx())
            .await
            .unwrap();
        let error = answers.into_iter().next().unwrap().unwrap_err();
        assert!(!error.to_string().contains("a\nb"), "{error}");
        assert_eq!(server.request_count(), 0);
    }
}

#[tokio::test]
async fn an_unreachable_gateway_is_unavailable() {
    let url = {
        let server = FakeModelServer::start().unwrap();
        server.url()
    };
    let gone = HttpTransport::new(&Url::parse(&url).unwrap()).unwrap();
    let answers = gone.complete(&prompts(&["a"]), &token(), &cx()).await;
    let error = answers.unwrap().into_iter().next().unwrap().unwrap_err();
    assert_eq!(error.kind(), ProviderErrorKind::Unavailable, "{error}");
}
