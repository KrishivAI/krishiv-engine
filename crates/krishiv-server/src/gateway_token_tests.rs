// SPDX-License-Identifier: Apache-2.0
//! The exchange against a fake platform on a loopback port.

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::post;
use krishiv_ai::gateway::Grant;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::*;

const GRANT: &str = "grant-0123456789-0123456789-0123456789-abcd";
const TOKEN: &str = "gateway.token.1";

#[derive(Clone)]
struct Reply {
    status: StatusCode,
    body: String,
    delay: Duration,
}

fn reply(status: u16, body: impl Into<String>) -> Reply {
    Reply {
        status: StatusCode::from_u16(status).unwrap(),
        body: body.into(),
        delay: Duration::ZERO,
    }
}

fn token(lifetime: u64) -> Reply {
    reply(
        200,
        json!({"token": TOKEN, "expires_in_seconds": lifetime}).to_string(),
    )
}

#[derive(Default)]
struct Seen {
    bodies: Vec<Value>,
    authorization: Vec<String>,
    redirected: usize,
}

struct Platform {
    addr: SocketAddr,
    seen: Arc<Mutex<Seen>>,
    dir: tempfile::TempDir,
}

impl Platform {
    async fn start(reply: Reply) -> Self {
        let seen = Arc::new(Mutex::new(Seen::default()));
        let (one, two) = (Arc::clone(&seen), Arc::clone(&seen));
        let app = Router::new()
            .route(
                PATH,
                post(move |headers: HeaderMap, body: Bytes| async move {
                    {
                        let mut seen = one.lock().unwrap();
                        seen.bodies.push(serde_json::from_slice(&body).unwrap());
                        seen.authorization
                            .push(headers["authorization"].to_str().unwrap().to_owned());
                    }
                    tokio::time::sleep(reply.delay).await;
                    (reply.status, [(header::LOCATION, "/elsewhere")], reply.body).into_response()
                }),
            )
            .route(
                "/elsewhere",
                axum::routing::any(move || async move {
                    two.lock().unwrap().redirected += 1;
                    token(60).body
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("token"), "member-token-1\n").unwrap();
        Self { addr, seen, dir }
    }

    /// The access check of this platform, at a path of its own.
    fn check(&self) -> AccessCheckConfig {
        AccessCheckConfig {
            url: format!("http://{}/internal/compute/v1/access:check", self.addr),
            token_file: self.dir.path().join("token"),
            ca_file: None,
            compute_id: "cmp-1".to_owned(),
            grants: false,
        }
    }

    fn exchange(&self) -> HttpTokenExchange {
        HttpTokenExchange::new(None, &self.check()).unwrap()
    }
}

fn request(lifetime: Duration) -> ExchangeRequest {
    ExchangeRequest {
        grant: Grant::new(GRANT.to_owned(), "session-1").unwrap(),
        query_id: "query-1".to_owned(),
        lifetime,
    }
}

const MINUTE: Duration = Duration::from_secs(60);

#[tokio::test]
async fn a_grant_becomes_a_token() {
    let platform = Platform::start(token(60)).await;
    let got = platform
        .exchange()
        .exchange(&request(MINUTE))
        .await
        .unwrap();
    assert_eq!(got.expose(), TOKEN);
    let seen = platform.seen.lock().unwrap();
    assert_eq!(seen.authorization, ["Bearer member-token-1"]);
    assert_eq!(
        seen.bodies,
        [json!({
            "compute_id": "cmp-1",
            "session_id": "session-1",
            "grant_id": GRANT,
            "query_id": "query-1",
            "lifetime_seconds": 60,
        })]
    );
}

#[tokio::test]
async fn a_refusal_or_a_bad_answer_gives_no_token() {
    use ExchangeError::{Away, InvalidAnswer, Refused, ServerRefused};
    for (reply, expected) in [
        (reply(401, ""), ServerRefused),
        (reply(403, ""), Refused),
        (reply(404, ""), Away),
        // 409: the grant was not renewed lately. A renewal brings it back, so it is no refusal.
        (reply(409, ""), Away),
        (reply(500, ""), Away),
        // A redirect is an answer like any other: it is not followed.
        (reply(307, ""), Away),
        (reply(200, "not json"), InvalidAnswer),
        (reply(200, r#"{"token": "t"}"#), InvalidAnswer),
        (
            reply(200, r#"{"token": 1, "expires_in_seconds": 60}"#),
            InvalidAnswer,
        ),
        (
            reply(200, r#"{"token": "a\nb", "expires_in_seconds": 60}"#),
            InvalidAnswer,
        ),
        (token(0), InvalidAnswer),
        (
            reply(200, "x".repeat(crate::platform_http::MAX_BODY + 1)),
            Away,
        ),
    ] {
        let status = reply.status;
        let platform = Platform::start(reply).await;
        let got = platform.exchange().exchange(&request(MINUTE)).await;
        assert_eq!(got.err(), Some(expected), "{status}");
        assert_eq!(platform.seen.lock().unwrap().redirected, 0);
    }
}

/// The exchange takes no longer than the query has left.
#[tokio::test]
async fn a_slow_platform_does_not_outlast_the_query() {
    let slow = Reply {
        delay: MINUTE,
        ..token(60)
    };
    let platform = Platform::start(slow).await;
    let start = Instant::now();
    let got = platform
        .exchange()
        .exchange(&request(Duration::from_millis(100)))
        .await;
    let took = start.elapsed();
    assert_eq!(got.err(), Some(ExchangeError::Away));
    // It used the time the query had. The query's limit ends it, not the exchange's own, which is far longer.
    assert!(took >= Duration::from_millis(100), "{took:?}");
    assert!(took < Duration::from_secs(1), "{took:?}");
}

#[tokio::test]
async fn no_member_token_no_request() {
    let platform = Platform::start(token(60)).await;
    std::fs::remove_file(platform.dir.path().join("token")).unwrap();
    let got = platform.exchange().exchange(&request(MINUTE)).await;
    assert_eq!(got.err(), Some(ExchangeError::Away));
    assert!(platform.seen.lock().unwrap().bodies.is_empty());
}

#[tokio::test]
async fn another_host_can_exchange() {
    let platform = Platform::start(token(60)).await;
    let mut check = platform.check();
    check.url = "http://127.0.0.1:9/internal/compute/v1/access:check".to_owned();
    let url = Url::parse(&format!("http://{}", platform.addr)).unwrap();
    let exchange = HttpTokenExchange::new(Some(&url), &check).unwrap();
    assert!(exchange.exchange(&request(MINUTE)).await.is_ok());

    let path = url.join("/somewhere").unwrap();
    let refused = HttpTokenExchange::new(Some(&path), &check).err().unwrap();
    assert!(refused.to_string().contains(EXCHANGE_KEY), "{refused}");
}

#[test]
fn a_request_does_not_print_its_grant() {
    let text = format!("{:?}", request(MINUTE));
    assert!(!text.contains(GRANT), "{text}");
}
