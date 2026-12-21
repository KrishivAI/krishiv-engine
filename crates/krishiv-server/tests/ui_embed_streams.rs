// SPDX-License-Identifier: Apache-2.0
//! T056 over a real socket: a signed `stream:` link opens its own stream's data and nothing else, a `pipeline:`
//! link opens only the streams in that pipeline at the time of the request, and a link of one scope is no
//! credential for another scope's endpoint.
#![expect(
    clippy::unwrap_used,
    clippy::expect_used,
    reason = "integration-test helpers are outside #[test] fns"
)]

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use krishiv_server::embed::{EmbedPolicy, Scope};
use krishiv_server::guard::TokenGuard;
use krishiv_server::internal::{
    Row, SystemTable, UiError, UiFuture, UiSource, router_with_ui_policy,
};
use krishiv_server::pages::UiPolicy;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

const TOKEN: &str = "embed-token";

/// Three streams: two in pipeline `etl`, one in none.
struct Streams;

impl UiSource for Streams {
    fn rows(&self, table: SystemTable) -> UiFuture<'_, Vec<Row>> {
        Box::pin(async move {
            if table != SystemTable::Streams {
                return Ok(Vec::new());
            }
            let rows = json!([
                {"stream_id": "s1", "name": "orders", "principal": "ann", "state": "running",
                 "started_at": 10, "delivery_guarantee": "exactly_once", "late_rows_dropped": 0,
                 "pipeline": "etl"},
                {"stream_id": "s2", "name": "clicks", "principal": "ann", "state": "running",
                 "started_at": 20, "delivery_guarantee": "exactly_once", "late_rows_dropped": 0,
                 "pipeline": "etl"},
                {"stream_id": "s3", "name": "alone", "principal": "bob", "state": "stopped",
                 "started_at": 30, "delivery_guarantee": "at_least_once", "late_rows_dropped": 0}
            ]);
            Ok(rows
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r.as_object().unwrap().clone())
                .collect())
        })
    }

    fn cancel<'a>(&'a self, _query_id: &'a str) -> UiFuture<'a, bool> {
        Box::pin(async { Ok(false) })
    }
}

/// A source whose reads fail; `busy` says it has too much running to answer.
struct Failing {
    busy: bool,
}

impl UiSource for Failing {
    fn rows(&self, _table: SystemTable) -> UiFuture<'_, Vec<Row>> {
        let mut e = UiError::new("no answer");
        e.busy = self.busy;
        Box::pin(async move { Err(e) })
    }

    fn cancel<'a>(&'a self, _query_id: &'a str) -> UiFuture<'a, bool> {
        Box::pin(async { Ok(false) })
    }
}

/// The server and a copy of its policy (same key), to sign the scopes no endpoint issues yet.
async fn start() -> (std::net::SocketAddr, EmbedPolicy) {
    start_with(Arc::new(Streams)).await
}

async fn start_with(source: Arc<dyn UiSource>) -> (std::net::SocketAddr, EmbedPolicy) {
    let embed = EmbedPolicy::new(vec!["https://console.example.com".to_owned()], false, DAY);
    let app = router_with_ui_policy(
        source,
        Arc::new(TokenGuard::new(TOKEN)),
        UiPolicy::loopback().with_embed(embed.clone()),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await });
    (addr, embed)
}

async fn get(addr: std::net::SocketAddr, path: &str, auth: bool) -> (u16, Value) {
    let mut s = TcpStream::connect(addr).await.unwrap();
    let a = if auth {
        format!("Authorization: Bearer {TOKEN}\r\n")
    } else {
        String::new()
    };
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\n{a}Connection: close\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut out = Vec::new();
    tokio::time::timeout(Duration::from_secs(20), s.read_to_end(&mut out))
        .await
        .expect("read timed out")
        .unwrap();
    let text = String::from_utf8(out).unwrap();
    let (head, body) = text.split_once("\r\n\r\n").unwrap();
    (
        head.split_whitespace().nth(1).unwrap().parse().unwrap(),
        serde_json::from_str(body.trim()).unwrap_or(Value::Null),
    )
}

/// The longest life of a link here. Links are checked against the system clock, so the ones a test expects to open
/// live for half a day: no pause of the test can end them.
const DAY: Duration = Duration::from_secs(24 * 60 * 60);

fn soon() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + DAY.as_secs() / 2
}

fn link(embed: &EmbedPolicy, scope: Scope<'_>, exp: u64) -> String {
    format!("exp={exp}&sig={}", embed.sign_scope(scope, exp).unwrap())
}

#[tokio::test]
async fn a_stream_link_needs_the_token_to_issue_and_opens_its_stream_only() {
    let (addr, _) = start().await;
    let (status, _) = get(addr, "/api/internal/streams/s1/embed-link", false).await;
    assert_eq!(status, 401);
    let (status, v) = get(addr, "/api/internal/streams/s1/embed-link?ttl=43200", true).await;
    assert_eq!(status, 200, "{v}");
    assert_eq!(v["stream"], "s1");
    let url = v["url"].as_str().unwrap();
    assert!(url.starts_with("/streams/s1?embed=1&exp="), "{url}");
    let query = url.split_once('?').unwrap().1;

    // No token: the link alone opens its stream...
    let (status, body) = get(
        addr,
        &format!("/api/internal/embed/streams/s1?{query}"),
        false,
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["stream_id"], "s1");
    // ...and not another stream, nor a query of the same id, nor any other route.
    for path in [
        "/api/internal/embed/streams/s2",
        "/api/internal/embed/queries/s1",
        "/api/internal/streams/s1",
        "/api/internal/streams",
    ] {
        let (status, _) = get(addr, &format!("{path}?{query}"), false).await;
        assert_eq!(status, 401, "{path}");
    }
    // A stream link is no pipeline link.
    let (status, _) = get(
        addr,
        &format!("/api/internal/embed/streams/s1?{query}&pipeline=etl"),
        false,
    )
    .await;
    assert_eq!(status, 401);
}

#[tokio::test]
async fn an_unknown_stream_is_404_for_its_own_link() {
    let (addr, embed) = start().await;
    let q = link(&embed, Scope::Stream("nope"), soon());
    let (status, _) = get(
        addr,
        &format!("/api/internal/embed/streams/nope?{q}"),
        false,
    )
    .await;
    assert_eq!(status, 404);
}

#[tokio::test]
async fn an_expired_tampered_or_missing_link_is_refused() {
    let (addr, embed) = start().await;
    let past = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        - 1;
    let expired = link(&embed, Scope::Stream("s1"), past);
    let good = link(&embed, Scope::Stream("s1"), soon());
    let longer = good.replacen("exp=", "exp=9", 1);
    let mut flipped = good.clone();
    let last = flipped.pop().unwrap();
    flipped.push(if last == '0' { '1' } else { '0' });
    for q in [expired.as_str(), &longer, &flipped, "", "exp=1", "sig=00"] {
        let (status, body) = get(addr, &format!("/api/internal/embed/streams/s1?{q}"), false).await;
        assert_eq!(status, 401, "{q}");
        assert_eq!(body["error"], "unauthorized", "{q}");
    }
}

#[tokio::test]
async fn a_link_of_another_scope_does_not_open_a_stream() {
    let (addr, embed) = start().await;
    let exp = soon();
    for scope in [
        Scope::Query {
            id: "s1",
            session: None,
        },
        Scope::Mv("s1"),
        Scope::Pipeline("s1"),
    ] {
        let q = link(&embed, scope, exp);
        let (status, _) = get(addr, &format!("/api/internal/embed/streams/s1?{q}"), false).await;
        assert_eq!(status, 401, "{scope:?}");
    }
    // A stream's link does not open a query's detail.
    let q = link(&embed, Scope::Stream("q1"), exp);
    let (status, _) = get(addr, &format!("/api/internal/embed/queries/q1?{q}"), false).await;
    assert_eq!(status, 401);
}

#[tokio::test]
async fn a_pipeline_link_opens_its_members_only() {
    let (addr, embed) = start().await;
    let q = link(&embed, Scope::Pipeline("etl"), soon());
    for member in ["s1", "s2"] {
        let (status, body) = get(
            addr,
            &format!("/api/internal/embed/streams/{member}?{q}&pipeline=etl"),
            false,
        )
        .await;
        assert_eq!(status, 200, "{member}: {body}");
        assert_eq!(body["pipeline"], "etl");
        assert_eq!(body["stream_id"], member);
    }
    // A stream outside the pipeline and an unknown one are refused alike: the link tells nothing of them.
    for other in ["s3", "nope"] {
        let (status, body) = get(
            addr,
            &format!("/api/internal/embed/streams/{other}?{q}&pipeline=etl"),
            false,
        )
        .await;
        assert_eq!(status, 401, "{other}");
        assert_eq!(body["error"], "unauthorized", "{other}");
    }
    // The link names its pipeline: it does not open another one, and without `pipeline` it is no stream link.
    let (status, _) = get(
        addr,
        &format!("/api/internal/embed/streams/s1?{q}&pipeline=other"),
        false,
    )
    .await;
    assert_eq!(status, 401);
    let (status, _) = get(addr, &format!("/api/internal/embed/streams/s1?{q}"), false).await;
    assert_eq!(status, 401);
}

/// Only "no such stream" is refused as an invalid link: a page that polls through a link tries again after a
/// failure of the source.
#[tokio::test]
async fn a_failed_read_through_a_pipeline_link_is_not_an_invalid_link() {
    for (busy, expected) in [(false, 500), (true, 429)] {
        let (addr, embed) = start_with(Arc::new(Failing { busy })).await;
        let q = link(&embed, Scope::Pipeline("etl"), soon());
        let (status, body) = get(
            addr,
            &format!("/api/internal/embed/streams/s1?{q}&pipeline=etl"),
            false,
        )
        .await;
        assert_eq!(status, expected, "{body}");
        assert_eq!(body["error"], "source_failed");
    }
}
