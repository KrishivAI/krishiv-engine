// SPDX-License-Identifier: Apache-2.0
//! `DoExchange(krishiv.subscribe.v1.Subscribe)` end to end (0.4 S19).

use arrow_flight::FlightData;
use arrow_flight::sql::Any;
use prost::Message;

use super::ingest::with_grants;
use super::updates::update;
use super::*;

#[derive(Clone, PartialEq, Message)]
struct Subscribe {
    #[prost(string, tag = "1")]
    relation: String,
    #[prost(string, tag = "2")]
    since: String,
}

#[derive(Clone, PartialEq, Message)]
struct ChangeMetadata {
    #[prost(string, tag = "1")]
    position: String,
    #[prost(bool, tag = "2")]
    last_in_commit: bool,
}

fn create_with_feed(path: &str) -> String {
    format!(
        "CREATE TABLE delta.`{path}` (id INT) USING delta \
         TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    )
}

/// The `id` values of a stream's messages, the first of which is the schema.
fn ids(messages: &[FlightData]) -> Vec<i32> {
    arrow_flight::utils::flight_data_to_batches(messages)
        .expect("decode")
        .iter()
        .flat_map(|b| {
            let column = b.column_by_name("id").expect("id");
            let column = column.as_any().downcast_ref::<arrow_array::Int32Array>();
            column.expect("int").values().to_vec()
        })
        .collect()
}

/// The first message of a subscription to `relation` from the latest commit.
pub(super) fn subscribe_to(relation: String) -> FlightData {
    subscribe_since(relation, "latest")
}

fn subscribe_since(relation: String, since: &str) -> FlightData {
    let command = Any {
        type_url: "type.googleapis.com/krishiv.subscribe.v1.Subscribe".to_owned(),
        value: Subscribe {
            relation,
            since: since.to_owned(),
        }
        .encode_to_vec()
        .into(),
    };
    FlightData::new().with_descriptor(FlightDescriptor::new_cmd(command.encode_to_vec()))
}

/// A commit made after the subscription opened arrives as a schema, then rows with a position.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_is_delivered_with_its_position() {
    let (mut h, dir) = with_grants().await;
    let path = dir.path().join("t").display().to_string();
    update(&mut h, OPS, None, &create_with_feed(&path))
        .await
        .expect("create");
    let request = authed(
        futures::stream::iter([subscribe_to(format!("delta.`{path}`"))]),
        OPS,
        None,
    );
    let response = h.client.do_exchange(request).await.expect("subscribe");
    let start = response
        .metadata()
        .get("x-krishiv-subscribe-position")
        .and_then(|v| v.to_str().ok())
        .expect("start position")
        .to_owned();
    let mut messages = response.into_inner();
    update(
        &mut h,
        OPS,
        None,
        &format!("INSERT INTO delta.`{path}` VALUES (7)"),
    )
    .await
    .expect("insert");
    let mut next = async || {
        timeout(Duration::from_secs(30), messages.message())
            .await
            .expect("in time")
            .expect("ok")
            .expect("a message")
    };
    let schema = next().await;
    assert!(schema.app_metadata.is_empty(), "the schema comes first");
    let data = next().await;
    let change = ChangeMetadata::decode(data.app_metadata.as_ref()).expect("metadata");
    assert!(change.last_in_commit);
    assert_ne!(change.position, start);
    assert_eq!(ids(&[schema, data]), [7]);
}

/// No token: refused before any session work.
#[tokio::test(flavor = "multi_thread")]
async fn a_subscription_needs_authentication() {
    let mut h = start(FlightSqlConfig::default()).await;
    let request = Request::new(futures::stream::iter([subscribe_to("t".to_owned())]));
    let e = h.client.do_exchange(request).await.expect_err("no token");
    assert_eq!(e.code(), Code::Unauthenticated, "{e:?}");
    assert_eq!(h.flight.session_count(), 0, "no session work");
}

/// The session a cookie-less subscription creates outlives its stream: the client holds its
/// cookie.
#[tokio::test(flavor = "multi_thread")]
async fn the_cookie_of_a_subscription_keeps_its_session() {
    let (mut h, dir) = with_grants().await;
    let path = dir.path().join("t").display().to_string();
    update(&mut h, OPS, None, &create_with_feed(&path))
        .await
        .expect("create");
    let request = authed(
        futures::stream::iter([subscribe_to(format!("delta.`{path}`"))]),
        OPS,
        None,
    );
    let response = h.client.do_exchange(request).await.expect("subscribe");
    let cookie = response
        .metadata()
        .get("set-cookie")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split_once('='))
        .map(|(_, id)| id)
        .expect("cookie")
        .to_owned();
    drop(response);
    // The server drops the stream on its own time.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let (_, reset) = update(
        &mut h,
        OPS,
        Some(&cookie),
        &format!("INSERT INTO delta.`{path}` VALUES (1)"),
    )
    .await
    .expect("insert");
    assert_eq!(reset, None, "the subscription's session is still there");
}

/// `CloseSession` ends the session's subscriptions: they deliver nothing more.
#[tokio::test(flavor = "multi_thread")]
async fn closing_the_session_ends_its_subscription() {
    let (mut h, dir) = with_grants().await;
    let path = dir.path().join("t").display().to_string();
    let (_, cookie) = update(&mut h, OPS, None, "SET spark.sql.ansi.enabled = true")
        .await
        .expect("set");
    let cookie = cookie.expect("cookie");
    update(&mut h, OPS, Some(&cookie), &create_with_feed(&path))
        .await
        .expect("create");
    let request = authed(
        futures::stream::iter([subscribe_to(format!("delta.`{path}`"))]),
        OPS,
        Some(&cookie),
    );
    let mut messages = h
        .client
        .do_exchange(request)
        .await
        .expect("subscribe")
        .into_inner();
    h.client
        .do_action(authed(
            Action::new("CloseSession", Vec::new()),
            OPS,
            Some(&cookie),
        ))
        .await
        .expect("close")
        .into_inner()
        .try_collect::<Vec<_>>()
        .await
        .expect("results");
    let e = timeout(Duration::from_secs(30), messages.message())
        .await
        .expect("in time")
        .expect_err("the stream ends with an error");
    assert!(e.message().contains("SESSION_CLOSED"), "{e:?}");
}

/// With no `since`, the current rows arrive as inserts, then the commits after them.
#[tokio::test(flavor = "multi_thread")]
async fn the_current_rows_come_before_later_commits() {
    let (mut h, dir) = with_grants().await;
    let path = dir.path().join("t").display().to_string();
    for sql in [
        create_with_feed(&path),
        format!("INSERT INTO delta.`{path}` VALUES (1), (2)"),
    ] {
        update(&mut h, OPS, None, &sql).await.expect("setup");
    }
    let request = authed(
        futures::stream::iter([subscribe_since(format!("delta.`{path}`"), "")]),
        OPS,
        None,
    );
    let response = h.client.do_exchange(request).await.expect("subscribe");
    assert!(
        response
            .metadata()
            .get("x-krishiv-subscribe-position")
            .is_none(),
        "no position before the rows"
    );
    let mut messages = response.into_inner();
    let mut next = async || {
        timeout(Duration::from_secs(30), messages.message())
            .await
            .expect("in time")
            .expect("ok")
            .expect("a message")
    };
    let mut positions = Vec::new();
    let mut received = Vec::new();
    let mut current = 0;
    // Each commit is a schema once, then rows until the message that completes it.
    for sql in [None, Some(format!("INSERT INTO delta.`{path}` VALUES (3)"))] {
        if let Some(sql) = sql {
            update(&mut h, OPS, None, &sql).await.expect("insert");
        }
        loop {
            let message = next().await;
            received.push(message.clone());
            if message.app_metadata.is_empty() {
                continue;
            }
            let change = ChangeMetadata::decode(message.app_metadata.as_ref()).expect("metadata");
            if change.last_in_commit {
                positions.push(change.position);
                break;
            }
        }
        if positions.len() == 1 {
            current = received.len();
        }
    }
    assert_ne!(positions[0], positions[1]);
    let mut rows = ids(&received[..current]);
    rows.sort_unstable();
    assert_eq!(rows, [1, 2], "the current rows");
    assert_eq!(ids(&received)[rows.len()..], [3], "then the later commit");
}

/// `krishiv.subscribe.retention`, set on the session, refuses a position whose next commit is
/// older than it.
#[tokio::test(flavor = "multi_thread")]
async fn a_position_older_than_the_retention_is_refused() {
    let (mut h, dir) = with_grants().await;
    let path = dir.path().join("t").display().to_string();
    let (_, cookie) = update(&mut h, OPS, None, "SET krishiv.subscribe.retention = 1ms")
        .await
        .expect("set");
    let cookie = cookie.expect("cookie");
    update(&mut h, OPS, Some(&cookie), &create_with_feed(&path))
        .await
        .expect("create");
    let request = authed(
        futures::stream::iter([subscribe_to(format!("delta.`{path}`"))]),
        OPS,
        Some(&cookie),
    );
    let response = h.client.do_exchange(request).await.expect("subscribe");
    let position = response
        .metadata()
        .get("x-krishiv-subscribe-position")
        .and_then(|v| v.to_str().ok())
        .expect("start position")
        .to_owned();
    drop(response);
    update(
        &mut h,
        OPS,
        Some(&cookie),
        &format!("INSERT INTO delta.`{path}` VALUES (1)"),
    )
    .await
    .expect("insert");
    tokio::time::sleep(Duration::from_millis(50)).await;
    let request = authed(
        futures::stream::iter([subscribe_since(format!("delta.`{path}`"), &position)]),
        OPS,
        Some(&cookie),
    );
    let e = match h.client.do_exchange(request).await {
        Err(e) => e,
        Ok(response) => {
            let mut messages = response.into_inner();
            timeout(Duration::from_secs(30), messages.message())
                .await
                .expect("in time")
                .expect_err("the position has expired")
        }
    };
    assert!(
        e.message().contains("KRISHIV_SUBSCRIPTION_EXPIRED"),
        "{e:?}"
    );
}

/// A revoked `Select`, on a table named by name or by path, ends the subscription.
#[tokio::test(flavor = "multi_thread")]
async fn revoking_select_ends_a_subscription() {
    let (mut h, dir) = with_grants().await;
    let path = dir.path().join("t").display().to_string();
    let named = "CREATE TABLE named_feed (id INT) USING delta \
                 TBLPROPERTIES (delta.enableChangeDataFeed = true)";
    for sql in [create_with_feed(&path), named.to_owned()] {
        update(&mut h, OPS, None, &sql).await.expect("create");
    }
    for (relation, securable) in [
        ("named_feed".to_owned(), "TABLE named_feed".to_owned()),
        (format!("delta.`{path}`"), format!("PATH '{path}'")),
    ] {
        let grant = format!("GRANT SELECT ON {securable} TO user:other");
        update(&mut h, OPS, None, &grant).await.expect("grant");
        let request = authed(futures::stream::iter([subscribe_to(relation)]), OTHER, None);
        let mut messages = h
            .client
            .do_exchange(request)
            .await
            .expect("subscribe")
            .into_inner();
        let revoke = format!("REVOKE SELECT ON {securable} FROM user:other");
        update(&mut h, OPS, None, &revoke).await.expect("revoke");
        let e = timeout(Duration::from_secs(30), messages.message())
            .await
            .expect("in time")
            .expect_err("the stream ends with an error");
        assert_eq!(e.code(), Code::PermissionDenied, "{securable}: {e:?}");
    }
}

/// An empty table has no current rows to wait for: its position is sent at once. A commit of
/// more than one batch arrives in parts, and only the last completes it.
#[tokio::test(flavor = "multi_thread")]
async fn a_large_commit_arrives_in_parts() {
    let (mut h, dir) = with_grants().await;
    let path = dir.path().join("t").display().to_string();
    update(&mut h, OPS, None, &create_with_feed(&path))
        .await
        .expect("create");
    let request = authed(
        futures::stream::iter([subscribe_since(format!("delta.`{path}`"), "")]),
        OPS,
        None,
    );
    let response = h.client.do_exchange(request).await.expect("subscribe");
    let start = response
        .metadata()
        .get("x-krishiv-subscribe-position")
        .and_then(|v| v.to_str().ok())
        .expect("an empty table has a position")
        .to_owned();
    let mut messages = response.into_inner();
    let insert = format!("INSERT INTO delta.`{path}` SELECT CAST(id AS INT) FROM range(100000)");
    update(&mut h, OPS, None, &insert).await.expect("insert");
    let mut parts = Vec::new();
    while parts
        .last()
        .is_none_or(|p: &ChangeMetadata| !p.last_in_commit)
    {
        let message = timeout(Duration::from_secs(30), messages.message())
            .await
            .expect("in time")
            .expect("ok")
            .expect("a message");
        if !message.app_metadata.is_empty() {
            parts.push(ChangeMetadata::decode(message.app_metadata.as_ref()).expect("metadata"));
        }
    }
    assert!(parts.len() > 1, "{}", parts.len());
    assert!(
        parts
            .iter()
            .all(|p| p.position == parts[0].position && p.position != start)
    );
}
