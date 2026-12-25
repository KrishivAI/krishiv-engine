// SPDX-License-Identifier: Apache-2.0
//! `DoExchange(krishiv.subscribe.v1.Subscribe)` end to end (0.4 S19).

use arrow_flight::FlightData;
use arrow_flight::sql::Any;
use prost::Message;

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

/// The first message of a subscription to `relation` from the latest commit.
fn subscribe_to(relation: String) -> FlightData {
    let command = Any {
        type_url: "type.googleapis.com/krishiv.subscribe.v1.Subscribe".to_owned(),
        value: Subscribe {
            relation,
            since: "latest".to_owned(),
        }
        .encode_to_vec()
        .into(),
    };
    FlightData::new().with_descriptor(FlightDescriptor::new_cmd(command.encode_to_vec()))
}

/// A commit made after the subscription opened arrives as a schema, then rows with a position.
#[tokio::test(flavor = "multi_thread")]
async fn a_commit_is_delivered_with_its_position() {
    let mut h = start(FlightSqlConfig::default()).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("t").display().to_string();
    update(
        &mut h,
        OPS,
        None,
        &format!("CREATE TABLE delta.`{path}` (id INT) USING delta"),
    )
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

/// `CloseSession` ends the session's subscriptions: they deliver nothing more.
#[tokio::test(flavor = "multi_thread")]
async fn closing_the_session_ends_its_subscription() {
    let mut h = start(FlightSqlConfig::default()).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("t").display().to_string();
    let (_, cookie) = update(&mut h, OPS, None, "SET spark.sql.ansi.enabled = true")
        .await
        .expect("set");
    let cookie = cookie.expect("cookie");
    update(
        &mut h,
        OPS,
        Some(&cookie),
        &format!("CREATE TABLE delta.`{path}` (id INT) USING delta"),
    )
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
