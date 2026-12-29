// SPDX-License-Identifier: Apache-2.0
//! The `krishiv-operation-tags` request header: the query tags of the statements a call starts.

use arrow_flight::sql::CommandStatementUpdate;

use super::updates::put_of;
use super::*;

/// `message` as `OPS`, in session `cookie`, carrying `tags` in the header.
fn with_tags<T>(message: T, cookie: Option<&str>, tags: &str) -> Request<T> {
    let mut request = authed(message, OPS, cookie);
    request
        .metadata_mut()
        .insert("krishiv-operation-tags", tags.parse().expect("header"));
    request
}

fn query_descriptor(sql: &str) -> FlightDescriptor {
    let cmd = CommandStatementQuery {
        query: sql.to_owned(),
        transaction_id: None,
    };
    FlightDescriptor::new_cmd(cmd.as_any().encode_to_vec())
}

/// The header's tags are the statement's tags in `system.queries`, for a query and for a command.
#[tokio::test(flavor = "multi_thread")]
async fn header_tags_are_query_tags() {
    let mut h = start(FlightSqlConfig::default()).await;
    let tags = "dbt-run:1,dbt-model:model.shop.orders";

    let response = h
        .client
        .get_flight_info(with_tags(query_descriptor("SELECT 71 AS n"), None, tags))
        .await
        .expect("info");
    let cookie = set_cookie(response.metadata()).expect("cookie");
    let request = with_tags(ticket(&response.into_inner()), Some(&cookie), tags);
    let stream = h.client.do_get(request).await.expect("fetch");
    let _: Vec<_> = stream.into_inner().try_collect().await.expect("stream");

    let command = CommandStatementUpdate {
        query: "CREATE TEMPORARY VIEW tagged_view AS SELECT 1".to_owned(),
        transaction_id: None,
    };
    let request = with_tags(
        futures::stream::iter([put_of(&command)]),
        Some(&cookie),
        tags,
    );
    let response = h.client.do_put(request).await.expect("update");
    let _: Vec<_> = response.into_inner().try_collect().await.expect("results");

    for text in ["SELECT 71 AS n", &command.query] {
        let sql = format!(
            "SELECT CAST(map_keys(tags) AS STRING) FROM system.queries WHERE query_text = '{text}'"
        );
        let (q, _) = info(&mut h, OPS, Some(&cookie), &sql).await.expect("info");
        let batches = fetch(&mut h, OPS, Some(&cookie), ticket(&q))
            .await
            .expect("fetch");
        assert_eq!(
            single_text(&batches),
            "[dbt-run:1, dbt-model:model.shop.orders]",
            "{text}"
        );
    }
}

/// The analysis `GetFlightInfo` makes runs under the header's tags too. One that fails is
/// recorded there and never reaches a `DoGet`, so its row's tags can only be that analysis's.
#[tokio::test(flavor = "multi_thread")]
async fn header_tags_are_on_the_analysis_of_get_flight_info() {
    let mut h = start(FlightSqlConfig::default()).await;
    // The session of the failed statement has to live on: open it with one that succeeds.
    let (_, cookie) = info(&mut h, OPS, None, "SELECT 1").await.expect("info");
    let cookie = cookie.expect("cookie");
    let text = "SELECT missing_column AS n72";
    h.client
        .get_flight_info(with_tags(
            query_descriptor(text),
            Some(&cookie),
            "dbt-run:2,dbt-model:model.shop.items",
        ))
        .await
        .expect_err("the column does not exist");
    let sql = format!(
        "SELECT CAST(map_keys(tags) AS STRING) FROM system.queries WHERE query_text = '{text}'"
    );
    let (q, _) = info(&mut h, OPS, Some(&cookie), &sql).await.expect("info");
    let batches = fetch(&mut h, OPS, Some(&cookie), ticket(&q))
        .await
        .expect("fetch");
    assert_eq!(
        single_text(&batches),
        "[dbt-run:2, dbt-model:model.shop.items]"
    );
}

/// A tag Spark Connect's rules refuse fails the call.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_tag_fails_the_call() {
    let mut h = start(FlightSqlConfig::default()).await;
    let long = "t".repeat(1025);
    for tags in ["a,,b", long.as_str()] {
        let status = h
            .client
            .get_flight_info(with_tags(query_descriptor("SELECT 1"), None, tags))
            .await
            .expect_err("refused");
        assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
        assert!(status.message().contains("tag"), "{status:?}");
    }
}
