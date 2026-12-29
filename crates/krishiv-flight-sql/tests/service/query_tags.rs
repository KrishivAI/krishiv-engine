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
