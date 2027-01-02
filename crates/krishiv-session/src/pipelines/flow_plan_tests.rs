// SPDX-License-Identifier: Apache-2.0
//! Which flows of streaming tables and sinks a deploy takes.

use crate::pipelines::deploy::tests::{Fixture, deploy, table, view};
use crate::pipelines::{Definition, FlowSpec, MemberKind, MemberSpec};

/// The class and the text a deploy of `members` is refused with.
async fn refused(f: &Fixture, members: Vec<MemberSpec>) -> (String, String) {
    let request = f.request("p", members);
    let error = f.session.pipelines().deploy(request).await.unwrap_err();
    (error.error_class().name().to_owned(), error.to_string())
}

fn once(name: &str, sql: &str) -> MemberSpec {
    let mut member = table(name, sql);
    member.flows[0].once = true;
    member
}

#[tokio::test]
async fn projections_and_filters_of_one_stream_are_deployed() {
    let f = Fixture::new().await;
    for (name, sql) in [
        ("all", "SELECT * FROM STREAM src"),
        (
            "some",
            "SELECT k + 1 AS k, upper(v) AS v FROM STREAM src WHERE k > 1",
        ),
        ("named", "SELECT s.k FROM STREAM src AS s"),
        (
            "nested",
            "SELECT k FROM (SELECT k, v FROM STREAM src) WHERE v = 'a'",
        ),
    ] {
        let plan = deploy(&f.session, f.request(name, vec![table(name, sql)])).await;
        assert_eq!(plan.version, Some(1), "{sql}");
    }
}

#[tokio::test]
async fn a_stream_is_read_through_a_temporary_view() {
    let f = Fixture::new().await;
    let members = vec![
        view("cleaned", "SELECT k FROM STREAM src WHERE k > 0"),
        table("events", "SELECT k FROM STREAM cleaned"),
    ];
    let plan = deploy(&f.session, f.request("p", members)).await;
    assert_eq!(plan.version, Some(1));
}

#[tokio::test]
async fn a_batch_query_is_no_flow_of_a_streaming_table() {
    let f = Fixture::new().await;
    let (class, text) = refused(&f, vec![table("events", "SELECT k FROM src")]).await;
    assert_eq!(
        class, "INVALID_FLOW_QUERY_TYPE.BATCH_RELATION_FOR_STREAMING_TABLE",
        "{text}"
    );
    assert!(text.contains("events"), "{text}");
}

#[tokio::test]
async fn a_batch_query_is_no_flow_of_a_sink() {
    let f = Fixture::new().await;
    let mut sink = MemberSpec::new(vec!["out".to_owned()], MemberKind::Sink);
    sink.format = Some("console".to_owned());
    sink.flows = vec![FlowSpec::new(
        vec!["to_out".to_owned()],
        Definition::Sql("SELECT k FROM src".to_owned()),
    )];
    let (class, text) = refused(&f, vec![sink]).await;
    assert_eq!(class, "KRISHIV_UNSUPPORTED_FEATURE", "{text}");
}

#[tokio::test]
async fn a_once_flow_is_a_batch_query() {
    let f = Fixture::new().await;
    let (class, text) = refused(&f, vec![once("events", "SELECT k FROM STREAM src")]).await;
    assert_eq!(
        class, "INVALID_FLOW_QUERY_TYPE.STREAMING_RELATION_FOR_ONCE_FLOW",
        "{text}"
    );
    let members = vec![once("events", "SELECT k FROM src")];
    assert_eq!(
        deploy(&f.session, f.request("p", members)).await.version,
        Some(1)
    );
}

/// Each of them keeps state, reads more than its stream, or gives other rows when an epoch runs again.
#[tokio::test]
async fn a_flow_that_is_not_stateless_is_refused_at_the_deploy() {
    let f = Fixture::new().await;
    for sql in [
        "SELECT a.k FROM STREAM src a JOIN src b ON a.k = b.k",
        "SELECT k FROM STREAM src UNION ALL SELECT k FROM STREAM src",
        "SELECT k FROM STREAM src WHERE k IN (SELECT k FROM src)",
        "SELECT k, rand() AS r FROM STREAM src",
        "SELECT k FROM src WHERE k IN (SELECT k FROM STREAM src)",
    ] {
        let (class, text) = refused(&f, vec![table("events", sql)]).await;
        assert_eq!(class, "KRISHIV_UNSUPPORTED_FEATURE", "{sql}: {text}");
    }
    // Spark refuses these itself, in append mode or for any stream.
    for sql in [
        "SELECT DISTINCT k FROM STREAM src",
        "SELECT k, count(*) AS n FROM STREAM src GROUP BY k",
        "SELECT k FROM STREAM src ORDER BY k",
    ] {
        let request = f.request("p", vec![table("events", sql)]);
        assert!(
            f.session.pipelines().deploy(request).await.is_err(),
            "{sql}"
        );
    }
}
