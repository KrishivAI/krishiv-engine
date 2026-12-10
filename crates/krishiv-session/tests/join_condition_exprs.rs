// SPDX-License-Identifier: Apache-2.0
//! Aggregates, windows and generators in a join condition (#1195): Spark's `CheckAnalysis` refuses them
//! (`UNSUPPORTED_EXPR_FOR_OPERATOR`, `UNSUPPORTED_GENERATOR.OUTSIDE_SELECT`), after its nondeterminism check.
//! Expected classes and message parameters are from a Spark 4.2.0 run (`apache/spark:4.2.0`,
//! `spark.sql(q).queryExecution.assertAnalyzed()`, 2026-12-07). The default profile is 4.3, whose message
//! also names the operator (`operator=Join`, a Spark 4.3.0 run).
#![cfg(test)]

use futures::executor::block_on;
use krishiv_session::Session;

fn session() -> Session {
    let s = Session::new().unwrap();
    block_on(async {
        s.sql("CREATE TEMPORARY VIEW t AS SELECT * FROM VALUES (1, 2) AS t(a, b)")
            .await?
            .collect()
            .await?;
        s.sql("CREATE TEMPORARY VIEW u AS SELECT * FROM VALUES (1, 3) AS u(x, y)")
            .await?
            .collect()
            .await
    })
    .unwrap();
    s
}

/// The error class of `sql` and its message parameters, `key=value` sorted.
fn params(s: &Session, sql: &str) -> (String, Vec<String>) {
    match block_on(async { s.sql(sql).await?.collect().await }) {
        Ok(_) => panic!("{sql}: no error"),
        Err(e) => {
            let mut p: Vec<String> = e
                .message_parameters()
                .iter()
                .map(|(k, v)| format!("{k}={v}"))
                .collect();
            p.sort();
            (e.error_class().name().to_owned(), p)
        }
    }
}

#[test]
fn aggregates_and_windows_in_a_join_condition_are_refused() {
    let s = session();
    for (sql, class, param) in [
        (
            "SELECT * FROM t JOIN u ON sum(t.a) > 1",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            "invalidExprSqls=\"sum(a)\"",
        ),
        (
            "SELECT * FROM t LEFT JOIN u ON max(u.x) = t.a",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            "invalidExprSqls=\"max(x)\"",
        ),
        (
            "SELECT * FROM t JOIN u ON row_number() OVER (ORDER BY t.a) = 1",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            "invalidExprSqls=\"row_number() OVER (ORDER BY a ASC NULLS FIRST ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)\"",
        ),
        (
            "SELECT * FROM t JOIN u ON sum(t.a) > 1 AND max(u.y) < count(*)",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            "invalidExprSqls=\"sum(a)\", \"max(y)\", \"count(1)\"",
        ),
        (
            "SELECT * FROM t JOIN u ON sum(t.a) + 1 > 1",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            "invalidExprSqls=\"sum(a)\"",
        ),
        (
            "SELECT * FROM t JOIN u ON sum(t.a) OVER () > 1",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            "invalidExprSqls=\"sum(a) OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)\", \"sum(a)\"",
        ),
        (
            "SELECT * FROM t LEFT SEMI JOIN u ON count(u.x) > 0",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            "invalidExprSqls=\"count(x)\"",
        ),
        (
            "SELECT * FROM t CROSS JOIN u ON sum(t.a) > 1",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            "invalidExprSqls=\"sum(a)\"",
        ),
        (
            "SELECT * FROM t JOIN u ON sum(t.a) FILTER (WHERE t.b > 0) > 1",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            "invalidExprSqls=\"sum(a) FILTER (WHERE (b > 0))\"",
        ),
        (
            "SELECT * FROM t JOIN u ON count(DISTINCT t.a) > 1",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            "invalidExprSqls=\"count(DISTINCT a)\"",
        ),
        (
            "SELECT * FROM t JOIN LATERAL (SELECT * FROM u) v ON sum(t.a) > 1",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            "invalidExprSqls=\"sum(a)\"",
        ),
        // Spark checks nondeterminism first.
        (
            "SELECT * FROM t JOIN u ON sum(t.a) > rand()",
            "INVALID_NON_DETERMINISTIC_EXPRESSIONS",
            "sqlExprs=\"(sum(a) > rand())\"",
        ),
    ] {
        let mut expected = vec![param.to_owned()];
        if class == "UNSUPPORTED_EXPR_FOR_OPERATOR" {
            expected.push("operator=Join".to_owned());
        }
        assert_eq!(params(&s, sql), (class.to_owned(), expected), "{sql}");
    }
}

#[test]
fn a_generator_in_a_join_condition_is_refused() {
    let s = session();
    let sql = "SELECT * FROM t JOIN u ON explode(array(t.a)) = u.x";
    assert_eq!(
        params(&s, sql).0,
        "UNSUPPORTED_GENERATOR.OUTSIDE_SELECT",
        "{sql}"
    );
}

#[test]
fn an_aggregate_in_a_scalar_subquery_of_a_join_condition_is_allowed() {
    let s = session();
    let sql = "SELECT * FROM t JOIN u ON t.a = (SELECT sum(x) FROM u)";
    let n: usize = block_on(async { s.sql(sql).await?.collect().await })
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(arrow_array::RecordBatch::num_rows)
        .sum();
    assert_eq!(n, 1, "{sql}");
}
