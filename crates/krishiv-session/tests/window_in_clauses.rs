// SPDX-License-Identifier: Apache-2.0
//! Window expressions in clauses that take none (#978 follow-up): `GROUP BY`, `range`, `LIMIT`/`OFFSET`
//! and inline tables give Spark's error for the clause. Expected classes and texts are from a Spark 4.3.0
//! run (`apache/spark:4.3.0`, `spark-submit`, 2026-12-08).
#![cfg(test)]

use futures::executor::block_on;
use krishiv_session::Session;

/// The frames Spark resolves a window to.
const ALL: &str = "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING";
const RUNNING: &str = "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";

fn check(cases: &[(&str, &str, String)]) {
    let s = Session::new().unwrap();
    block_on(async {
        s.sql("CREATE TEMPORARY VIEW t AS SELECT * FROM VALUES (1, 2) AS t(a, b)")
            .await?
            .collect()
            .await
    })
    .unwrap();
    for (sql, class, text) in cases {
        let Err(e) = block_on(async { s.sql(sql).await?.collect().await }) else {
            panic!("{sql}: no error");
        };
        assert_eq!(e.error_class().name(), *class, "{sql}: {e}");
        assert!(e.to_string().contains(text.as_str()), "{sql}: {e}");
    }
}

#[test]
fn group_by_a_position_holding_a_window_aggregate() {
    check(&[
        (
            "SELECT sum(a) OVER () FROM t GROUP BY 1",
            "GROUP_BY_POS_AGGREGATE",
            format!("expression sum(t.a) OVER ({ALL}) AS `sum(a) OVER ({ALL})` that"),
        ),
        (
            "SELECT a, sum(a) OVER () AS c FROM t GROUP BY 1, 2",
            "GROUP_BY_POS_AGGREGATE",
            format!("GROUP BY 2 refers to an expression sum(t.a) OVER ({ALL}) AS c that"),
        ),
        (
            "SELECT a + sum(a) OVER () FROM t GROUP BY 1",
            "GROUP_BY_POS_AGGREGATE",
            format!("(CAST(t.a AS BIGINT) + sum(t.a) OVER ({ALL})) AS"),
        ),
    ]);
}

#[test]
fn group_by_a_window_aggregate_expression() {
    check(&[
        (
            "SELECT a FROM t GROUP BY sum(a) OVER ()",
            "GROUP_BY_AGGREGATE",
            format!("found sum(t.a) OVER ({ALL})."),
        ),
        (
            "SELECT a + sum(a) OVER () AS c FROM t GROUP BY c",
            "GROUP_BY_AGGREGATE",
            format!("found (CAST(t.a AS BIGINT) + sum(t.a) OVER ({ALL}))."),
        ),
        (
            "SELECT a FROM t GROUP BY sum(rank() OVER (ORDER BY a))",
            "GROUP_BY_AGGREGATE",
            "found sum(RANK() OVER (ORDER BY t.a ASC NULLS FIRST ROWS BETWEEN UNBOUNDED \
             PRECEDING AND CURRENT ROW))."
                .to_owned(),
        ),
        (
            "SELECT a FROM t GROUP BY median(rank() OVER (ORDER BY a))",
            "GROUP_BY_AGGREGATE",
            "found median(RANK() OVER (ORDER BY t.a ASC NULLS FIRST ROWS BETWEEN UNBOUNDED \
             PRECEDING AND CURRENT ROW))."
                .to_owned(),
        ),
        (
            "SELECT a FROM t GROUP BY max(b) OVER (), a",
            "GROUP_BY_AGGREGATE",
            format!("found max(t.b) OVER ({ALL})."),
        ),
        (
            "SELECT a FROM t GROUP BY sum(a)",
            "GROUP_BY_AGGREGATE",
            "found sum(t.a).".to_owned(),
        ),
    ]);
}

#[test]
fn group_by_a_window_without_an_aggregate() {
    let missing = "expression \"a\" is based on".to_owned();
    let operator = "query operator Aggregate contains".to_owned();
    check(&[
        (
            "SELECT row_number() OVER (ORDER BY a) FROM t GROUP BY 1",
            "MISSING_AGGREGATION",
            missing.clone(),
        ),
        (
            "SELECT lead(a) OVER (ORDER BY a) FROM t GROUP BY 1",
            "MISSING_AGGREGATION",
            missing.clone(),
        ),
        (
            "SELECT a FROM t GROUP BY row_number() OVER (ORDER BY 1)",
            "MISSING_AGGREGATION",
            missing,
        ),
        (
            "SELECT row_number() OVER (ORDER BY 1) FROM t GROUP BY 1",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            operator.clone(),
        ),
        (
            "SELECT a, row_number() OVER (ORDER BY a) FROM t GROUP BY 2, a",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            operator.clone(),
        ),
        (
            "SELECT a + 1 FROM t GROUP BY a + 1, row_number() OVER (ORDER BY 1)",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            operator.clone(),
        ),
        (
            "SELECT a + 1 AS x FROM t GROUP BY 1, row_number() OVER (ORDER BY 1)",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            operator.clone(),
        ),
        (
            "SELECT abs(a) FROM t GROUP BY abs(a), rank() OVER (ORDER BY 1)",
            "UNSUPPORTED_EXPR_FOR_OPERATOR",
            operator,
        ),
    ]);
}

#[test]
fn a_window_is_not_a_foldable_range_argument() {
    let end = "parameter `end` to be a foldable expression".to_owned();
    check(&[
        (
            "SELECT * FROM range(row_number() OVER (ORDER BY 1))",
            "NON_FOLDABLE_ARGUMENT",
            end.clone(),
        ),
        (
            "SELECT * FROM range(1, sum(1) OVER ())",
            "NON_FOLDABLE_ARGUMENT",
            end.clone(),
        ),
        (
            "SELECT * FROM range(max(array(1)) OVER ())",
            "NON_FOLDABLE_ARGUMENT",
            end,
        ),
    ]);
}

#[test]
fn a_window_is_not_a_constant_limit_or_offset() {
    let class = "INVALID_LIMIT_LIKE_EXPRESSION.IS_UNFOLDABLE";
    check(&[
        (
            "SELECT * FROM t LIMIT row_number() OVER (ORDER BY 1)",
            class,
            format!("\"row_number() OVER (ORDER BY 1 ASC NULLS FIRST {RUNNING})\""),
        ),
        (
            "SELECT * FROM t LIMIT sum(a) OVER ()",
            class,
            format!("\"sum(a) OVER ({ALL})\""),
        ),
        (
            "SELECT * FROM t OFFSET sum(1) OVER ()",
            class,
            "The offset expression must evaluate".to_owned(),
        ),
    ]);
}

#[test]
fn an_inline_table_window_shows_its_resolved_frame() {
    let class = "INVALID_INLINE_TABLE.CANNOT_EVALUATE_EXPRESSION_IN_INLINE_TABLE";
    check(&[
        (
            "VALUES (sum(1) OVER ())",
            class,
            format!("\"sum(1) OVER ({ALL})\""),
        ),
        (
            "VALUES (rank() OVER (ORDER BY 1))",
            class,
            format!("\"RANK() OVER (ORDER BY 1 ASC NULLS FIRST {RUNNING})\""),
        ),
        (
            "VALUES (lead(1) OVER (ORDER BY 1))",
            class,
            "ROWS BETWEEN 1 FOLLOWING AND 1 FOLLOWING".to_owned(),
        ),
    ]);
}
