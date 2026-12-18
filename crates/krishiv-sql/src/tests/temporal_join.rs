// SPDX-License-Identifier: Apache-2.0
//! A column in a time travel clause: Spark 4.2.0's `_LEGACY_ERROR_TEMP_0056` at the expression
//! (`tests/spark-golden/stream-join-temporal/spark-4.2.0.json`), and with
//! `krishiv.experimental.streaming.temporalJoin.enabled` on, the temporal join refusals (S18).

use super::*;
use krishiv_common::error::ErrorClass;

fn flag_on() -> ParserOptions {
    ParserOptions {
        temporal_join: true,
        ..ParserOptions::default()
    }
}

const JOIN: &str = "SELECT * FROM l JOIN r FOR SYSTEM_TIME AS OF l.t AS r ON l.k = r.k";

#[test]
fn a_column_in_the_clause_is_legacy_0056_at_the_expression() {
    for sql in [
        JOIN,
        "SELECT * FROM l JOIN r TIMESTAMP AS OF l.t AS r ON l.k = r.k",
        "SELECT * FROM r FOR SYSTEM_TIME AS OF t",
        "SELECT * FROM r TIMESTAMP AS OF date_add(t, 1)",
        "SELECT * FROM r TIMESTAMP AS OF current_timestamp",
    ] {
        let e = err(sql, &ParserOptions::default());
        assert_eq!(
            e.error.error_class(),
            ErrorClass::LegacyErrorTemp0056,
            "{sql}"
        );
        assert_eq!(
            e.error.to_string(),
            "Invalid time travel spec: timestamp expression cannot refer to any columns.",
            "{sql}"
        );
        assert!(sql[e.span.start..e.span.end].contains('t'), "{sql}");
    }
    let e = err(JOIN, &ParserOptions::default());
    assert_eq!(&JOIN[e.span.start..e.span.end], "l.t");
}

/// No column: a constant, a function call, a lambda's own parameter, a subquery, a version.
#[test]
fn a_clause_without_a_column_parses() {
    for sql in [
        "SELECT * FROM l JOIN r FOR SYSTEM_TIME AS OF TIMESTAMP'2026-01-01 00:00:12' AS r ON l.k = r.k",
        "SELECT * FROM r FOR SYSTEM_TIME AS OF current_timestamp()",
        "SELECT * FROM r TIMESTAMP AS OF \
         element_at(transform(array(TIMESTAMP'2026-01-01 00:00:00'), x -> x), 1)",
        "SELECT * FROM r TIMESTAMP AS OF (SELECT max(t) FROM s)",
        "SELECT * FROM r VERSION AS OF 3",
    ] {
        if let Err(e) = parse_statement(sql, &ParserOptions::default()) {
            panic!("{sql}: {}", e.error);
        }
    }
}

#[test]
fn with_the_flag_a_join_is_a_temporal_join_this_build_refuses() {
    let e = err(JOIN, &flag_on());
    assert_eq!(
        e.error.error_class(),
        ErrorClass::KrishivTemporalJoinUnsupportedNotBuilt
    );
    assert_eq!(
        e.error.message_parameters(),
        [
            ("relation", "`r`".to_owned()),
            ("timeColumn", "l.t".to_owned())
        ]
    );
    let left = "SELECT * FROM l LEFT JOIN r FOR SYSTEM_TIME AS OF l.t ON l.k = r.k";
    assert_eq!(
        err(left, &flag_on()).error.error_class(),
        ErrorClass::KrishivTemporalJoinUnsupportedNotBuilt
    );
    for (sql, join_type) in [
        (
            "SELECT * FROM l FULL JOIN r FOR SYSTEM_TIME AS OF l.t ON l.k = r.k",
            "FULL OUTER",
        ),
        (
            "SELECT * FROM l RIGHT JOIN r FOR SYSTEM_TIME AS OF l.t ON l.k = r.k",
            "RIGHT OUTER",
        ),
        (
            "SELECT * FROM l CROSS JOIN r FOR SYSTEM_TIME AS OF l.t",
            "CROSS",
        ),
        (
            "SELECT * FROM l SEMI JOIN r FOR SYSTEM_TIME AS OF l.t ON l.k = r.k",
            "LEFT SEMI",
        ),
        (
            "SELECT * FROM l ANTI JOIN r FOR SYSTEM_TIME AS OF l.t ON l.k = r.k",
            "LEFT ANTI",
        ),
    ] {
        let e = err(sql, &flag_on());
        assert_eq!(
            e.error.error_class(),
            ErrorClass::KrishivTemporalJoinUnsupportedJoinType,
            "{sql}"
        );
        assert!(
            e.error.to_string().contains(join_type),
            "{sql}: {}",
            e.error
        );
    }
    // Not a join's right side: Spark's error, flag or not.
    let e = err("SELECT * FROM r FOR SYSTEM_TIME AS OF t", &flag_on());
    assert_eq!(e.error.error_class(), ErrorClass::LegacyErrorTemp0056);
    // A constant clause is time travel, flag or not.
    let constant =
        "SELECT * FROM l JOIN r FOR SYSTEM_TIME AS OF TIMESTAMP'2026-01-01 00:00:12' ON l.k = r.k";
    assert!(parse_statement(constant, &flag_on()).is_ok());
}

#[test]
fn the_flag_is_read_from_the_session_config() {
    let on = ParserOptions::from_conf(|k| {
        (k == "krishiv.experimental.streaming.temporalJoin.enabled").then_some("true")
    });
    assert!(on.temporal_join);
    assert!(!ParserOptions::default().temporal_join);
}
