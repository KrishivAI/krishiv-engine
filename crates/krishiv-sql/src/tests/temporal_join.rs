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

/// No column: a constant, a function call, anything in a lambda body, a subquery, a version.
#[test]
fn a_clause_without_a_column_parses() {
    for sql in [
        "SELECT * FROM l JOIN r FOR SYSTEM_TIME AS OF TIMESTAMP'2026-01-01 00:00:12' AS r ON l.k = r.k",
        "SELECT * FROM r FOR SYSTEM_TIME AS OF current_timestamp()",
        "SELECT * FROM r TIMESTAMP AS OF \
         element_at(transform(array(TIMESTAMP'2026-01-01 00:00:00'), x -> x), 1)",
        "SELECT * FROM r TIMESTAMP AS OF (SELECT max(t) FROM s)",
        "SELECT * FROM r VERSION AS OF 3",
        // Spark's `visitLambda` makes every name in a lambda body a lambda variable, so no
        // `references` (Spark 4.2.0 then fails analysis with `UNRESOLVED_COLUMN`, not 0056).
        "SELECT * FROM r TIMESTAMP AS OF element_at(transform(array(1), x -> t), 1)",
        "SELECT * FROM l JOIN r FOR SYSTEM_TIME AS OF \
         aggregate(array(1), TIMESTAMP'2026-01-01 00:00:00', (acc, x) -> l.t) ON l.k = r.k",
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
        (k == "krishiv.experimental.streaming.temporalJoin.enabled"
            || k == "krishiv.experimental.streaming.lookupJoin.enabled")
            .then_some("true")
    });
    assert!(on.temporal_join && on.lookup_join);
    assert!(!ParserOptions::default().temporal_join);
    assert!(!ParserOptions::default().lookup_join);
}

fn lookup_on() -> ParserOptions {
    ParserOptions {
        lookup_join: true,
        ..ParserOptions::default()
    }
}

#[test]
fn with_the_lookup_flag_a_hinted_join_is_a_lookup_join_this_build_refuses() {
    let sql = "SELECT /*+ LOOKUP(r) */ * FROM s JOIN r ON s.k = r.k";
    let e = err(sql, &lookup_on());
    assert_eq!(
        e.error.error_class(),
        ErrorClass::KrishivLookupJoinUnsupportedNotBuilt
    );
    assert_eq!(
        e.error.message_parameters(),
        [("relation", "`r`".to_owned())]
    );
    assert_eq!(&sql[e.span.start..e.span.end], "LOOKUP(r)");
    for sql in [
        "SELECT /*+ lookup(d, 'capacity', '100') */ * FROM s LEFT JOIN db.dim AS d ON s.k = d.k",
        "SELECT /*+ LOOKUP(dim) */ * FROM s JOIN db.dim ON s.k = dim.k",
    ] {
        assert_eq!(
            err(sql, &lookup_on()).error.error_class(),
            ErrorClass::KrishivLookupJoinUnsupportedNotBuilt,
            "{sql}"
        );
    }
    for (sql, join_type) in [
        (
            "SELECT /*+ LOOKUP(r) */ * FROM s FULL JOIN r ON s.k = r.k",
            "FULL OUTER",
        ),
        (
            "SELECT /*+ LOOKUP(r) */ * FROM s RIGHT JOIN r ON s.k = r.k",
            "RIGHT OUTER",
        ),
        ("SELECT /*+ LOOKUP(r) */ * FROM s CROSS JOIN r", "CROSS"),
    ] {
        let e = err(sql, &lookup_on());
        assert_eq!(
            e.error.error_class(),
            ErrorClass::KrishivLookupJoinUnsupportedJoinType,
            "{sql}"
        );
        assert!(
            e.error.to_string().contains(join_type),
            "{sql}: {}",
            e.error
        );
    }
    // The flag off, a hint naming no join's right side, or another hint: ignored.
    for (sql, opts) in [
        (
            "SELECT /*+ LOOKUP(r) */ * FROM s JOIN r ON s.k = r.k",
            ParserOptions::default(),
        ),
        (
            "SELECT /*+ LOOKUP(x) */ * FROM s JOIN r ON s.k = r.k",
            lookup_on(),
        ),
        (
            "SELECT /*+ LOOKUP(s) */ * FROM s JOIN r ON s.k = r.k",
            lookup_on(),
        ),
        ("SELECT /*+ LOOKUP(r) */ * FROM r", lookup_on()),
        (
            "SELECT /*+ BROADCAST(r) */ * FROM s JOIN r ON s.k = r.k",
            lookup_on(),
        ),
    ] {
        if let Err(e) = parse_statement(sql, &opts) {
            panic!("{sql}: {}", e.error);
        }
    }
}
