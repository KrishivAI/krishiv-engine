// SPDX-License-Identifier: Apache-2.0
//! A column in a time travel clause: Spark 4.2.0's `_LEGACY_ERROR_TEMP_0056` at the expression
//! (`tests/spark-golden/stream-join-temporal/spark-4.2.0.json`), and with
//! `krishiv.experimental.streaming.temporalJoin.enabled` on, the temporal join refusals (S18).

use super::ast::{
    Hint, RelationExt, SetExprKind, TableFactor, TableFactorKind, TemporalClause, TemporalKind,
};
use super::*;
use krishiv_common::error::ErrorClass;

/// The `SELECT` of `sql`, parsed with Spark's post-parse checks.
fn select(sql: &str, opts: &ParserOptions) -> ast::Select {
    match parse_query(sql, opts) {
        Ok(q) => match q.body.kind {
            SetExprKind::Select(s) => *s,
            other => panic!("{sql}: not a SELECT: {other:?}"),
        },
        Err(e) => panic!("{sql}: {}", e.error),
    }
}

/// The time travel clause of the first relation's last joined side, or of the relation itself
/// when nothing is joined.
fn clause(sql: &str) -> TemporalClause {
    let s = select(sql, &ParserOptions::default());
    let relation = &s.from.expect("FROM").relations[0];
    let factor: &TableFactor = match relation.extensions.last() {
        Some(RelationExt::Join(j)) => &j.right,
        _ => &relation.primary,
    };
    match &factor.kind {
        TableFactorKind::Table {
            temporal: Some(t), ..
        } => t.clone(),
        other => panic!("{sql}: no time travel clause: {other:?}"),
    }
}

/// Each hint as its name and the source text of its parameters.
fn hints(sql: &str, hints: &[Hint]) -> Vec<(String, Vec<String>)> {
    hints
        .iter()
        .map(|h| {
            (
                h.name.value.clone(),
                h.params
                    .iter()
                    .map(|p| sql[p.span.start..p.span.end].to_owned())
                    .collect(),
            )
        })
        .collect()
}

fn flag_on() -> ParserOptions {
    ParserOptions {
        temporal_join: true,
        ..ParserOptions::default()
    }
}

const JOIN: &str = "SELECT * FROM l JOIN r FOR SYSTEM_TIME AS OF l.t AS r ON l.k = r.k";
/// Where the temporal join refusals point: the clause.
const JOIN_SPAN: &str = "FOR SYSTEM_TIME AS OF l.t";

#[test]
fn a_column_in_the_clause_is_legacy_0056_at_the_expression() {
    // Spark raises it at the timestamp expression's context (`AstBuilder.visitTemporalClause`).
    for (sql, at) in [
        (JOIN, "l.t"),
        (
            "SELECT * FROM l JOIN r TIMESTAMP AS OF l.t AS r ON l.k = r.k",
            "l.t",
        ),
        ("SELECT * FROM r FOR SYSTEM_TIME AS OF t", "t"),
        (
            "SELECT * FROM r TIMESTAMP AS OF date_add(t, 1)",
            "date_add(t, 1)",
        ),
        (
            "SELECT * FROM r TIMESTAMP AS OF current_timestamp",
            "current_timestamp",
        ),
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
        assert_eq!(
            e.error.message_parameters(),
            [(
                "reason",
                "timestamp expression cannot refer to any columns".to_owned()
            )],
            "{sql}"
        );
        assert_eq!(&sql[e.span.start..e.span.end], at, "{sql}");
    }
}

/// No column: a constant, a function call, anything in a lambda body, a subquery, a version.
#[test]
fn a_clause_without_a_column_parses() {
    // The clause is kept: its kind and the source text of its value.
    for (sql, kind, value) in [
        (
            "SELECT * FROM l JOIN r FOR SYSTEM_TIME AS OF TIMESTAMP'2026-01-01 00:00:12' AS r ON l.k = r.k",
            TemporalKind::Timestamp,
            "TIMESTAMP'2026-01-01 00:00:12'",
        ),
        (
            "SELECT * FROM r FOR SYSTEM_TIME AS OF current_timestamp()",
            TemporalKind::Timestamp,
            "current_timestamp()",
        ),
        (
            "SELECT * FROM r TIMESTAMP AS OF \
             element_at(transform(array(TIMESTAMP'2026-01-01 00:00:00'), x -> x), 1)",
            TemporalKind::Timestamp,
            "element_at(transform(array(TIMESTAMP'2026-01-01 00:00:00'), x -> x), 1)",
        ),
        (
            "SELECT * FROM r TIMESTAMP AS OF (SELECT max(t) FROM s)",
            TemporalKind::Timestamp,
            "(SELECT max(t) FROM s)",
        ),
        (
            "SELECT * FROM r VERSION AS OF 3",
            TemporalKind::Version,
            "3",
        ),
        // Spark's `visitLambda` makes every name in a lambda body a lambda variable, so no
        // `references` (Spark 4.2.0 then fails analysis with `UNRESOLVED_COLUMN`, not 0056).
        (
            "SELECT * FROM r TIMESTAMP AS OF element_at(transform(array(1), x -> t), 1)",
            TemporalKind::Timestamp,
            "element_at(transform(array(1), x -> t), 1)",
        ),
        (
            "SELECT * FROM l JOIN r FOR SYSTEM_TIME AS OF \
             aggregate(array(1), TIMESTAMP'2026-01-01 00:00:00', (acc, x) -> l.t) ON l.k = r.k",
            TemporalKind::Timestamp,
            "aggregate(array(1), TIMESTAMP'2026-01-01 00:00:00', (acc, x) -> l.t)",
        ),
    ] {
        let c = clause(sql);
        assert_eq!(c.kind, kind, "{sql}");
        assert_eq!(&sql[c.value.span.start..c.value.span.end], value, "{sql}");
        assert_eq!(c.fault, None, "{sql}");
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
    assert_eq!(&JOIN[e.span.start..e.span.end], JOIN_SPAN);
    let left = "SELECT * FROM l LEFT JOIN r FOR SYSTEM_TIME AS OF l.t ON l.k = r.k";
    let e = err(left, &flag_on());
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
        assert_eq!(
            e.error.message_parameters(),
            [
                ("relation", "`r`".to_owned()),
                ("timeColumn", "l.t".to_owned()),
                ("joinType", join_type.to_owned())
            ],
            "{sql}"
        );
        // The join type is refused at the join.
        let join = sql.split_once(" FROM l ").map_or("", |(_, j)| j);
        assert_eq!(&sql[e.span.start..e.span.end], join, "{sql}");
    }
    // Not a join's right side: Spark's error, flag or not.
    let sql = "SELECT * FROM r FOR SYSTEM_TIME AS OF t";
    let e = err(sql, &flag_on());
    assert_eq!(e.error.error_class(), ErrorClass::LegacyErrorTemp0056);
    assert_eq!(&sql[e.span.start..e.span.end], "t");
    // A constant clause is time travel, flag or not: the clause is kept as written.
    let constant =
        "SELECT * FROM l JOIN r FOR SYSTEM_TIME AS OF TIMESTAMP'2026-01-01 00:00:12' ON l.k = r.k";
    let s = select(constant, &flag_on());
    let Some(RelationExt::Join(j)) = s.from.expect("FROM").relations[0]
        .extensions
        .first()
        .cloned()
    else {
        panic!("{constant}: no join");
    };
    let TableFactorKind::Table {
        temporal: Some(c), ..
    } = j.right.kind
    else {
        panic!("{constant}: no time travel clause");
    };
    assert_eq!(c.kind, TemporalKind::Timestamp);
    assert_eq!(
        &constant[c.value.span.start..c.value.span.end],
        "TIMESTAMP'2026-01-01 00:00:12'"
    );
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
        assert_eq!(
            e.error.message_parameters(),
            [
                ("relation", "`r`".to_owned()),
                ("joinType", join_type.to_owned())
            ],
            "{sql}"
        );
        // The join type is refused at the join.
        let join = sql.split_once(" FROM s ").map_or("", |(_, j)| j);
        assert_eq!(&sql[e.span.start..e.span.end], join, "{sql}");
    }
    // The flag off, a hint naming no join's right side, or another hint: ignored by the lookup
    // join, and kept in the tree as written (Spark's analyzer logs and drops an unknown hint).
    for (sql, opts, name, param) in [
        (
            "SELECT /*+ LOOKUP(r) */ * FROM s JOIN r ON s.k = r.k",
            ParserOptions::default(),
            "LOOKUP",
            "r",
        ),
        (
            "SELECT /*+ LOOKUP(x) */ * FROM s JOIN r ON s.k = r.k",
            lookup_on(),
            "LOOKUP",
            "x",
        ),
        (
            "SELECT /*+ LOOKUP(s) */ * FROM s JOIN r ON s.k = r.k",
            lookup_on(),
            "LOOKUP",
            "s",
        ),
        (
            "SELECT /*+ LOOKUP(r) */ * FROM r",
            lookup_on(),
            "LOOKUP",
            "r",
        ),
        (
            "SELECT /*+ BROADCAST(r) */ * FROM s JOIN r ON s.k = r.k",
            lookup_on(),
            "BROADCAST",
            "r",
        ),
    ] {
        let s = select(sql, &opts);
        assert_eq!(
            hints(sql, &s.hints),
            [(name.to_owned(), vec![param.to_owned()])],
            "{sql}"
        );
    }
}
