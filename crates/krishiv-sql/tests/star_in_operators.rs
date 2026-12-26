// SPDX-License-Identifier: Apache-2.0
//! A star among the operands of SQL operator syntax (#1196): Spark builds those expressions directly, so a star
//! there is `INVALID_USAGE_OF_STAR_OR_REGEX` naming the innermost such expression (`expandStarExpression`,
//! bottom-up), without a query context, while a function call (`abs(*)`, `BETWEEN`) takes the star's columns
//! and fails its arity check, and `IN` expands a star in its list only.
//!
//! Expected outcomes: a Spark 4.2.0 run (`apache/spark:4.2.0` spark-shell, table `t(a BIGINT, b BIGINT)`, each
//! statement through `queryExecution.assertAnalyzed()`), every form in a `WHERE` and in the select list. Spark
//! expands stars only in a select list and a `WHERE`: in `ORDER BY`, `GROUP BY`, `JOIN ... ON`, `HAVING` and
//! `QUALIFY` a star (a call's too, but `count(*)`) names the operator, at the star ([`OPERATOR_CASES`]). Known
//! divergence, left out: `SELECT NOT * NULL FROM t` (Spark: the alias `NULL`; Krishiv's parser takes no reserved
//! bare alias before `FROM`, a gap of every select item, #1200).

#![cfg(feature = "lower")]

use krishiv_common::error::ErrorClass;
use krishiv_plan::analyzer::testing::{block_on, context};
use krishiv_plan::analyzer::{
    Analyzer as _, DefaultAnalyzer, MemoryCatalog, ResolutionConf, TableColumn,
};
use krishiv_plan::{Origin, Plan, PlanId, PlanNode, SourceId};
use krishiv_sql::{ParserOptions, parse_and_lower};

/// What Spark 4.2.0 gives.
enum Want {
    /// Analyzes.
    Analyzes,
    /// `INVALID_USAGE_OF_STAR_OR_REGEX` with this `prettyName`.
    Star(&'static str),
    /// `WRONG_NUM_ARGS.WITHOUT_SUGGESTION`: the function, the expected and the actual number.
    Arity(&'static str, usize, usize),
}
use Want::{Analyzes, Arity, Star};

const CASES: &[(&str, Want)] = &[
    (
        r#"SELECT * FROM t WHERE * > 1"#,
        Star("expression `greaterthan`"),
    ),
    (r#"SELECT * > 1 FROM t"#, Star("expression `greaterthan`")),
    (
        r#"SELECT * FROM t WHERE * >= 1"#,
        Star("expression `greaterthanorequal`"),
    ),
    (
        r#"SELECT * >= 1 FROM t"#,
        Star("expression `greaterthanorequal`"),
    ),
    (
        r#"SELECT * FROM t WHERE * < 1"#,
        Star("expression `lessthan`"),
    ),
    (r#"SELECT * < 1 FROM t"#, Star("expression `lessthan`")),
    (
        r#"SELECT * FROM t WHERE * <= 1"#,
        Star("expression `lessthanorequal`"),
    ),
    (
        r#"SELECT * <= 1 FROM t"#,
        Star("expression `lessthanorequal`"),
    ),
    (
        r#"SELECT * FROM t WHERE * = 1"#,
        Star("expression `equalto`"),
    ),
    (r#"SELECT * = 1 FROM t"#, Star("expression `equalto`")),
    (
        r#"SELECT * FROM t WHERE * == 1"#,
        Star("expression `equalto`"),
    ),
    (r#"SELECT * == 1 FROM t"#, Star("expression `equalto`")),
    (
        r#"SELECT * FROM t WHERE * <=> 1"#,
        Star("expression `equalnullsafe`"),
    ),
    (
        r#"SELECT * <=> 1 FROM t"#,
        Star("expression `equalnullsafe`"),
    ),
    (
        r#"SELECT * FROM t WHERE * != 1"#,
        Star("expression `equalto`"),
    ),
    (r#"SELECT * != 1 FROM t"#, Star("expression `equalto`")),
    (
        r#"SELECT * FROM t WHERE * <> 1"#,
        Star("expression `equalto`"),
    ),
    (r#"SELECT * <> 1 FROM t"#, Star("expression `equalto`")),
    (r#"SELECT * FROM t WHERE * + 1"#, Star("expression `add`")),
    (r#"SELECT * + 1 FROM t"#, Star("expression `add`")),
    (
        r#"SELECT * FROM t WHERE * - 1"#,
        Star("expression `subtract`"),
    ),
    (r#"SELECT * - 1 FROM t"#, Star("expression `subtract`")),
    (
        r#"SELECT * FROM t WHERE * * 1"#,
        Star("expression `multiply`"),
    ),
    (r#"SELECT * * 1 FROM t"#, Star("expression `multiply`")),
    (
        r#"SELECT * FROM t WHERE * / 1"#,
        Star("expression `divide`"),
    ),
    (r#"SELECT * / 1 FROM t"#, Star("expression `divide`")),
    (
        r#"SELECT * FROM t WHERE * % 1"#,
        Star("expression `remainder`"),
    ),
    (r#"SELECT * % 1 FROM t"#, Star("expression `remainder`")),
    (
        r#"SELECT * FROM t WHERE * div 1"#,
        Star("expression `integraldivide`"),
    ),
    (
        r#"SELECT * div 1 FROM t"#,
        Star("expression `integraldivide`"),
    ),
    (
        r#"SELECT * FROM t WHERE * || 'x'"#,
        Star("expression `concat`"),
    ),
    (r#"SELECT * || 'x' FROM t"#, Star("expression `concat`")),
    (
        r#"SELECT * FROM t WHERE * & 1"#,
        Star("expression `bitwiseand`"),
    ),
    (r#"SELECT * & 1 FROM t"#, Star("expression `bitwiseand`")),
    (
        r#"SELECT * FROM t WHERE * | 1"#,
        Star("expression `bitwiseor`"),
    ),
    (r#"SELECT * | 1 FROM t"#, Star("expression `bitwiseor`")),
    (
        r#"SELECT * FROM t WHERE * ^ 1"#,
        Star("expression `bitwisexor`"),
    ),
    (r#"SELECT * ^ 1 FROM t"#, Star("expression `bitwisexor`")),
    (r#"SELECT * FROM t WHERE * << 1"#, Star("expression `<<`")),
    (r#"SELECT * << 1 FROM t"#, Star("expression `<<`")),
    (r#"SELECT * FROM t WHERE * >> 1"#, Star("expression `>>`")),
    (r#"SELECT * >> 1 FROM t"#, Star("expression `>>`")),
    (r#"SELECT * FROM t WHERE * >>> 1"#, Star("expression `>>>`")),
    (r#"SELECT * >>> 1 FROM t"#, Star("expression `>>>`")),
    (
        r#"SELECT * FROM t WHERE - *"#,
        Star("expression `unaryminus`"),
    ),
    (r#"SELECT - * FROM t"#, Star("expression `unaryminus`")),
    (
        r#"SELECT * FROM t WHERE + *"#,
        Star("expression `positive`"),
    ),
    (r#"SELECT + * FROM t"#, Star("expression `positive`")),
    (
        r#"SELECT * FROM t WHERE ~ *"#,
        Star("expression `bitwisenot`"),
    ),
    (r#"SELECT ~ * FROM t"#, Star("expression `bitwisenot`")),
    (
        r#"SELECT * FROM t WHERE * AND true"#,
        Star("expression `and`"),
    ),
    (r#"SELECT * AND true FROM t"#, Star("expression `and`")),
    (
        r#"SELECT * FROM t WHERE * OR true"#,
        Star("expression `or`"),
    ),
    (r#"SELECT * OR true FROM t"#, Star("expression `or`")),
    (
        r#"SELECT * FROM t WHERE * IS NULL"#,
        Star("expression `isnull`"),
    ),
    (r#"SELECT * IS NULL FROM t"#, Star("expression `isnull`")),
    (
        r#"SELECT * FROM t WHERE * IS NOT NULL"#,
        Star("expression `isnotnull`"),
    ),
    (
        r#"SELECT * IS NOT NULL FROM t"#,
        Star("expression `isnotnull`"),
    ),
    (
        r#"SELECT * FROM t WHERE * IS TRUE"#,
        Star("expression `equalnullsafe`"),
    ),
    (
        r#"SELECT * IS TRUE FROM t"#,
        Star("expression `equalnullsafe`"),
    ),
    (
        r#"SELECT * FROM t WHERE * IS NOT FALSE"#,
        Star("expression `equalnullsafe`"),
    ),
    (
        r#"SELECT * IS NOT FALSE FROM t"#,
        Star("expression `equalnullsafe`"),
    ),
    (
        r#"SELECT * FROM t WHERE * IS UNKNOWN"#,
        Star("expression ``"),
    ),
    (r#"SELECT * IS UNKNOWN FROM t"#, Star("expression ``")),
    (
        r#"SELECT * FROM t WHERE * IS DISTINCT FROM 1"#,
        Star("expression `equalnullsafe`"),
    ),
    (
        r#"SELECT * IS DISTINCT FROM 1 FROM t"#,
        Star("expression `equalnullsafe`"),
    ),
    (
        r#"SELECT * FROM t WHERE * IS NOT DISTINCT FROM 1"#,
        Star("expression `equalnullsafe`"),
    ),
    (
        r#"SELECT * IS NOT DISTINCT FROM 1 FROM t"#,
        Star("expression `equalnullsafe`"),
    ),
    (
        r#"SELECT * FROM t WHERE * BETWEEN 1 AND 2"#,
        Arity("between", 3, 4),
    ),
    (r#"SELECT * BETWEEN 1 AND 2 FROM t"#, Arity("between", 3, 4)),
    (
        r#"SELECT * FROM t WHERE * NOT BETWEEN 1 AND 2"#,
        Arity("between", 3, 4),
    ),
    (
        r#"SELECT * NOT BETWEEN 1 AND 2 FROM t"#,
        Arity("between", 3, 4),
    ),
    (r#"SELECT * FROM t WHERE * IN (1, 2)"#, Star("Filter")),
    (
        r#"SELECT * FROM t WHERE * NOT IN (1, 2)"#,
        Star("expression `not`"),
    ),
    (r#"SELECT * NOT IN (1, 2) FROM t"#, Star("expression `not`")),
    (r#"SELECT * FROM t WHERE 1 IN (*)"#, Analyzes),
    (r#"SELECT 1 IN (*) FROM t"#, Analyzes),
    (
        r#"SELECT * FROM t WHERE * LIKE 'a'"#,
        Star("expression `like`"),
    ),
    (r#"SELECT * LIKE 'a' FROM t"#, Star("expression `like`")),
    (
        r#"SELECT * FROM t WHERE * NOT LIKE 'a'"#,
        Star("expression `like`"),
    ),
    (r#"SELECT * NOT LIKE 'a' FROM t"#, Star("expression `like`")),
    (
        r#"SELECT * FROM t WHERE * ILIKE 'a'"#,
        Star("expression `ilike`"),
    ),
    (r#"SELECT * ILIKE 'a' FROM t"#, Star("expression `ilike`")),
    (
        r#"SELECT * FROM t WHERE * RLIKE 'a'"#,
        Star("expression `rlike`"),
    ),
    (r#"SELECT * RLIKE 'a' FROM t"#, Star("expression `rlike`")),
    (
        r#"SELECT * FROM t WHERE * LIKE ANY ('a')"#,
        Star("expression `likeany`"),
    ),
    (
        r#"SELECT * LIKE ANY ('a') FROM t"#,
        Star("expression `likeany`"),
    ),
    (
        r#"SELECT * FROM t WHERE CASE WHEN * THEN 1 END = 1"#,
        Star("expression `casewhen`"),
    ),
    (
        r#"SELECT CASE WHEN * THEN 1 END = 1 FROM t"#,
        Star("expression `casewhen`"),
    ),
    (
        r#"SELECT * FROM t WHERE CASE * WHEN 1 THEN 1 END = 1"#,
        Star("expression `equalto`"),
    ),
    (
        r#"SELECT CASE * WHEN 1 THEN 1 END = 1 FROM t"#,
        Star("expression `equalto`"),
    ),
    (
        r#"SELECT * FROM t WHERE CAST(* AS INT) = 1"#,
        Star("expression `cast`"),
    ),
    (
        r#"SELECT CAST(* AS INT) = 1 FROM t"#,
        Star("expression `cast`"),
    ),
    (r#"SELECT * FROM t WHERE abs(*) > 1"#, Arity("abs", 1, 2)),
    (r#"SELECT abs(*) > 1 FROM t"#, Arity("abs", 1, 2)),
    (
        r#"SELECT * FROM t WHERE (*) > 1"#,
        Star("expression `greaterthan`"),
    ),
    (r#"SELECT (*) > 1 FROM t"#, Star("expression `greaterthan`")),
    (
        r#"SELECT * FROM t WHERE 1 > *"#,
        Star("expression `greaterthan`"),
    ),
    (r#"SELECT 1 > * FROM t"#, Star("expression `greaterthan`")),
    (
        r#"SELECT * FROM t WHERE * IS NOT UNKNOWN"#,
        Star("expression ``"),
    ),
    (r#"SELECT * IS NOT UNKNOWN FROM t"#, Star("expression ``")),
    (
        r#"SELECT * FROM t WHERE * IS FALSE"#,
        Star("expression `equalnullsafe`"),
    ),
    (
        r#"SELECT * IS FALSE FROM t"#,
        Star("expression `equalnullsafe`"),
    ),
    (
        r#"SELECT * FROM t WHERE * IS NOT TRUE"#,
        Star("expression `equalnullsafe`"),
    ),
    (
        r#"SELECT * IS NOT TRUE FROM t"#,
        Star("expression `equalnullsafe`"),
    ),
    (
        r#"SELECT * FROM t WHERE * NOT LIKE ANY ('a')"#,
        Star("expression `notlikeany`"),
    ),
    (
        r#"SELECT * NOT LIKE ANY ('a') FROM t"#,
        Star("expression `notlikeany`"),
    ),
    (
        r#"SELECT * FROM t WHERE * ILIKE ANY ('a')"#,
        Star("expression `lower`"),
    ),
    (
        r#"SELECT * ILIKE ANY ('a') FROM t"#,
        Star("expression `lower`"),
    ),
    (
        r#"SELECT * FROM t WHERE * LIKE ALL ('a')"#,
        Star("expression `likeall`"),
    ),
    (
        r#"SELECT * LIKE ALL ('a') FROM t"#,
        Star("expression `likeall`"),
    ),
    (
        r#"SELECT * FROM t WHERE * NOT ILIKE 'a'"#,
        Star("expression `ilike`"),
    ),
    (
        r#"SELECT * NOT ILIKE 'a' FROM t"#,
        Star("expression `ilike`"),
    ),
    (
        r#"SELECT * FROM t WHERE * REGEXP 'a'"#,
        Star("expression `rlike`"),
    ),
    (r#"SELECT * REGEXP 'a' FROM t"#, Star("expression `rlike`")),
    (
        r#"SELECT * FROM t WHERE * NOT RLIKE 'a'"#,
        Star("expression `rlike`"),
    ),
    (
        r#"SELECT * NOT RLIKE 'a' FROM t"#,
        Star("expression `rlike`"),
    ),
    (
        r#"SELECT * FROM t WHERE * LIKE 'a' ESCAPE '!'"#,
        Star("expression `like`"),
    ),
    (
        r#"SELECT * LIKE 'a' ESCAPE '!' FROM t"#,
        Star("expression `like`"),
    ),
    (r#"SELECT * FROM t WHERE 1 IN (*, 2)"#, Analyzes),
    (r#"SELECT 1 IN (*, 2) FROM t"#, Analyzes),
    (r#"SELECT * FROM t WHERE * IN (*)"#, Star("Filter")),
    (
        r#"SELECT * FROM t WHERE NOT (* IN (1))"#,
        Star("expression `not`"),
    ),
    (r#"SELECT NOT (* IN (1)) FROM t"#, Star("expression `not`")),
    (
        r#"SELECT * FROM t WHERE (* IN (1)) AND true"#,
        Star("expression `and`"),
    ),
    (
        r#"SELECT (* IN (1)) AND true FROM t"#,
        Star("expression `and`"),
    ),
    (
        r#"SELECT * FROM t WHERE CASE WHEN true THEN * END = 1"#,
        Star("expression `casewhen`"),
    ),
    (
        r#"SELECT CASE WHEN true THEN * END = 1 FROM t"#,
        Star("expression `casewhen`"),
    ),
    (
        r#"SELECT * FROM t WHERE CASE WHEN true THEN 1 ELSE * END = 1"#,
        Star("expression `casewhen`"),
    ),
    (
        r#"SELECT CASE WHEN true THEN 1 ELSE * END = 1 FROM t"#,
        Star("expression `casewhen`"),
    ),
    (
        r#"SELECT * FROM t WHERE TRY_CAST(* AS INT) = 1"#,
        Star("expression `try_cast`"),
    ),
    (
        r#"SELECT TRY_CAST(* AS INT) = 1 FROM t"#,
        Star("expression `try_cast`"),
    ),
    (
        r#"SELECT * FROM t WHERE *::int = 1"#,
        Star("expression `cast`"),
    ),
    (r#"SELECT *::int = 1 FROM t"#, Star("expression `cast`")),
    (
        r#"SELECT * FROM t WHERE * COLLATE UTF8_LCASE = 'a'"#,
        Star("expression `collate`"),
    ),
    (
        r#"SELECT * COLLATE UTF8_LCASE = 'a' FROM t"#,
        Star("expression `collate`"),
    ),
    (
        r#"SELECT * FROM t WHERE * = ANY (1)"#,
        Star("expression `equalto`"),
    ),
    (r#"SELECT * = ANY (1) FROM t"#, Star("expression `equalto`")),
    (
        r#"SELECT * FROM t WHERE abs(* > 1) > 1"#,
        Star("expression `greaterthan`"),
    ),
    (
        r#"SELECT abs(* > 1) > 1 FROM t"#,
        Star("expression `greaterthan`"),
    ),
    (r#"SELECT * FROM t WHERE coalesce(*) > 1"#, Analyzes),
    (r#"SELECT coalesce(*) > 1 FROM t"#, Analyzes),
    (
        r#"SELECT * FROM t WHERE (* > 1) = true"#,
        Star("expression `greaterthan`"),
    ),
    (
        r#"SELECT (* > 1) = true FROM t"#,
        Star("expression `greaterthan`"),
    ),
    (
        r#"SELECT * FROM t WHERE - (* + 1)"#,
        Star("expression `add`"),
    ),
    (r#"SELECT - (* + 1) FROM t"#, Star("expression `add`")),
    // `NOT *`: the operator over a star where ANTLR predicts it (see `NOT_STAR_COLUMN` for the column `not`).
    (r#"SELECT * FROM t WHERE NOT *"#, Star("expression `not`")),
    (r#"SELECT NOT * FROM t"#, Star("expression `not`")),
    (r#"SELECT NOT *, a FROM t"#, Star("expression `not`")),
    (r#"SELECT (NOT *) FROM t"#, Star("expression `not`")),
    (r#"SELECT NOT * x FROM t"#, Star("expression `not`")),
    (r#"SELECT NOT * AS x FROM t"#, Star("expression `not`")),
    (
        r#"SELECT NOT * EXCEPT (a) FROM t"#,
        Star("expression `not`"),
    ),
    (r#"SELECT ! * FROM t"#, Star("expression `not`")),
    (r#"SELECT * FROM t WHERE ! *"#, Star("expression `not`")),
    (r#"SELECT * FROM t WHERE NOT (*)"#, Star("expression `not`")),
    (
        r#"SELECT * FROM t WHERE NOT NOT *"#,
        Star("expression `not`"),
    ),
    (
        r#"SELECT * FROM t WHERE NOT * IN (1)"#,
        Star("expression `not`"),
    ),
    (
        r#"SELECT * FROM t WHERE NOT * AND true"#,
        Star("expression `not`"),
    ),
    (
        r#"SELECT * FROM t WHERE NOT * OR true"#,
        Star("expression `not`"),
    ),
    (
        r#"SELECT * FROM t WHERE NOT * NOT IN (1)"#,
        Star("expression `not`"),
    ),
    (
        r#"SELECT * FROM t WHERE NOT * EXCEPT (a)"#,
        Star("expression `not`"),
    ),
    (
        r#"SELECT * FROM t WHERE NOT * = 1"#,
        Star("expression `equalto`"),
    ),
    (
        r#"SELECT * FROM t WHERE NOT * > 1"#,
        Star("expression `greaterthan`"),
    ),
    (
        r#"SELECT * FROM t WHERE NOT * IS NULL"#,
        Star("expression `isnull`"),
    ),
    (
        r#"SELECT * FROM t WHERE NOT * LIKE 'a'"#,
        Star("expression `like`"),
    ),
    (
        r#"SELECT * FROM t WHERE NOT *.a"#,
        Star("expression `unresolvedextractvalue`"),
    ),
    (r#"SELECT NOT * (a) FROM t"#, Star("expression `not`")),
    (r#"SELECT NOT * -a FROM t"#, Star("expression `subtract`")),
    (
        r#"SELECT * FROM t WHERE NOT * BETWEEN 1 AND 2"#,
        Arity("between", 3, 4),
    ),
    // A field access or subscript over a star (Spark's `UnresolvedExtractValue`).
    (
        r#"SELECT * FROM t WHERE *.a"#,
        Star("expression `unresolvedextractvalue`"),
    ),
    (
        r#"SELECT *.a FROM t"#,
        Star("expression `unresolvedextractvalue`"),
    ),
    (
        r#"SELECT * FROM t WHERE *.a > 1"#,
        Star("expression `unresolvedextractvalue`"),
    ),
    (
        r#"SELECT *.a > 1 FROM t"#,
        Star("expression `unresolvedextractvalue`"),
    ),
    (
        r#"SELECT * FROM t WHERE *.a.b"#,
        Star("expression `unresolvedextractvalue`"),
    ),
    (
        r#"SELECT * FROM t WHERE (*).a"#,
        Star("expression `unresolvedextractvalue`"),
    ),
    (
        r#"SELECT abs(*.a) FROM t"#,
        Star("expression `unresolvedextractvalue`"),
    ),
    (
        r#"SELECT * FROM t WHERE *[0]"#,
        Star("expression `unresolvedextractvalue`"),
    ),
    (
        r#"SELECT *[0] FROM t"#,
        Star("expression `unresolvedextractvalue`"),
    ),
    (
        r#"SELECT * FROM t WHERE *[0] > 1"#,
        Star("expression `unresolvedextractvalue`"),
    ),
    (
        r#"SELECT * FROM t WHERE *['k'] = 1"#,
        Star("expression `unresolvedextractvalue`"),
    ),
    // Two misuses: the leftmost innermost one (`transformUp` maps children left to right).
    (
        r#"SELECT * FROM t WHERE (* > 1) AND (* < 1)"#,
        Star("expression `greaterthan`"),
    ),
    (
        r#"SELECT (* > 1) AND (* < 1) FROM t"#,
        Star("expression `greaterthan`"),
    ),
    (
        r#"SELECT * FROM t WHERE (* < 1) OR (* LIKE 'a')"#,
        Star("expression `lessthan`"),
    ),
    (
        r#"SELECT (* < 1) OR (* LIKE 'a') FROM t"#,
        Star("expression `lessthan`"),
    ),
    (
        r#"SELECT * FROM t WHERE CASE WHEN * > 1 THEN 1 ELSE - * END = 1"#,
        Star("expression `greaterthan`"),
    ),
    (
        r#"SELECT CASE WHEN * > 1 THEN 1 ELSE - * END FROM t"#,
        Star("expression `greaterthan`"),
    ),
    // A star left at the top of a select item: the item's alias names it.
    (
        r#"SELECT * IN (1) FROM t"#,
        Star("expression `unresolvedalias`"),
    ),
    (
        r#"SELECT * IN (1, 2) FROM t"#,
        Star("expression `unresolvedalias`"),
    ),
    (r#"SELECT * IN (1) AS x FROM t"#, Star("expression `alias`")),
    (
        r#"SELECT abs(* IN (1)) FROM t"#,
        Star("expression `unresolvedalias`"),
    ),
    (
        r#"SELECT transform(array(1), x -> *) FROM t"#,
        Star("expression `lambdafunction`"),
    ),
    (
        r#"SELECT a, row_number() OVER (PARTITION BY * > 1 ORDER BY a) FROM t"#,
        Star("expression `greaterthan`"),
    ),
    (
        r#"SELECT a, row_number() OVER (ORDER BY * > 1) FROM t"#,
        Star("expression `greaterthan`"),
    ),
    // A pipe `WHERE` after `AGGREGATE` is a filter, not a `HAVING`: it expands.
    (
        r#"FROM t |> AGGREGATE sum(b) AS s GROUP BY a |> WHERE greatest(*) > 0"#,
        Analyzes,
    ),
    (
        r#"FROM t |> AGGREGATE sum(b) AS s GROUP BY a |> WHERE * > 0"#,
        Star("expression `greaterthan`"),
    ),
];

/// Clauses Spark does not expand stars in (the same Spark 4.2.0 run): the operator, and the star's byte offset.
const OPERATOR_CASES: &[(&str, &str, u32)] = &[
    ("SELECT * FROM t ORDER BY * > 1", "Sort", 25),
    ("SELECT a FROM t GROUP BY * > 1", "Aggregate", 25),
    ("SELECT * FROM t t1 JOIN t t2 ON * > 1", "Join", 32),
    (
        "SELECT a FROM t GROUP BY a HAVING * > 1",
        "UnresolvedHaving",
        34,
    ),
    ("SELECT * FROM t ORDER BY abs(*)", "Sort", 29),
    ("SELECT a FROM t GROUP BY abs(*)", "Aggregate", 29),
    ("SELECT * FROM t t1 JOIN t t2 ON abs(*) > 1", "Join", 36),
    (
        "SELECT a FROM t GROUP BY a HAVING abs(*) > 1",
        "UnresolvedHaving",
        38,
    ),
    ("SELECT a FROM t QUALIFY * > 1", "UnresolvedQualify", 24),
    ("SELECT a FROM t ORDER BY t.* > 1", "Sort", 25),
    ("SELECT a FROM t ORDER BY struct(*)", "Sort", 32),
    (
        "SELECT a FROM t GROUP BY a HAVING count(t.*) > 1",
        "UnresolvedHaving",
        40,
    ),
    (
        "SELECT a, sum(b) AS s FROM t GROUP BY a HAVING greatest(*) > 0",
        "UnresolvedHaving",
        56,
    ),
];

/// `count(*)` counts rows in those clauses too (the same run).
const COUNT_STAR_ANALYZES: &[&str] = &[
    "SELECT a FROM t GROUP BY a HAVING count(*) > 1",
    "SELECT a FROM t GROUP BY a ORDER BY count(*)",
    "SELECT a FROM t QUALIFY count(*) OVER () > 1",
    "SELECT a FROM t QUALIFY count(*) OVER () > 0 AND count(*) OVER (PARTITION BY a) > 0",
];

#[test]
fn stars_outside_expanding_clauses_name_the_operator() {
    let catalog = catalog();
    for (sql, op, at) in OPERATOR_CASES {
        let plan = parse_and_lower(sql, &ParserOptions::default(), SourceId(0))
            .unwrap_or_else(|e| panic!("{sql}: {}", e.error));
        let e = block_on(
            DefaultAnalyzer.analyze(&plan, &context(catalog.clone(), ResolutionConf::default())),
        )
        .err()
        .unwrap_or_else(|| panic!("{sql}: analyzed"));
        assert_eq!(
            e.error.error_class(),
            ErrorClass::InvalidUsageOfStarOrRegex,
            "{sql}: {}",
            e.error
        );
        let text = e.error.to_string();
        assert!(text.contains(&format!("'*' in {op}.")), "{sql}: {text}");
        assert_eq!(e.origin.sql.map(|(_, s)| s.start), Some(*at), "{sql}");
    }
    for sql in COUNT_STAR_ANALYZES {
        let plan = parse_and_lower(sql, &ParserOptions::default(), SourceId(0))
            .unwrap_or_else(|e| panic!("{sql}: {}", e.error));
        if let Err(e) = block_on(
            DefaultAnalyzer.analyze(&plan, &context(catalog.clone(), ResolutionConf::default())),
        ) {
            panic!("{sql}: {}", e.error);
        }
    }
}

/// A DataFrame `filter` over `groupBy().agg()` is a plain `Filter`, which expands a star as a `WHERE` does (Spark
/// 4.2.0, `spark.table("t").groupBy("a").agg(sum("b").alias("s")).filter(..)`); only the parser's `HAVING` keeps
/// it. Built as Connect builds it: the filter carries a plan id and no SQL span.
#[test]
fn a_dataframe_filter_over_an_aggregate_expands_stars() {
    let catalog = catalog();
    for (predicate, want) in [
        ("greatest(*) > 0", Analyzes),
        ("* > 0", Star("expression `greaterthan`")),
        ("abs(*) > 0", Arity("abs", 1, 2)),
    ] {
        let sql = format!("SELECT a, sum(b) AS s FROM t GROUP BY a HAVING {predicate}");
        let plan = parse_and_lower(&sql, &ParserOptions::default(), SourceId(0))
            .unwrap_or_else(|e| panic!("{sql}: {}", e.error));
        let root = plan.root().as_ref().clone();
        assert!(
            matches!(root.node, PlanNode::Filter { .. }),
            "{sql}: {root:?}"
        );
        let plan = Plan::try_new(root.with_origin(Origin::plan(PlanId(1))))
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let got = block_on(
            DefaultAnalyzer.analyze(&plan, &context(catalog.clone(), ResolutionConf::default())),
        );
        match (want, got) {
            (Analyzes, Ok(_)) => {}
            (Star(pretty), Err(e)) => {
                assert_eq!(
                    e.error.error_class(),
                    ErrorClass::InvalidUsageOfStarOrRegex,
                    "{sql}"
                );
                assert!(
                    e.error.to_string().contains(&format!("'*' in {pretty}.")),
                    "{sql}: {}",
                    e.error
                );
            }
            (Arity(..), Err(e)) => {
                assert_eq!(
                    e.error.error_class(),
                    ErrorClass::WrongNumArgsWithoutSuggestion,
                    "{sql}: {}",
                    e.error
                );
            }
            (_, Ok(_)) => panic!("{sql}: analyzed"),
            (Analyzes, Err(e)) => panic!("{sql}: {}", e.error),
        }
    }
}

fn catalog() -> MemoryCatalog {
    let col = |name: &str| TableColumn {
        name: name.to_owned(),
        data_type: krishiv_types::DataType::Long,
        nullable: true,
        char_varchar: None,
    };
    MemoryCatalog::new("spark_catalog").with_table(
        &["default"],
        "t",
        vec![col("a"), col("b")],
        None,
    )
}

#[test]
fn stars_in_operators_fail_as_spark_does() {
    let catalog = catalog();
    for (sql, want) in CASES {
        let plan = parse_and_lower(sql, &ParserOptions::default(), SourceId(0))
            .unwrap_or_else(|e| panic!("{sql}: {}", e.error));
        let got = block_on(
            DefaultAnalyzer.analyze(&plan, &context(catalog.clone(), ResolutionConf::default())),
        );
        match (want, got) {
            (Analyzes, Ok(_)) => {}
            (Star(pretty), Err(e)) => {
                assert_eq!(
                    e.error.error_class(),
                    ErrorClass::InvalidUsageOfStarOrRegex,
                    "{sql}: {}",
                    e.error
                );
                let text = e.error.to_string();
                assert!(text.contains(&format!("'*' in {pretty}.")), "{sql}: {text}");
                // Spark reports an expression's misuse without a query context.
                if pretty.starts_with("expression") {
                    assert_eq!(e.origin, Origin::UNKNOWN, "{sql}");
                }
            }
            (Arity(name, expected, actual), Err(e)) => {
                assert_eq!(
                    e.error.error_class(),
                    ErrorClass::WrongNumArgsWithoutSuggestion,
                    "{sql}: {}",
                    e.error
                );
                let text = e.error.to_string();
                let words = format!(
                    "The `{name}` requires {expected} parameters but the actual number is {actual}."
                );
                assert!(text.contains(&words), "{sql}: {text}");
            }
            (_, Ok(_)) => panic!("{sql}: analyzed"),
            (Analyzes, Err(e)) => panic!("{sql}: {}", e.error),
        }
    }
}

/// `NOT *` before an operand: the column `not` times it, which analyzes (Spark 4.2.0, table `tn(not BIGINT, a BIGINT)`).
const NOT_STAR_COLUMN: &[&str] = &[
    "SELECT NOT * 2 FROM tn",
    "SELECT NOT * 'x' FROM tn",
    "SELECT NOT * ~a FROM tn",
    "SELECT NOT * a + 1 FROM tn",
    "SELECT NOT * CASE WHEN true THEN 1 END FROM tn",
    "SELECT * FROM tn WHERE NOT * a > 1",
];

#[test]
fn not_before_a_star_and_an_operand_is_the_column_not() {
    let col = |name: &str| TableColumn {
        name: name.to_owned(),
        data_type: krishiv_types::DataType::Long,
        nullable: true,
        char_varchar: None,
    };
    let catalog = MemoryCatalog::new("spark_catalog").with_table(
        &["default"],
        "tn",
        vec![col("not"), col("a")],
        None,
    );
    for sql in NOT_STAR_COLUMN {
        let plan = parse_and_lower(sql, &ParserOptions::default(), SourceId(0))
            .unwrap_or_else(|e| panic!("{sql}: {}", e.error));
        if let Err(e) = block_on(
            DefaultAnalyzer.analyze(&plan, &context(catalog.clone(), ResolutionConf::default())),
        ) {
            panic!("{sql}: {}", e.error);
        }
    }
}
