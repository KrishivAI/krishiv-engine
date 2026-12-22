// SPDX-License-Identifier: Apache-2.0
//! `check_cartesian_products` against what Spark 4.2.0 runs and refuses with `spark.sql.crossJoin.enabled=false`
//! (one `spark-submit` run over the same queries with four one-column tables).

use krishiv_optimizer::check_cartesian_products;

use crate::support;

/// `a(x)`, `b(y)`, `c(z)` and `d(w)` as relations of the TPC-H-like test catalog's integer columns.
const TABLES: &str = "WITH a AS (SELECT a AS x FROM t), b AS (SELECT a AS y FROM t), \
                      c AS (SELECT a AS z FROM u), d AS (SELECT a AS w FROM u) ";

const RUN: [&str; 58] = [
    "SELECT * FROM a, b, c WHERE x = y AND y = z",
    "SELECT * FROM a, b, c WHERE x = z AND y = z",
    "SELECT * FROM a, b, c WHERE x + y = z AND x = z",
    "SELECT * FROM a, b, c, d WHERE x = w AND y = w AND z = w",
    "SELECT * FROM a CROSS JOIN b",
    "SELECT * FROM a CROSS JOIN b, c WHERE x = z AND y = z",
    "SELECT * FROM a CROSS JOIN b, c WHERE x = z",
    "SELECT * FROM a, b CROSS JOIN c WHERE x = z AND y = z",
    "SELECT * FROM a JOIN b ON true JOIN c ON x = z AND y = z",
    "SELECT * FROM a JOIN (b JOIN c) ON x = y AND x = z",
    "SELECT * FROM a JOIN (SELECT * FROM b, c) q ON x = y AND x = z",
    "SELECT * FROM (SELECT * FROM a, b) q, c WHERE x = z AND y = z",
    "SELECT * FROM (SELECT x + 1 AS x, y FROM a, b) q, c WHERE x = z AND y = z",
    "SELECT * FROM a LEFT JOIN b ON x = y, c WHERE x = z",
    "SELECT * FROM a, b LEFT JOIN c ON y = z WHERE x = z",
    "SELECT * FROM a, b, c WHERE x < z AND y < z",
    "SELECT * FROM a, b, c WHERE x = z AND z = y",
    "SELECT * FROM a, b WHERE (x = 1 AND y = 1) OR (x = 2 AND y = 2)",
    "SELECT * FROM a, b, c WHERE (x = z AND y = z) OR (x = z AND y = 1)",
    "SELECT * FROM (SELECT * FROM a WHERE false) q LEFT JOIN b ON true",
    "SELECT * FROM a LEFT JOIN (SELECT * FROM b WHERE false) q ON true",
    "SELECT * FROM a FULL JOIN (SELECT * FROM b WHERE false) q ON true",
    "SELECT * FROM a, (SELECT * FROM b LIMIT 0) q",
    "SELECT * FROM a LEFT JOIN b ON false",
    "SELECT * FROM a RIGHT JOIN b ON false",
    "SELECT * FROM a FULL JOIN b ON false",
    "SELECT * FROM a JOIN b ON false",
    "SELECT * FROM a, b WHERE 1 = 2",
    "SELECT x, count(*) FROM a, b WHERE false GROUP BY x",
    "SELECT * FROM a, b WHERE false UNION ALL SELECT * FROM a, b WHERE x = y",
    "SELECT * FROM a FULL JOIN b ON x = y",
    "SELECT * FROM a RIGHT JOIN b ON x = y",
    "SELECT * FROM a LEFT SEMI JOIN b ON true",
    "SELECT * FROM a WHERE x IN (SELECT y FROM b, c WHERE y = z)",
    "SELECT * FROM a, b WHERE x = 1 AND x = 2",
    "SELECT * FROM a, b WHERE x = 1 AND x > 2",
    "SELECT * FROM a, b WHERE x > 2 AND x = 1",
    "SELECT * FROM a, b WHERE x = 1 AND x + 1 = 3",
    "SELECT * FROM a, b WHERE x = 1 AND x = y",
    "SELECT * FROM a, b WHERE x = 1 AND x = y AND y = 2",
    "SELECT * FROM a, b WHERE x = 1 AND (x = 2 OR x = 3)",
    "SELECT * FROM a, b WHERE x = 1 AND (x = 2 OR y = 3)",
    "SELECT * FROM a, b WHERE x = 1L AND x = 2",
    "SELECT * FROM a, b WHERE x <=> 1 AND x = 2",
    "SELECT * FROM a, b WHERE x <=> 1 AND x <=> 2",
    "SELECT * FROM a, b WHERE x = 1 AND NOT (x = 1)",
    "SELECT * FROM a, b WHERE x = 1 AND x <> 1",
    "SELECT * FROM a, b WHERE x > 2 AND NOT (x > 2)",
    "SELECT * FROM a, b WHERE x > 2 AND x <= 2",
    "SELECT * FROM a, b WHERE x + 1 = 2 AND NOT (x + 1 = 2)",
    "SELECT * FROM a, b WHERE x + 1 = 2 AND x + 1 <> 2",
    "SELECT * FROM a, b WHERE x IN (1, 2) AND NOT (x IN (1, 2))",
    "SELECT * FROM a, b WHERE x IN (1, 2) AND x NOT IN (1, 2)",
    "SELECT * FROM a, b WHERE x = 1 AND (x = 1 OR y = 2)",
    "SELECT * FROM a, b WHERE x = 2 AND (NOT (x = 2) OR x = 3)",
    "SELECT * FROM a, b WHERE x IN (1) AND x IN (2)",
    "SELECT * FROM a LEFT JOIN b ON y = 1 AND y = 2",
    "SELECT * FROM a LEFT JOIN b ON y = 1 AND y > 2",
];

const REFUSED: [(&str, &str); 25] = [
    ("SELECT * FROM a, b", "INNER"),
    ("SELECT * FROM a JOIN b ON x = 1", "INNER"),
    ("SELECT * FROM a, b, c WHERE x + y = z", "INNER"),
    ("SELECT * FROM a, b, c, d WHERE x = y AND z = w", "INNER"),
    ("SELECT * FROM a CROSS JOIN b, c", "INNER"),
    (
        "SELECT * FROM a JOIN b ON true CROSS JOIN c WHERE x = z",
        "INNER",
    ),
    (
        "SELECT * FROM (SELECT * FROM a, b) q LEFT JOIN c ON x = z AND y = z",
        "INNER",
    ),
    ("SELECT * FROM a, b WHERE x = 1 AND y = 1", "INNER"),
    ("SELECT * FROM a, (SELECT 1 AS o) q", "INNER"),
    ("SELECT * FROM a LEFT JOIN b", "LEFT OUTER"),
    (
        "SELECT * FROM a LEFT JOIN b ON x = 1 AND y = 1",
        "LEFT OUTER",
    ),
    ("SELECT * FROM a RIGHT JOIN b ON x = 1", "RIGHT OUTER"),
    ("SELECT * FROM a FULL JOIN b ON true", "FULL OUTER"),
    ("SELECT count(*) FROM a, b", "INNER"),
    ("SELECT * FROM a WHERE x IN (SELECT y FROM b, c)", "INNER"),
    ("SELECT x, (SELECT count(*) FROM b, c) FROM a", "INNER"),
    ("SELECT * FROM a, b WHERE x > 2 AND x < 1", "INNER"),
    ("SELECT * FROM a, b WHERE x = 1 AND x IN (2, 3)", "INNER"),
    ("SELECT * FROM a, b WHERE x = 1 AND x IS NULL", "INNER"),
    (
        "SELECT * FROM a, b WHERE x IS NULL AND x IS NOT NULL",
        "INNER",
    ),
    ("SELECT * FROM a, b WHERE x + 1 = 2 AND x + 1 = 3", "INNER"),
    ("SELECT * FROM a, b WHERE x = 1 AND x = 1", "INNER"),
    (
        "SELECT * FROM a, b WHERE x IS NULL AND NOT (x IS NULL)",
        "INNER",
    ),
    (
        "SELECT * FROM a, b WHERE (x = 1 OR x = 2) AND NOT (x = 1 OR x = 2)",
        "INNER",
    ),
    (
        "SELECT * FROM a, b WHERE x > 2 AND (NOT (x > 2) OR x > 5)",
        "INNER",
    ),
];

#[test]
fn products_are_refused_as_in_spark() {
    let ctx = support::ctx();
    let mut wrong = Vec::new();
    for sql in RUN {
        if let Err(e) = check_cartesian_products(&support::resolve(&format!("{TABLES}{sql}"), &ctx))
        {
            wrong.push(format!("{sql}: refused: {e}"));
        }
    }
    for (sql, join_type) in REFUSED {
        match check_cartesian_products(&support::resolve(&format!("{TABLES}{sql}"), &ctx)) {
            Err(e) if e.error_class().name() == "_LEGACY_ERROR_TEMP_1211" => {
                assert!(e.to_string().contains(join_type), "{sql}: {e}");
            }
            other => wrong.push(format!("{sql}: {other:?}")),
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
