#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Writes tests/fixtures/spark-4.3.0/asof-composite.json: Spark 4.3.0's answers for SQL as-of joins
(`ASOF JOIN ... MATCH_CONDITION`) whose values are tuples, arrays or structs, and for the scalar
distances whose order is not the values' order.

What it pins (design `P3-4.3C-asof-join.md`, follow-ups (b) and (c), units 1 and 2): Spark's
forward scan picks by `buildOrderExpression`'s distance (a struct of leaf distances, a `zip_with`
over arrays; per leaf `L - R` / `R - L` where the left type subtracts, else the signed comparison
`IF(L = R, 0, IF(L > R, g, l))`), a NULL distance is skipped, the first distance not less than the
best ends the scan, and only the pairs the scan reaches are evaluated (a leaf overflow past the stop
does not raise). Backward evaluates no distance.

The sources are parquet files, not VALUES: a local relation folds expressions at optimisation,
which a table does not. Each case's `query` is stored as run, over views named as `tables`.

Run from the repository root with a Spark 4.3.0 distribution (the `apache/spark:4.3.0` image works
the same way, mounting the repository read-only and an output directory):

    SPARK_HOME=.../spark-4.3.0-bin-hadoop3 "$SPARK_HOME/bin/spark-submit" --master 'local[1]' \\
        tests/scripts/gen_asof_composite_goldens.py tests/fixtures/spark-4.3.0/asof-composite.json
"""

import json
import re
import sys
import tempfile

from pyspark.sql import SparkSession

INF = "CAST('Infinity' AS DOUBLE)"
NEG_INF = "CAST('-Infinity' AS DOUBLE)"

# (name, ANSI, left SQL, right SQL, match condition, what it shows)
CASES = [
    (
        "A",
        True,
        "SELECT CAST(NULL AS INT) a, 0 b",
        "SELECT * FROM VALUES (1, 9), (2, 1) r(a, b)",
        "(t.a, t.b) <= (q.a, q.b)",
        "forward tuple, NULL leaf on the left: the distance picks (2, 1)",
    ),
    (
        "A2",
        True,
        "SELECT 0 a, 0 b",
        "SELECT * FROM VALUES (1, 9), (2, 1) r(a, b)",
        "(t.a, t.b) <= (q.a, q.b)",
        "forward tuple without NULLs: the nearest value",
    ),
    (
        "B",
        True,
        "SELECT 0 a, -2147483647 b",
        "SELECT * FROM VALUES (0, 2147483647), (1, 0) r(a, b)",
        "(t.a, t.b) <= (q.a, q.b)",
        "forward tuple, a leaf distance overflows",
    ),
    (
        "B_noansi",
        False,
        "SELECT 0 a, -2147483647 b",
        "SELECT * FROM VALUES (0, 2147483647), (1, 0) r(a, b)",
        "(t.a, t.b) <= (q.a, q.b)",
        "forward tuple without ANSI: the leaf wraps (Java int arithmetic)",
    ),
    (
        "C",
        True,
        "SELECT array(0, -2147483647) v",
        "SELECT * FROM VALUES (array(0, 2147483647)), (array(1, 0)) r(w)",
        "t.v <= q.w",
        "forward array, an element distance overflows",
    ),
    (
        "D",
        True,
        "SELECT array(CAST(NULL AS INT), 0) v",
        "SELECT * FROM VALUES (array(1, 9)), (array(2, 1)) r(w)",
        "t.v <= q.w",
        "forward array, NULL element on the left",
    ),
    (
        "E",
        True,
        "SELECT named_struct('x', CAST(NULL AS INT), 'y', 0) v",
        "SELECT * FROM VALUES (named_struct('x', 1, 'y', 9)), (named_struct('x', 2, 'y', 1)) r(w)",
        "t.v <= q.w",
        "forward struct column, NULL field on the left",
    ),
    (
        "F",
        True,
        "SELECT array(1, 2, 3, 4) v",
        "SELECT * FROM VALUES (array(1, 2, 4)), (array(1, 2, 4, 0)) r(w)",
        "t.v <= q.w",
        "forward arrays of different lengths",
    ),
    (
        "G",
        True,
        "SELECT 'a' s, -2147483647 b",
        "SELECT * FROM VALUES ('a', 2147483647), ('b', 0) r(s, b)",
        "(t.s, t.b) <= (q.s, q.b)",
        "forward tuple, a STRING leaf then an INT leaf that overflows",
    ),
    (
        "H",
        True,
        "SELECT 0 a, 2147483647 b",
        "SELECT * FROM VALUES (0, -2147483647), (-1, 0) r(a, b)",
        "(t.a, t.b) >= (q.a, q.b)",
        "backward tuple: no distance is evaluated, so nothing overflows",
    ),
    (
        "I",
        True,
        "SELECT 'b' v",
        "SELECT * FROM VALUES ('c'), ('cd') r(w)",
        "t.v <= q.w",
        "forward STRING scalar: the signed comparison ties, the first row wins",
    ),
    (
        "stop_before_overflow",
        True,
        "SELECT 0 a, 1 b",
        "SELECT * FROM VALUES (1, 5), (2, 9), (3, -2147483648) r(a, b)",
        "(t.a, t.b) <= (q.a, q.b)",
        "forward tuple: the overflowing pair is past the stop",
    ),
    (
        "nan_leaf",
        True,
        f"SELECT array({NEG_INF}) v",
        f"SELECT * FROM VALUES (array({NEG_INF})), (array(0.0D)) r(w)",
        "t.v <= q.w",
        "forward DOUBLE array: -inf - -inf is NaN, which ranks above inf",
    ),
    (
        "inf_leaf",
        True,
        f"SELECT array(0.0D, {NEG_INF}) v",
        f"SELECT * FROM VALUES (array(0.0D, {NEG_INF})), (array(0.0D, {INF})) r(w)",
        "t.v <= q.w",
        "forward DOUBLE array: NaN and inf leaves",
    ),
    (
        "negative_zero_leaf",
        True,
        "SELECT array(0.0D, 1.0D) v",
        "SELECT * FROM VALUES (array(-0.0D, 2.0D)), (array(0.0D, 1.5D)) r(w)",
        "t.v <= q.w",
        "forward DOUBLE array: -0.0 - 0.0 against 0.0 - 0.0",
    ),
    (
        "string_leaf_null",
        True,
        "SELECT CAST(NULL AS STRING) s, 0 b",
        "SELECT * FROM VALUES ('a', 9), ('b', 1) r(s, b)",
        "(t.s, t.b) <= (q.s, q.b)",
        "forward tuple, NULL STRING leaf: the signed comparison gives l, not NULL",
    ),
    (
        "string_array_lengths",
        True,
        "SELECT array('a', 'b') v",
        "SELECT * FROM VALUES (array('a', 'b', 'c')), (array('a', 'c')) r(w)",
        "t.v <= q.w",
        "forward STRING arrays of different lengths: padding compares as l",
    ),
    (
        "backward_tuple_null_leaf",
        True,
        "SELECT 5 a, CAST(NULL AS INT) b",
        "SELECT * FROM VALUES (4, 9), (5, 1), (5, CAST(NULL AS INT)), (6, 0) r(a, b)",
        "(t.a, t.b) >= (q.a, q.b)",
        "backward tuple with NULL leaves",
    ),
    (
        "backward_array_null_element",
        True,
        "SELECT array(2, CAST(NULL AS INT)) v",
        "SELECT * FROM VALUES (array(1, 5)), (array(2, CAST(NULL AS INT))), (array(2, 0)), (array(3)) r(w)",
        "t.v >= q.w",
        "backward array with NULL elements",
    ),
    (
        "backward_struct_null_field",
        True,
        "SELECT named_struct('x', 2, 'y', CAST(NULL AS INT)) v",
        "SELECT * FROM VALUES (named_struct('x', 1, 'y', 5)), (named_struct('x', 2, 'y', CAST(NULL AS INT))), "
        "(named_struct('x', 2, 'y', 0)) r(w)",
        "t.v >= q.w",
        "backward struct column with NULL fields",
    ),
    (
        "keyed_forward_tuple",
        True,
        "SELECT * FROM VALUES (1, CAST(NULL AS INT), 0), (2, 0, 0) l(k, a, b)",
        "SELECT * FROM VALUES (1, 1, 9), (1, 2, 1), (2, 1, 9), (2, 2, 1) r(k, a, b)",
        "(t.a, t.b) <= (q.a, q.b) ON t.k = q.k",
        "forward tuple per key",
    ),
]


def cell(v):
    return "NULL" if v is None else str(v)


def condition(e):
    """Spark's error condition. AQE wraps a failed stage's error in
    `STAGE_MATERIALIZATION_MULTIPLE_FAILURES`, whose causes are the query's own error."""
    found = [c for c in re.findall(r"\[([A-Z_]+(?:\.[A-Z_]+)?)\]", str(e)) if not c.startswith("STAGE_MATERIALIZATION")]
    if not found:
        raise e
    return found[0]


def main(out):
    spark = (
        SparkSession.builder.config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.join.asofJoin.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("OFF")
    tmp = tempfile.mkdtemp()
    tables = {}
    cases = []
    for name, ansi, left, right, match, note in CASES:
        spark.conf.set("spark.sql.ansi.enabled", "true" if ansi else "false")
        views = {}
        for side, q in (("t", left), ("q", right)):
            view = f"{side}_{name.lower()}"
            spark.sql(q).write.parquet(f"{tmp}/{view}")
            spark.read.parquet(f"{tmp}/{view}").createOrReplaceTempView(view)
            tables[view] = q
            views[side] = view
        shown = [f"CAST(t.{c} AS STRING)" for c in spark.table(views["t"]).columns]
        shown += [f"CAST(q.{c} AS STRING)" for c in spark.table(views["q"]).columns]
        cond, _, on = match.partition(" ON ")
        query = f"SELECT {', '.join(shown)} FROM {views['t']} t ASOF JOIN {views['q']} q MATCH_CONDITION ({cond})" + (
            f" ON {on}" if on else ""
        )
        case = {"name": name, "ansi": ansi, "note": note, "query": query}
        try:
            case["rows"] = sorted("|".join(cell(v) for v in r) for r in spark.sql(query).collect())
            case["error"] = None
        except Exception as e:  # Spark's error is the answer
            case["rows"] = None
            case["error"] = condition(e)
        cases.append(case)

    doc = {
        "spark": spark.version,
        "generator": "tests/scripts/gen_asof_composite_goldens.py",
        "session": {"spark.sql.session.timeZone": "UTC"},
        "tables": tables,
        "cases": cases,
    }
    with open(out, "w", encoding="utf-8") as f:
        json.dump(doc, f, indent=1)
        f.write("\n")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1])
