#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Writes tests/fixtures/spark-4.3.0/asof-types.json: Spark 4.3.0's answers for as-of joins whose two
values have different types, in both forms: the DataFrame/Connect form (`_joinAsOf`, the logical
`AsOfJoin` Spark Connect's relation 39 builds) and the SQL form (`ASOF JOIN ... MATCH_CONDITION`).

What it pins (design `P3-4.3C-asof-join.md`, follow-ups (b) and (c), unit 2):
- the error order of the Connect form: a comparison that does not resolve (INT vs STRUCT or ARRAY)
  is reported on the comparison, never on the distance `(v - w)`;
- DATE vs STRING and INT vs STRING in both ANSI modes: which direction resolves, which raises, and
  that the Connect form casts every right row (a malformed string no scan reaches still raises
  under ANSI), where the SQL form evaluates only the pairs its scan reaches.

The sources are parquet files, not VALUES or `createDataFrame`: a local relation folds the casts at
optimisation and raises before execution, which is not what a table does.

Run from the repository root with a Spark 4.3.0 distribution (the `apache/spark:4.3.0` image works
the same way, mounting the repository read-only and an output directory):

    SPARK_HOME=.../spark-4.3.0-bin-hadoop3 "$SPARK_HOME/bin/spark-submit" --master 'local[1]' \\
        tests/scripts/gen_asof_type_goldens.py tests/fixtures/spark-4.3.0/asof-types.json
"""

import json
import re
import sys
import tempfile

from pyspark.sql import SparkSession

# name -> (SQL producing one column `v` (left) or `w` (right))
TABLES = {
    "l_int": "SELECT 5 AS v",
    "l_date": "SELECT DATE'2024-01-04' AS v",
    "l_str_date": "SELECT '2024-01-04' AS v",
    "r_struct": "SELECT * FROM VALUES (named_struct('a', 1)), (named_struct('a', 7)) r(w)",
    "r_array": "SELECT * FROM VALUES (array(1)), (array(7)) r(w)",
    "r_str_date": "SELECT * FROM VALUES ('2024-01-01'), ('2024-01-03'), ('2024-01-05') r(w)",
    "r_str_date_bad": "SELECT * FROM VALUES ('2024-01-01'), ('2024-01-03'), ('2024-01-05'), ('x') r(w)",
    "r_date": "SELECT * FROM VALUES (DATE'2024-01-01'), (DATE'2024-01-03'), (DATE'2024-01-05') r(w)",
    "r_str_int": "SELECT * FROM VALUES ('1'), ('7'), ('abc') r(w)",
}

# (left table, right table)
PAIRS = [
    ("l_int", "r_struct"),
    ("l_int", "r_array"),
    ("l_date", "r_str_date"),
    ("l_date", "r_str_date_bad"),
    ("l_str_date", "r_date"),
    ("l_int", "r_str_int"),
]

SQL_OPS = {"backward": ">=", "forward": "<="}


def cell(v):
    return "NULL" if v is None else str(v)


def failure(e):
    """Spark's error condition (with its subclass) and, for a DATATYPE_MISMATCH, the expression it
    names. AQE wraps a failed stage's error in `STAGE_MATERIALIZATION_MULTIPLE_FAILURES`, whose
    causes are the query's own error."""
    text = str(e)
    found = [c for c in re.findall(r"\[([A-Z_]+(?:\.[A-Z_]+)?)\]", text) if not c.startswith("STAGE_MATERIALIZATION")]
    if not found:
        raise e
    named = re.search(r'Cannot resolve "([^"]+)"', text)
    return {"error": found[0], "expression": named.group(1) if named else None}


def main(out):
    spark = (
        SparkSession.builder.config("spark.sql.catalogImplementation", "in-memory")
        .config("spark.sql.join.asofJoin.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("OFF")
    tmp = tempfile.mkdtemp()
    tables = {}
    for name, q in TABLES.items():
        spark.sql(q).write.parquet(f"{tmp}/{name}")
        tables[name] = sorted(cell(r[0]) for r in spark.read.parquet(f"{tmp}/{name}").collect())
        spark.read.parquet(f"{tmp}/{name}").createOrReplaceTempView(name)

    cases = []

    def query(form, direction, left, right):
        if form == "connect":
            lt, rt = spark.table(left), spark.table(right)
            return lt._joinAsOf(rt, leftAsOfColumn="v", rightAsOfColumn="w", how="left", direction=direction)
        op = SQL_OPS[direction]
        return spark.sql(f"SELECT * FROM {left} t LEFT ASOF JOIN {right} q MATCH_CONDITION (t.v {op} q.w)")

    def record(form, ansi, direction, left, right):
        case = {"form": form, "ansi": ansi, "direction": direction, "left": left, "right": right}
        try:
            # Analysis errors raise while the query is built, run errors at collect.
            case["rows"] = sorted("|".join(cell(v) for v in r) for r in query(form, direction, left, right).collect())
            case["error"] = None
            case["expression"] = None
        except Exception as e:  # Spark's error is the answer
            case["rows"] = None
            case.update(failure(e))
        cases.append(case)

    for ansi in (True, False):
        spark.conf.set("spark.sql.ansi.enabled", "true" if ansi else "false")
        for left, right in PAIRS:
            for direction in ("backward", "forward", "nearest"):
                record("connect", ansi, direction, left, right)
            for direction in SQL_OPS:
                record("sql", ansi, direction, left, right)

    doc = {
        "spark": spark.version,
        "generator": "tests/scripts/gen_asof_type_goldens.py",
        "tables": {name: {"sql": TABLES[name], "rows": tables[name]} for name in TABLES},
        "cases": cases,
    }
    with open(out, "w", encoding="utf-8") as f:
        json.dump(doc, f, indent=1)
        f.write("\n")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1])
