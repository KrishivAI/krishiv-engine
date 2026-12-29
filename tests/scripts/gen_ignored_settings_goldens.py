#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate the goldens of Spark settings Krishiv used to accept and ignore (SC-04).

Every expectation comes from a REAL Spark run, never from docs, source or memory. For each setting the probes run with
the setting unset and at each listed value. `set` records what `spark.conf.set` and SQL `SET` do with the value
(accepted, or the error); a probe records the output columns and rows (each value cast to text), the rows of each
written file, or the error condition, SQLSTATE, message parameters and first message line. A setting a Spark version
does not have is stored by Spark without effect, and the fixture shows that. Output is deterministic and contains no
local paths.

Usage (from repo root), once per Spark image; the fixture records the version:

    docker run --rm -v "$PWD/tests/scripts:/gen:ro" --entrypoint /opt/spark/bin/spark-submit apache/spark:4.2.0 \\
      --master 'local[2]' /gen/gen_ignored_settings_goldens.py 2>/dev/null \\
      > tests/fixtures/spark-4.2.0/ignored-settings-goldens.json
"""

from __future__ import annotations

import glob
import json
import logging
import re
import sys
import tempfile

FORMAT_VERSION = 1
GENERATOR = "tests/scripts/gen_ignored_settings_goldens.py"

LONG = "repeat('abcdefghij', 10)"
TEN = "SELECT id, id % 2 AS p FROM range(0, 10, 1, 1)"
NULLS = "SELECT 1 AS a, CAST(NULL AS STRING) AS b, named_struct('x', CAST(NULL AS INT), 'y', 2) AS c"
A = "(SELECT id AS x FROM range(3)) a"
B = "(SELECT id AS y FROM range(3)) b"
MANY = ", ".join(str(i) for i in range(30))
WIDE = "named_struct(" + ", ".join(f"'f{i}', {i}" for i in range(30)) + ")"


def q(sql: str) -> dict:
    """A query: columns and rows."""
    return {"kind": "query", "sql": sql}


def w(sql: str, fmt: str = "parquet", partition_by: str | None = None, **options: str) -> dict:
    """A DataFrame write of `sql`: the rows of each file, or for text formats its lines."""
    return {"kind": "write", "sql": sql, "format": fmt, "partition_by": partition_by, "options": options}


def t(ddl: str | None, statement: str) -> dict:
    """A statement that writes table `sc04`: the rows of each file of the table afterwards."""
    return {"kind": "table", "ddl": ddl, "sql": statement}


# setting (without `spark.sql.`) -> (values, probes)
SETTINGS: dict[str, tuple[list[str], dict[str, dict]]] = {
    "files.maxRecordsPerFile": (
        ["0", "3", "4", "-1", "abc", "1.5", "9223372036854775808"],
        {
            "write": w(TEN),
            "write_option_overrides": w(TEN, maxRecordsPerFile="5"),
            "write_option_zero": w(TEN, maxRecordsPerFile="0"),
            "write_partitioned": w(TEN, partition_by="p"),
            "write_json": w("SELECT id FROM range(0, 10, 1, 1)", fmt="json"),
            "insert": t("CREATE TABLE sc04 (id BIGINT, p BIGINT) USING parquet", f"INSERT INTO sc04 {TEN}"),
            "ctas": t(None, f"CREATE TABLE sc04 USING parquet AS {TEN}"),
            "insert_table_option": t(
                "CREATE TABLE sc04 (id BIGINT, p BIGINT) USING parquet OPTIONS ('maxRecordsPerFile' = '5')",
                f"INSERT INTO sc04 {TEN}",
            ),
        },
    ),
    "jsonGenerator.ignoreNullFields": (
        ["true", "false", "FALSE", "abc"],
        {
            "to_json": q(f"SELECT to_json(struct(*)) AS r FROM ({NULLS})"),
            "to_json_option_true": q(f"SELECT to_json(struct(*), map('ignoreNullFields', 'true')) AS r FROM ({NULLS})"),
            "to_json_option_false": q(
                f"SELECT to_json(struct(*), map('ignoreNullFields', 'false')) AS r FROM ({NULLS})"
            ),
            "to_json_map": q("SELECT to_json(map('a', CAST(NULL AS INT), 'b', 1)) AS r"),
            "to_json_array": q("SELECT to_json(array(named_struct('a', CAST(NULL AS INT)), NULL)) AS r"),
            "write_json": w(NULLS, fmt="json"),
            "write_json_option_true": w(NULLS, fmt="json", ignoreNullFields="true"),
            "write_json_option_false": w(NULLS, fmt="json", ignoreNullFields="false"),
        },
    ),
    "function.eltOutputAsString": (
        ["false", "true", "abc"],
        {
            "elt_binary": q("SELECT elt(2, X'41', X'4243') AS r"),
            "elt_binary_string": q("SELECT elt(1, X'41', 'b') AS r"),
            "elt_string": q("SELECT elt(1, 'a', 'b') AS r"),
            "elt_int": q("SELECT elt(1, 10, 20) AS r"),
        },
    ),
    "operatorPipeSyntaxEnabled": (
        ["true", "false", "abc"],
        {
            "pipe_select": q("VALUES (1), (2) AS t(a) |> SELECT a + 1 AS r"),
            "pipe_where": q("SELECT id FROM range(3) |> WHERE id > 1"),
            "pipe_aggregate": q("FROM range(3) |> AGGREGATE count(*) AS n"),
        },
    ),
    "crossJoin.enabled": (
        ["true", "false", "abc"],
        {
            "explicit_cross": q(f"SELECT x, y FROM {A} CROSS JOIN {B} ORDER BY x, y"),
            "comma": q(f"SELECT x, y FROM {A}, {B} ORDER BY x, y"),
            "join_no_condition": q(f"SELECT x, y FROM {A} JOIN {B} ORDER BY x, y"),
            "join_true": q(f"SELECT x, y FROM {A} JOIN {B} ON true ORDER BY x, y"),
            "non_equi": q(f"SELECT x, y FROM {A} JOIN {B} ON x < y ORDER BY x, y"),
            "one_side_condition": q(f"SELECT x, y FROM {A} JOIN {B} ON x > 1 ORDER BY x, y"),
            "comma_where_equi": q(f"SELECT x, y FROM {A}, {B} WHERE x = y ORDER BY x, y"),
            "comma_where_non_equi": q(f"SELECT x, y FROM {A}, {B} WHERE x < y ORDER BY x, y"),
            "comma_where_literal": q(f"SELECT x, y FROM {A}, {B} WHERE x = 1 AND y = 1 ORDER BY x, y"),
            "left_no_condition": q(f"SELECT x, y FROM {A} LEFT JOIN {B} ON true ORDER BY x, y"),
            "left_non_equi": q(f"SELECT x, y FROM {A} LEFT JOIN {B} ON x < y ORDER BY x, y"),
            "full_true": q(f"SELECT x, y FROM {A} FULL JOIN {B} ON true ORDER BY x, y"),
            "semi_true": q(f"SELECT x FROM {A} LEFT SEMI JOIN {B} ON true ORDER BY x"),
            "exists_uncorrelated": q(f"SELECT x FROM {A} WHERE EXISTS (SELECT 1 FROM {B} WHERE y > 1) ORDER BY x"),
            "scalar_subquery": q(f"SELECT x, (SELECT max(y) FROM {B}) AS m FROM {A} ORDER BY x"),
            "empty_side": q(f"SELECT x, y FROM {A}, (SELECT id AS y FROM range(3) WHERE false) b"),
            "one_row_side": q(f"SELECT x, o FROM {A}, (SELECT 1 AS o) b ORDER BY x"),
            "aggregate_side": q(f"SELECT x, m FROM {A}, (SELECT max(id) AS m FROM range(3)) b ORDER BY x"),
            "natural_no_common": q(f"SELECT x, y FROM {A} NATURAL JOIN {B} ORDER BY x, y"),
            "left_one_side_each": q(f"SELECT x, y FROM {A} LEFT JOIN {B} ON x = 1 AND y = 1 ORDER BY x, y"),
            "right_one_side": q(f"SELECT x, y FROM {A} RIGHT JOIN {B} ON x = 1 ORDER BY x, y"),
            "or_over_both": q(f"SELECT x, y FROM {A}, {B} WHERE x = 1 OR y = 1 ORDER BY x, y"),
            "sum_over_both": q(f"SELECT x, y FROM {A}, {B} WHERE x + y = 2 ORDER BY x, y"),
            "equi_and_literal": q(f"SELECT x, y FROM {A} JOIN {B} ON x = y WHERE x = 1"),
            "three_tables": q(
                f"SELECT x, y, z FROM {A}, {B}, (SELECT id AS z FROM range(3)) c WHERE x = z AND y = z ORDER BY x"
            ),
            "where_false": q(f"SELECT x, y FROM {A}, {B} WHERE false"),
            "left_on_false": q(f"SELECT x, y FROM {A} LEFT JOIN {B} ON false ORDER BY x"),
            "limit_zero": q(f"SELECT x, y FROM {A}, {B} LIMIT 0"),
            "count_star": q(f"SELECT count(*) AS n FROM {A}, {B}"),
            "in_subquery_plan": q(f"SELECT 1 AS r WHERE 9 = (SELECT count(*) FROM {A}, {B})"),
            "anti_true": q(f"SELECT x FROM {A} LEFT ANTI JOIN {B} ON true"),
            "not_in": q(f"SELECT x FROM {A} WHERE x NOT IN (SELECT y FROM {B} WHERE y > 1) ORDER BY x"),
            "values_side": q(f"SELECT x, v FROM {A}, (VALUES (1), (2)) t(v) ORDER BY x, v"),
            "generator_side": q(f"SELECT x, e FROM {A}, explode(array(1, 2)) t(e) ORDER BY x, e"),
            "lateral_literal": q(f"SELECT x, o FROM {A}, LATERAL (SELECT 1 AS o) ORDER BY x"),
            "lateral_uncorrelated": q(f"SELECT x, y FROM {A}, LATERAL (SELECT y FROM {B}) ORDER BY x, y"),
            "lateral_correlated": q(f"SELECT x, y FROM {A}, LATERAL (SELECT y FROM {B} WHERE y = x) ORDER BY x, y"),
        },
    ),
    "allowNamedFunctionArguments": (
        ["true", "false", "abc"],
        {
            "mask": q("SELECT mask('AbC1', lowerChar => 'q') AS r"),
            "mask_positional": q("SELECT mask('AbC1', 'Q', 'q') AS r"),
            "explode": q("SELECT * FROM explode(collection => array(1, 2))"),
            "unsupported_function": q("SELECT upper(str => 'a') AS r"),
            "range": q("SELECT id FROM range(end => 3)"),
            "nested_outer_first": q("SELECT upper(str => lower(b => 'x')) AS r"),
            "nested_first_argument": q("SELECT mask(lower(b => 'x'), lowerChar => 'q') AS r"),
        },
    ),
    "chunkBase64String.enabled": (
        ["true", "false", "abc"],
        {
            "short": q("SELECT base64('abc') AS r"),
            "chars_76": q("SELECT base64(repeat('a', 57)) AS r"),
            "chars_80": q("SELECT base64(repeat('a', 58)) AS r"),
            "long": q(f"SELECT base64({LONG}) AS r"),
            "to_char": q(f"SELECT to_char(CAST({LONG} AS BINARY), 'base64') AS r"),
            "round_trip": q(f"SELECT CAST(unbase64(base64({LONG})) AS STRING) AS r"),
        },
    ),
    "legacy.chunkBase64String.enabled": (
        ["true", "false"],
        {"long": q(f"SELECT base64({LONG}) AS r")},
    ),
    "storeAssignmentPolicy": (
        ["ANSI", "LEGACY", "STRICT", "strict", "abc"],
        {
            "bigint_to_int": t("CREATE TABLE sc04 (i INT) USING parquet", "INSERT INTO sc04 SELECT 1L"),
            "int_to_bigint": t("CREATE TABLE sc04 (i BIGINT) USING parquet", "INSERT INTO sc04 SELECT 1"),
            "string_to_int": t("CREATE TABLE sc04 (i INT) USING parquet", "INSERT INTO sc04 SELECT '1'"),
        },
    ),
    "debug.maxToStringFields": (
        ["25", "3", "-1", "abc"],
        {"error_text": q(f"SELECT {WIDE} + 1 AS r"), "explain_in": q(f"EXPLAIN SELECT id IN ({MANY}) FROM range(1)")},
    ),
    "defaultCatalog": (
        ["spark_catalog", "nope", "", "a.b"],
        {"current": q("SELECT current_catalog() AS r"), "one": q("SELECT 1 AS r")},
    ),
    "error.messageFormat": (
        ["PRETTY", "MINIMAL", "STANDARD", "minimal", "abc"],
        {"error": q("SELECT nope AS r")},
    ),
}


def tidy(text: str) -> str:
    """Drop what changes between runs: expression ids and temporary paths."""
    text = re.sub(r"#\d+L?", "#n", text)
    text = re.sub(r"plan_id=\d+", "plan_id=n", text)
    return re.sub(r"file:/\S+", "file:<path>", text)


def record_error(e) -> dict:
    cond = getattr(e, "getCondition", None) or getattr(e, "getErrorClass", None)
    params = e.getMessageParameters() if hasattr(e, "getMessageParameters") else {}
    message = getattr(e, "desc", None) or str(e)
    java = getattr(e, "java_exception", None)
    if java is not None:
        # Py4J's own text names a call number, which changes between runs.
        while java.getCause() is not None:
            java = java.getCause()
        message = java.toString()
    return {
        "ok": False,
        "error_class": cond() if cond else None,
        "sql_state": e.getSqlState() if hasattr(e, "getSqlState") else None,
        "message_parameters": {k: tidy(v) for k, v in sorted((params or {}).items())},
        "message": tidy(next((line for line in message.split("\n") if line.strip()), "")),
    }


def attempt(errors, action) -> dict:
    try:
        return {"ok": True, **action()}
    except errors as e:
        return record_error(e)


def run_probe(spark, probe: dict) -> dict:
    kind = probe["kind"]
    if kind == "query":
        df = spark.sql(probe["sql"])
        fields = [[f.name, f.dataType.simpleString()] for f in df.schema.fields]
        rows = [
            [None if v is None else bytes(v).hex() if isinstance(v, (bytes, bytearray)) else tidy(str(v)) for v in r]
            for r in df.collect()
        ]
        return {"columns": fields, "rows": rows}
    if kind == "write":
        out = tempfile.mkdtemp() + "/out"
        writer = spark.sql(probe["sql"]).write.format(probe["format"]).options(**probe["options"])
        if probe["partition_by"]:
            writer = writer.partitionBy(probe["partition_by"])
        writer.save(out)
        files = sorted(glob.glob(f"{out}/**/part-*", recursive=True))
        if probe["format"] == "json":
            texts = []
            for f in files:
                with open(f, encoding="utf-8") as handle:
                    texts.append(handle.read().splitlines())
            return {"files": sorted(texts)}
        return {"files": sorted(spark.read.parquet(f).count() for f in files)}
    spark.sql("DROP TABLE IF EXISTS sc04")
    try:
        if probe["ddl"]:
            spark.sql(probe["ddl"])
        spark.sql(probe["sql"])
        counts = spark.sql("SELECT count(*) FROM sc04 GROUP BY input_file_name()").collect()
        return {"files": sorted(r[0] for r in counts)}
    finally:
        spark.sql("DROP TABLE IF EXISTS sc04")


def main() -> None:
    from pyspark.errors import PySparkException
    from pyspark.sql import SparkSession

    # PySpark 4 logs every error as JSON on standard output, where the fixture goes.
    logging.disable(logging.CRITICAL)
    base = SparkSession.builder.config("spark.sql.warehouse.dir", tempfile.mkdtemp()).getOrCreate()
    base.sparkContext.setLogLevel("OFF")
    # A plain Java exception reaches PySpark as Py4JJavaError, not as a PySparkException.
    from py4j.protocol import Py4JJavaError  # ty: ignore[unresolved-import]  # comes with pyspark

    errors = (PySparkException, Py4JJavaError)
    settings = []
    for name, (values, probes) in SETTINGS.items():
        key = f"spark.sql.{name}"
        runs = []
        for value in [None, *values]:
            # A new session per value: `defaultCatalog` is read once, when the session's catalogs are first used.
            spark = base.newSession()
            run: dict = {"value": value}
            if value is not None:
                run["conf_set"] = attempt(errors, lambda s=spark, k=key, v=value: s.conf.set(k, v) or {})
                other = base.newSession()
                run["sql_set"] = attempt(errors, lambda s=other, k=key, v=value: s.sql(f"SET {k}={v}").collect() and {})
            if value is None or run["conf_set"]["ok"]:
                run["results"] = {
                    p: attempt(errors, lambda s=spark, b=body: run_probe(s, b)) for p, body in probes.items()
                }
            runs.append(run)
        settings.append({"key": key, "probes": probes, "runs": runs})
    json.dump(
        {"format_version": FORMAT_VERSION, "spark_version": base.version, "generator": GENERATOR, "settings": settings},
        sys.stdout,
        indent=1,
        ensure_ascii=False,
    )
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
