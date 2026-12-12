#!/usr/bin/env python3
# ruff: noqa: E501, RUF001  (the cases are Unicode and one-line SQL on purpose)
# SPDX-License-Identifier: Apache-2.0
"""Generate the sharp-edge golden fixture (launch feedback A3).

Signed zero, NaN, rounding modes, ORDER BY ties and NULL placement, Unicode case and collation, and
decimal overflow. Every expectation comes from a REAL Spark run, never from docs or memory. Each case is a
self-contained query; values are compared as Spark's own `CAST(.. AS STRING)` of each output column, and
names, `simpleString` types and nullability are those of the uncast query. Errors record the condition and
SQLSTATE. A case marked ordered has a total `ORDER BY` and its rows are compared in order; others are
compared as multisets.

Usage (from repo root), against a Spark Connect server:

    SPARK_HOME=<empty dir> uv run --no-project --python 3.12 --with 'pyspark-client==4.2.0' \\
      python tests/scripts/gen_sharp_edge_goldens.py --remote sc://127.0.0.1:15012 \\
      --out tests/fixtures/spark-4.2.0/sharp-edges.json
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

FORMAT_VERSION = 1
GENERATOR = "tests/scripts/gen_sharp_edge_goldens.py"
NO_ANSI = {"spark.sql.ansi.enabled": "false"}

# Doubles and floats with both zeros, two NaNs, the infinities and NULL.
D = (
    "(SELECT i, CAST(s AS DOUBLE) x, CAST(s AS FLOAT) f FROM VALUES (1,'0.0'),(2,'-0.0'),(3,'NaN'),(4,'NaN'),"
    "(5,'Infinity'),(6,'-Infinity'),(7,'1.5'),(8,'-1.5'),(9,CAST(NULL AS STRING)) v(i,s)) d"
)
A, E = D.removesuffix(" d") + " a", D.removesuffix(" d") + " e"
# Strings whose case mapping is not one code point to one, or depends on position.
U = (
    "(SELECT i, s FROM VALUES (1,'straße'),(2,'STRASSE'),(3,'ΟΔΟΣ'),(4,'οδος'),(5,'οδοσ'),(6,'İ'),(7,'i'),"
    "(8,'I'),(9,'ı'),(10,'ǅ'),(11,'ﬁ'),(12,'é'),(13,'é'),(14,'a '),(15,'a'),(16,'A'),(17,'𝔸'),(18,''),"
    "(19,CAST(NULL AS STRING))  v(i,s)) u"
)
M38 = "9" * 38


def one(prefix: str, exprs: list[str], conf: dict[str, str] | None = None) -> list[tuple]:
    """One case per expression."""
    return [(f"{prefix}_{n:02}", f"SELECT {e}", conf or {}, False) for n, e in enumerate(exprs)]


def both(prefix: str, exprs: list[str]) -> list[tuple]:
    """Each expression with ANSI on and off."""
    return one(prefix, exprs) + one(f"{prefix}_legacy", exprs, NO_ANSI)


def query(name: str, sql: str, ordered: bool = False, conf: dict[str, str] | None = None) -> tuple:
    return (name, sql, conf or {}, ordered)


CASES: list[tuple] = [
    # ---- signed zero ----
    *one(
        "zero",
        [
            "-0.0D, 0.0D, -0.0F, -0.0BD, - CAST(0.0 AS DOUBLE)",
            "CAST('-0.0' AS DOUBLE), CAST('-0' AS FLOAT), CAST('-0.0' AS DECIMAL(5,2))",
            "-0.0D = 0.0D, -0.0D < 0.0D, -0.0D <=> 0.0D, -0.0F IN (0.0F)",
            "-0.0D + 0.0D, -0.0D + -0.0D, -0.0D * 1, 0.0D * -1, abs(-0.0D), negative(0.0D), positive(-0.0D)",
            "signum(-0.0D), sqrt(-0.0D), floor(-0.0D), ceil(-0.0D), round(-0.0D, 2), bround(-0.0D, 2)",
            "round(-0.4D), round(-0.001D, 2), rint(-0.4D), ceil(-0.5D), CAST(-0.4D AS INT)",
            "pow(-0.0D, -1), pow(-0.0D, -2), atan2(0.0D, -0.0D), atan2(-0.0D, -0.0D), exp(-0.0D)",
            "greatest(-0.0D, 0.0D), greatest(0.0D, -0.0D), least(-0.0D, 0.0D), least(0.0D, -0.0D)",
            "coalesce(-0.0D, 1.0D), nanvl(-0.0D, 1.0D), nullif(-0.0D, 0.0D), ifnull(-0.0F, 1.0F)",
            "hash(-0.0D), hash(0.0D), hash(-0.0F), xxhash64(-0.0D), xxhash64(0.0D)",
            "hash(array(-0.0D)), hash(struct(-0.0D)), xxhash64(array(0.0D))",
            "array(-0.0D, 0.0D), array_distinct(array(-0.0D, 0.0D)), array_contains(array(-0.0D), 0.0D)",
            "array_union(array(-0.0D), array(0.0D)), array_intersect(array(0.0D), array(-0.0D))",
            "array_except(array(0.0D), array(-0.0D)), array_position(array(1D, -0.0D), 0.0D)",
            "array_max(array(-0.0D, 0.0D)), array_min(array(0.0D, -0.0D)), sort_array(array(0.0D, -0.0D))",
            "struct(-0.0D) = struct(0.0D), array(-0.0D) = array(0.0D), map_keys(map(-0.0D, 1))",
            "to_json(named_struct('a', -0.0D)), format_number(-0.0D, 2), format_string('%.2f', -0.0D)",
        ],
    ),
    query("zero_group", f"SELECT x, count(*) FROM {D} WHERE i IN (1,2) GROUP BY x"),
    query("zero_distinct", f"SELECT DISTINCT x, f FROM {D} WHERE i IN (1,2)"),
    query("zero_count_distinct", f"SELECT count(DISTINCT x), count(DISTINCT f) FROM {D} WHERE i IN (1,2)"),
    query("zero_join", f"SELECT a.i, e.i FROM {A} JOIN {E} ON a.x = e.x WHERE a.i <= 2"),
    query("zero_min_max", f"SELECT min(x), max(x), sum(x), avg(x) FROM {D} WHERE i = 2"),
    query("zero_partition", f"SELECT i, count(*) OVER (PARTITION BY x) FROM {D} WHERE i IN (1,2)"),
    query("zero_collect_set", f"SELECT size(collect_set(x)) FROM {D} WHERE i IN (1,2)"),
    # ---- NaN ----
    *one(
        "nan",
        [
            "double('NaN') = double('NaN'), double('NaN') > double('Infinity'), double('NaN') <=> double('NaN')",
            "double('NaN') < 1, double('NaN') >= double('NaN'), double('NaN') != double('NaN'), float('NaN') IN (float('NaN'))",
            "greatest(double('NaN'), double('Infinity'), 1D), least(double('NaN'), double('Infinity'))",
            "isnan(double('NaN')), isnan(CAST(NULL AS DOUBLE)), nanvl(double('NaN'), 2D), nanvl(1D, double('NaN'))",
            "array_max(array(1D, double('NaN'))), array_min(array(double('NaN'), 1D)), sort_array(array(double('NaN'), 1D, CAST(NULL AS DOUBLE), double('Infinity')))",
            "sort_array(array(double('NaN'), 1D, CAST(NULL AS DOUBLE)), false), array_sort(array(double('NaN'), -double('Infinity')))",
            "array_distinct(array(double('NaN'), double('NaN'))), array_contains(array(double('NaN')), double('NaN'))",
            "struct(double('NaN')) = struct(double('NaN')), array(double('NaN')) > array(double('Infinity'))",
            "signum(double('NaN')), abs(double('NaN')), round(double('NaN'), 2), sqrt(-1D), log(-1D), 0D * double('Infinity')",
            "hash(double('NaN')), hash(float('NaN')), xxhash64(double('NaN')), CAST('nan' AS DOUBLE), CAST('+NaN' AS DOUBLE)",
        ],
    ),
    *both(
        "nan_cast",
        [
            "CAST(double('NaN') AS INT)",
            "CAST(double('NaN') AS BIGINT)",
            "CAST(double('Infinity') AS INT)",
            "CAST(double('NaN') AS DECIMAL(10,2))",
            "CAST(double('-Infinity') AS DECIMAL(10,2))",
            "CAST(double('NaN') AS STRING), CAST(double('NaN') AS BOOLEAN)",
        ],
    ),
    query("nan_order_asc", f"SELECT i, x FROM {D} ORDER BY x, i", True),
    query("nan_order_desc", f"SELECT i, x FROM {D} ORDER BY x DESC, i", True),
    query("nan_order_nulls_last", f"SELECT i, f FROM {D} ORDER BY f ASC NULLS LAST, i DESC", True),
    query("nan_order_nulls_first", f"SELECT i, f FROM {D} ORDER BY f DESC NULLS FIRST, i", True),
    query("nan_rank", f"SELECT i, rank() OVER (ORDER BY x) r, dense_rank() OVER (ORDER BY x DESC) q FROM {D}"),
    query("nan_group", f"SELECT x, count(*) FROM {D} GROUP BY x"),
    query("nan_aggregates", f"SELECT min(x), max(x), min(f), max(f), count(x), count(DISTINCT x) FROM {D}"),
    query("nan_filter", f"SELECT i FROM {D} WHERE x > 1"),
    query("nan_join", f"SELECT a.i, e.i FROM {A} JOIN {E} ON a.x = e.x"),
    query("nan_percentile", f"SELECT percentile(x, 0.5), median(x), mode(x) FROM {D} WHERE i IN (3,4,7)"),
    # ---- rounding modes ----
    *one(
        "round",
        [
            "round(2.5BD), round(3.5BD), round(-2.5BD), bround(2.5BD), bround(3.5BD), bround(-2.5BD)",
            "round(2.5D), round(3.5D), round(-2.5D), bround(2.5D), bround(3.5D), bround(-2.5D), rint(2.5D), rint(-3.5D)",
            "round(1.005D, 2), round(2.675D, 2), bround(2.675D, 2), round(1.005BD, 2), bround(2.665BD, 2)",
            "round(25, -1), round(35, -1), bround(25, -1), bround(35, -1), round(-25, -1)",
            "round(12345.678BD, -2), round(12345.678BD, 0), round(12345.678BD, 10), bround(0.5BD, 0), round(-0.5BD)",
            "ceil(-1.2BD), floor(-1.2BD), ceil(1.25BD, 1), floor(-1.25BD, 1), ceil(3.1415D, 3), floor(-3.1415D, -1)",
            "CAST(2.5BD AS DECIMAL(5,0)), CAST(-2.5BD AS DECIMAL(5,0)), CAST(1.005BD AS DECIMAL(5,2))",
            "CAST(2.7BD AS INT), CAST(-2.7BD AS INT), CAST(2.7D AS BIGINT), CAST(-2.7F AS SMALLINT)",
            "format_number(2.5D, 0), format_number(3.5D, 0), format_number(2.675D, 2), format_number(-1234567.891BD, 1)",
            "format_string('%.0f', 2.5D), format_string('%.2f', 2.675D), CAST(0.1D + 0.2D AS DECIMAL(20,18))",
            "round(CAST(2.5 AS FLOAT)), round(CAST(1.005 AS FLOAT), 2), CAST(CAST(1.1 AS FLOAT) AS DECIMAL(20,10))",
            "10BD / 3, -10BD / 3, 2BD / 3, 1.00BD / 7.000BD, 10 DIV -3, -10 % 3, pmod(-10, 3), pmod(-10, -3)",
        ],
    ),
    query("round_avg", "SELECT avg(a), sum(a) / 3 FROM VALUES (1.00BD), (1.00BD), (2.00BD) v(a)"),
    # ---- decimal overflow ----
    *both(
        "decimal",
        [
            f"{M38}BD + 1BD",
            f"-{M38}BD - 1BD",
            f"{M38}BD * 10BD",
            "CAST(99.995BD AS DECIMAL(4,2))",
            "CAST(100 AS DECIMAL(4,2))",
            "CAST('1e40' AS DECIMAL(38,0))",
            "CAST(1e40D AS DECIMAL(38,18))",
            "round(99.99BD, 1), bround(99.95BD, 1), ceil(99.01BD), round(-99.99BD, -1)",
            f"round({M38}BD, -1)",
            "CAST(12345678901234567890.123456789012345678BD * 2BD AS STRING)",
            "1.0000000000000000000000000000000000001BD * 1.1BD",
            "12345678901234567890123456789BD / 0.0000000001BD",
            "1BD / 0BD",
            "CAST(2147483648BD AS INT)",
            "CAST(-9223372036854775809BD AS BIGINT)",
            "CAST('99999999999999999999999999999999999999.5' AS DECIMAL(38,0))",
            f"try_add({M38}BD, 1BD), try_multiply({M38}BD, 2BD), try_divide(1BD, 0BD), try_cast('100' AS DECIMAL(4,2))",
        ],
    ),
    query("decimal_sum_overflow", f"SELECT sum(a) FROM VALUES ({M38}BD), (1BD) v(a)"),
    query("decimal_sum_overflow_legacy", f"SELECT sum(a) FROM VALUES ({M38}BD), (1BD) v(a)", conf=NO_ANSI),
    query("decimal_sum_returns", f"SELECT sum(a) FROM VALUES ({M38}BD), (1BD), (-5BD) v(a)"),
    query("decimal_avg_large", f"SELECT avg(a) FROM VALUES ({M38}BD), ({M38}BD) v(a)"),
    query("decimal_try_sum", f"SELECT try_sum(a), try_avg(a) FROM VALUES ({M38}BD), (1BD) v(a)"),
    # ---- ORDER BY ties and NULL placement ----
    query(
        "tie_secondary",
        "SELECT a, b FROM VALUES (1,'b'),(1,'a'),(1,CAST(NULL AS STRING)),(0,'z') v(a,b) ORDER BY a, b",
        True,
    ),
    query(
        "tie_mixed",
        "SELECT a, b FROM VALUES (1,'b'),(1,'a'),(CAST(NULL AS INT),'c'),(0,'z') v(a,b) ORDER BY a DESC, b DESC",
        True,
    ),
    query("tie_ordinal", "SELECT a, b FROM VALUES (2,1),(1,2),(1,1) v(a,b) ORDER BY 1, 2 DESC", True),
    query("tie_expression", "SELECT a FROM VALUES (-2),(2),(1),(-1) v(a) ORDER BY abs(a), a", True),
    query(
        "tie_struct",
        "SELECT a, b FROM VALUES (1,'b'),(1,CAST(NULL AS STRING)),(CAST(NULL AS INT),'a') v(a,b) ORDER BY struct(a, b)",
        True,
    ),
    query(
        "tie_array",
        "SELECT s FROM VALUES (array(1,2)),(array(1)),(array(1,CAST(NULL AS INT))),(CAST(array() AS ARRAY<INT>)) v(s) ORDER BY s",
        True,
    ),
    query("tie_limit", "SELECT a, b FROM VALUES (1,3),(1,2),(1,1),(2,0) v(a,b) ORDER BY a, b LIMIT 2", True),
    query(
        "tie_window_peers",
        "SELECT a, sum(a) OVER (ORDER BY a) s, count(*) OVER (ORDER BY a) c FROM VALUES (1),(1),(2) v(a)",
    ),
    query("tie_max_by", "SELECT max_by(b, a), min_by(b, a) FROM VALUES (1,'x'),(2,'y') v(a,b)"),
    query("tie_binary", "SELECT hex(b) FROM VALUES (X'80'),(X'7F'),(X''),(X'7F00') v(b) ORDER BY b", True),
    # ---- Unicode case and collation ----
    query("case_map", f"SELECT i, upper(s), lower(s), initcap(s), length(s), octet_length(s), reverse(s) FROM {U}"),
    query("case_order_binary", f"SELECT i, s FROM {U} ORDER BY s, i", True),
    *[
        query(f"collate_order_{c.lower()}", f"SELECT i, s FROM {U} ORDER BY s COLLATE {c}, i", True)
        for c in ("UTF8_LCASE", "UNICODE", "UNICODE_CI", "UNICODE_CI_AI", "UTF8_BINARY_RTRIM")
    ],
    *[
        query(
            f"collate_group_{c.lower()}",
            f"SELECT min(i), max(i), count(*) FROM {U} GROUP BY s COLLATE {c} HAVING count(*) > 1",
        )
        for c in ("UTF8_LCASE", "UNICODE", "UNICODE_CI", "UNICODE_CI_AI", "UTF8_BINARY_RTRIM")
    ],
    *one(
        "collate",
        [
            f"'{a}' COLLATE {c} = '{b}', startswith('{a}' COLLATE {c}, '{b}'), instr('{a}' COLLATE {c}, '{b}'), replace('{a}' COLLATE {c}, '{b}', '_')"
            for a, b in (("STRASSE", "straße"), ("ΟΔΟΣ", "οδοσ"), ("οδος", "οδοσ"), ("İ", "i"), ("ﬁ", "fi"), ("é", "é"))
            for c in ("UTF8_LCASE", "UNICODE_CI")
        ],
    ),
    *one(
        "unicode",
        [
            "substring('𝔸bc', 1, 2), left('éx', 1), right('a𝔸', 1), lpad('𝔸', 3, 'é'), rpad('ß', 3, '𝔸')",
            "translate('ß𝔸é', 'ß𝔸', 'sA'), ascii('𝔸'), ascii('é'), chr(233), chr(256 + 65), instr('a𝔸b', 'b'), locate('b', 'a𝔸b')",
            "split('a𝔸b', ''), char_length('é'), bit_length('ﬁ'), 'ß' ILIKE 'SS', 'İ' ILIKE 'i', 'ǅ' ILIKE 'ǆ'",
            "soundex('Éclair'), levenshtein('straße', 'strasse'), trim(' a '), trim('　a '), upper('ﬁﬂŉ'), lower('ẞK')",
        ],
    ),
]


def run(spark, sql: str) -> dict:
    df = spark.sql(sql)
    columns = [{"name": f.name, "type": f.dataType.simpleString(), "nullable": f.nullable} for f in df.schema.fields]
    aliases = ", ".join(f"c{i}" for i in range(len(columns)))
    casts = ", ".join(f"CAST(c{i} AS STRING)" for i in range(len(columns)))
    rows = spark.sql(f"SELECT {casts} FROM ({sql}) AS _w({aliases})").collect()
    return {"columns": columns, "rows": [list(r) for r in rows]}


def main() -> None:
    from pyspark.errors import PySparkException
    from pyspark.sql import SparkSession

    p = argparse.ArgumentParser()
    p.add_argument("--remote", required=True)
    p.add_argument("--out", required=True, type=Path)
    args = p.parse_args()
    spark = SparkSession.builder.remote(args.remote).getOrCreate()
    cases = []
    assert len({c[0] for c in CASES}) == len(CASES), "duplicate case id"
    for name, sql, conf, ordered in CASES:
        for k, v in conf.items():
            spark.conf.set(k, v)
        case = {"id": name, "sql": sql, "conf": conf, "ordered": ordered}
        try:
            case["result"] = run(spark, sql)
        except PySparkException as e:
            case["error"] = {"class": e.getCondition(), "sqlstate": e.getSqlState()}
        finally:
            for k in conf:
                spark.conf.unset(k)
        cases.append(case)
    out = {"format_version": FORMAT_VERSION, "generator": GENERATOR, "spark_version": spark.version, "cases": cases}
    args.out.write_text(json.dumps(out, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    errors = sum("error" in c for c in cases)
    print(f"{len(cases)} cases, {errors} errors")


if __name__ == "__main__":
    main()
