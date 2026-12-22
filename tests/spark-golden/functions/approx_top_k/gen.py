# SPDX-License-Identifier: Apache-2.0
"""Records what Spark answers for approx_top_k*: `python gen.py fixture.json` (PySpark 4.2.0, JDK 17+)."""

import json
import sys

from pyspark.sql import SparkSession

# One VALUES list per supported item type (ApproxTopK.isDataTypeSupported), with ties and NULLs.
TYPED = {
    "boolean": "(true),(true),(false),(CAST(NULL AS BOOLEAN))",
    "tinyint": "(CAST(1 AS TINYINT)),(CAST(1 AS TINYINT)),(CAST(-128 AS TINYINT)),(CAST(127 AS TINYINT))",
    "smallint": "(CAST(300 AS SMALLINT)),(CAST(-300 AS SMALLINT)),(CAST(300 AS SMALLINT))",
    "int": "(0),(0),(1),(1),(2),(3),(4),(4),(-2147483648),(2147483647),(CAST(NULL AS INT))",
    "bigint": "(-9223372036854775808L),(9223372036854775807L),(5L),(5L),(-5L)",
    "float": "(1.5f),(1.5f),(CAST('NaN' AS FLOAT)),(CAST('NaN' AS FLOAT)),(0.0f),(-0.0f)",
    "double": "(1.5d),(1.5d),(CAST('NaN' AS DOUBLE)),(0.0d),(-0.0d),(CAST('Infinity' AS DOUBLE))",
    "decimal": "(CAST(1.10 AS DECIMAL(10,2))),(CAST(1.1 AS DECIMAL(10,2))),(CAST(-3 AS DECIMAL(10,2)))",
    "decimal38": "(CAST('12345678901234567890123456789012.345678' AS DECIMAL(38,6))),(CAST(1 AS DECIMAL(38,6)))",
    "date": "(DATE'2020-01-01'),(DATE'2020-01-01'),(DATE'1969-12-31')",
    "timestamp": "(TIMESTAMP'2020-01-01 00:00:00'),(TIMESTAMP'2020-01-01 00:00:00'),(TIMESTAMP'1960-01-01 00:00:01')",
    "timestamp_ntz": "(TIMESTAMP_NTZ'2020-01-01 00:00:00'),(TIMESTAMP_NTZ'2021-01-01 00:00:00')",
    "string": "('a'),('b'),('c'),('c'),('c'),('c'),('d'),('d'),(''),('héllo wörld'),(CAST(NULL AS STRING))",
    "nulls": "(CAST(NULL AS INT)),(CAST(NULL AS INT)),(1)",
}
QUERIES = []
for v in TYPED.values():
    QUERIES += [
        f"SELECT approx_top_k(c) FROM VALUES {v} t(c)",
        f"SELECT approx_top_k(c, 2, 10) FROM VALUES {v} t(c)",
        f"SELECT hex(s.sketch), s.maxItemsTracked, s.itemDataType FROM "
        f"(SELECT approx_top_k_accumulate(c, 10) AS s FROM VALUES {v} t(c))",
        f"SELECT approx_top_k_estimate(approx_top_k_accumulate(c)) FROM VALUES {v} t(c)",
    ]
ONE = "FROM VALUES (1) t(c)"
# Argument checks of approx_top_k (k, maxItemsTracked) and approx_top_k_accumulate.
QUERIES += [
    f"SELECT approx_top_k(c, {a}) {ONE}"
    for a in [
        "0",
        "-1",
        "NULL",
        "CAST(NULL AS INT)",
        "5, 0",
        "5, -3",
        "5, NULL",
        "5, 1000000",
        "5, 1000001",
        "5, 4",
        "c",
        "5, c",
        "5L",
        "'5'",
        "5.0d",
        "2147483648L",
        "5, 10, 1",
    ]
]
QUERIES += [
    f"SELECT approx_top_k_accumulate(c, {a}) {ONE}"
    for a in ["0", "-1", "NULL", "1000001", "c", "'7'"]
]
QUERIES += [
    f"SELECT approx_top_k(c) FROM VALUES ({v}) t(c)"
    for v in ["X'00'", "array(1)", "map(1, 2)", "named_struct('a', 1)", "INTERVAL '1' DAY", "NULL"]
]
# Estimate: k checks, and a state that is not an accumulate output.
ACC = "(SELECT approx_top_k_accumulate(c) AS s FROM VALUES (1),(1),(2),(3) t(c))"
QUERIES += [
    f"SELECT approx_top_k_estimate(s, {a}) FROM {ACC}"
    for a in ["1", "2", "100", "0", "-1", "NULL", "'2'"]
]
QUERIES += [
    "SELECT approx_top_k_estimate(named_struct('sketch', X'00', 'maxItemsTracked', 10, 'itemDataType', 1,"
    " 'itemDataTypeDDL', 'INT'))",
    "SELECT approx_top_k_estimate(1)",
    "SELECT approx_top_k_estimate(named_struct('sketch', X'0102', 'maxItemsTracked', 10,"
    " 'itemDataType', CAST(NULL AS INT), 'itemDataTypeDDL', 'INT'))",
]
# Combine: same and different sizes and types, explicit size, results through estimate.
PARTS = (
    "(SELECT g, approx_top_k_accumulate(c, {m}) AS s FROM VALUES "
    "(1, 'a'),(1, 'a'),(1, 'b'),(2, 'b'),(2, 'b'),(2, 'c'),(2, CAST(NULL AS STRING)) t(g, c) GROUP BY g)"
)
QUERIES += [
    f"SELECT approx_top_k_estimate(approx_top_k_combine(s)) FROM {PARTS.format(m=10)}",
    f"SELECT approx_top_k_estimate(approx_top_k_combine(s, 20)) FROM {PARTS.format(m=10)}",
    f"SELECT hex(x.sketch), x.maxItemsTracked, x.itemDataType FROM "
    f"(SELECT approx_top_k_combine(s) AS x FROM {PARTS.format(m=10)})",
    f"SELECT hex(x.sketch), x.maxItemsTracked FROM "
    f"(SELECT approx_top_k_combine(s, 20) AS x FROM {PARTS.format(m=10)})",
    "SELECT approx_top_k_estimate(approx_top_k_combine(s)) FROM ("
    "SELECT approx_top_k_accumulate(c, 10) AS s FROM VALUES (1) t(c) UNION ALL "
    "SELECT approx_top_k_accumulate(c, 20) AS s FROM VALUES (2) t(c))",
    "SELECT approx_top_k_estimate(approx_top_k_combine(s, 30)) FROM ("
    "SELECT approx_top_k_accumulate(c, 10) AS s FROM VALUES (1) t(c) UNION ALL "
    "SELECT approx_top_k_accumulate(c, 20) AS s FROM VALUES (2) t(c))",
    "SELECT approx_top_k_estimate(approx_top_k_combine(s)) FROM ("
    "SELECT approx_top_k_accumulate(c) AS s FROM VALUES (1) t(c) UNION ALL "
    "SELECT approx_top_k_accumulate(CAST(c AS BIGINT)) AS s FROM VALUES (2) t(c))",
    f"SELECT approx_top_k_combine(s, 0) FROM {PARTS.format(m=10)}",
    f"SELECT approx_top_k_combine(s, 1000001) FROM {PARTS.format(m=10)}",
    f"SELECT approx_top_k_combine(s, NULL) FROM {PARTS.format(m=10)}",
    "SELECT approx_top_k_combine(1)",
]
# Grouping, empty input, DISTINCT, FILTER, purges (more distinct items than tracked), many partitions.
QUERIES += [
    f"SELECT approx_top_k(c) {ONE} WHERE false",
    f"SELECT approx_top_k_estimate(approx_top_k_accumulate(c)) {ONE} WHERE false",
    "SELECT g, approx_top_k(c, 2) FROM VALUES (1,1),(1,1),(1,2),(2,3),(2,CAST(NULL AS INT)) t(g,c) GROUP BY g ORDER BY g",
    "SELECT approx_top_k(DISTINCT c) FROM VALUES (1),(1),(2) t(c)",
    "SELECT approx_top_k(c) FILTER (WHERE c > 1) FROM VALUES (1),(1),(2),(3),(3) t(c)",
    "SELECT approx_top_k(id % 7, 3, 10) FROM range(0, 1000, 1, 4)",
    "SELECT approx_top_k(CAST(id * id % 1009 AS STRING), 5, 20) FROM range(0, 20000, 1, 8)",
    "SELECT approx_top_k(id % 1000, 10) FROM range(0, 100000, 1, 8)",
    "SELECT sha2(approx_top_k_accumulate(id % 300, 100).sketch, 256) FROM range(0, 30000, 1, 1)",
    "SELECT hex(approx_top_k_accumulate(id % 5, 3).sketch) FROM range(0, 100, 1, 1)",
    "SELECT approx_top_k_estimate(approx_top_k_accumulate(id % 5, 3), 5) FROM range(0, 100, 1, 1)",
]


def main() -> None:
    spark = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.catalogImplementation", "in-memory")
        .getOrCreate()
    )
    cases = []
    for sql in QUERIES:
        try:
            df = spark.sql(sql)
            rows = ["|".join(str(v) for v in r) for r in df.collect()]
            cases.append({"sql": sql, "schema": df.schema.simpleString(), "rows": rows})
        except Exception as e:  # noqa: BLE001 - the error is the answer
            cond = getattr(e, "getCondition", lambda: None)()
            je = getattr(e, "java_exception", None)
            if cond is None and je is not None:
                # A Java error with no error class: record its class and first message line.
                cond = je.getClass().getName() + ": " + str(je.getMessage()).split("\n")[0]
            params = getattr(e, "getMessageParameters", lambda: None)()
            cases.append(
                {
                    "sql": sql,
                    "error": cond or type(e).__name__,
                    "sqlstate": getattr(e, "getSqlState", lambda: None)(),
                    "params": params or {},
                }
            )
    with open(sys.argv[1], "w", encoding="utf-8") as out:
        json.dump({"spark": spark.version, "cases": cases}, out, indent=1, ensure_ascii=False)
        out.write("\n")


if __name__ == "__main__":
    main()
