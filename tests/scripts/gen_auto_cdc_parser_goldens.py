# SPDX-License-Identifier: Apache-2.0
"""What Spark's SQL parser makes of the Auto CDC statements, one record per statement.

Run with the Spark whose answers are wanted, for example:

    spark-submit --master 'local[1]' tests/scripts/gen_auto_cdc_parser_goldens.py OUT.json

Each record has the statement and either the parsed plan's text or the error's class, SQLSTATE and message.
"""

import json
import sys

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession

T = "CREATE STREAMING TABLE t FLOW AUTO CDC "
F = "CREATE FLOW f AS AUTO CDC INTO t "
SRC = "FROM STREAM src KEYS (id) "
SEQ = "SEQUENCE BY ts"

STATEMENTS = [
    # The two forms, and the smallest of each.
    T + SRC + SEQ,
    F + SRC + SEQ,
    "CREATE STREAMING TABLE IF NOT EXISTS a.b.t COMMENT 'c' TBLPROPERTIES ('k'='v') FLOW AUTO CDC " + SRC + SEQ,
    "CREATE STREAMING TABLE t (id INT, ts INT) FLOW AUTO CDC " + SRC + SEQ,
    "CREATE FLOW a.f COMMENT 'c' AS AUTO CDC INTO a.b.t " + SRC + SEQ,
    # Sources.
    T + "FROM src KEYS (id) " + SEQ,
    F + "FROM src KEYS (id) " + SEQ,
    F + "FROM STREAM src AS s KEYS (id) " + SEQ,
    F + "FROM STREAM src WITH ('k'='v') KEYS (id) " + SEQ,
    F + "FROM STREAM(src) KEYS (id) " + SEQ,
    F + "FROM STREAM a.b.src KEYS (id) " + SEQ,
    F + "FROM src AS s KEYS (id) " + SEQ,
    F + "FROM (SELECT * FROM src) KEYS (id) " + SEQ,
    F + "FROM STREAM read_files('p') KEYS (id) " + SEQ,
    F + "FROM src JOIN other KEYS (id) " + SEQ,
    # Keys.
    F + "FROM STREAM src KEYS (id, region) " + SEQ,
    F + "FROM STREAM src KEYS (a.id) " + SEQ,
    F + "FROM STREAM src KEYS () " + SEQ,
    F + "FROM STREAM src KEYS id " + SEQ,
    F + "FROM STREAM src " + SEQ,
    F + "KEYS (id) " + SEQ,
    F + "FROM STREAM src KEYS (id, id) " + SEQ,
    F + "FROM STREAM src KEYS (id + 1) " + SEQ,
    # The other clauses, in more than one order, repeated and missing.
    F + SRC,
    F + SRC + "APPLY AS DELETE WHEN op = 'D' " + SEQ,
    F + SRC + SEQ + " APPLY AS DELETE WHEN op = 'D'",
    F + SRC + "APPLY AS DELETE WHEN a APPLY AS DELETE WHEN b " + SEQ,
    F + SRC + SEQ + " STORED AS SCD TYPE 2 TRACK HISTORY ON (a) TRACK HISTORY ON (b)",
    F + SRC + SEQ + " " + SEQ,
    F + SRC + "SEQUENCE BY struct(ts, n)",
    F + SRC + "SEQUENCE BY ts, n",
    F + SRC + SEQ + " COLUMNS (id, name)",
    F + SRC + SEQ + " COLUMNS id, name",
    F + SRC + SEQ + " COLUMNS * EXCEPT (op, ts)",
    F + SRC + SEQ + " COLUMNS * EXCEPT ()",
    F + SRC + SEQ + " COLUMNS *",
    F + SRC + SEQ + " COLUMNS (id) COLUMNS * EXCEPT (op)",
    F + SRC + SEQ + " STORED AS SCD TYPE 1",
    F + SRC + SEQ + " STORED AS SCD TYPE 2",
    F + SRC + SEQ + " STORED AS SCD TYPE 3",
    F + SRC + SEQ + " STORED AS SCD TYPE 2 STORED AS SCD TYPE 1",
    F + SRC + SEQ + " STORED AS SCD TYPE 2 TRACK HISTORY ON (name)",
    F + SRC + SEQ + " STORED AS SCD TYPE 2 TRACK HISTORY ON name, city",
    F + SRC + SEQ + " STORED AS SCD TYPE 2 TRACK HISTORY ON * EXCEPT (city)",
    F + SRC + SEQ + " TRACK HISTORY ON (name)",
    F + SRC + SEQ + " STORED AS SCD TYPE 1 TRACK HISTORY ON (name)",
    F + SRC + "TRACK HISTORY ON (name) STORED AS SCD TYPE 2 COLUMNS (id, name) " + SEQ + " APPLY AS DELETE WHEN d",
    F + SRC + "IGNORE NULL UPDATES " + SEQ,
    F + SRC + "APPLY AS TRUNCATE WHEN op = 'T' " + SEQ,
    # Statements around them.
    "CREATE OR REFRESH STREAMING TABLE t FLOW AUTO CDC " + SRC + SEQ,
    "CREATE STREAMING TABLE t FLOW AUTO CDC INTO t " + SRC + SEQ,
    "CREATE STREAMING TABLE t FLOW AUTO CDC " + SRC + SEQ + " AS SELECT 1",
    "CREATE MATERIALIZED VIEW t FLOW AUTO CDC " + SRC + SEQ,
    "CREATE STREAMING TABLE t FLOW INSERT BY NAME SELECT 1",
    "CREATE FLOW f AS AUTO CDC " + SRC + SEQ,
    "CREATE FLOW f AS APPLY CHANGES INTO t " + SRC + SEQ,
    "AUTO CDC INTO t " + SRC + SEQ,
    # The streaming read itself.
    "SELECT * FROM STREAM src",
    "SELECT * FROM STREAM(src)",
    "SELECT * FROM STREAM a.b.src AS s",
    "SELECT * FROM STREAM src s JOIN other o ON s.id = o.id",
    "SELECT * FROM STREAM range(3)",
    "SELECT * FROM STREAM",
    "SELECT * FROM stream s",
    "SELECT * FROM STREAM src WATERMARK ts DELAY OF INTERVAL 1 MINUTE",
    "SELECT * FROM STREAM src WITH ('k'='v')",
    "SELECT * FROM STREAM (SELECT 1)",
    "SELECT * FROM STREAM WHERE a = 1",
    "SELECT * FROM STREAM AS s",
    "SELECT * FROM STREAM JOIN y ON a = b",
    "SELECT * FROM STREAM LEFT JOIN y ON a = b",
    "SELECT * FROM STREAM, b",
    "SELECT * FROM STREAM ORDER BY a",
    "SELECT * FROM STREAM GROUP BY ALL",
    "SELECT * FROM STREAM LIMIT 1",
    "SELECT * FROM STREAM VERSION AS OF 1",
    "SELECT * FROM STREAM src VERSION AS OF 1",
    "SELECT * FROM STREAM src TABLESAMPLE (1 ROWS)",
    "SELECT * FROM STREAM TABLESAMPLE (1 ROWS)",
    "SELECT * FROM `STREAM` s",
    "SELECT * FROM STREAM(src) s",
    "SELECT * FROM STREAM(src) AS s (a, b)",
    "SELECT * FROM STREAM(a, b)",
    "SELECT * FROM STREAM()",
    "SELECT * FROM STREAM(range(3))",
    "SELECT * FROM STREAM UNION SELECT 1",
    "SELECT * FROM STREAM.t",
    "SELECT * FROM STREAM IDENTIFIER('t')",
    "SELECT * FROM STREAM t WHERE a = 1",
    "SELECT * FROM STREAM t JOIN u ON a = b",
    "SELECT * FROM STREAM WITH ('k'='v')",
    "SELECT * FROM STREAM PIVOT (sum(a) FOR b IN (1))",
    # The words stay usable as names.
    "SELECT auto, cdc, keys, sequence, scd, track, history, apply, flow FROM t",
]


def record(parser, sql):
    """The plan's text, or the error as Spark reports it."""
    try:
        return {"sql": sql, "plan": parser.parsePlan(sql).toString()}
    except PySparkException as e:
        return {"sql": sql, "class": e.getCondition(), "sqlstate": e.getSqlState(), "message": str(e)}


def main(out):
    spark = SparkSession.builder.master("local[1]").getOrCreate()
    parser = spark._jsparkSession.sessionState().sqlParser()
    doc = {"spark": spark.version, "statements": [record(parser, s) for s in STATEMENTS]}
    with open(out, "w", encoding="utf-8") as f:
        json.dump(doc, f, indent=1)
        f.write("\n")


main(sys.argv[1])
