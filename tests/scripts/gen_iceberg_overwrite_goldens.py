# SPDX-License-Identifier: Apache-2.0
"""What `INSERT OVERWRITE` and the overwrites of `DataFrameWriterV2` replace in an Iceberg table.

Writes `overwrite-spark-<version>.json` for `tests/fixtures/iceberg-1.12.0/`. Every case starts from
a new table of one of the layouts in `LAYOUTS` with the rows of `ROWS`, sets
`spark.sql.sources.partitionOverwriteMode`, runs one write, and records the first line of its error
or the rows left, the operation of the last snapshot and the number of snapshots. One run per Spark
version, in the images `apache/spark:4.1.0`, `apache/spark:4.0.0` and
`apache/spark:3.5.9-scala2.12-java17-python3-ubuntu` (Iceberg 1.12.0 needs Java 17):

    spark-submit --master 'local[1]' --conf spark.sql.shuffle.partitions=1 \
      --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 \
      gen_iceberg_overwrite_goldens.py OUT_DIR

The working directory and `OUT_DIR` must be writable by the container's user.
"""

import json
import re
import sys
import tempfile
from pathlib import Path

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit

T = "cat.db.t"
LAYOUTS = {
    "plain": "",
    "one": "PARTITIONED BY (p)",
    "two": "PARTITIONED BY (p, q)",
    "bucket": "PARTITIONED BY (bucket(4, id))",
    "truncate": "PARTITIONED BY (truncate(1, p))",
    "mixed": "PARTITIONED BY (p, bucket(4, id))",
}
ROWS = "(1,'a',1),(2,'a',2),(3,'b',1),(4,'b',2),(5,NULL,1)"
EMPTY = "WHERE false"
SQL = {
    "all": f"INSERT OVERWRITE {T} VALUES (9,'a',1)",
    "all_empty": f"INSERT OVERWRITE {T} SELECT 9L, 'a', 1 {EMPTY}",
    "static_p": f"INSERT OVERWRITE {T} PARTITION (p='a') VALUES (9,1)",
    "static_p_empty": f"INSERT OVERWRITE {T} PARTITION (p='a') SELECT 9L, 1 {EMPTY}",
    "static_p_new": f"INSERT OVERWRITE {T} PARTITION (p='z') VALUES (9,1)",
    "static_p_null": f"INSERT OVERWRITE {T} PARTITION (p=NULL) VALUES (9,1)",
    "static_p_sentinel": f"INSERT OVERWRITE {T} PARTITION (p='__HIVE_DEFAULT_PARTITION__') VALUES (9,1)",
    "static_p_upper": f"INSERT OVERWRITE {T} PARTITION (P='a') VALUES (9,1)",
    "static_q": f"INSERT OVERWRITE {T} PARTITION (q=1) VALUES (9,'a')",
    "static_q_string": f"INSERT OVERWRITE {T} PARTITION (q='1') VALUES (9,'a')",
    "static_q_bad": f"INSERT OVERWRITE {T} PARTITION (q='x') VALUES (9,'a')",
    "static_both": f"INSERT OVERWRITE {T} PARTITION (p='a', q=1) VALUES (9)",
    "static_both_swapped": f"INSERT OVERWRITE {T} PARTITION (q=1, p='a') VALUES (9)",
    "static_then_dynamic": f"INSERT OVERWRITE {T} PARTITION (p='a', q) VALUES (9,1)",
    "dynamic_then_static": f"INSERT OVERWRITE {T} PARTITION (p, q=1) VALUES (9,'a')",
    "dynamic_names": f"INSERT OVERWRITE {T} PARTITION (p, q) VALUES (9,'a',1)",
    "static_id": f"INSERT OVERWRITE {T} PARTITION (id=1) VALUES ('a',1)",
    "unknown": f"INSERT OVERWRITE {T} PARTITION (nope=1) VALUES (9,'a',1)",
    "duplicate": f"INSERT OVERWRITE {T} PARTITION (p='a', p='b') VALUES (9,1)",
    "arity_many": f"INSERT OVERWRITE {T} PARTITION (p='a') VALUES (9,'a',1)",
    "arity_few": f"INSERT OVERWRITE {T} PARTITION (p='a') VALUES (9)",
    "columns": f"INSERT OVERWRITE {T} PARTITION (p='a') (q, id) VALUES (1,9)",
    "columns_static": f"INSERT OVERWRITE {T} PARTITION (p='a') (p, id, q) VALUES ('a',9,1)",
    "by_name": f"INSERT OVERWRITE {T} PARTITION (p='a') BY NAME SELECT 1 AS q, 9L AS id",
    "if_not_exists": f"INSERT OVERWRITE {T} PARTITION (p='a', q=1) IF NOT EXISTS VALUES (9)",
    "into_static": f"INSERT INTO {T} PARTITION (p='a') VALUES (9,1)",
    "into_sentinel": f"INSERT INTO {T} PARTITION (p='__HIVE_DEFAULT_PARTITION__') VALUES (9,1)",
    "into_dynamic": f"INSERT INTO {T} PARTITION (p='a', q) VALUES (9,1)",
    "self_read": f"INSERT OVERWRITE {T} SELECT id + 10, p, q FROM {T} WHERE p = 'a'",
    "self_read_static": (f"INSERT OVERWRITE {T} PARTITION (p='a') SELECT id + 10, q FROM {T} WHERE p = 'b'"),
    "replace_where": f"INSERT INTO {T} REPLACE WHERE p = 'a' VALUES (9,'a',1)",
    "replace_where_outside": f"INSERT INTO {T} REPLACE WHERE p = 'a' VALUES (9,'b',1)",
    "replace_where_part_of_file": f"INSERT INTO {T} REPLACE WHERE id = 1 VALUES (9,'a',1)",
}

# A data file, with or without the `file:` scheme.
FILE = r"file:/\S+|/\S+\.parquet"


def cause(e: Exception) -> str:
    """The first line that says what failed: a parser error starts with an empty line, and a JVM
    error with the py4j call that raised it, whose number changes from run to run."""
    lines = [line for line in str(e).split("\n") if line.strip()]
    if not lines:
        return type(e).__name__
    called = len(lines) > 1 and lines[0].startswith("An error occurred while calling")
    line = lines[1].removeprefix(": ") if called else lines[0]
    return re.sub(FILE, "<file>", line)[:400]


def failure(e: Exception) -> dict[str, object]:
    """The error class, SQLSTATE and message parameters, where the exception carries them."""
    if not isinstance(e, PySparkException):
        return {"errorClass": None, "sqlState": None, "parameters": None}
    return {
        "errorClass": e.getErrorClass(),
        "sqlState": e.getSqlState(),
        "parameters": {k: re.sub(FILE, "<file>", v) for k, v in (e.getMessageParameters() or {}).items()},
    }


def frame(spark: SparkSession):
    return spark.sql("SELECT 9L AS id, 'a' AS p, 1 AS q")


API = {
    "overwritePartitions": lambda s: frame(s).writeTo(T).overwritePartitions(),
    "overwritePartitions_empty": lambda s: frame(s).where("false").writeTo(T).overwritePartitions(),
    "overwrite_p": lambda s: frame(s).writeTo(T).overwrite(col("p") == "a"),
    "overwrite_true": lambda s: frame(s).writeTo(T).overwrite(lit(True)),
    "overwrite_part_of_file": lambda s: frame(s).writeTo(T).overwrite(col("id") == 1),
    "insertInto": lambda s: frame(s).write.insertInto(T, overwrite=True),
    "insertInto_dynamic_option": lambda s: (
        frame(s).write.option("overwrite-mode", "dynamic").insertInto(T, overwrite=True)
    ),
    "insertInto_partition_option": lambda s: (
        frame(s).write.option("partitionOverwriteMode", "dynamic").insertInto(T, overwrite=True)
    ),
}


def case(spark: SparkSession, layout: str, mode: str, name: str) -> dict[str, object]:
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "STATIC")
    spark.sql(f"DROP TABLE IF EXISTS {T}")
    spark.sql(f"CREATE TABLE {T} (id BIGINT, p STRING, q INT) USING iceberg {LAYOUTS[layout]}")
    spark.sql(f"INSERT INTO {T} SELECT /*+ COALESCE(1) */ * FROM VALUES {ROWS}")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", mode)
    out: dict[str, object] = {"layout": layout, "mode": mode, "name": name}
    if name in SQL:
        out["sql"] = SQL[name]
    try:
        if name in SQL:
            spark.sql(SQL[name])
        else:
            API[name](spark)
    except Exception as e:
        out["error"] = cause(e)
        out.update(failure(e))
    rows = spark.sql(f"SELECT * FROM {T} ORDER BY id, p, q").collect()
    out["rows"] = [list(r) for r in rows]
    log = spark.sql(f"SELECT operation FROM {T}.snapshots ORDER BY committed_at").collect()
    out["operation"], out["snapshots"] = log[-1][0], len(log)
    return out


def main() -> None:
    out = Path(sys.argv[1])
    extensions = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    with tempfile.TemporaryDirectory(prefix="wh-", dir=out) as warehouse:
        spark = (
            SparkSession.builder.config("spark.sql.extensions", extensions)
            .config("spark.sql.catalog.cat", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.cat.type", "hadoop")
            .config("spark.sql.catalog.cat.warehouse", warehouse)
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        try:
            spark.sparkContext.setLogLevel("OFF")
            cases = [
                case(spark, layout, mode, name)
                for layout in LAYOUTS
                for mode in ("STATIC", "DYNAMIC")
                for name in (*SQL, *API)
            ]
            lines = ",\n".join(json.dumps(c) for c in cases)
            text = f'{{"spark": "{spark.version}", "cases": [\n{lines}\n]}}\n'
            (out / f"overwrite-spark-{spark.version}.json").write_text(text)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
