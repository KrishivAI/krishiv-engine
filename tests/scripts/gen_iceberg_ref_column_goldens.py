# SPDX-License-Identifier: Apache-2.0
"""Which qualifiers name the columns of an Iceberg branch or tag (`t.branch_b`, `t.tag_x`).

Writes `ref-columns-spark-<version>.json` (`cases`: the statement with its rows or the first line of
its error) for `tests/fixtures/iceberg-1.12.0/`. One run per Spark version, in the images
`apache/spark:4.1.0`, `apache/spark:4.0.0` and
`apache/spark:3.5.9-scala2.12-java17-python3-ubuntu` (Iceberg 1.12.0 needs Java 17):

    spark-submit --master 'local[1]' --conf spark.sql.shuffle.partitions=1 \
      --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 \
      gen_iceberg_ref_column_goldens.py OUT_DIR

The working directory and `OUT_DIR` must be writable by the container's user.
"""

import json
import re
import sys
import tempfile
from pathlib import Path

from pyspark.errors import PySparkException
from pyspark.sql import SparkSession

TABLE = "cat.db.t"
BRANCH = f"{TABLE}.branch_b"
RELATIONS = (BRANCH, f"{TABLE}.tag_x", f"{TABLE} VERSION AS OF 'b'")
COLUMNS = (
    "id",
    "t.id",
    "branch_b.id",
    "tag_x.id",
    "t.branch_b.id",
    "db.t.branch_b.id",
    "cat.db.t.branch_b.id",
    "db.t.id",
    "cat.db.t.id",
    "nope",
)
MERGE = f"MERGE INTO {BRANCH} USING (SELECT 4L AS k) s ON"
WRITES = (
    f"DELETE FROM {BRANCH} WHERE t.id = 1",
    f"DELETE FROM {BRANCH} WHERE branch_b.id = 1",
    f"DELETE FROM {BRANCH} WHERE t.branch_b.id = 2",
    f"UPDATE {BRANCH} SET t.data = 'u'",
    f"UPDATE {BRANCH} SET branch_b.data = 'u' WHERE branch_b.id = 3",
    f"UPDATE {BRANCH} SET data = 'v' WHERE t.id = 4",
    f"{MERGE} branch_b.id = s.k WHEN MATCHED THEN UPDATE SET branch_b.data = 'm'",
    f"{MERGE} t.id = s.k WHEN MATCHED THEN DELETE",
    f"SELECT * FROM {BRANCH} ORDER BY id",
    f"SELECT * FROM {TABLE} ORDER BY id",
)

# A data file, with or without the `file:` scheme.
FILE = r"file:/\S+|/\S+\.parquet"


def failure(e: Exception) -> dict[str, object]:
    """The error class, SQLSTATE and message parameters, where the exception carries them."""
    if not isinstance(e, PySparkException):
        return {"errorClass": None, "sqlState": None, "parameters": None}
    return {
        "errorClass": e.getErrorClass(),
        "sqlState": e.getSqlState(),
        "parameters": {k: re.sub(FILE, "<file>", v) for k, v in (e.getMessageParameters() or {}).items()},
    }


def case(spark: SparkSession, sql: str) -> dict[str, object]:
    try:
        df = spark.sql(sql)
        schema = [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema.fields]
        return {
            "sql": sql,
            "schema": schema,
            "rows": [[None if v is None else str(v) for v in row] for row in df.collect()],
        }
    except Exception as e:
        return {"sql": sql, "error": str(e).split("\n")[0][:300], **failure(e)}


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
            spark.sql(f"CREATE TABLE {TABLE} (id BIGINT, data STRING) USING iceberg")
            spark.sql(f"INSERT INTO {TABLE} VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d')")
            spark.sql(f"ALTER TABLE {TABLE} CREATE BRANCH b")
            spark.sql(f"ALTER TABLE {TABLE} CREATE TAG x")
            reads = [f"SELECT {c} FROM {r} WHERE id = 1" for r in RELATIONS for c in COLUMNS]
            cases = [case(spark, sql) for sql in (*reads, *WRITES)]
            text = json.dumps({"spark": spark.version, "cases": cases}, indent=1)
            (out / f"ref-columns-spark-{spark.version}.json").write_text(text + "\n")
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
