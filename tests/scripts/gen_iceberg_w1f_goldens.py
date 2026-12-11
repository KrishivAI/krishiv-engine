# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: E501  (embedded SQL)
"""Iceberg W1 golden (f) from a real Spark + Iceberg run (0.4 W1/W3, NEW-EC): what a 0-row write commits.

Writes ``<out>/w1f-zero-row.json``: a list of cases ``{name, statements: [{sql, ok, new_snapshots, snapshots | error}]}``.
Every write is run with no matching / no input rows (INSERT ... SELECT with a false filter, INSERT OVERWRITE, dynamic
partition overwrite, CTAS, RTAS, DELETE, UPDATE, MERGE, with Spark and Iceberg defaults on a partitioned and an
unpartitioned table). ``new_snapshots`` is the snapshots the statement added (id-set difference) with operation and the
stable summary counters, so "commits an empty append" and "commits nothing" are both on record.

    GEN=gen_iceberg_w1f_goldens.py tests/scripts/iceberg_oracle_goldens.sh <out>
"""

import json
import os
import sys

from pyspark.sql import SparkSession

from iceberg_golden_common import error_record, new_snapshots, snapshot_ids


def case(spark, name: str, table: str, statements: list[str]) -> dict:
    out = []
    for s in statements:
        write = not s.lstrip().upper().startswith(("SELECT", "CREATE NAMESPACE"))
        before = snapshot_ids(spark, table) if write else None
        r: dict = {"sql": s}
        try:
            df = spark.sql(s)
            r["ok"] = True
            if not write:
                r["rows"] = sorted(
                    json.dumps(x.asDict(recursive=True), sort_keys=True, default=str) for x in df.collect()
                )
        except Exception as e:
            r["ok"] = False
            r["error"] = error_record(e)
        if before is not None and r["ok"]:
            added = new_snapshots(spark, table, before)
            r["new_snapshots"] = len(added)
            r["snapshots"] = added
        out.append(r)
    return {"name": name, "statements": out}


def main() -> None:
    out = sys.argv[1]
    spark = (
        SparkSession.builder.appName("iceberg-w1f-goldens")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.o", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.o.type", "hadoop")
        .config("spark.sql.catalog.o.warehouse", "file:" + os.path.join(out, "wh"))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sql("CREATE NAMESPACE IF NOT EXISTS o.db")
    cases = []
    for layout, part in (("unpartitioned", ""), ("partitioned", "PARTITIONED BY (p)")):
        t = f"o.db.z_{layout}"
        cases.append(
            case(
                spark,
                f"zero_row_writes_{layout}",
                t,
                [
                    f"CREATE TABLE {t} (id INT, p STRING, v STRING) USING iceberg {part}",
                    f"INSERT INTO {t} SELECT * FROM {t} WHERE false",  # 0 rows into an empty table
                    f"INSERT INTO {t} VALUES (1,'a','x'),(2,'b','y')",
                    f"INSERT INTO {t} SELECT * FROM {t} WHERE false",  # 0 rows into a populated table
                    f"INSERT INTO {t} SELECT 9, 'z', 'q' WHERE false",
                    f"INSERT OVERWRITE {t} SELECT * FROM {t} WHERE false",  # static mode is the default: clears the table
                    f"SELECT * FROM {t}",
                    f"INSERT OVERWRITE {t} SELECT 3, 'c', 'w'",
                    f"SELECT * FROM {t}",
                    f"DELETE FROM {t} WHERE id = 99",
                    f"DELETE FROM {t} WHERE false",
                    f"UPDATE {t} SET v = 'n' WHERE id = 99",
                    f"MERGE INTO {t} t USING (SELECT * FROM {t} WHERE false) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v WHEN NOT MATCHED THEN INSERT *",
                    f"MERGE INTO {t} t USING (SELECT 77 AS id, 'a' AS p, 'v' AS v) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET v = s.v",  # no match, no insert clause
                    f"SELECT * FROM {t}",
                    f"DELETE FROM {t} WHERE id = 3",  # empties the table
                    f"INSERT OVERWRITE {t} SELECT * FROM {t} WHERE false",  # overwrite of an empty table with nothing
                    f"SELECT count(*) AS n FROM {t}",
                ],
            )
        )
        cases.append(
            case(
                spark,
                f"zero_row_ctas_rtas_{layout}",
                f"o.db.zc_{layout}",
                [
                    f"CREATE TABLE o.db.zc_{layout} USING iceberg {part} AS SELECT * FROM {t} WHERE false",
                    f"SELECT count(*) AS n FROM o.db.zc_{layout}",
                    f"CREATE OR REPLACE TABLE o.db.zc_{layout} USING iceberg {part} AS SELECT 5 AS id, 'a' AS p, 'x' AS v WHERE false",
                    f"REPLACE TABLE o.db.zc_{layout} USING iceberg {part} AS SELECT * FROM {t} WHERE false",
                    f"SELECT count(*) AS n FROM o.db.zc_{layout}",
                ],
            )
        )
    # a 0-row write to a branch
    t = "o.db.z_branch"
    cases.append(
        case(
            spark,
            "zero_row_write_to_branch",
            t,
            [
                f"CREATE TABLE {t} (id INT) USING iceberg",
                f"INSERT INTO {t} VALUES (1)",
                f"ALTER TABLE {t} CREATE BRANCH b1",
                f"INSERT INTO {t}.branch_b1 SELECT * FROM {t} WHERE false",
                f"INSERT INTO {t}.branch_b1 SELECT 2 WHERE false",
                f"SELECT * FROM {t}.branch_b1",
            ],
        )
    )
    with open(os.path.join(out, "w1f-zero-row.json"), "w") as f:
        f.write(
            json.dumps(cases, indent=2, sort_keys=True)
            .replace(os.path.join(out, "wh"), "<warehouse>")
            .replace(out, "<out>")
            + "\n"
        )
    spark.stop()


if __name__ == "__main__":
    main()
