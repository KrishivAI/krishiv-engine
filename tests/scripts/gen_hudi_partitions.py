# SPDX-License-Identifier: Apache-2.0
"""Write partitioned Hudi tables, all but one with log files, and record what Spark reads with filters on them.

    spark-submit gen_hudi_partitions.py record <folder for the tables> <answers.jsonl>
    python gen_hudi_partitions.py pack <folder of the tables> <partitions.zip> <PARTITIONS.json> <answers.jsonl>

on Spark 4.1.0 with hudi-spark4.1-bundle_2.13 1.2.1, set up as `gen_hudi_reads.py` says; the folder's path must
be absolute. The tables are partitioned by `s` and `n`, which the schema has the other way round. Each gets a
bulk insert, an upsert into the log files and a delete.
"""

import json
import sys
import zipfile
from pathlib import Path

ROWS = ["0, 1, 'a'", "1, 2, 'a'", "2, NULL, 'a'", "3, 1, 'b'", "4, 2, 'b'"]
# NULL and the empty string share Hudi's default partition.
DEFAULT = ["5, 1, NULL", "6, 1, ''", "7, NULL, NULL", "8, 2, NULL", "9, 3, ''"]
UPDATED = {0, 2, 3, 5, 7, 9}
DELETED = {4, 8}
# name: rows, hive style, url encoded
TABLES = {
    "plain": (ROWS, False, False),
    "hive": (ROWS, True, False),
    "hive_encoded": ([*ROWS, "10, 1, 'x/y z'"], True, True),
    "plain_default": (ROWS + DEFAULT, False, False),
    "hive_default": (ROWS + DEFAULT, True, False),
    "cow_hive_default": (ROWS + DEFAULT, True, False),
}
FILTERS = [
    None,
    "n = 1",
    "n > 1",
    "n IS NULL",
    "n IS NOT NULL",
    "n IN (2, 3)",
    "s = 'a'",
    "s = 'b'",
    "s = ''",
    "s = 'x/y z'",
    "s IS NULL",
    "s IS NOT NULL",
    "s = 'a' AND n = 1",
    "s = 'a' AND n IS NULL",
    "n = 2 OR s IS NULL",
    "NOT (s = 'a')",
    "s = 'a' AND val = 'new'",
]
INCREMENTAL = {
    "hoodie.datasource.query.type": "incremental",
    "hoodie.datasource.read.begin.instanttime": "000",
}


def write(spark, path: str, rows: list[str], val: str, ts: int, style: tuple[bool, bool], operation: str) -> None:
    options = {
        "hoodie.table.name": "t",
        "hoodie.datasource.write.recordkey.field": "id",
        "hoodie.datasource.write.partitionpath.field": "s,n",
        "hoodie.datasource.write.precombine.field": "ts",
        "hoodie.datasource.write.table.type": "COPY_ON_WRITE"
        if Path(path).name.startswith("cow_")
        else "MERGE_ON_READ",
        "hoodie.datasource.write.hive_style_partitioning": str(style[0]).lower(),
        "hoodie.datasource.write.partitionpath.urlencode": str(style[1]).lower(),
        "hoodie.datasource.write.operation": operation,
        "hoodie.compact.inline": "false",
    }
    names = "id, CAST(n AS INT) n, CAST(s AS STRING) s"
    df = spark.sql(
        f"SELECT {names}, '{val}' val, {ts}L ts FROM VALUES {', '.join(f'({r})' for r in rows)} AS t(id, n, s)"
    )
    mode = "overwrite" if operation == "bulk_insert" else "append"
    df.write.format("hudi").options(**options).mode(mode).save(path)


def record(folder: Path, answers: Path) -> None:
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    with answers.open("w") as out:
        for name, (rows, hive, encoded) in TABLES.items():
            style = (hive, encoded)
            path = str(folder / name)
            updated, gone = ([r for r in rows if int(r.split(",")[0]) in ids] for ids in (UPDATED, DELETED))
            write(spark, path, rows, "old", 1, style, "bulk_insert")
            write(spark, path, updated, "new", 2, style, "upsert")
            if gone:
                write(spark, path, gone, "gone", 3, style, "delete")
            queries = []
            for options in ({}, INCREMENTAL):
                df = spark.read.format("hudi").options(**options).load(path)
                for where in FILTERS:
                    kept = df.where(where) if where else df
                    got = kept.selectExpr("to_json(struct(id, n, s, val), map('ignoreNullFields', 'false'))").collect()
                    queries.append({"options": options, "where": where, "rows": sorted(r[0] for r in got)})
            out.write(json.dumps({"table": name, "queries": queries}) + "\n")
            out.flush()


def pack(folder: Path, archive: Path, joined: Path, answers: Path) -> None:
    lines = [json.loads(line) for line in answers.read_text().splitlines()]
    tables = {r["table"]: r["queries"] for r in lines}
    joined.write_text(json.dumps(tables, indent=1) + "\n")
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as z:
        for table in tables:
            for f in sorted((folder / table).rglob("*")):
                if f.is_file() and f.suffix != ".crc":
                    z.write(f, f.relative_to(folder))


if __name__ == "__main__":
    command, *paths = sys.argv[1:]
    {"record": record, "pack": pack}[command](*map(Path, paths))
