# SPDX-License-Identifier: Apache-2.0
"""Write Hudi tables whose column changed its type, and record what Spark reads from them.

    spark-submit gen_hudi_changed_types.py cow|mor <folder for the tables> <answers.jsonl>
    python gen_hudi_changed_types.py <folder of the tables> <changed.zip> <CHANGED.json> <answers.jsonl>...

on Spark 4.1.0 with hudi-spark4.1-bundle_2.13 1.2.1, set up as `gen_hudi_reads.py` says. The first command
writes one table per change: rows of the old type, then a write of the new type to another partition and, for
merge-on-read, over row 0. The second packs the tables and joins the answers.
"""

import json
import sys
import zipfile
from pathlib import Path

try:
    from pyspark.sql import SparkSession
except ImportError:  # packing needs no Spark
    SparkSession = None

# name: old type, its values, new type, a value of it. Hudi refuses to write a date, boolean, decimal or
# timestamp column as text and an int column as a decimal, and Spark fails to read a change inside a struct,
# array or map.
CASES = {
    "int_string": ("int", ["1", "20", "-3", None], "string", "'z'"),
    "long_string": ("bigint", ["1705311000000", "20", "-3", None], "string", "'z'"),
    "float_string": ("float", ["0.1", "1e10", "'-0.0'", "'NaN'", None], "string", "'z'"),
    "double_string": ("double", ["0.1", "1e10", "1e-5", "100", None], "string", "'z'"),
    "int_long": ("int", ["1", "20", None], "bigint", "7"),
    "int_float": ("int", ["1", "16777217", None], "float", "7"),
    "long_float": ("bigint", ["1", "16777217", None], "float", "7"),
    "int_double": ("int", ["1", "16777217", None], "double", "7"),
    "long_double": ("bigint", ["1", "9007199254740993", None], "double", "7"),
    "float_double": ("float", ["0.1", "16777216", "3.3", None], "double", "7"),
    "binary_string": ("binary", ["'ab'", None], "string", "'z'"),
    "string_binary": ("string", ["'ab'", None], "binary", "'z'"),
}
# Filters a reader could wrongly answer from the old files' statistics.
FILTERS = {
    "string": ["c = '1'", "c = '0.1'", "c > '2'", "c LIKE '1%'", "c IS NULL"],
    "double": ["c = 0.1D", "c > 0.1D", "c <= 3.3D", "c = 9007199254740992D"],
    "float": ["c = 16777216F", "c > 1F"],
    "bigint": ["c >= 20"],
}
READ_OPTIMIZED = {"hoodie.datasource.query.type": "read_optimized"}


def write(spark, path: str, rows: str, kind: str, operation: str, mode: str) -> None:
    options = {
        "hoodie.table.name": "t",
        "hoodie.datasource.write.recordkey.field": "id",
        "hoodie.datasource.write.partitionpath.field": "p",
        "hoodie.datasource.write.precombine.field": "ts",
        "hoodie.datasource.write.table.type": kind,
        "hoodie.datasource.write.operation": operation,
        "hoodie.metadata.enable": "false",
        "hoodie.compact.inline": "false",
    }
    spark.sql(rows).write.format("hudi").options(**options).mode(mode).save(path)


def ask(spark, path: str, where: str | None, options: dict[str, str]) -> dict:
    df = spark.read.format("hudi").options(**options).load(path)
    if where:
        df = df.where(where)
    rows = df.selectExpr("to_json(struct(id, c), map('ignoreNullFields', 'false')) v").collect()
    return {"options": options, "where": where, "rows": sorted(r[0] for r in rows)}


def record(kind: str, folder: Path, answers: Path) -> None:
    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    table_type = {"cow": "COPY_ON_WRITE", "mor": "MERGE_ON_READ"}[kind]
    with answers.open("w") as out:
        for name, (old, values, new, value) in CASES.items():
            path = str(folder / f"{kind}_{name}")
            rows = " UNION ALL ".join(
                f"SELECT {i} id, CAST({v or 'NULL'} AS {old}) c, 1L ts, 'a' p" for i, v in enumerate(values)
            )
            write(spark, path, rows, table_type, "bulk_insert", "overwrite")
            rows = f"SELECT 100 id, CAST({value} AS {new}) c, 2L ts, 'b' p"
            if kind == "mor":
                rows += f" UNION ALL SELECT 0 id, CAST({value} AS {new}) c, 2L ts, 'a' p"
            write(spark, path, rows, table_type, "upsert", "append")
            read_as = spark.read.format("hudi").load(path).schema["c"].dataType.simpleString()
            queries = [ask(spark, path, None, {}), ask(spark, path, None, READ_OPTIMIZED)]
            queries += [ask(spark, path, w, {}) for w in FILTERS.get(read_as, [])]
            out.write(json.dumps({"table": f"{kind}_{name}", "type": read_as, "queries": queries}) + "\n")
            out.flush()


def pack(folder: Path, archive: Path, joined: Path, answers: list[Path]) -> None:
    lines = [json.loads(line) for f in answers for line in f.read_text().splitlines()]
    tables = {r.pop("table"): r for r in sorted(lines, key=lambda r: r["table"])}
    joined.write_text(json.dumps(tables, indent=1) + "\n")
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED, compresslevel=9) as z:
        for table in tables:
            for f in sorted((folder / table).rglob("*")):
                if f.is_file() and f.suffix != ".crc":
                    z.write(f, f.relative_to(folder))


if __name__ == "__main__":
    if sys.argv[1] in ("cow", "mor"):
        record(sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3]))
    else:
        pack(Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3]), [Path(a) for a in sys.argv[4:]])
