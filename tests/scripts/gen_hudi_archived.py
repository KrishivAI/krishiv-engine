# SPDX-License-Identifier: Apache-2.0
"""Write a Hudi table with archived commits, and record Spark's incremental reads from around its archive's end.

Needs Spark 4.1.0 with Hudi 1.2.1, run with `spark-submit`:

    gen_hudi_archived.py record <table folder> <answers.json>

Then, without Spark, make the fixture:

    gen_hudi_archived.py pack <table folder> <archived.zip> <answers.json> <ARCHIVED.json>
"""

import json
import sys
import zipfile
from datetime import datetime, timedelta
from pathlib import Path

COMMITS = 9
WRITE = {
    "hoodie.table.name": "archived",
    "hoodie.datasource.write.recordkey.field": "id",
    "hoodie.datasource.write.precombine.field": "ts",
    "hoodie.datasource.write.partitionpath.field": "",
    "hoodie.datasource.write.operation": "insert",
    "hoodie.write.table.version": "9",
    "hoodie.keep.min.commits": "4",
    "hoodie.keep.max.commits": "5",
    "hoodie.clean.commits.retained": "3",
    "hoodie.clean.automatic": "false",
    "hoodie.commits.archival.batch": "1",
    "hoodie.metadata.enable": "false",
    "hoodie.parquet.small.file.limit": "0",
}


def record(table: str, answers: str) -> None:
    """Write the table, one row per commit, and record a read from each instant and completion time."""
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.getOrCreate()
    spark.sparkContext.setLogLevel("OFF")
    for i in range(COMMITS):
        row = spark.sql(f"SELECT {i} id, {i}L ts, 'v{i}' val")
        row.write.format("hudi").options(**WRITE).mode("append" if i else "overwrite").save(table)
    history = spark.read.parquet(f"{table}/.hoodie/timeline/history/*.parquet")
    archived = sorted(tuple(r) for r in history.select("instantTime", "completionTime").collect())
    begins = ["000", *(time for commit in archived for time in commit)]
    # One millisecond before the last archived commit completed.
    last = datetime.strptime(archived[-1][1], "%Y%m%d%H%M%S%f") - timedelta(milliseconds=1)
    begins.append(last.strftime("%Y%m%d%H%M%S%f")[:17])
    reads = []
    for begin in begins:
        for end in (None, archived[-1][1], archived[0][1]):
            options = {
                "hoodie.datasource.query.type": "incremental",
                "hoodie.datasource.read.begin.instanttime": begin,
            }
            if end:
                options["hoodie.datasource.read.end.instanttime"] = end
            df = spark.read.format("hudi").options(**options).load(table)
            ids = sorted(r[0] for r in df.select("id").collect())
            reads.append({"options": options, "ids": ids})
    Path(answers).write_text(json.dumps({"archived": len(archived), "reads": reads}))


def pack(table: str, archive: str, answers: str, out: str) -> None:
    """Zip the table without checksum files, and write the answers with one read per line."""
    root = Path(table)
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_DEFLATED) as z:
        for file in sorted(root.rglob("*")):
            if file.is_file() and file.suffix != ".crc":
                z.write(file, f"archived/{file.relative_to(root)}")
    recorded = json.loads(Path(answers).read_text())
    reads = ",\n".join(json.dumps(r) for r in recorded["reads"])
    Path(out).write_text(f'{{"archived": {recorded["archived"]}, "reads": [\n{reads}\n]}}\n')


if __name__ == "__main__":
    {"record": record, "pack": pack}[sys.argv[1]](*sys.argv[2:])
