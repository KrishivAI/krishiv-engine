# SPDX-License-Identifier: Apache-2.0
"""Goldens of the ``options`` checks of Iceberg's ``rewrite_data_files`` procedure.

Calls the procedure on a real Spark with each options map and records what it answers: ``ok``, or the
first line of the error. ``table`` is ``data`` (two snapshots, partition spec 0 only) or ``empty``
(created, no snapshot). Run with Spark 4.1.0 + iceberg-spark-runtime-4.1_2.13 1.12.0, from the
repository root, then copy the output over the fixture:

    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:$OUT" -v /etc/passwd:/etc/passwd:ro \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit apache/spark:4.1.0 \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_iceberg_rewrite_option_goldens.py "$OUT"
    cp "$OUT/rewrite_options.json" tests/fixtures/iceberg-1.12.0/rewrite_options.json
"""

import json
import sys

from pyspark.sql import SparkSession

TARGET = "target-file-size-bytes"
MIN = "min-file-size-bytes"
MAX = "max-file-size-bytes"
FILES = "min-input-files"
GROUP = "max-file-group-size-bytes"
GROUP_FILES = "max-file-group-input-files"
SPEC = "output-spec-id"
DELETES = "delete-file-threshold"
RATIO = "delete-ratio-threshold"
REWRITE = "max-files-to-rewrite"
ORDER = "rewrite-job-order"
CONCURRENT = "max-concurrent-file-group-rewrites"
PARTIAL = "partial-progress.enabled"
COMMITS = "partial-progress.max-commits"
FAILED = "partial-progress.max-failed-commits"

# Each value on its own, then two wrong values at once (which check runs first).
DATA = [
    {TARGET: "0"},
    {TARGET: "-5"},
    {MIN: "-1"},
    {TARGET: "100", MIN: "100"},
    {TARGET: "100", MIN: "200"},
    {TARGET: "100", MAX: "100"},
    {TARGET: "100", MAX: "50"},
    {TARGET: "1"},
    {TARGET: "2"},
    {MAX: "0"},
    {FILES: "0"},
    {FILES: "-1"},
    {GROUP: "0"},
    {GROUP: "-1"},
    {GROUP_FILES: "0"},
    {GROUP_FILES: "-1"},
    {SPEC: "0"},
    {SPEC: "7"},
    {SPEC: "-1"},
    {DELETES: "-1"},
    {DELETES: "0"},
    {RATIO: "0"},
    {RATIO: "-1"},
    {RATIO: "1"},
    {RATIO: "1.5"},
    {RATIO: "NaN"},
    {RATIO: "1e30"},
    {REWRITE: "0"},
    {REWRITE: "-2"},
    {ORDER: "sideways"},
    {CONCURRENT: "0"},
    {CONCURRENT: "-1"},
    {PARTIAL: "true", COMMITS: "0"},
    {PARTIAL: "true", COMMITS: "-1"},
    {COMMITS: "-1"},
    {FAILED: "-1"},
    {"nope": "1", TARGET: "0"},
    {TARGET: "0", FILES: "0", RATIO: "0"},
    {FILES: "0", GROUP: "0"},
    {FILES: "0", CONCURRENT: "0"},
    {SPEC: "7", DELETES: "-1"},
    {ORDER: "sideways", TARGET: "0"},
    {ORDER: "sideways", RATIO: "0"},
    {ORDER: "sideways", REWRITE: "0"},
    {CONCURRENT: "0", RATIO: "0"},
    {CONCURRENT: "0", REWRITE: "0"},
    {CONCURRENT: "0", PARTIAL: "true", COMMITS: "0"},
]
EMPTY = [{"nope": "1"}, {TARGET: "0"}, {FILES: "0"}, {CONCURRENT: "0"}, {PARTIAL: "true", COMMITS: "0"}]


def main(out: str) -> None:
    spark = (
        SparkSession.builder.config(
            "spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        )
        .config("spark.sql.catalog.h", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.h.type", "hadoop")
        .config("spark.sql.catalog.h.warehouse", f"{out}/wh")
        .getOrCreate()
    )
    spark.sql("CREATE TABLE h.db.data (a BIGINT) USING iceberg")
    spark.sql("INSERT INTO h.db.data VALUES (1)")
    spark.sql("INSERT INTO h.db.data VALUES (2)")
    spark.sql("CREATE TABLE h.db.empty (a BIGINT) USING iceberg")
    cases = []
    for table, maps in (("data", DATA), ("empty", EMPTY)):
        for options in maps:
            pairs = ", ".join(f"'{k}', '{v}'" for k, v in options.items())
            call = f"CALL h.system.rewrite_data_files(table => 'db.{table}', options => map({pairs}))"
            try:
                spark.sql(call).collect()
                answer = "ok"
            except Exception as error:
                answer = str(error).split("\n")[0]
            cases.append({"table": table, "options": options, "answer": answer})
    with open(f"{out}/rewrite_options.json", "w", encoding="utf-8") as file:
        json.dump({"spark": spark.version, "iceberg": "1.12.0", "cases": cases}, file, indent=1)
        file.write("\n")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1])
