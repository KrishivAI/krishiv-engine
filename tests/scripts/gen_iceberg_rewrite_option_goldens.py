# SPDX-License-Identifier: Apache-2.0
"""Goldens of the ``options`` checks of Iceberg's ``rewrite_data_files`` procedure.

Calls the procedure on a real Spark with each options map and records what it answers: ``ok``, or the
first line of the error. ``table`` is ``data`` (two snapshots, partition spec 0 only), ``empty``
(created, no snapshot) or ``bad_target`` (one snapshot, then ``write.target-file-size-bytes`` set to
``x``). Run with Spark 4.1.0 + iceberg-spark-runtime-4.1_2.13 1.12.0, from the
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
REWRITE_ALL = "rewrite-all"
OVER_INT = "4294967297"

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
    # Job order names: the case kept in the message, "_" accepted for the first "-".
    {ORDER: "Sideways"},
    {ORDER: "bytes_asc"},
    {ORDER: "FILES_DESC"},
    {ORDER: "Bytes-Desc"},
    {ORDER: "None"},
    {ORDER: "bytes asc"},
    # Options Java reads as an int.
    {FILES: OVER_INT},
    {SPEC: "9999999999"},
    {DELETES: OVER_INT},
    {REWRITE: OVER_INT},
    {CONCURRENT: OVER_INT},
    {PARTIAL: "true", COMMITS: OVER_INT},
    {PARTIAL: "true", FAILED: OVER_INT},
    {COMMITS: OVER_INT},
    {FAILED: "x"},
    {COMMITS: "x"},
    # Options Java reads as a long.
    {GROUP: OVER_INT},
    {GROUP_FILES: OVER_INT},
    {TARGET: "x"},
    {TARGET: " 5"},
    {TARGET: "+5"},
    {MIN: "1.5"},
    {GROUP: "9223372036854775808"},
    {GROUP_FILES: ""},
    {RATIO: "x"},
    {RATIO: ""},
    {RATIO: " "},
    {RATIO: " 0.5 "},
    {RATIO: "1.x"},
    {RATIO: " 1.x "},
    {FILES: ""},
    # Booleans.
    {REWRITE_ALL: "yes"},
    {PARTIAL: "yes", COMMITS: "0"},
    {PARTIAL: "TRUE", COMMITS: "0"},
    {"use-starting-sequence-number": "1"},
    {"remove-dangling-deletes": ""},
    # Two values that do not parse or check: which comes first.
    {FILES: "x", TARGET: "0"},
    {CONCURRENT: "x", RATIO: "0"},
    {SPEC: "x", DELETES: "-1"},
    # The action reads its three int options before it checks any of them.
    {CONCURRENT: "0", COMMITS: "x"},
    {CONCURRENT: "0", FAILED: "x"},
    {PARTIAL: "true", COMMITS: "0", FAILED: "x"},
    {CONCURRENT: "x", COMMITS: "y", FAILED: "z"},
    {COMMITS: "y", FAILED: "z"},
    # Digits outside ASCII: Arabic-Indic five and zero, and a mathematical one outside the BMP.
    {FILES: "\u0665"},
    {FILES: "\u0660"},
    {GROUP: "\u0660"},
    {FILES: "\U0001d7d9"},
]
EMPTY = [{"nope": "1"}, {TARGET: "0"}, {FILES: "0"}, {CONCURRENT: "0"}, {PARTIAL: "true", COMMITS: "0"}]
BAD_TARGET = [{}, {TARGET: "100"}, {"nope": "1"}, {FILES: "0"}, {CONCURRENT: "0"}]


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
    spark.sql("CREATE TABLE h.db.bad_target (a BIGINT) USING iceberg")
    spark.sql("INSERT INTO h.db.bad_target VALUES (1)")
    spark.sql("ALTER TABLE h.db.bad_target SET TBLPROPERTIES ('write.target-file-size-bytes' = 'x')")
    cases = []
    for table, maps in (("data", DATA), ("empty", EMPTY), ("bad_target", BAD_TARGET)):
        for options in maps:
            pairs = ", ".join(f"'{k}', '{v}'" for k, v in options.items())
            argument = f", options => map({pairs})" if options else ""
            call = f"CALL h.system.rewrite_data_files(table => 'db.{table}'{argument})"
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
