# SPDX-License-Identifier: Apache-2.0
"""What Iceberg's Spark writer stores in v3 ``uuid``, ``fixed`` and ``variant`` columns (design 0.4-W2 section 5.2).

Spark 4.1.0 + iceberg-spark-runtime-4.1_2.13 1.12.0, a Hadoop catalog with the warehouse at ``/wh``.
Run from the repository root:

    OUT=$(mktemp -d)
    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:/wh" \
        -v /etc/passwd:/etc/passwd:ro -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit \
        apache/spark:4.1.0 \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_iceberg_type_write_goldens.py /wh

then copy ``$OUT/type_writes.json`` to ``tests/fixtures/iceberg-1.12.0/``.

Each case creates a table, runs one INSERT and records either the error (its class chain and first message lines) or
the rows read back, and for each data file its partition path, Parquet schema, and the manifest's counts and bounds
(hex).
"""

import json
import os
import re
import sys

from pyspark.sql import SparkSession

U = "f79c3e09-677c-4bbd-a479-3f349cb785e7"
LOW = "00000000-0000-0000-0000-000000000001"

# Name, columns, partitioning, the INSERT's source.
CASES = [
    ("uuid", "u uuid", "", f"VALUES ('{U}'), (NULL), ('{LOW}')"),
    ("uuid upper case", "u uuid", "", f"VALUES ('{U.upper()}')"),
    ("uuid short groups", "u uuid", "", "VALUES ('1-2-3-4-5')"),
    ("uuid long group", "u uuid", "", "VALUES ('123456789-2-3-4-5')"),
    ("uuid not a uuid", "u uuid", "", "VALUES ('not a uuid')"),
    ("uuid empty", "u uuid", "", "VALUES ('')"),
    ("uuid without dashes", "u uuid", "", f"VALUES ('{U.replace('-', '')}')"),
    ("uuid with braces", "u uuid", "", f"VALUES ('{{{U}}}')"),
    ("uuid trailing space", "u uuid", "", f"VALUES ('{U} ')"),
    ("uuid not hex", "u uuid", "", "VALUES ('g79c3e09-677c-4bbd-a479-3f349cb785e7')"),
    ("uuid too many groups", "u uuid", "", "VALUES ('1-2-3-4-5-6')"),
    ("uuid identity partition", "u uuid", "u", f"VALUES ('{U}'), ('{LOW}')"),
    ("uuid bucket partition", "u uuid", "bucket(16, u)", f"VALUES ('{U}'), ('{LOW}')"),
    ("fixed", "f fixed[4]", "", "VALUES (X'0001FEFF'), (NULL), (X'00000000')"),
    ("fixed short", "f fixed[4]", "", "VALUES (X'0001')"),
    ("fixed long", "f fixed[4]", "", "VALUES (X'0001020304')"),
    ("fixed empty", "f fixed[4]", "", "VALUES (X'')"),
    ("fixed 20 bytes", "f fixed[20]", "", "VALUES (X'000102030405060708090A0B0C0D0E0F10111213')"),
    ("fixed identity partition", "f fixed[4]", "f", "VALUES (X'0001FEFF')"),
    ("fixed bucket partition", "f fixed[4]", "bucket(16, f)", "VALUES (X'0001FEFF')"),
    (
        "variant",
        "v variant",
        "",
        """SELECT parse_json(j) FROM VALUES ('{"a":1,"b":[true,null]}'), ('"x"'), ('null'), (NULL) AS t(j)""",
    ),
    (
        "nested",
        "s struct<u: uuid, f: fixed[4]>, l list<uuid>, m map<string, fixed[4]>",
        "",
        f"SELECT named_struct('u', '{U}', 'f', X'0001FEFF'), array('{LOW}', NULL), map('k', X'0001FEFF')",
    ),
    ("nested bad fixed", "l list<fixed[4]>", "", "SELECT array(X'00')"),
    ("binary identity partition", "b binary", "b", "VALUES (X'0001FEFF'), (X''), (NULL)"),
    ("binary truncate partition", "b binary", "truncate(2, b)", "VALUES (X'FEFF0001'), (NULL)"),
]


def main(wh):
    spark = (
        SparkSession.builder.appName("iceberg-type-write-goldens")
        .master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.h", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.h.type", "hadoop")
        .config("spark.sql.catalog.h.warehouse", wh)
        .config("spark.sql.catalog.h.cache-enabled", "false")
        .getOrCreate()
    )
    jvm = spark.sparkContext._jvm
    types = jvm.org.apache.iceberg.types.Types

    def type_of(text):
        """The Iceberg type of the small grammar CASES uses; Spark's DDL has no uuid or fixed. Ids are reassigned."""
        if text == "variant":
            return types.VariantType.get()
        if m := re.fullmatch(r"struct<(.*)>", text):
            return types.StructType.of(fields(m[1]))
        if m := re.fullmatch(r"list<(.*)>", text):
            return types.ListType.ofOptional(next_id(), type_of(m[1]))
        if m := re.fullmatch(r"map<string, (.*)>", text):
            return types.MapType.ofOptional(next_id(), next_id(), types.StringType.get(), type_of(m[1]))
        return types.fromPrimitiveString(text)

    ids = iter(range(1, 1_000_000))

    def next_id():
        return next(ids)

    def fields(text):
        out = jvm.java.util.ArrayList()
        for part in re.split(r", (?=\w+:? )(?![^<]*>)", text):
            name, ty = re.split(r":? ", part, maxsplit=1)
            out.add(types.NestedField.optional(next_id(), name, type_of(ty)))
        return out

    def chain(e):
        """The Java exception and its causes: Spark wraps the writer's error in the job's."""
        out, j = [], getattr(e, "_origin", None) or getattr(e, "java_exception", None)
        while j is not None and len(out) < 8:
            out.append({"class": j.getClass().getName(), "message": (j.getMessage() or "").split("\n")[0][:400]})
            j = j.getCause()
        return out or [{"class": type(e).__name__, "message": str(e).split("\n")[0][:400]}]

    def parquet_schema(path):
        hadoop = jvm.org.apache.parquet.hadoop
        conf = spark._jsparkSession.sessionState().newHadoopConf()
        reader = hadoop.ParquetFileReader.open(
            hadoop.util.HadoopInputFile.fromPath(jvm.org.apache.hadoop.fs.Path(path), conf)
        )
        try:
            return reader.getFooter().getFileMetaData().getSchema().toString()
        finally:
            reader.close()

    def hexes(m):
        return {str(k): bytes(v).hex() for k, v in sorted((m or {}).items())}

    def counts(m):
        return {str(k): v for k, v in sorted((m or {}).items())}

    cases = []
    for at, (name, columns, partition, source) in enumerate(CASES):
        table = f"h.db.t{at}"
        schema = jvm.org.apache.iceberg.Schema(fields(columns))
        spec = jvm.org.apache.iceberg.PartitionSpec.builderFor(schema)
        if m := re.fullmatch(r"bucket\((\d+), (\w+)\)", partition):
            spec = spec.bucket(m[2], int(m[1]))
        elif m := re.fullmatch(r"truncate\((\d+), (\w+)\)", partition):
            spec = spec.truncate(m[2], int(m[1]))
        elif partition:
            spec = spec.identity(partition)
        props = jvm.java.util.HashMap()
        props.put("format-version", "3")
        jvm.org.apache.iceberg.hadoop.HadoopTables(spark._jsparkSession.sessionState().newHadoopConf()).create(
            schema, spec.build(), props, f"{wh}/db/t{at}"
        )
        case = {"case": name, "columns": columns, "partition": partition, "source": source}
        case["spark_schema"] = json.loads(spark.table(table).schema.json())
        try:
            spark.sql(f"INSERT INTO {table} {source}")
        except Exception as e:  # recorded, not hidden: the fixture holds Spark's refusal
            case["error"] = chain(e)
            cases.append(case)
            continue
        rows = spark.table(table).selectExpr("to_json(struct(*), map('ignoreNullFields', 'false')) AS j").collect()
        case["rows"] = sorted((json.loads(r.j) for r in rows), key=json.dumps)
        case["files"] = []
        # Not `*`: Iceberg 1.12.0 fails on `readable_metrics` of a uuid column (UUID cast to CharSequence).
        listed = "file_path, value_counts, null_value_counts, lower_bounds, upper_bounds"
        for f in spark.sql(f"SELECT {listed} FROM {table}.files ORDER BY file_path").collect():
            case["files"].append(
                {
                    "directory": os.path.dirname(f.file_path).split(f"/t{at}/", 1)[1],
                    "parquet": parquet_schema(f.file_path),
                    "value_counts": counts(f.value_counts),
                    "null_value_counts": counts(f.null_value_counts),
                    "lower_bounds": hexes(f.lower_bounds),
                    "upper_bounds": hexes(f.upper_bounds),
                }
            )
        cases.append(case)

    with open(os.path.join(wh, "type_writes.json"), "w") as out:
        json.dump({"spark": spark.version, "iceberg": "1.12.0", "cases": cases}, out, indent=1)
        out.write("\n")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1])
