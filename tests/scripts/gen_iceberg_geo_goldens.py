# SPDX-License-Identifier: Apache-2.0
"""Iceberg format v3 tables with ``geometry``, ``geography`` and ``unknown`` columns, written and read by Spark (I8).

Spark 4.1.0 + iceberg-spark-runtime-4.1_2.13 1.12.0, a Hadoop catalog with the warehouse at ``/wh``.
Run from the repository root:

    OUT=$(mktemp -d); PASSWD=$(mktemp)
    echo "spark:x:$(id -u):0::/tmp:/bin/sh" > "$PASSWD"  # Hadoop refuses a uid without a passwd entry
    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$PASSWD:/etc/passwd:ro" -v "$OUT:/wh" \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit \
        apache/spark:4.1.0 \
        --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_iceberg_geo_goldens.py /wh

then delete the ``*.crc`` files and replace ``tests/fixtures/iceberg-1.12.0/geo/wh/`` with ``$OUT``.

``EXPECTED.json``, for each table under ``tables``: the statements in order, each with ``ok`` or its error; the rows
after them (a geo value as ``[lower-case hex of its WKB, SRID]``), or the error of the read; the type of every column
in the current metadata; and the bounds and counts of every data file. A refused statement is a golden, never left
out. ``unknown`` columns are added through the Java API as well, in case Spark SQL has no way to declare one.
"""

import glob
import json
import os
import sys

from gen_iceberg_fixtures import WAREHOUSE, spark_session, typed
from iceberg_golden_common import error_record

POINT = "0101000000000000000000F03F0000000000000040"  # POINT(1 2)
POINT_2 = "010100000000000000000024400000000000003440"  # POINT(10 20)
LINE = (  # LINESTRING(0 0, 1 1)
    "0102000000020000000000000000000000" + "0000000000000000" + "000000000000F03F" + "000000000000F03F"
)
EMPTY = "010700000000000000"  # GEOMETRYCOLLECTION EMPTY
MOR = "'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read'"


def geom(wkb: str, srid: int = 4326) -> str:
    return f"st_setsrid(st_geomfromwkb(X'{wkb}'), {srid})"


def geog(wkb: str) -> str:
    return f"st_geogfromwkb(X'{wkb}')"


def pair(expression: str) -> str:
    """WKB and SRID of a geo expression as one struct; NULL for NULL."""
    return f"IF({expression} IS NULL, NULL, struct(lower(hex(st_asbinary({expression}))), st_srid({expression})))"


def refusal(e: Exception) -> dict:
    """``error_record`` with the root cause: a failed task's own message only says "Job aborted" and names the host."""
    record = error_record(e)
    cause = getattr(e, "_origin", None) or getattr(e, "java_exception", None)
    if cause is None:
        return record
    while cause.getCause() is not None:
        cause = cause.getCause()
    message = cause.getMessage() or ""
    if record["message"].startswith("Job aborted"):
        record["message"] = "Job aborted due to stage failure"
    record["root_cause"] = {"java_class": cause.getClass().getName(), "message": message.split("\n\tat ")[0]}
    return record


def plain(value):
    """Rows as lists, so the JSON holds values in column order and no generated field names."""
    if hasattr(value, "asDict") or isinstance(value, (list, tuple)):
        return [plain(v) for v in value]
    return typed(value)


def main() -> None:
    spark = spark_session()
    spark.conf.set("spark.sql.shuffle.partitions", "1")
    spark.conf.set("spark.sql.geospatial.enabled", "true")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS o.db")
    iceberg = spark.sparkContext._jvm.org.apache.iceberg
    out: dict[str, dict] = {}

    def step(name, label, run) -> bool:
        record = {"statement": label}
        try:
            run()
            record["ok"] = True
        except Exception as e:  # the refusal is the golden
            record["error"] = refusal(e)
        out.setdefault(name, {"steps": []})["steps"].append(record)
        return "ok" in record

    def sql(name, statement) -> bool:
        statement = statement.replace("{t}", f"o.db.{name}")
        return step(name, statement, lambda: spark.sql(statement).collect())

    def create(name, columns, version=3, partitioning="", fmt="parquet") -> bool:
        return sql(
            name,
            f"CREATE TABLE {{t}} ({columns}) USING iceberg {partitioning} TBLPROPERTIES ("
            f"'format-version'='{version}', 'write.format.default'='{fmt}', {MOR})",
        )

    def insert(name, *rows) -> bool:
        return sql(name, "INSERT INTO {t} SELECT /*+ COALESCE(1) */ * FROM VALUES " + ", ".join(f"({r})" for r in rows))

    def finish(name, columns) -> None:
        """What Spark reads, and what the files and the metadata say."""
        entry = out[name]
        versions = glob.glob(os.path.join(WAREHOUSE, "db", name, "metadata", "v*.metadata.json"))
        if not versions:
            return
        path = max(versions, key=lambda p: int(os.path.basename(p)[1:].split(".")[0]))
        with open(path) as f:
            metadata = json.load(f)
        schema = next(s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"])
        entry["metadata"] = f"file:{path}"
        entry["iceberg_types"] = {c["name"]: c["type"] for c in schema["fields"]}
        entry["select"] = columns
        try:
            entry["spark_types"] = [list(c) for c in spark.table(f"o.db.{name}").dtypes]
            rows = spark.sql(f"SELECT {', '.join(columns)} FROM o.db.{name} ORDER BY id").collect()
            entry["rows"] = [plain(r) for r in rows]
        except Exception as e:
            entry["read_error"] = refusal(e)
        files = spark.sql(
            "SELECT content, file_format, record_count, value_counts, null_value_counts, lower_bounds, upper_bounds "
            f"FROM o.db.{name}.all_files ORDER BY content, file_path"
        ).collect()
        entry["files"] = [{k: typed(v) for k, v in r.asDict().items()} for r in files]

    for name, sql_type, make in (("geometry", "GEOMETRY(4326)", geom), ("geography", "GEOGRAPHY(4326)", geog)):
        for fmt in ("parquet", "avro", "orc"):
            table = name if fmt == "parquet" else f"{name}_{fmt}"
            if create(table, f"id BIGINT, g {sql_type}", fmt=fmt):
                insert(table, f"1, {make(POINT)}", "2, NULL", f"3, {make(LINE)}")
                insert(table, f"4, {make(POINT_2)}", f"5, {make(EMPTY)}")
                sql(table, "DELETE FROM {t} WHERE id = 1")
                sql(table, "UPDATE {t} SET g = NULL WHERE id = 3")
            finish(table, ["id", pair("g")])

        table = f"{name}_nested"
        if create(
            table, f"id BIGINT, st STRUCT<x: INT, g: {sql_type}>, arr ARRAY<{sql_type}>, m MAP<STRING, {sql_type}>"
        ):
            insert(
                table,
                f"1, named_struct('x', 1, 'g', {make(POINT)}), array({make(POINT)}, NULL, {make(LINE)}), "
                f"map('k', {make(POINT_2)}, 'n', NULL)",
                "2, NULL, NULL, NULL",
                "3, named_struct('x', 3, 'g', NULL), array(), map()",
            )
        finish(
            table,
            [
                "id",
                "st.x",
                pair("st.g"),
                f"transform(arr, e -> {pair('e')})",
                f"transform(map_entries(m), e -> struct(e.key, {pair('e.value')}))",
            ],
        )

        table = f"{name}_added"
        if create(table, "id BIGINT"):
            insert(table, "1")
            sql(table, f"ALTER TABLE {{t}} ADD COLUMN g {sql_type}")
            insert(table, f"2, {make(POINT)}")
        finish(table, ["id", pair("g")])

        create(f"{name}_v2", f"id BIGINT, g {sql_type}", version=2)
        create(f"{name}_partitioned", f"id BIGINT, g {sql_type}", partitioning="PARTITIONED BY (g)")
        create(f"{name}_bucketed", f"id BIGINT, g {sql_type}", partitioning="PARTITIONED BY (bucket(4, g))")
        create(f"{name}_any", f"id BIGINT, g {name.upper()}(ANY)")
        finish(f"{name}_any", ["id"])

    for srid in (0, 3857):
        table = f"geometry_{srid}"
        if create(table, f"id BIGINT, g GEOMETRY({srid})"):
            insert(table, f"1, {geom(POINT, srid)}", "2, NULL")
            insert(table, f"3, {geom(POINT, 4326)}")  # another SRID than the column's
        finish(table, ["id", pair("g")])

    for fmt in ("parquet", "avro", "orc"):
        table = f"unknown_{fmt}"
        if create(table, "id BIGINT, u VOID, s STRING", fmt=fmt):
            insert(table, "1, NULL, 'a'", "2, NULL, NULL")
            sql(table, "ALTER TABLE {t} ALTER COLUMN u TYPE INT")
            insert(table, "3, 7, 'c'")
        finish(table, ["id", "u", "s"])

        table = f"unknown_api_{fmt}"
        if create(table, "id BIGINT, s STRING", fmt=fmt):
            insert(table, "1, 'a'")

            def add(table=table):
                loaded = iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, f"o.db.{table}")
                unknown = iceberg.types.Types.fromPrimitiveString("unknown")
                loaded.updateSchema().addColumn("u", unknown).commit()
                spark.sql(f"REFRESH TABLE o.db.{table}")

            step(table, "Java: updateSchema().addColumn('u', unknown)", add)
            insert(table, "2, 'b', NULL")
            sql(table, "SELECT id FROM {t} WHERE u IS NULL")
        finish(table, ["id", "s", "u"])

    result = {"_oracle": {"spark": spark.version, "iceberg": "1.12.0"}, "tables": out}
    with open(os.path.join(WAREHOUSE, "EXPECTED.json"), "w") as f:
        json.dump(result, f, indent=1, sort_keys=True, default=typed)
        f.write("\n")
    spark.stop()


if __name__ == "__main__":
    if sys.argv[1:] != [WAREHOUSE]:
        sys.exit(f"usage: gen_iceberg_geo_goldens.py {WAREHOUSE}  (mount the output directory at {WAREHOUSE})")
    main()
