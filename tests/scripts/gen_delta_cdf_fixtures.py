# SPDX-License-Identifier: Apache-2.0
"""Change-data-feed oracle for the Delta CDF reader (P4-T026, bundle S11).

Writes ``cdf/CDF.json`` and the tables it reads under ``$OUT/cdf/``, with Spark + delta-spark
(4.2.0 + 4.4.1 for the default profile; 3.5.9 + 3.2.0 for the 3.5 profile, ``cdf-3.5/``,
copied to ``tests/fixtures/delta-3.2.0/cdf``). Each table is built by a list of SQL steps; each
query is ``table_changes`` / ``table_changes_by_path`` or a ``readChangeFeed`` read with its
options, and its record is the output schema and rows (by ``_commit_version``, ``id``,
``_change_type``) or the oracle's error (``oracle_error``).

``_commit_timestamp`` is the commit file's modification time unless the table has in-commit
timestamps, and a checkout does not keep modification times. So rows carry it only for the
``ict`` table (``delta.enableInCommitTimestamps``), and the timestamp-bounded reads run on that
table with timestamps taken from its log (``{ts:N}`` is version N's commit timestamp, ``{ts:N+1ms}``
one millisecond later). On the other tables ``_commit_timestamp`` is checked to be non-null and
then dropped.

Run with a local Spark (no Docker needed):

    $SPARK_HOME/bin/spark-submit --jars delta-spark_2.13-4.4.1.jar,delta-storage-4.4.1.jar \
        tests/scripts/gen_delta_cdf_fixtures.py "$OUT" 4.4.1

then copy ``$OUT/cdf`` to ``tests/fixtures/delta-4.4.1/cdf``.
"""

import json
import os
import shutil
import sys
import time
from datetime import UTC, datetime, timedelta
from typing import Any

from pyspark.sql import SparkSession

from gen_delta_fixtures import FORMAT_VERSION, drop_hadoop_crc, session, typed
from gen_delta_fixtures import oracle_error as base_oracle_error

COLS = "id BIGINT, name STRING, v INT"

# (table, properties, steps). Version 0 is the CREATE; each step is one commit.
TABLES: list[tuple[str, str, list[str]]] = [
    (
        "basic",
        "'delta.enableChangeDataFeed' = 'true'",
        [
            "INSERT INTO {t} VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)",
            "INSERT INTO {t} VALUES (4, 'd', 40)",
            "UPDATE {t} SET v = v + 1 WHERE id IN (2, 4)",
            "DELETE FROM {t} WHERE id = 1",
            "MERGE INTO {t} t USING (SELECT * FROM VALUES (3, 'c', 33), (5, 'e', 50) AS s(id, name, v)) s "
            "ON t.id = s.id WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
            "DELETE FROM {t}",
        ],
    ),
    (
        "ict",
        "'delta.enableChangeDataFeed' = 'true', 'delta.enableInCommitTimestamps' = 'true'",
        [
            "INSERT INTO {t} VALUES (1, 'a', 10), (2, 'b', 20)",
            "UPDATE {t} SET name = 'bb' WHERE id = 2",
            "DELETE FROM {t} WHERE id = 1",
            "INSERT INTO {t} VALUES (3, NULL, NULL)",
        ],
    ),
    (
        "enabled-later",
        "'delta.enableChangeDataFeed' = 'false'",
        [
            "INSERT INTO {t} VALUES (1, 'a', 10), (2, 'b', 20)",
            "ALTER TABLE {t} SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')",
            "UPDATE {t} SET v = 0 WHERE id = 1",
            "ALTER TABLE {t} SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')",
            "DELETE FROM {t} WHERE id = 2",
        ],
    ),
    (
        "dv",
        "'delta.enableChangeDataFeed' = 'true', 'delta.enableDeletionVectors' = 'true'",
        [
            "INSERT INTO {t} SELECT id, concat('n', id), CAST(id AS INT) FROM range(0, 20)",
            "DELETE FROM {t} WHERE id % 5 = 0",
            "UPDATE {t} SET v = -v WHERE id IN (1, 2)",
            "MERGE INTO {t} t USING (SELECT * FROM VALUES (3, 'x', 3), (99, 'y', 99) AS s(id, name, v)) s "
            "ON t.id = s.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT *",
        ],
    ),
    (
        "partitioned",
        "'delta.enableChangeDataFeed' = 'true'",
        [
            "INSERT INTO {t} VALUES (1, 'a', 1), (2, 'b', 1), (3, 'a', 2)",
            "DELETE FROM {t} WHERE name = 'a'",
            "UPDATE {t} SET v = 9 WHERE name = 'b'",
        ],
    ),
]

# (table, kind, args) per query. kind: "sql" (a statement, {t} the table name, {p} the path) or
# "read" (readChangeFeed with these options; {ts:N} / {ts:N+1ms} as described above).
QUERIES: list[tuple[str, str, str, object]] = [
    ("all", "basic", "sql", "SELECT * FROM table_changes('{t}', 0)"),
    ("range", "basic", "sql", "SELECT * FROM table_changes('{t}', 2, 4)"),
    ("one-version", "basic", "sql", "SELECT * FROM table_changes('{t}', 3, 3)"),
    ("by-path", "basic", "sql", "SELECT * FROM table_changes_by_path('{p}', 4)"),
    ("string-version", "basic", "sql", "SELECT * FROM table_changes('{t}', '5')"),
    ("projection", "basic", "sql", "SELECT id, _change_type FROM table_changes('{t}', 1) WHERE v > 20"),
    ("start-past-latest", "basic", "sql", "SELECT * FROM table_changes('{t}', 99)"),
    ("end-past-latest", "basic", "sql", "SELECT * FROM table_changes('{t}', 5, 99)"),
    ("end-before-start", "basic", "sql", "SELECT * FROM table_changes('{t}', 4, 2)"),
    ("negative-start", "basic", "sql", "SELECT * FROM table_changes('{t}', -1)"),
    ("null-start", "basic", "sql", "SELECT * FROM table_changes('{t}', NULL)"),
    ("no-args", "basic", "sql", "SELECT * FROM table_changes('{t}')"),
    ("missing-table", "basic", "sql", "SELECT * FROM table_changes('no_such_table', 0)"),
    ("read-start", "basic", "read", {"startingVersion": "3"}),
    ("read-range", "basic", "read", {"startingVersion": "1", "endingVersion": "2"}),
    ("read-latest", "basic", "read", {"startingVersion": "latest"}),
    ("read-no-start", "basic", "read", {}),
    ("read-start-past-latest", "basic", "read", {"startingVersion": "99"}),
    ("read-end-before-start", "basic", "read", {"startingVersion": "3", "endingVersion": "1"}),
    ("read-both-starts", "basic", "read", {"startingVersion": "1", "startingTimestamp": "2020-01-01"}),
    ("ict-all", "ict", "sql", "SELECT * FROM table_changes('{t}', 0)"),
    ("ict-ts-exact", "ict", "read", {"startingTimestamp": "{ts:2}", "endingTimestamp": "{ts:3}"}),
    ("ict-ts-between", "ict", "read", {"startingTimestamp": "{ts:1+1ms}"}),
    ("ict-ts-sql", "ict", "sql", "SELECT * FROM table_changes('{t}', '{ts:3}')"),
    ("ict-ts-sql-cast", "ict", "sql", "SELECT * FROM table_changes('{t}', TIMESTAMP'{ts:2}', TIMESTAMP'{ts:3}')"),
    ("ict-ts-before-first", "ict", "read", {"startingTimestamp": "2000-01-01 00:00:00"}),
    ("ict-ts-after-latest", "ict", "read", {"startingTimestamp": "2999-01-01 00:00:00"}),
    ("ict-ts-end-after-latest", "ict", "read", {"startingTimestamp": "{ts:3}", "endingTimestamp": "2999-01-01"}),
    ("ict-ts-unparsable", "ict", "read", {"startingTimestamp": "not a time"}),
    ("later-before-enable", "enabled-later", "sql", "SELECT * FROM table_changes('{t}', 0)"),
    ("later-enabled-range", "enabled-later", "sql", "SELECT * FROM table_changes('{t}', 2, 3)"),
    ("later-at-enable", "enabled-later", "sql", "SELECT * FROM table_changes('{t}', 2, 2)"),
    ("later-after-disable", "enabled-later", "sql", "SELECT * FROM table_changes('{t}', 3)"),
    ("later-disabled-tail", "enabled-later", "sql", "SELECT * FROM table_changes('{t}', 5)"),
    ("dv-all", "dv", "sql", "SELECT * FROM table_changes('{t}', 0)"),
    ("partitioned-all", "partitioned", "sql", "SELECT * FROM table_changes('{t}', 0)"),
]


def oracle_error(e: Exception, path: str) -> dict:
    """``gen_delta_fixtures.oracle_error``, plus PySpark 3.5's names for a captured error's class and
    state (``getErrorClass``; 4.x has ``getCondition``), which that helper does not read."""
    record = base_oracle_error(e, path)
    spark: Any = e  # a PySparkException: duck-typed
    if record.get("condition") is None and hasattr(spark, "getErrorClass"):
        record["condition"] = spark.getErrorClass()
        record["sqlstate"] = spark.getSqlState()
        params = spark.getMessageParameters() or {}
        record["parameters"] = {k: v.replace(path, "<path>") for k, v in params.items()}
    return record


def commit_timestamps(spark: SparkSession, name: str) -> dict[int, datetime]:
    """Each version's commit timestamp as Spark reports it (DESCRIBE HISTORY)."""
    rows = spark.sql(f"DESCRIBE HISTORY {name}").collect()
    return {r["version"]: r["timestamp"] for r in rows}


def fill(text: str, ts: dict[int, datetime]) -> str:
    """Replace ``{ts:N}`` and ``{ts:N+1ms}`` with UTC timestamps in Spark's literal form."""
    for v, when in ts.items():
        text = text.replace(f"{{ts:{v}}}", when.strftime("%Y-%m-%d %H:%M:%S.%f"))
        later = when + timedelta(milliseconds=1)
        text = text.replace(f"{{ts:{v}+1ms}}", later.strftime("%Y-%m-%d %H:%M:%S.%f"))
    return text


def run_query(spark: SparkSession, path: str, name: str, kind: str, arg: object, keep_ts: bool) -> dict:
    ts = commit_timestamps(spark, name)
    entry: dict = {"kind": kind}
    try:
        if kind == "sql":
            assert isinstance(arg, str)
            entry["sql"] = arg
            df = spark.sql(fill(arg, ts).replace("{t}", name).replace("{p}", path))
        else:
            assert isinstance(arg, dict)
            entry["options"] = arg
            reader = spark.read.format("delta").option("readChangeFeed", "true")
            for k, v in arg.items():
                reader = reader.option(k, fill(v, ts))
            df = reader.load(path)
        entry["schema"] = [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema.fields]
        order = [c for c in ("_commit_version", "id", "_change_type") if c in df.columns]
        rows = df.orderBy(*order).collect() if order else df.collect()
        fields = [f.name for f in df.schema.fields]
        if "_commit_timestamp" in fields and not keep_ts:
            i = fields.index("_commit_timestamp")
            entry["commit_timestamp_non_null"] = all(r[i] is not None for r in rows)
            entry["fields"] = [f for f in fields if f != "_commit_timestamp"]
            entry["rows"] = [[typed(r[j]) for j in range(len(r)) if j != i] for r in rows]
        else:
            entry["fields"] = fields
            entry["rows"] = [[typed(x) for x in r] for r in rows]
        entry["error"] = None
    except Exception as e:  # the oracle's error is the record
        entry["error"] = oracle_error(e, path)
    return entry


def main(out: str, delta_version: str) -> None:
    # PySpark converts collected timestamps in the host time zone; the oracle is UTC.
    os.environ["TZ"] = "UTC"
    time.tzset()
    spark = session()
    major = spark.version.split(".")[0] + "." + spark.version.split(".")[1]
    dirname = "cdf" if major != "3.5" else "cdf-3.5"
    root = os.path.join(out, dirname)
    if os.path.exists(root):
        raise SystemExit(f"{root} exists: use a fresh output folder")
    os.makedirs(root)
    record: dict = {
        "format_version": FORMAT_VERSION,
        "generator": "tests/scripts/gen_delta_cdf_fixtures.py",
        "spark": spark.version,
        "delta_spark": delta_version,
        "tables": {},
        "queries": {},
    }
    paths: dict[str, str] = {}
    for name, props, steps in TABLES:
        path = os.path.join(root, name)
        sql_name = "cdf_" + name.replace("-", "_")
        paths[name] = path
        entry: dict = {"properties": props, "steps": steps, "step_errors": {}}
        try:
            spark.sql(f"CREATE TABLE {sql_name} ({COLS}) USING delta LOCATION '{path}' TBLPROPERTIES ({props})")
        except Exception as e:  # delta-spark 3.2.0 knows in-commit timestamps only by the preview key
            if "delta.enableInCommitTimestamps'" not in props:
                entry["create_error"] = oracle_error(e, path)
                record["tables"][name] = entry
                continue
            entry["create_error_plain_key"] = oracle_error(e, path)
            props = props.replace("delta.enableInCommitTimestamps'", "delta.enableInCommitTimestamps-preview'")
            entry["properties"] = props
            spark.sql(f"CREATE TABLE {sql_name} ({COLS}) USING delta LOCATION '{path}' TBLPROPERTIES ({props})")
        if name == "partitioned":
            spark.sql(f"DROP TABLE {sql_name}")
            shutil.rmtree(path)
            spark.sql(
                f"CREATE TABLE {sql_name} ({COLS}) USING delta PARTITIONED BY (name) "
                f"LOCATION '{path}' TBLPROPERTIES ({props})"
            )
        for i, step in enumerate(steps, start=1):
            try:
                spark.sql(step.format(t=sql_name)).collect()
            except Exception as e:
                entry["step_errors"][str(i)] = oracle_error(e, path)
        ts = commit_timestamps(spark, sql_name)
        entry["latest_version"] = max(ts)
        if name == "ict":
            entry["commit_timestamps"] = {str(v): t.replace(tzinfo=UTC).isoformat() for v, t in sorted(ts.items())}
        cur = spark.read.format("delta").load(path)
        entry["rows"] = [[typed(x) for x in r] for r in cur.orderBy("id").collect()]
        record["tables"][name] = entry
    for qname, tname, kind, arg in QUERIES:
        if "create_error" in record["tables"][tname]:
            continue
        sql_name = "cdf_" + tname.replace("-", "_")
        record["queries"][qname] = {
            "table": tname,
            **run_query(spark, paths[tname], sql_name, kind, arg, keep_ts=tname == "ict"),
        }
    for name, _, _ in TABLES:
        spark.sql(f"DROP TABLE IF EXISTS cdf_{name.replace('-', '_')}")
    with open(os.path.join(root, "CDF.json"), "w") as f:
        json.dump(record, f, indent=1, sort_keys=True)
        f.write("\n")
    drop_hadoop_crc(root)
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else "4.4.1")
