# SPDX-License-Identifier: Apache-2.0
"""Oracle for Delta version checksums, V2 checkpoint sidecars and isolation levels (D2, DF-8).

Writes ``CHECKPOINTS.json`` with Spark 4.2.0 + delta-spark 4.4.1:

* ``checksum``: the ``.crc`` file delta-spark writes beside each commit, as written;
* ``v2``: the ``_delta_log`` of a ``delta.checkpointPolicy = v2`` table, for both top-level file
  formats: file names (UUIDs numbered), the schema and rows of the top-level file and of each
  sidecar;
* ``isolation``: the ``isolationLevel`` and ``isBlindAppend`` of each operation's ``commitInfo``,
  with and without a stored ``delta.isolationLevel``.

Values that differ between runs (clock times, the sizes and checksums of log files) are replaced,
rows and actions are sorted, and each UUID becomes ``00000000-0000-0000-0000-<number>``, numbered
in the order of the file. Different UUIDs stay different, and a rerun writes the same file.

Run it inside the Spark image (it fetches delta-spark from Maven Central), from the repo root:

    OUT=$(mktemp -d)
    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT:/out" \
        -v /etc/passwd:/etc/passwd:ro -v /etc/group:/etc/group:ro \
        -v "$PWD/tests/scripts:/scripts:ro" --entrypoint /opt/spark/bin/spark-submit \
        apache/spark:4.2.0@sha256:fc64959c04bd87b0ac686be9aaa9008b69cdb1afc695400528279c8b01f43d89 \
        --packages io.delta:delta-spark_2.13:4.4.1 --conf spark.jars.ivy=/tmp/ivy \
        /scripts/gen_delta_checkpoint_goldens.py /out

then copy ``$OUT/CHECKPOINTS.json`` to ``tests/fixtures/delta-4.4.1/``. Never use ``docker run``
against a running shared container; this is a throwaway one.
"""

import json
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from pyspark.sql import SparkSession

from gen_delta_fixtures import FORMAT_VERSION, log_actions, oracle_error, session

UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
# Keys whose values come from the clock, a random name or the bytes of a log file.
VOLATILE = {
    "checksum",
    "createdTime",
    "deletionTimestamp",
    "modificationTime",
    "pathOrInlineDv",
    "sidecarSizeInBytes",
    "timestamp",
    "txnId",
}
# Lists whose order follows file names or task completion.
UNORDERED = {"actions", "allFiles", "rows", "sidecars", "top_level"}


def stable(value: object, key: str = "") -> object:
    """``value`` with run-dependent values replaced and unordered lists sorted."""
    # `checksum` also names this file's list of version checksums, so only scalars are replaced.
    if key in VOLATILE and isinstance(value, (int, str)):
        return f"<{key}>"
    if isinstance(value, dict):
        # A log file's size changes with the values above; a data file's `size` does not.
        log_file = "modificationTime" in value or "v2Checkpoint" in value
        return {k: "<sizeInBytes>" if k == "sizeInBytes" and log_file else stable(v, k) for k, v in value.items()}
    if isinstance(value, list):
        items = [stable(v) for v in value]
        if key in UNORDERED:
            # Not by the UUIDs themselves: they are random, and `number_uuids` follows this order.
            items.sort(key=lambda v: masked(json.dumps(v, sort_keys=True)))
        return items
    return value


def masked(text: str) -> str:
    return UUID.sub("<uuid>", text)


def number_uuids(text: str) -> str:
    """``text`` with each distinct UUID replaced by its number in order of first appearance."""
    numbers: dict[str, int] = {}

    def number(found: re.Match[str]) -> str:
        n = numbers.setdefault(found.group(), len(numbers) + 1)
        return f"00000000-0000-0000-0000-{n:012d}"

    return UUID.sub(number, text)


def log_files(path: str) -> list[str]:
    log = os.path.join(path, "_delta_log")
    names = [
        os.path.relpath(os.path.join(d, f), log) for d, _, files in os.walk(log) for f in files if not f.startswith(".")
    ]
    return sorted(names, key=masked)


def parquet_file(spark: SparkSession, file: str) -> dict:
    df = spark.read.parquet(file)
    return {
        "schema": df.schema.jsonValue(),
        "rows": [json.loads(r) for r in df.toJSON().collect()],
    }


def checksum(spark: SparkSession, root: str) -> list[dict]:
    path = os.path.join(root, "checksum")
    t = f"delta.`{path}`"
    steps = [
        f"CREATE TABLE {t} (id BIGINT, p STRING) USING delta PARTITIONED BY (p)",
        f"INSERT INTO {t} VALUES (1, 'a'), (2, 'b')",
        f"INSERT INTO {t} VALUES (3, 'a')",
        f"DELETE FROM {t} WHERE id = 1",
        f"ALTER TABLE {t} SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')",
        f"DELETE FROM {t} WHERE id = 3",
    ]
    out = []
    for version, sql in enumerate(steps):
        spark.sql(sql).collect()
        crc = os.path.join(path, "_delta_log", f"{version:020d}.crc")
        record: dict = {"sql": sql.replace(path, "<path>"), "crc": None}
        if os.path.exists(crc):
            with open(crc) as f:
                record["crc"] = json.load(f)
        out.append(record)
    return out


def v2(spark: SparkSession, root: str, top_level: str) -> dict:
    spark.conf.set("spark.databricks.delta.checkpointV2.topLevelFileFormat", top_level)
    path = os.path.join(root, f"v2-{top_level}")
    t = f"delta.`{path}`"
    spark.sql(
        f"CREATE TABLE {t} (id BIGINT, p STRING) USING delta PARTITIONED BY (p) "
        "TBLPROPERTIES ('delta.checkpointPolicy' = 'v2', 'delta.checkpointInterval' = '3')"
    )
    spark.sql(f"INSERT INTO {t} VALUES (1, 'a'), (2, 'b')")
    spark.sql(f"DELETE FROM {t} WHERE id = 1")
    spark.sql(f"INSERT INTO {t} VALUES (3, 'a')")
    log = os.path.join(path, "_delta_log")
    record: dict = {"log": log_files(path), "top_level": [], "sidecars": []}
    with open(os.path.join(log, "_last_checkpoint")) as f:
        record["last_checkpoint"] = json.load(f)
    for name in sorted(os.listdir(log)):
        if ".checkpoint." not in name or name.startswith("."):
            continue
        file = os.path.join(log, name)
        if name.endswith(".json"):
            with open(file) as f:
                record["top_level"].append({"actions": [json.loads(line) for line in f]})
        else:
            record["top_level"].append(parquet_file(spark, file))
    sidecars = os.path.join(log, "_sidecars")
    if os.path.isdir(sidecars):
        for name in sorted(n for n in os.listdir(sidecars) if n.endswith(".parquet")):
            record["sidecars"].append(parquet_file(spark, os.path.join(sidecars, name)))
    spark.conf.unset("spark.databricks.delta.checkpointV2.topLevelFileFormat")
    return record


def isolation(spark: SparkSession, root: str) -> list[dict]:
    out = []
    for i, level in enumerate((None, "Serializable", "WriteSerializable", "SnapshotIsolation")):
        path = os.path.join(root, f"iso{i}")
        t = f"delta.`{path}`"
        props = "" if level is None else f" TBLPROPERTIES ('delta.isolationLevel' = '{level}')"
        steps = [
            f"CREATE TABLE {t} (id BIGINT, v STRING) USING delta{props}",
            f"INSERT INTO {t} VALUES (1, 'a'), (2, 'b')",
            f"INSERT INTO {t} VALUES (3, 'c')",
            f"INSERT INTO {t} SELECT id + 10, v FROM {t} WHERE id = 1",
            f"UPDATE {t} SET v = 'u' WHERE id = 1",
            f"DELETE FROM {t} WHERE id = 2",
            f"MERGE INTO {t} d USING (SELECT 3L AS id) s ON d.id = s.id WHEN MATCHED THEN DELETE",
            f"INSERT OVERWRITE {t} VALUES (4, 'd')",
            f"INSERT INTO {t} VALUES (5, 'e')",
            f"OPTIMIZE {t}",
            f"ALTER TABLE {t} SET TBLPROPERTIES ('k' = 'v')",
        ]
        record: dict = {"level": level, "steps": []}
        for sql in steps:
            before = len(log_actions(path)) if os.path.isdir(os.path.join(path, "_delta_log")) else 0
            entry: dict = {"sql": sql.replace(path, "<path>"), "error": None, "commits": []}
            try:
                spark.sql(sql).collect()
            except Exception as e:  # the oracle's error is the record
                entry["error"] = oracle_error(e, path)
            if os.path.isdir(os.path.join(path, "_delta_log")):
                for commit in log_actions(path)[before:]:
                    for action in commit["actions"]:
                        info = action.get("commitInfo")
                        if info:
                            entry["commits"].append(
                                {k: info.get(k) for k in ("operation", "isolationLevel", "isBlindAppend")}
                            )
            record["steps"].append(entry)
        out.append(record)
    return out


def run(spark: SparkSession, out: str) -> None:
    root = os.path.join(out, "checkpoints")
    os.makedirs(root)
    result = {
        "format_version": FORMAT_VERSION,
        "generator": "tests/scripts/gen_delta_checkpoint_goldens.py",
        "spark": spark.version,
        "delta_spark": "4.4.1",
        "checksum": checksum(spark, root),
        "v2": {top: v2(spark, root, top) for top in ("json", "parquet")},
        "isolation": isolation(spark, root),
    }
    with open(os.path.join(out, "CHECKPOINTS.json"), "w") as f:
        f.write(number_uuids(json.dumps(stable(result), indent=1, sort_keys=True, default=str)) + "\n")


if __name__ == "__main__":
    s = session()
    run(s, sys.argv[1])
    s.stop()
