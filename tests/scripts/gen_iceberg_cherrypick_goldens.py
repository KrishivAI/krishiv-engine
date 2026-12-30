# SPDX-License-Identifier: Apache-2.0
"""What Spark + iceberg-spark-runtime 1.12.0 does for ``cherrypick_snapshot`` and ``publish_changes``.

Writes ``cherrypick-spark-<version>.json`` and ``before/<scenario>/`` (the table as it stands before the first ``CALL``,
so a Krishiv test can run the same calls over the same files) to the folder given. Snapshot ids are random, so every id
in a statement, a row, a message or a summary is written as ``S<n>``, in commit order. Run once per Spark version, from
``tests/scripts`` (4.0.0 with ``4.0_2.13``; 3.5.9-scala2.12-java17-python3-ubuntu with ``3.5_2.12``); the committed
``before`` folder is the one of 4.1.0::

    docker run --rm -e TZ=UTC -v "$PWD:/scripts:ro" -v "$OUT:/out" --entrypoint /opt/spark/bin/spark-submit \\
      apache/spark:4.1.0 --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0 \\
      --conf spark.jars.ivy=/tmp/ivy /scripts/gen_iceberg_cherrypick_goldens.py /out
"""

import json
import shutil
import sys
import time

from pyspark.sql import SparkSession

from iceberg_golden_common import error_record

OUT = sys.argv[1]
WH = "/tmp/wh"
spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.cat", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.cat.type", "hadoop")
    .config("spark.sql.catalog.cat.warehouse", WH)
    .config("spark.sql.catalog.cat.cache-enabled", "false")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.sql.leafNodeDefaultParallelism", "1")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.ui.enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
sql = spark.sql
RESULT: dict[str, object] = {}

PLAIN = "(id bigint, p string) USING iceberg"
PART = PLAIN + " PARTITIONED BY (p)"


class Table:
    """One scenario's table; ``S<n>`` names its snapshots in commit order."""

    def __init__(self, name: str, ddl: str, props: str = "") -> None:
        self.name = name
        self.full = f"cat.ns.{name}"
        self.ids: list[int] = []
        sql(f"CREATE TABLE {self.full} {ddl} TBLPROPERTIES ('write.wap.enabled'='true'{props})")

    def learn(self) -> None:
        for (sid,) in sql(f"SELECT snapshot_id FROM {self.full}.snapshots ORDER BY committed_at").collect():
            if sid not in self.ids:
                self.ids.append(sid)

    def fill(self, text: str) -> str:
        """``$t`` is the table, ``$n`` its name in a ``CALL``, ``{S1}`` a snapshot id."""
        text = text.replace("$t", self.full).replace("$n", f"'ns.{self.name}'")
        for i, sid in enumerate(self.ids, 1):
            text = text.replace(f"{{S{i}}}", str(sid))
        return text

    def hide(self, value):
        if isinstance(value, bool) or value is None:
            return value
        if isinstance(value, int):
            return f"S{self.ids.index(value) + 1}" if value in self.ids else value
        if isinstance(value, dict):
            return {k: self.hide(v) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [self.hide(v) for v in value]
        text = str(value)
        for i, sid in enumerate(self.ids, 1):
            text = text.replace(str(sid), f"S{i}")
        return text

    def run(self, statement: str, wap: str | None = None, dynamic: bool = False) -> None:
        """A write of the setup, staged under ``wap`` when given."""
        if wap is not None:
            spark.conf.set("spark.wap.id", wap)
        if dynamic:
            spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        try:
            sql(self.fill(statement))
        finally:
            spark.conf.unset("spark.wap.id")
            spark.conf.unset("spark.sql.sources.partitionOverwriteMode")
        time.sleep(0.02)
        self.learn()

    def state(self) -> dict:
        self.learn()
        snaps = sql(
            f"SELECT snapshot_id, parent_id, operation, summary FROM {self.full}.snapshots ORDER BY committed_at"
        ).collect()
        refs = sql(f"SELECT name, type, snapshot_id FROM {self.full}.refs ORDER BY name").collect()
        rows = sql(f"SELECT * FROM {self.full} ORDER BY 1, 2").collect()
        return self.hide(
            {
                "snapshots": [[r[0], r[1], r[2], dict(r[3] or {})] for r in snaps],
                "refs": [list(r) for r in refs],
                "rows": [[str(v) for v in r] for r in rows],
            }
        )


def step(t: Table, statement: str) -> dict:
    rec: dict = {}
    try:
        df = sql(t.fill(statement))
        rec["schema"] = [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema.fields]
        rows = [list(r) for r in df.collect()]
        t.learn()
        rec["rows"] = t.hide(rows)
    except Exception as e:  # every failure is a golden
        rec["error"] = t.hide(error_record(e))
    rec["sql"] = statement
    rec["after"] = t.state()
    return rec


def scenario(t: Table, calls: list[str]) -> None:
    before = t.state()
    shutil.copytree(f"{WH}/ns/{t.name}", f"{OUT}/before/{t.name}", ignore=shutil.ignore_patterns("*.crc", ".*"))
    RESULT[t.name] = {"before": before, "steps": [step(t, c) for c in calls]}


def pick(n: int) -> str:
    return f"CALL cat.system.cherrypick_snapshot($n, {{S{n}}})"


def pub(wap: str) -> str:
    return f"CALL cat.system.publish_changes($n, '{wap}')"


sql("CREATE NAMESPACE IF NOT EXISTS cat.ns")

# Two staged appends on one base: the first moves main (fast-forward), the second is copied.
t = Table("staged_appends", PLAIN)
t.run("INSERT INTO $t VALUES (1, 'a')")
t.run("INSERT INTO $t VALUES (2, 'b')", wap="w1")
t.run("INSERT INTO $t VALUES (3, 'c')", wap="w2")
scenario(t, [pub("nope"), pub(""), pub("w1"), pub("w1"), pub("w2"), pub("w2"), pick(3), pick(2), pick(1)])

# Appends without a WAP id, left behind by a rollback.
t = Table("rolled_back_appends", PLAIN)
t.run("INSERT INTO $t VALUES (1, 'a')")
t.run("INSERT INTO $t VALUES (2, 'b')")
t.run("INSERT INTO $t VALUES (3, 'c')")
t.run("CALL cat.system.rollback_to_snapshot($n, {S1})")
t.run("INSERT INTO $t VALUES (4, 'd')")
scenario(
    t,
    [
        "CALL cat.system.cherrypick_snapshot($n, 12345)",
        pick(1),
        pick(4),
        pick(2),
        pick(2),
        "CALL cat.system.cherrypick_snapshot(snapshot_id => {S3}, table => $n)",
        pick(5),
    ],
)

# The arguments.
t = Table("arguments", PLAIN)
t.run("INSERT INTO $t VALUES (1, 'a')")
scenario(
    t,
    [
        "CALL cat.system.cherrypick_snapshot($n)",
        "CALL cat.system.cherrypick_snapshot('', 1)",
        "CALL cat.system.cherrypick_snapshot($n, NULL)",
        "CALL cat.system.cherrypick_snapshot($n, 'x')",
        "CALL cat.system.cherrypick_snapshot($n, {S1}, 1)",
        "CALL cat.system.cherrypick_snapshot('ns.none', 1)",
        "CALL cat.system.publish_changes($n)",
        "CALL cat.system.publish_changes('', 'w')",
        "CALL cat.system.publish_changes($n, NULL)",
        "CALL cat.system.publish_changes(wap_id => 'w', table => $n)",
    ],
)

t = Table("same_wap_id_twice", PLAIN)
t.run("INSERT INTO $t VALUES (1, 'a')")
t.run("INSERT INTO $t VALUES (2, 'b')", wap="w")
t.run("INSERT INTO $t VALUES (3, 'c')", wap="w")
scenario(t, [pub("w"), pick(2), pick(3)])

# No current snapshot: both staged snapshots have no parent.
t = Table("empty_table", PLAIN)
t.run("INSERT INTO $t VALUES (1, 'a')", wap="w1")
t.run("INSERT INTO $t VALUES (2, 'b')", wap="w2")
scenario(t, [pub("w1"), pub("w2")])

# Dynamic overwrites (`replace-partitions`).
t = Table("replace_other_partition_changed", PART)
t.run("INSERT INTO $t VALUES (1, 'a'), (2, 'b')")
t.run("INSERT OVERWRITE $t VALUES (10, 'a')", wap="w", dynamic=True)
t.run("INSERT INTO $t VALUES (3, 'b')")
scenario(t, [pub("w"), pub("w"), pick(2)])

t = Table("replace_same_partition_changed", PART)
t.run("INSERT INTO $t VALUES (1, 'a'), (2, 'b')")
t.run("INSERT OVERWRITE $t VALUES (10, 'a')", wap="w", dynamic=True)
t.run("INSERT INTO $t VALUES (3, 'a')")
scenario(t, [pub("w"), pick(2)])

t = Table("replace_removed_file_gone", PART)
t.run("INSERT INTO $t VALUES (1, 'a'), (2, 'b')")
t.run("INSERT OVERWRITE $t VALUES (10, 'a')", wap="w", dynamic=True)
t.run("DELETE FROM $t WHERE p = 'a'")
scenario(t, [pub("w")])

t = Table("replace_not_on_an_ancestor", PART)
t.run("INSERT INTO $t VALUES (1, 'a'), (2, 'b')")
t.run("INSERT INTO $t VALUES (3, 'b')")
t.run("INSERT OVERWRITE $t VALUES (10, 'a')", dynamic=True)
t.run("CALL cat.system.rollback_to_snapshot($n, {S1})")
scenario(t, [pick(3), pick(2), pick(3)])

t = Table("replace_on_empty", PART)
t.run("INSERT OVERWRITE $t VALUES (10, 'a')", wap="w", dynamic=True)
t.run("INSERT OVERWRITE $t VALUES (11, 'c')", wap="x", dynamic=True)
t.run("INSERT INTO $t VALUES (1, 'a'), (2, 'b')")
scenario(t, [pub("w"), pub("x")])

# Other operations are fast-forwarded or refused.
for mode in ("copy-on-write", "merge-on-read"):
    t = Table("row_delete_" + mode.replace("-", "_"), PLAIN, f", 'format-version'='2', 'write.delete.mode'='{mode}'")
    t.run("INSERT INTO $t SELECT id, 'a' FROM range(4)")
    t.run("DELETE FROM $t WHERE id = 1", wap="w1")
    t.run("DELETE FROM $t WHERE id = 2", wap="w2")
    scenario(t, [pub("w1"), pub("w2")])

t = Table("static_overwrite", PLAIN)
t.run("INSERT INTO $t VALUES (1, 'a')")
t.run("INSERT OVERWRITE $t VALUES (2, 'b')", wap="w1")
t.run("INSERT INTO $t VALUES (3, 'c')")
scenario(t, [pub("w1")])

# A spec and a column added after the snapshot was staged.
t = Table("spec_and_schema_evolved", PART)
t.run("INSERT INTO $t VALUES (1, 'a')")
t.run("INSERT INTO $t VALUES (2, 'b')", wap="w")
t.run("ALTER TABLE $t ADD PARTITION FIELD bucket(4, id)")
t.run("ALTER TABLE $t ADD COLUMN extra int")
t.run("INSERT INTO $t VALUES (3, 'c', 7)")
scenario(t, [pub("w")])

# v3: the copied snapshot assigns new row ids.
t = Table("row_lineage", PLAIN, ", 'format-version'='3'")
t.run("INSERT INTO $t VALUES (1, 'a')")
t.run("INSERT INTO $t VALUES (2, 'b'), (3, 'b')", wap="w")
t.run("INSERT INTO $t VALUES (4, 'c')")
scenario(t, [pub("w")])
RESULT["row_lineage_rows"] = [
    list(r)
    for r in sql("SELECT id, _row_id, _last_updated_sequence_number FROM cat.ns.row_lineage ORDER BY id").collect()
]

with open(f"{OUT}/cherrypick-spark-{spark.version}.json", "w") as f:
    json.dump(RESULT, f, indent=1, sort_keys=True, default=str)
    f.write("\n")
print("wrote", len(RESULT), "entries", file=sys.stderr)
