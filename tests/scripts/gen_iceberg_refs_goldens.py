# SPDX-License-Identifier: Apache-2.0
"""Iceberg branches, tags, time travel, procedures, metadata tables and aggregate push-down: goldens (0.4 PR-I0).

The oracle of ``krishiv-internal/design/0.4-iceberg-branches-tags.md`` §9 (ADR 0037): a real Spark with
``iceberg-spark-runtime`` 1.12.0 over a Hadoop catalog named ``cat`` (warehouse in the container's ``/tmp``). Every case
is one SQL statement (or a DataFrame read, a DataFrame write or a Java API step) run after its group's setup; the
output records the result's schema (name, ``simpleString`` type, nullability) and rows, or the error (PySpark's class,
the error class when Spark has one, the message). Spark versions differ in texts (design R3), so the same script runs
per profile. It runs as the image's own user (uid 185): ``--user "$(id -u)"`` fails Hadoop's login, so the output
goes to a directory anyone can write, then is copied in. Iceberg 1.12.0 is Java 17 bytecode, so Spark 3.5 runs from
its ``java17`` image:

    out=$(mktemp -d); chmod 777 "$out"
    for p in "4.1.0 4.1_2.13 4.1.0" "4.0.0 4.0_2.13 4.0.0" "3.5.7 3.5_2.12 3.5.7-java17-python3"; do set -- $p
      docker run --rm -e HOME=/tmp -e TZ=UTC \\
        -v "$PWD/tests/scripts:/scripts:ro" -v "$out:/out" \\
        --entrypoint /opt/spark/bin/spark-submit "apache/spark:$3" \\
        --packages "org.apache.iceberg:iceberg-spark-runtime-$2:1.12.0" --conf spark.jars.ivy=/tmp/ivy \\
        /scripts/gen_iceberg_refs_goldens.py "/out/refs-spark-$1.json"
    done
    cp "$out"/refs-spark-*.json tests/fixtures/iceberg-1.12.0/

Determinism: snapshot ids and commit times are random, so the SQL of a case names them as placeholders that the run
fills in: ``{S1}`` is the first snapshot the group committed (in commit order, over all of the group's tables),
``{T1}`` its commit time in epoch milliseconds and ``{TS1}`` the same as a UTC timestamp literal text. The recorded
output puts the placeholders back: a value equal to a known snapshot id is ``{Sn}``, to a known commit time ``{Tn}``;
timestamps are ``<ts>``, UUIDs ``<uuid>`` and the warehouse prefix ``/wh``. Metadata tables whose rows hold file sizes
or paths (``SELECT *``) record the schema and the row count only (``"count"``), not the rows.

The consuming test is ``crates/krishiv-sql/tests/iceberg_refs_goldens.rs``.
"""

from __future__ import annotations  # the Spark 3.5 image runs Python 3.8

import datetime
import json
import math
import re
import shutil
import sys
import time

from pyspark.sql import Row, SparkSession

WH = "/tmp/krishiv-refs-wh"
FORMAT_VERSION = 1

# The 16 `MetadataTableType` names of Iceberg 1.12.0.
METADATA = [
    "entries",
    "files",
    "data_files",
    "delete_files",
    "history",
    "metadata_log_entries",
    "snapshots",
    "refs",
    "manifests",
    "partitions",
    "all_data_files",
    "all_delete_files",
    "all_files",
    "all_manifests",
    "all_entries",
    "position_deletes",
]

UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
LONG = re.compile(r"-?\d{6,}")


class Group:
    """One group: tables made fresh by its setup, then its cases in order, sharing the snapshot names."""

    def __init__(self, spark: SparkSession, name: str, tables: list[str]) -> None:
        self.spark = spark
        self.name = name
        self.tables = tables
        self.ids: dict[int, str] = {}
        self.times: dict[int, str] = {}
        self.order: list[tuple[int, int]] = []  # (snapshot id, committed millis) in naming order

    def refresh(self) -> None:
        seen = []
        for t in self.tables:
            try:
                rows = self.spark.sql(f"SELECT snapshot_id, committed_at FROM {t}.snapshots").collect()
            except Exception:
                continue
            for r in rows:
                millis = int(r.committed_at.replace(tzinfo=datetime.UTC).timestamp() * 1000)
                seen.append((millis, r.snapshot_id))
        # Snapshots reachable from no ref are still listed by `snapshots`; staged (WAP) ones too.
        for millis, sid in sorted(seen):
            if sid not in self.ids:
                n = len(self.ids) + 1
                self.ids[sid] = f"{{S{n}}}"
                self.times[millis] = f"{{T{n}}}"
                self.order.append((sid, millis))

    def fill(self, text: str) -> str:
        for i, (sid, millis) in enumerate(self.order, start=1):
            ts = datetime.datetime.fromtimestamp(millis / 1000, tz=datetime.UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
            text = text.replace(f"{{S{i}}}", str(sid)).replace(f"{{T{i}}}", str(millis)).replace(f"{{TS{i}}}", ts)
        return text

    def mask_text(self, text: str) -> str:
        text = text.replace("file:" + WH, "/wh").replace(WH, "/wh")
        text = UUID.sub("<uuid>", text)

        def one(m: re.Match[str]) -> str:
            v = int(m.group(0))
            return self.ids.get(v) or self.times.get(v) or m.group(0)

        return LONG.sub(one, text)

    def mask(self, v: object) -> object:
        if v is None or isinstance(v, bool):
            return v
        if isinstance(v, float):
            # JSON has no NaN or infinity; they are written as Spark prints them. -0.0 stays a number.
            return v if math.isfinite(v) else str(v).replace("nan", "NaN").replace("inf", "Infinity")
        if isinstance(v, int):
            return self.ids.get(v) or self.times.get(v) or v
        if isinstance(v, (datetime.datetime, datetime.date)):
            return "<ts>"
        if isinstance(v, str):
            return self.mask_text(v)
        if isinstance(v, (bytes, bytearray)):
            return "<bytes>"
        if isinstance(v, Row):
            return {k: self.mask(x) for k, x in v.asDict().items()}
        if isinstance(v, dict):
            return {str(self.mask(k)): self.mask(x) for k, x in v.items()}
        if isinstance(v, (list, tuple)):
            return [self.mask(x) for x in v]
        return self.mask_text(str(v))


def error(g: Group, e: Exception) -> dict:
    out: dict = {"class": type(e).__name__}
    cls = getattr(e, "getErrorClass", None)
    if cls is not None:
        try:
            if cls() is not None:
                out["error_class"] = cls()
        except Exception:
            pass
    java = getattr(e, "java_exception", None)
    if java is not None:
        out["class"] = java.getClass().getName()
        msg = java.getMessage() or ""
    else:
        msg = str(e)
    msg = msg.split("\n\nJVM stacktrace:")[0].strip()
    out["message"] = g.mask_text(msg)
    return out


def schema(df) -> list[list]:
    return [[f.name, f.dataType.simpleString(), f.nullable] for f in df.schema.fields]


def outcome(g: Group, df, count_only: bool) -> dict:
    rows = df.collect()
    out: dict = {"schema": schema(df)}
    if count_only:
        out["count"] = len(rows)
    else:
        out["rows"] = [[g.mask(x) for x in r] for r in rows]
    return out


# A case: (id, kind, text, extra). Kinds: sql, sqlcount (schema + row count), read (DataFrame read of table `text`
# with options `extra`), write (DataFrame write, `extra` = {"how": ..., "options": ...}), conf (set or unset `text`
# to `extra`; recorded as ok), java (a named step of `java_step`), explain (whether the aggregate was answered from
# metadata: Iceberg's plan then scans a `LocalTableScan`).
def run_case(g: Group, case: tuple) -> dict:
    cid, kind, text, extra = case
    text = g.fill(text)
    rec: dict = {"id": cid, "kind": kind}
    if kind in ("sql", "sqlcount", "explain"):
        rec["sql"] = g.mask_text(text)
    elif kind in ("read", "write"):
        rec["table"] = text
        rec["options"] = {k: g.mask_text(g.fill(v)) for k, v in (extra or {}).get("options", extra or {}).items()}
    else:
        rec["target"] = text
    try:
        if kind == "sql":
            rec["result"] = outcome(g, g.spark.sql(text), False)
        elif kind == "sqlcount":
            rec["result"] = outcome(g, g.spark.sql(text), True)
        elif kind == "explain":
            df = g.spark.sql(text)
            plan = df._jdf.queryExecution().executedPlan().toString()
            rec["result"] = outcome(g, df, False)
            rec["result"]["answered_from_metadata"] = "LocalTableScan" in plan
        elif kind == "read":
            r = g.spark.read
            for k, v in (extra or {}).items():
                r = r.option(k, g.fill(v))
            rec["result"] = outcome(g, r.table(text), False)
        elif kind == "write":
            df = g.spark.createDataFrame([(100, "w")], "id bigint, data string")
            opts = {k: g.fill(v) for k, v in extra.get("options", {}).items()}
            if extra["how"] == "writeTo":
                w = df.writeTo(text)
                for k, v in opts.items():
                    w = w.option(k, v)
                w.append()
            else:
                w = df.write.format("iceberg").mode("append")
                for k, v in opts.items():
                    w = w.option(k, v)
                w.save(text)
            rec["result"] = "ok"
        elif kind == "conf":
            if extra is None:
                g.spark.conf.unset(text)
            else:
                g.spark.conf.set(text, g.fill(extra))
            rec["value"] = extra
            rec["result"] = "ok"
        elif kind == "java":
            rec["result"] = java_step(g, text)
    except Exception as e:
        rec["error"] = error(g, e)
    g.refresh()
    return rec


def java_step(g: Group, name: str) -> dict:
    """Steps Spark SQL cannot express: two writers racing on one table's refs (design R8)."""
    jvm = g.spark._jvm
    load = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable
    if name == "race-create-branch":
        # Both handles read the metadata before either commits, as two sessions' ALTER TABLE would.
        a = load(g.spark._jsparkSession, "cat.db.race")
        b = load(g.spark._jsparkSession, "cat.db.race")
        a.manageSnapshots().createBranch("r1").commit()
        try:
            b.manageSnapshots().createBranch("r2").commit()
            return {"second": "ok"}
        except Exception as e:
            return {"second": error(g, e)}
    if name == "race-same-branch":
        a = load(g.spark._jsparkSession, "cat.db.race")
        b = load(g.spark._jsparkSession, "cat.db.race")
        a.manageSnapshots().createBranch("same").commit()
        try:
            b.manageSnapshots().createBranch("same").commit()
            return {"second": "ok"}
        except Exception as e:
            return {"second": error(g, e)}
    if name == "race-transaction":
        # A transaction opened before another writer's commit keeps its base (design R8).
        a = load(g.spark._jsparkSession, "cat.db.race")
        b = load(g.spark._jsparkSession, "cat.db.race")
        txn = b.newTransaction()
        a.manageSnapshots().createBranch("t1").commit()
        try:
            txn.manageSnapshots().createBranch("t2").commit()
            txn.commitTransaction()
            return {"second": "ok"}
        except Exception as e:
            return {"second": error(g, e)}
    raise ValueError(name)


def sql(cid: str, text: str) -> tuple:
    return (cid, "sql", text, None)


REFS = (
    "SELECT name, type, snapshot_id, max_reference_age_in_ms, min_snapshots_to_keep, max_snapshot_age_in_ms "
    "FROM cat.db.t.refs ORDER BY name"
)


def refs(cid: str, table: str = "cat.db.t") -> tuple:
    return sql(cid, REFS.replace("cat.db.t.refs", f"{table}.refs"))


def groups() -> list[tuple[str, list[str], list[str], list[tuple]]]:
    """(name, tables, setup statements, cases)."""
    two = [
        "CREATE TABLE cat.db.t (id bigint, data string) USING iceberg",
        "INSERT INTO cat.db.t VALUES (1, 'a')",
        "INSERT INTO cat.db.t VALUES (2, 'b')",
    ]
    ddl = [
        sql("create-branch", "ALTER TABLE cat.db.t CREATE BRANCH b"),
        refs("create-branch.refs"),
        sql("create-branch.again", "ALTER TABLE cat.db.t CREATE BRANCH b"),
        sql("create-branch.if-not-exists", "ALTER TABLE cat.db.t CREATE BRANCH IF NOT EXISTS b"),
        sql(
            "create-or-replace-branch.retention",
            "ALTER TABLE cat.db.t CREATE OR REPLACE BRANCH b AS OF VERSION {S1} RETAIN 7 DAYS "
            "WITH SNAPSHOT RETENTION 3 SNAPSHOTS 2 DAYS",
        ),
        refs("create-or-replace-branch.retention.refs"),
        sql("replace-branch.keeps-retention", "ALTER TABLE cat.db.t REPLACE BRANCH b AS OF VERSION {S2}"),
        refs("replace-branch.keeps-retention.refs"),
        sql("replace-branch.new-retention", "ALTER TABLE cat.db.t REPLACE BRANCH b RETAIN 5 HOURS"),
        refs("replace-branch.new-retention.refs"),
        sql("replace-branch.missing", "ALTER TABLE cat.db.t REPLACE BRANCH nope"),
        sql(
            "create-branch.snapshot-retention-only",
            "ALTER TABLE cat.db.t CREATE BRANCH c WITH SNAPSHOT RETENTION 2 SNAPSHOTS",
        ),
        sql(
            "create-branch.snapshot-age-only", "ALTER TABLE cat.db.t CREATE BRANCH d WITH SNAPSHOT RETENTION 3 MINUTES"
        ),
        refs("create-branch.retention-forms.refs"),
        sql("create-branch.unknown-version", "ALTER TABLE cat.db.t CREATE BRANCH e AS OF VERSION 12345"),
        sql("create-branch.string-version", "ALTER TABLE cat.db.t CREATE BRANCH e AS OF VERSION 'b'"),
        sql("create-branch.retain-zero", "ALTER TABLE cat.db.t CREATE BRANCH e RETAIN 0 DAYS"),
        sql("create-branch.keep-zero", "ALTER TABLE cat.db.t CREATE BRANCH e WITH SNAPSHOT RETENTION 0 SNAPSHOTS"),
        sql("create-branch.age-zero", "ALTER TABLE cat.db.t CREATE BRANCH e WITH SNAPSHOT RETENTION 0 DAYS"),
        sql("create-branch.upper-case", "ALTER TABLE cat.db.t CREATE BRANCH `B`"),
        sql("create-branch.main", "ALTER TABLE cat.db.t CREATE BRANCH main"),
        sql("create-tag", "ALTER TABLE cat.db.t CREATE TAG x AS OF VERSION {S1} RETAIN 1 HOURS"),
        sql("create-tag.current", "ALTER TABLE cat.db.t CREATE TAG y"),
        refs("create-tag.refs"),
        sql("create-tag.again", "ALTER TABLE cat.db.t CREATE TAG x"),
        sql("create-tag.if-not-exists", "ALTER TABLE cat.db.t CREATE TAG IF NOT EXISTS x"),
        sql("create-tag.name-of-branch", "ALTER TABLE cat.db.t CREATE TAG b"),
        sql("create-branch.name-of-tag", "ALTER TABLE cat.db.t CREATE BRANCH x"),
        sql("create-tag.snapshot-retention", "ALTER TABLE cat.db.t CREATE TAG z WITH SNAPSHOT RETENTION 2 SNAPSHOTS"),
        sql("create-or-replace-tag", "ALTER TABLE cat.db.t CREATE OR REPLACE TAG x AS OF VERSION {S2}"),
        refs("create-or-replace-tag.refs"),
        sql("replace-tag.missing", "ALTER TABLE cat.db.t REPLACE TAG nope"),
        sql("replace-branch.of-tag", "ALTER TABLE cat.db.t REPLACE BRANCH x"),
        sql("replace-tag.of-branch", "ALTER TABLE cat.db.t REPLACE TAG b"),
        sql("create-or-replace-branch.of-tag", "ALTER TABLE cat.db.t CREATE OR REPLACE BRANCH x"),
        sql("create-or-replace-tag.of-branch", "ALTER TABLE cat.db.t CREATE OR REPLACE TAG b"),
        sql("drop-branch.of-tag", "ALTER TABLE cat.db.t DROP BRANCH x"),
        sql("drop-tag.of-branch", "ALTER TABLE cat.db.t DROP TAG b"),
        sql("drop-branch.main", "ALTER TABLE cat.db.t DROP BRANCH main"),
        sql("drop-branch.missing", "ALTER TABLE cat.db.t DROP BRANCH nope"),
        sql("drop-tag.missing", "ALTER TABLE cat.db.t DROP TAG nope"),
        sql("drop-branch.if-exists", "ALTER TABLE cat.db.t DROP BRANCH IF EXISTS nope"),
        sql("drop-tag.if-exists", "ALTER TABLE cat.db.t DROP TAG IF EXISTS nope"),
        sql("drop-branch", "ALTER TABLE cat.db.t DROP BRANCH c"),
        sql("drop-tag", "ALTER TABLE cat.db.t DROP TAG y"),
        refs("drop.refs"),
        sql("replace-branch.main", "ALTER TABLE cat.db.t REPLACE BRANCH main AS OF VERSION {S1}"),
        refs("replace-branch.main.refs"),
        sql("replace-branch.main.read", "SELECT * FROM cat.db.t ORDER BY id"),
        sql("create-branch.missing-table", "ALTER TABLE cat.db.nope CREATE BRANCH b"),
    ]
    empty = [
        sql("empty.create-branch", "ALTER TABLE cat.db.e CREATE BRANCH b"),
        sql("empty.snapshots", "SELECT snapshot_id, parent_id, operation FROM cat.db.e.snapshots"),
        refs("empty.refs", "cat.db.e"),
        sql("empty.read-branch", "SELECT * FROM cat.db.e.branch_b"),
        sql("empty.read", "SELECT * FROM cat.db.e"),
        sql("empty.create-tag", "ALTER TABLE cat.db.e2 CREATE TAG x"),
        sql("empty.create-branch-as-of", "ALTER TABLE cat.db.e2 CREATE BRANCH b AS OF VERSION 1"),
        sql("non-iceberg.create-branch", "ALTER TABLE default.p CREATE BRANCH b"),
        sql("non-iceberg.create-tag", "ALTER TABLE default.p CREATE TAG x"),
        sql("non-iceberg.drop-branch", "ALTER TABLE default.p DROP BRANCH b"),
    ]
    reads_setup = [
        *two,
        "ALTER TABLE cat.db.t ADD COLUMN extra int",
        "INSERT INTO cat.db.t VALUES (3, 'c', 30)",
        "ALTER TABLE cat.db.t CREATE BRANCH b AS OF VERSION {S1}",
        "ALTER TABLE cat.db.t CREATE TAG x AS OF VERSION {S2}",
        "INSERT INTO cat.db.t.branch_b VALUES (4, 'd', 40)",
    ]
    q = "SELECT * FROM "
    reads = [
        refs("reads.refs"),
        sql("read.current", q + "cat.db.t ORDER BY id"),
        sql("read.branch", q + "cat.db.t.branch_b ORDER BY id"),
        sql("read.branch-main", q + "cat.db.t.branch_main ORDER BY id"),
        sql("read.branch-of-tag", q + "cat.db.t.branch_x ORDER BY id"),
        sql("read.branch-missing", q + "cat.db.t.branch_nope"),
        sql("read.branch-upper", q + "cat.db.t.branch_B"),
        sql("read.branch-prefix-upper", q + "cat.db.t.BRANCH_b"),
        sql("read.tag", q + "cat.db.t.tag_x ORDER BY id"),
        sql("read.tag-of-branch", q + "cat.db.t.tag_b ORDER BY id"),
        sql("read.tag-numeric", q + "cat.db.t.tag_{S1} ORDER BY id"),
        sql("read.tag-missing", q + "cat.db.t.tag_nope"),
        sql("read.snapshot-id", q + "cat.db.t.snapshot_id_{S1} ORDER BY id"),
        sql("read.snapshot-id-unknown", q + "cat.db.t.snapshot_id_12345"),
        sql("read.snapshot-id-overflow", q + "cat.db.t.snapshot_id_99999999999999999999"),
        sql("read.at-timestamp", q + "cat.db.t.at_timestamp_{T2} ORDER BY id"),
        sql("read.at-timestamp-before", q + "cat.db.t.at_timestamp_1000"),
        sql("read.version-as-of-id", q + "cat.db.t VERSION AS OF {S1} ORDER BY id"),
        sql("read.version-as-of-id-string", q + "cat.db.t VERSION AS OF '{S1}' ORDER BY id"),
        sql("read.version-as-of-plus", q + "cat.db.t VERSION AS OF '+{S1}' ORDER BY id"),
        sql("read.version-as-of-branch", q + "cat.db.t VERSION AS OF 'b' ORDER BY id"),
        sql("read.version-as-of-tag", q + "cat.db.t VERSION AS OF 'x' ORDER BY id"),
        sql("read.version-as-of-main", q + "cat.db.t VERSION AS OF 'main' ORDER BY id"),
        sql("read.version-as-of-missing", q + "cat.db.t VERSION AS OF 'nope'"),
        sql("read.version-as-of-unknown-id", q + "cat.db.t VERSION AS OF 12345"),
        sql("read.system-version-as-of", q + "cat.db.t FOR SYSTEM_VERSION AS OF {S2} ORDER BY id"),
        sql("read.timestamp-as-of", q + "cat.db.t TIMESTAMP AS OF '{TS2}' ORDER BY id"),
        sql("read.system-time-as-of", q + "cat.db.t FOR SYSTEM_TIME AS OF '{TS1}' ORDER BY id"),
        sql("read.timestamp-as-of-before", q + "cat.db.t TIMESTAMP AS OF '1970-01-01 00:00:01'"),
        sql("read.timestamp-as-of-future", q + "cat.db.t TIMESTAMP AS OF '2999-01-01 00:00:00' ORDER BY id"),
        sql("read.branch-and-version", q + "cat.db.t.branch_b VERSION AS OF {S1}"),
        sql("read.tag-and-version", q + "cat.db.t.tag_x VERSION AS OF {S1}"),
        sql("read.snapshot-id-and-timestamp", q + "cat.db.t.snapshot_id_{S1} TIMESTAMP AS OF '{TS2}'"),
        sql("read.changelog", q + "cat.db.t.changelog"),
        sql(
            "read.three-spellings",
            "SELECT count(*) FROM cat.db.t.branch_b a JOIN cat.db.t VERSION AS OF 'b' c ON a.id = c.id "
            "JOIN cat.db.t.tag_b d ON a.id = d.id",
        ),
        sql(
            "read.version-join-current",
            "SELECT count(*) FROM cat.db.t VERSION AS OF {S1} a JOIN cat.db.t c ON a.id = c.id",
        ),
        sql("read.branch-except-current", "SELECT * FROM cat.db.t.branch_b EXCEPT SELECT * FROM cat.db.t ORDER BY id"),
        sql(
            "read.current-and-branch-main", "SELECT count(*) FROM cat.db.t a JOIN cat.db.t.branch_main c ON a.id = c.id"
        ),
        ("option.version-as-of", "read", "cat.db.t", {"versionAsOf": "{S1}"}),
        ("option.version-as-of-branch", "read", "cat.db.t", {"versionAsOf": "b"}),
        ("option.timestamp-as-of", "read", "cat.db.t", {"timestampAsOf": "{TS2}"}),
        ("option.timestamp-as-of-bad", "read", "cat.db.t", {"timestampAsOf": "not a time"}),
        ("option.snapshot-id", "read", "cat.db.t", {"snapshot-id": "{S1}"}),
        ("option.as-of-timestamp", "read", "cat.db.t", {"as-of-timestamp": "{T2}"}),
        ("option.branch", "read", "cat.db.t", {"branch": "b"}),
        ("option.tag", "read", "cat.db.t", {"tag": "x"}),
        ("option.branch-missing", "read", "cat.db.t", {"branch": "nope"}),
        ("option.tag-of-branch", "read", "cat.db.t", {"tag": "b"}),
        ("option.branch-and-tag", "read", "cat.db.t", {"branch": "b", "tag": "x"}),
        ("option.snapshot-id-and-branch", "read", "cat.db.t", {"snapshot-id": "{S1}", "branch": "b"}),
        ("option.branch-conflicts-identifier", "read", "cat.db.t.branch_b", {"branch": "main"}),
        ("option.branch-same-as-identifier", "read", "cat.db.t.branch_b", {"branch": "b"}),
        ("option.version-and-identifier", "read", "cat.db.t.branch_b", {"versionAsOf": "{S1}"}),
        ("option.version-and-snapshot-id", "read", "cat.db.t", {"versionAsOf": "{S1}", "snapshot-id": "{S1}"}),
    ]
    meta = []
    for m in METADATA:
        meta.append((f"meta.{m}", "sqlcount", f"SELECT * FROM cat.db.t.{m}", None))
        meta.append((f"meta.{m}.as-of", "sqlcount", f"SELECT * FROM cat.db.t.{m} VERSION AS OF {{S1}}", None))
        meta.append((f"meta.{m}.branch", "sqlcount", f"SELECT * FROM cat.db.t.{m} VERSION AS OF 'b'", None))
    meta += [
        sql("meta.refs.rows", "SELECT name, type, snapshot_id FROM cat.db.t.refs ORDER BY name"),
        sql(
            "meta.snapshots.rows",
            "SELECT snapshot_id, parent_id, operation FROM cat.db.t.snapshots ORDER BY committed_at",
        ),
        sql(
            "meta.history.rows",
            "SELECT snapshot_id, parent_id, is_current_ancestor FROM cat.db.t.history ORDER BY made_current_at",
        ),
        sql(
            "meta.files.as-of-branch", "SELECT record_count FROM cat.db.t.files VERSION AS OF 'b' ORDER BY record_count"
        ),
        sql("meta.files.as-of-tag", "SELECT record_count FROM cat.db.t.files VERSION AS OF 'x' ORDER BY record_count"),
        sql("meta.upper-case", "SELECT count(*) FROM cat.db.t.FILES"),
        sql("meta.partitions.unpartitioned", "SELECT * FROM cat.db.t.partitions"),
        ("meta.partitioned.files", "sqlcount", "SELECT * FROM cat.db.pt.files", None),
        ("meta.partitioned.partitions", "sqlcount", "SELECT * FROM cat.db.pt.partitions", None),
        sql(
            "meta.partitioned.partitions.rows",
            "SELECT partition, spec_id, record_count, file_count FROM cat.db.pt.partitions ORDER BY partition.p",
        ),
        sql("meta.readable-metrics", "SELECT readable_metrics FROM cat.db.pt.files ORDER BY partition.p"),
        ("meta.real-table-named-files", "sqlcount", "SELECT * FROM cat.db.t2.files", None),
        sql("meta.real-table-named-files.rows", "SELECT * FROM cat.db.t2.files"),
    ]
    meta_setup = [
        *reads_setup,
        "CREATE TABLE cat.db.pt (id bigint, p string) USING iceberg PARTITIONED BY (p)",
        "INSERT INTO cat.db.pt VALUES (1, 'a'), (2, 'b')",
        "CREATE TABLE cat.db.t2 (id bigint) USING iceberg",
        "INSERT INTO cat.db.t2 VALUES (1)",
        "CREATE NAMESPACE IF NOT EXISTS cat.db.t2",
        "CREATE TABLE cat.db.t2.files (only_column string) USING iceberg",
        "INSERT INTO cat.db.t2.files VALUES ('real table')",
    ]
    writes = [
        sql("write.insert-branch", "INSERT INTO cat.db.t.branch_b VALUES (5, 'e', 50)"),
        sql("write.insert-branch.read", "SELECT id FROM cat.db.t.branch_b ORDER BY id"),
        sql("write.insert-branch.main-unchanged", "SELECT id FROM cat.db.t ORDER BY id"),
        sql("write.insert-branch-missing", "INSERT INTO cat.db.t.branch_nope VALUES (6, 'f', 60)"),
        sql("write.insert-tag", "INSERT INTO cat.db.t.tag_x VALUES (6, 'f')"),
        sql("write.insert-tag-of-branch", "INSERT INTO cat.db.t.tag_b VALUES (7, 'g', 70)"),
        sql("write.insert-tag-of-branch.read", "SELECT id FROM cat.db.t.branch_b ORDER BY id"),
        sql("write.insert-branch-of-tag", "INSERT INTO cat.db.t.branch_x VALUES (6, 'f', 60)"),
        sql("write.insert-snapshot-id", "INSERT INTO cat.db.t.snapshot_id_{S1} VALUES (6, 'f')"),
        sql("write.insert-at-timestamp", "INSERT INTO cat.db.t.at_timestamp_{T2} VALUES (6, 'f')"),
        sql("write.delete-branch", "DELETE FROM cat.db.t.branch_b WHERE id = 1"),
        sql("write.delete-branch.read", "SELECT id FROM cat.db.t.branch_b ORDER BY id"),
        sql("write.delete-tag", "DELETE FROM cat.db.t.tag_x WHERE id = 1"),
        sql("write.delete-snapshot-id", "DELETE FROM cat.db.t.snapshot_id_{S1} WHERE id = 1"),
        sql("write.update-branch", "UPDATE cat.db.t.branch_b SET data = 'u' WHERE id = 4"),
        sql("write.update-branch.read", "SELECT id, data FROM cat.db.t.branch_b ORDER BY id"),
        sql("write.update-tag", "UPDATE cat.db.t.tag_x SET data = 'u'"),
        sql("write.update-at-timestamp", "UPDATE cat.db.t.at_timestamp_{T2} SET data = 'u'"),
        sql(
            "write.merge-branch",
            "MERGE INTO cat.db.t.branch_b AS tgt USING (SELECT 4L AS id, 'm' AS data) AS src ON tgt.id = src.id "
            "WHEN MATCHED THEN UPDATE SET data = src.data "
            "WHEN NOT MATCHED THEN INSERT (id, data) VALUES (src.id, src.data)",
        ),
        sql("write.merge-branch.read", "SELECT id, data FROM cat.db.t.branch_b ORDER BY id"),
        sql(
            "write.merge-tag",
            "MERGE INTO cat.db.t.tag_x AS tgt USING (SELECT 4L AS id) AS src ON tgt.id = src.id "
            "WHEN MATCHED THEN DELETE",
        ),
        sql("write.insert-overwrite-branch", "INSERT OVERWRITE cat.db.t.branch_b SELECT 9, 'o', 90"),
        sql("write.insert-overwrite-branch.read", "SELECT id FROM cat.db.t.branch_b ORDER BY id"),
        ("write.write-to-branch", "write", "cat.db.t.branch_b", {"how": "writeTo"}),
        ("write.write-to-tag", "write", "cat.db.t.tag_x", {"how": "writeTo"}),
        ("write.option-branch-new", "write", "cat.db.t", {"how": "save", "options": {"branch": "nb"}}),
        refs("write.option-branch-new.refs"),
        ("write.option-branch-tag", "write", "cat.db.t", {"how": "save", "options": {"branch": "x"}}),
        ("write.write-to-option-branch", "write", "cat.db.t", {"how": "writeTo", "options": {"branch": "nb2"}}),
        refs("write.write-to-option-branch.refs"),
        (
            "write.option-conflicts-identifier",
            "write",
            "cat.db.t.branch_b",
            {"how": "writeTo", "options": {"branch": "nb"}},
        ),
        ("wap.branch-not-enabled", "conf", "spark.wap.branch", "wb"),
        sql("wap.branch-not-enabled.insert", "INSERT INTO cat.db.t VALUES (11, 'k', 110)"),
        refs("wap.branch-not-enabled.refs"),
        sql("wap.enable", "ALTER TABLE cat.db.t SET TBLPROPERTIES ('write.wap.enabled' = 'true')"),
        sql("wap.branch.insert", "INSERT INTO cat.db.t VALUES (12, 'l', 120)"),
        refs("wap.branch.refs"),
        sql("wap.branch.read-main", "SELECT id FROM cat.db.t ORDER BY id"),
        sql("wap.branch.read-current", "SELECT id FROM cat.db.t.branch_wb ORDER BY id"),
        sql("wap.branch.identifier-wins", "INSERT INTO cat.db.t.branch_b VALUES (13, 'm', 130)"),
        sql("wap.branch.identifier-wins.read", "SELECT id FROM cat.db.t.branch_b ORDER BY id"),
        ("wap.id-and-branch", "conf", "spark.wap.id", "w1"),
        sql("wap.id-and-branch.insert", "INSERT INTO cat.db.t VALUES (14, 'n', 140)"),
        ("wap.branch-unset", "conf", "spark.wap.branch", None),
        sql("wap.id.insert", "INSERT INTO cat.db.t VALUES (15, 'o', 150)"),
        sql(
            "wap.id.snapshots",
            "SELECT snapshot_id, operation, summary['wap.id'] FROM cat.db.t.snapshots ORDER BY committed_at",
        ),
        sql("wap.id.read-main", "SELECT id FROM cat.db.t ORDER BY id"),
        ("wap.id-unset", "conf", "spark.wap.id", None),
        sql("wap.publish-changes", "CALL cat.system.publish_changes('db.t', 'w1')"),
        sql("wap.publish-changes.read", "SELECT id FROM cat.db.t ORDER BY id"),
        sql("wap.publish-changes.missing", "CALL cat.system.publish_changes('db.t', 'nope')"),
    ]
    procs_setup = [
        *two,
        "ALTER TABLE cat.db.t CREATE BRANCH b",
        "INSERT INTO cat.db.t.branch_b VALUES (3, 'c')",
        "INSERT INTO cat.db.t.branch_b VALUES (4, 'd')",
        "ALTER TABLE cat.db.t CREATE BRANCH side AS OF VERSION {S1}",
        "INSERT INTO cat.db.t.branch_side VALUES (5, 'e')",
        "ALTER TABLE cat.db.t CREATE TAG x AS OF VERSION {S1}",
    ]
    procs = [
        sql("proc.fast-forward", "CALL cat.system.fast_forward('db.t', 'main', 'b')"),
        refs("proc.fast-forward.refs"),
        sql("proc.fast-forward.named", "CALL cat.system.fast_forward(table => 'db.t', branch => 'nb', to => 'main')"),
        refs("proc.fast-forward.creates.refs"),
        sql("proc.fast-forward.not-ancestor", "CALL cat.system.fast_forward('db.t', 'main', 'side')"),
        sql("proc.fast-forward.to-missing", "CALL cat.system.fast_forward('db.t', 'main', 'nope')"),
        sql("proc.fast-forward.to-tag", "CALL cat.system.fast_forward('db.t', 'b', 'x')"),
        sql("proc.ancestors-of", "CALL cat.system.ancestors_of('db.t')"),
        sql("proc.ancestors-of.id", "CALL cat.system.ancestors_of('db.t', {S2})"),
        sql("proc.ancestors-of.unknown", "CALL cat.system.ancestors_of('db.t', 12345)"),
        sql("proc.rollback-to-snapshot", "CALL cat.system.rollback_to_snapshot('db.t', {S2})"),
        sql("proc.rollback-to-snapshot.read", "SELECT id FROM cat.db.t ORDER BY id"),
        sql("proc.rollback-to-snapshot.not-ancestor", "CALL cat.system.rollback_to_snapshot('db.t', {S5})"),
        sql("proc.rollback-to-snapshot.unknown", "CALL cat.system.rollback_to_snapshot('db.t', 12345)"),
        sql("proc.set-current-snapshot", "CALL cat.system.set_current_snapshot('db.t', {S5})"),
        sql("proc.set-current-snapshot.read", "SELECT id FROM cat.db.t ORDER BY id"),
        sql("proc.set-current-snapshot.ref", "CALL cat.system.set_current_snapshot(table => 'db.t', ref => 'b')"),
        sql(
            "proc.set-current-snapshot.both",
            "CALL cat.system.set_current_snapshot(table => 'db.t', snapshot_id => {S1}, ref => 'b')",
        ),
        sql("proc.set-current-snapshot.neither", "CALL cat.system.set_current_snapshot(table => 'db.t')"),
        sql(
            "proc.set-current-snapshot.ref-missing",
            "CALL cat.system.set_current_snapshot(table => 'db.t', ref => 'nope')",
        ),
        sql("proc.rollback-to-timestamp", "CALL cat.system.rollback_to_timestamp('db.t', TIMESTAMP '{TS2}')"),
        sql("proc.rollback-to-timestamp.read", "SELECT id FROM cat.db.t ORDER BY id"),
        sql(
            "proc.rollback-to-timestamp.before",
            "CALL cat.system.rollback_to_timestamp('db.t', TIMESTAMP '1970-01-01 00:00:01')",
        ),
        sql("proc.cherrypick", "CALL cat.system.cherrypick_snapshot('db.t', {S5})"),
        sql("proc.cherrypick.read", "SELECT id FROM cat.db.t ORDER BY id"),
        sql(
            "proc.cherrypick.snapshots",
            "SELECT snapshot_id, parent_id, operation, summary['source-snapshot-id'] "
            "FROM cat.db.t.snapshots ORDER BY committed_at",
        ),
        sql("proc.cherrypick.unknown", "CALL cat.system.cherrypick_snapshot('db.t', 12345)"),
        sql("proc.cherrypick.again", "CALL cat.system.cherrypick_snapshot('db.t', {S5})"),
        sql("proc.rollback-to-snapshot.after", "CALL cat.system.rollback_to_snapshot('db.t', {S2})"),
        sql("proc.fast-forward.main-missing-branch-to", "CALL cat.system.fast_forward('db.t', 'b', 'main')"),
        refs("proc.end.refs"),
        sql("proc.register-table", "CALL cat.system.register_table('db.reg', '/tmp/none/v1.metadata.json')"),
    ]
    race = [
        sql("race.setup.refs-before", REFS.replace("cat.db.t.refs", "cat.db.race.refs")),
        ("race.create-two-branches", "java", "race-create-branch", None),
        ("race.create-same-branch", "java", "race-same-branch", None),
        ("race.transaction", "java", "race-transaction", None),
        sql("race.refs-after", REFS.replace("cat.db.t.refs", "cat.db.race.refs")),
    ]
    agg = "SELECT count(*), count(d), min(d), max(d) FROM "
    push = [
        ("agg.zero", "explain", agg + "cat.db.f0", None),
        ("agg.neg-zero-and-zero", "explain", agg + "cat.db.f1", None),
        ("agg.neg-zero-only", "explain", agg + "cat.db.f6", None),
        ("agg.nan", "explain", agg + "cat.db.f2", None),
        ("agg.nan.min-only", "explain", "SELECT min(d) FROM cat.db.f2", None),
        ("agg.count-only.nan", "explain", "SELECT count(*), count(d) FROM cat.db.f2", None),
        ("agg.empty", "explain", agg + "cat.db.f3", None),
        ("agg.metrics-counts", "explain", agg + "cat.db.f4", None),
        ("agg.metrics-counts.count-only", "explain", "SELECT count(*), count(d) FROM cat.db.f4", None),
        ("agg.metrics-none", "explain", "SELECT count(*) FROM cat.db.f5", None),
        ("agg.string", "explain", "SELECT min(s), max(s) FROM cat.db.fp", None),
        ("agg.residual-filter", "explain", agg + "cat.db.f0 WHERE d > 0", None),
        ("agg.partition-filter", "explain", agg + "cat.db.fp WHERE p = 'a'", None),
        ("agg.partition-filter.after-evolution", "explain", agg + "cat.db.fe WHERE p = 'a'", None),
        ("agg.after-evolution", "explain", agg + "cat.db.fe", None),
        ("agg.group-by", "explain", "SELECT p, max(d) FROM cat.db.fp GROUP BY p ORDER BY p", None),
        ("agg.distinct", "explain", "SELECT count(DISTINCT d) FROM cat.db.f0", None),
        ("agg.expression", "explain", "SELECT max(d + 1) FROM cat.db.f0", None),
        ("agg.with-deletes", "explain", agg + "cat.db.fd", None),
        ("agg.branch", "explain", agg + "cat.db.f0.branch_b", None),
        ("agg.version-as-of", "explain", agg + "cat.db.f0 VERSION AS OF {S1}", None),
        ("agg.option-off", "conf", "spark.sql.iceberg.aggregate-push-down.enabled", "false"),
        ("agg.option-off.zero", "explain", agg + "cat.db.f1", None),
        ("agg.option-on", "conf", "spark.sql.iceberg.aggregate-push-down.enabled", None),
    ]
    tbl = "(d double) USING iceberg"
    push_setup = [
        f"CREATE TABLE cat.db.f0 {tbl}",
        "INSERT INTO cat.db.f0 VALUES (0.0D)",
        "INSERT INTO cat.db.f0 VALUES (1.5D)",
        "ALTER TABLE cat.db.f0 CREATE BRANCH b AS OF VERSION {S1}",
        f"CREATE TABLE cat.db.f1 {tbl}",
        "INSERT INTO cat.db.f1 VALUES (-0.0D), (0.0D)",
        f"CREATE TABLE cat.db.f6 {tbl}",
        "INSERT INTO cat.db.f6 VALUES (-0.0D)",
        f"CREATE TABLE cat.db.f2 {tbl}",
        "INSERT INTO cat.db.f2 VALUES (1.0D), (CAST('NaN' AS DOUBLE)), (NULL)",
        f"CREATE TABLE cat.db.f3 {tbl}",
        f"CREATE TABLE cat.db.f4 {tbl} TBLPROPERTIES ('write.metadata.metrics.default' = 'counts')",
        "INSERT INTO cat.db.f4 VALUES (1.0D), (NULL)",
        f"CREATE TABLE cat.db.f5 {tbl} TBLPROPERTIES ('write.metadata.metrics.default' = 'none')",
        "INSERT INTO cat.db.f5 VALUES (1.0D)",
        "CREATE TABLE cat.db.fp (d double, s string, p string) USING iceberg PARTITIONED BY (p)",
        "INSERT INTO cat.db.fp VALUES (1.0D, 'x', 'a'), (2.0D, 'y', 'b')",
        "CREATE TABLE cat.db.fe (d double, p string) USING iceberg",
        "INSERT INTO cat.db.fe VALUES (1.0D, 'a'), (2.0D, 'b')",
        "ALTER TABLE cat.db.fe ADD PARTITION FIELD p",
        "INSERT INTO cat.db.fe VALUES (3.0D, 'a')",
        f"CREATE TABLE cat.db.fd {tbl} TBLPROPERTIES ('format-version' = '2', 'write.delete.mode' = 'merge-on-read')",
        "INSERT INTO cat.db.fd VALUES (1.0D), (2.0D)",
        "DELETE FROM cat.db.fd WHERE d = 2.0D",
    ]
    return [
        ("ddl", ["cat.db.t"], two, ddl),
        (
            "empty",
            ["cat.db.e", "cat.db.e2"],
            [
                "CREATE TABLE cat.db.e (id bigint) USING iceberg",
                "CREATE TABLE cat.db.e2 (id bigint) USING iceberg",
                "CREATE TABLE default.p (id int) USING parquet",
            ],
            empty,
        ),
        ("reads", ["cat.db.t"], reads_setup, reads),
        ("meta", ["cat.db.t", "cat.db.pt", "cat.db.t2"], meta_setup, meta),
        ("writes", ["cat.db.t"], reads_setup, writes),
        ("procs", ["cat.db.t"], procs_setup, procs),
        (
            "race",
            ["cat.db.race"],
            ["CREATE TABLE cat.db.race (id bigint) USING iceberg", "INSERT INTO cat.db.race VALUES (1)"],
            race,
        ),
        ("push", ["cat.db.f0", "cat.db.f1", "cat.db.f2", "cat.db.f6", "cat.db.fd"], push_setup, push),
    ]


def reset(spark: SparkSession) -> None:
    # The Hadoop catalog refuses CASCADE on a namespace that holds tables, and its table cache is off, so the
    # warehouse is simply removed.
    shutil.rmtree(WH, ignore_errors=True)
    spark.sql("DROP TABLE IF EXISTS default.p")
    spark.sql("CREATE NAMESPACE cat.db")
    for k in ("spark.wap.branch", "spark.wap.id", "spark.sql.iceberg.aggregate-push-down.enabled"):
        spark.conf.unset(k)


def main() -> None:
    out_path = sys.argv[1]
    spark = (
        SparkSession.builder.config(
            "spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
        )
        .config("spark.sql.catalog.cat", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.cat.type", "hadoop")
        .config("spark.sql.catalog.cat.warehouse", WH)
        .config("spark.sql.catalog.cat.cache-enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.warehouse.dir", WH + "-spark")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    result = {
        "format_version": FORMAT_VERSION,
        "generator": "tests/scripts/gen_iceberg_refs_goldens.py",
        "spark": spark.version,
        "iceberg": "1.12.0",
        "catalog": "hadoop",
        "groups": [],
    }
    for name, tables, setup, cases in groups():
        reset(spark)
        g = Group(spark, name, tables)
        done_setup = []
        for stmt in setup:
            # A distinct commit millisecond per snapshot keeps the names and `at_timestamp_` cases unambiguous.
            time.sleep(0.02)
            entry: dict = {"sql": g.mask_text(stmt)}
            try:
                spark.sql(g.fill(stmt))
            except Exception as e:
                entry["error"] = error(g, e)
            g.refresh()
            done_setup.append(entry)
        time.sleep(0.02)
        result["groups"].append({"name": name, "setup": done_setup, "cases": [run_case(g, c) for c in cases]})
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(result, f, indent=1, sort_keys=False)
        f.write("\n")
    spark.stop()


if __name__ == "__main__":
    main()
