# SPDX-License-Identifier: Apache-2.0
"""Oracle for Krishiv's own Delta commit path (B8): Spark 4.2.0 + delta-spark 4.4.1.

Each part writes ``OWN-COMMIT-<part>.json``, copied to ``tests/fixtures/delta-4.4.1/own-commit/``:

- protocol: writer 3-6 tables, features in use, the upgrade to writer 7, in-commit timestamps
- invariants: ``delta.invariants`` columns, top level and in a struct
- blind: ``isBlindAppend`` of each statement
- cdf: which overwrites write ``cdc`` files
- checkpoint: what a checkpoint holds
- last_checkpoint: what a reader does with a wrong or missing checksum

    docker run --rm --user "$(id -u)" -e HOME=/tmp -e TZ=UTC -v "$OUT":/out -v "$PWD/tests/scripts":/scripts:ro \
      -v /etc/passwd:/etc/passwd:ro -v /etc/group:/etc/group:ro \
      --entrypoint /opt/spark/bin/spark-submit apache/spark:4.2.0 --driver-memory 3g \
      --packages io.delta:delta-spark_2.13:4.4.1 --conf spark.jars.ivy=/tmp/ivy --conf spark.ui.enabled=false \
      /scripts/gen_delta_own_commit.py /out [part ...]
"""

import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from gen_delta_fixtures import log_actions, oracle_error, session

out = sys.argv[1]
parts = sys.argv[2:] or ["protocol", "blind", "cdf", "checkpoint", "last_checkpoint", "invariants"]
spark = session()
spark.sparkContext.setLogLevel("ERROR")


class Case:
    def __init__(self, part, name):
        self.path = os.path.join(out, "tables", part, name)
        self.t = f"delta.`{self.path}`"
        self.rec = {"name": name, "steps": []}

    def do(self, what, conf=None):
        for k, v in (conf or {}).items():
            spark.conf.set(k, v)
        step = {"do": what if isinstance(what, str) else what.__name__, "conf": conf or {}}
        try:
            if callable(what):
                what(self.path)
            else:
                spark.sql(what.replace("$T", self.t))
            step["ok"] = True
        except Exception as e:
            step["ok"] = False
            step["error"] = oracle_error(e, self.path)
            if "condition" not in step["error"]:
                step["raw"] = str(e)[:1500]
        for k in conf or {}:
            spark.conf.unset(k)
        self.rec["steps"].append(step)
        return self

    def end(self):
        if os.path.isdir(os.path.join(self.path, "_delta_log")):
            self.rec["log"] = log_actions(self.path)
        try:
            self.rec["rows"] = spark.read.format("delta").load(self.path).count()
        except Exception as e:
            self.rec["read_error"] = oracle_error(e, self.path)
        return self.rec


def legacy(w, extra=""):
    r = 2 if w >= 5 else 1
    return f"TBLPROPERTIES ('delta.minReaderVersion'='{r}','delta.minWriterVersion'='{w}'{extra})"


def protocol():
    cases = []
    for w in (2, 3, 4, 5, 6):
        ex = ",'delta.columnMapping.mode'='name'" if w == 5 else ""
        c = Case("protocol", f"plain_w{w}")
        c.do(f"CREATE TABLE $T (id INT, s STRING) USING delta {legacy(w, ex)}")
        c.do("INSERT INTO $T VALUES (1,'a')").do("INSERT OVERWRITE $T VALUES (2,'b')")
        cases.append(c.end())
        c = Case("protocol", f"ict_w{w}")
        c.do(f"CREATE TABLE $T (id INT, s STRING) USING delta {legacy(w, ex)}")
        c.do("ALTER TABLE $T SET TBLPROPERTIES ('delta.enableInCommitTimestamps'='true')")
        c.do("INSERT INTO $T VALUES (1,'a')")
        cases.append(c.end())
    ups = {
        "min7": "'delta.minWriterVersion'='7'",
        "min7_r3": "'delta.minReaderVersion'='3','delta.minWriterVersion'='7'",
        "dv": "'delta.enableDeletionVectors'='true'",
        "domain": "'delta.feature.domainMetadata'='supported'",
    }
    for w in (2, 4, 6):
        for k, p in ups.items():
            c = Case("protocol", f"up_w{w}_{k}")
            c.do(f"CREATE TABLE $T (id INT, s STRING) USING delta {legacy(w)}")
            c.do(f"ALTER TABLE $T SET TBLPROPERTIES ({p})").do("INSERT INTO $T VALUES (1,'a')")
            cases.append(c.end())
    for w in (3, 6):
        for up in (False, True):
            c = Case("protocol", f"check_w{w}{'_up' if up else ''}")
            c.do(f"CREATE TABLE $T (id INT, s STRUCT<x: INT>) USING delta {legacy(w)}")
            c.do("ALTER TABLE $T ADD CONSTRAINT pos CHECK (s.x > 0)")
            if up:
                c.do("ALTER TABLE $T SET TBLPROPERTIES ('delta.feature.domainMetadata'='supported')")
            c.do("INSERT INTO $T SELECT 1, named_struct('x', 1)").do("INSERT INTO $T SELECT 2, named_struct('x', -1)")
            cases.append(c.end())
    from delta.tables import DeltaTable, IdentityGenerator

    def generated(p):
        (
            DeltaTable.create(spark)
            .location(p)
            .addColumn("id", "INT")
            .addColumn("g", "INT", generatedAlwaysAs="id + 1")
            .execute()
        )

    def identity(p):
        (
            DeltaTable.create(spark)
            .location(p)
            .addColumn("id", "INT")
            .addColumn("g", "BIGINT", generatedAlwaysAs=IdentityGenerator())
            .execute()
        )

    c = Case("protocol", "generated").do(generated)
    c.do("INSERT INTO $T (id) VALUES (1)").do("INSERT INTO $T (id, g) VALUES (1, 5)")
    cases.append(c.end())
    c = Case("protocol", "identity").do(identity)
    c.do("INSERT INTO $T (id) VALUES (1)").do("INSERT INTO $T (id, g) VALUES (1, 5)")
    cases.append(c.end())
    c = Case("protocol", "append_only")
    c.do(
        "CREATE TABLE $T (id INT) USING delta "
        "TBLPROPERTIES ('delta.appendOnly'='true','delta.minWriterVersion'='4','delta.minReaderVersion'='1')"
    )
    c.do("INSERT INTO $T VALUES (1)").do("INSERT OVERWRITE $T VALUES (2)").do("DELETE FROM $T WHERE id=1")
    cases.append(c.end())
    return cases


def blind():
    c = Case("blind", "ops")
    c.do("CREATE TABLE $T (id INT, p INT) USING delta PARTITIONED BY (p)")
    for q in (
        "INSERT INTO $T VALUES (1,1),(2,2)",
        "INSERT INTO $T SELECT id+10, p FROM $T",
        "INSERT INTO $T SELECT id+20, p FROM $T WHERE p=1",
        "INSERT INTO $T SELECT id+30, p FROM $T WHERE false",
        "INSERT OVERWRITE $T VALUES (3,1),(4,2)",
        "INSERT INTO $T REPLACE WHERE p=1 VALUES (5,1)",
        "DELETE FROM $T WHERE id=5",
        "DELETE FROM $T WHERE id=999",
        "INSERT INTO $T VALUES (6,1)",
        "UPDATE $T SET id=7 WHERE id=6",
        "MERGE INTO $T t USING (SELECT 100 id, 1 p) s ON t.id=s.id WHEN NOT MATCHED THEN INSERT *",
        "OPTIMIZE $T",
        "ALTER TABLE $T SET TBLPROPERTIES ('a'='b')",
        "DELETE FROM $T",
    ):
        c.do(q)
    c.do("INSERT OVERWRITE $T VALUES (8,1)", {"spark.sql.sources.partitionOverwriteMode": "dynamic"})
    return [c.end()]


def cdf():
    cases = []
    ops = {
        "full": ("INSERT OVERWRITE $T VALUES (9,1)", {}),
        "dynamic": ("INSERT OVERWRITE $T VALUES (9,1)", {"spark.sql.sources.partitionOverwriteMode": "dynamic"}),
        "replace_where_part": ("INSERT INTO $T REPLACE WHERE p=1 VALUES (9,1)", {}),
        "replace_where_data": ("INSERT INTO $T REPLACE WHERE id=1 VALUES (1,5)", {}),
        "delete_part": ("DELETE FROM $T WHERE p=1", {}),
        "delete_row": ("DELETE FROM $T WHERE id=1", {}),
        "update": ("UPDATE $T SET id=50 WHERE id=1", {}),
        "truncate": ("DELETE FROM $T", {}),
        "merge_insert": (
            "MERGE INTO $T t USING (SELECT 100 id, 1 p) s ON t.id=s.id WHEN NOT MATCHED THEN INSERT *",
            {},
        ),
    }
    for name, (q, conf) in ops.items():
        c = Case("cdf", name)
        c.do(
            "CREATE TABLE $T (id INT, p INT) USING delta PARTITIONED BY (p) "
            "TBLPROPERTIES ('delta.enableChangeDataFeed'='true','delta.enableDeletionVectors'='false')"
        )
        c.do("INSERT INTO $T VALUES (1,1),(2,1),(3,2)").do(q, conf)
        rec = c.end()
        feed = (
            spark.read.format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", 2)
            .load(c.path)
            .select("id", "p", "_change_type")
            .orderBy("id", "p", "_change_type")
        )
        try:
            rec["feed"] = [list(r) for r in feed.collect()]
        except Exception as e:
            rec["feed_error"] = oracle_error(e, c.path)
        cases.append(rec)
    return cases


def checkpoint():
    cases = []
    props = {
        "default": "",
        "struct": ",'delta.checkpoint.writeStatsAsStruct'='true','delta.checkpoint.writeStatsAsJson'='false'",
        "both": ",'delta.checkpoint.writeStatsAsStruct'='true'",
        "neither": ",'delta.checkpoint.writeStatsAsStruct'='false','delta.checkpoint.writeStatsAsJson'='false'",
        "mapped_w5": ",'delta.columnMapping.mode'='name'",
        "expired": ",'delta.setTransactionRetentionDuration'='interval 1 second',"
        "'delta.deletedFileRetentionDuration'='interval 1 second'",
    }
    for name, p in props.items():
        col = "`a b`" if name == "mapped_w5" else "ab"
        c = Case("checkpoint", name)
        c.do(
            f"CREATE TABLE $T (id INT, {col} STRING, p INT) USING delta PARTITIONED BY (p) "
            f"{legacy(5 if name == 'mapped_w5' else 4, p)}"
        )

        def txn(path, col=col):
            (
                spark.createDataFrame([(1, "x", 1)], f"id INT, {col} STRING, p INT")
                .write.format("delta")
                .mode("append")
                .option("txnAppId", "app")
                .option("txnVersion", 7)
                .save(path)
            )

        c.do(txn).do("INSERT INTO $T VALUES (2,'y',2)").do("DELETE FROM $T WHERE p=2")
        if name == "expired":
            time.sleep(3)

        def make(path):
            log = spark._jvm.org.apache.spark.sql.delta.DeltaLog.forTable(spark._jsparkSession, path)
            log.checkpoint()

        c.do(make)
        rec = c.end()
        for st in rec["steps"]:
            if not st["ok"]:
                print("STEPFAIL", name, json.dumps(st, default=str)[:600], flush=True)
        log = os.path.join(c.path, "_delta_log")
        files = sorted(
            f for f in os.listdir(log) if ".checkpoint" in f and f.endswith("parquet") and not f.startswith(".")
        )
        rec["files"] = files
        with open(os.path.join(log, "_last_checkpoint")) as f:
            last = json.load(f)
        last.pop("checkpointSchema", None)
        rec["last_checkpoint"] = last
        df = spark.read.parquet(*[os.path.join(log, f) for f in files])
        rec["schema"] = df.schema.simpleString()
        rec["actions"] = [json.loads(r) for r in df.toJSON().collect()]
        cases.append(rec)
    return cases


def last_checkpoint():
    """What a reader does with a ``_last_checkpoint`` whose checksum is there, absent or wrong."""
    delta_log = spark._jvm.org.apache.spark.sql.delta.DeltaLog

    def edit(kind):
        def f(last):
            if kind == "no_checksum":
                last.pop("checksum")
            elif kind == "required_only":
                last = {k: last[k] for k in ("version", "size")}
            elif kind == "wrong_checksum":
                last["checksum"] = "0" * 32
            elif kind == "stale_checksum":
                last["size"] += 1
            elif kind == "missing_version":
                last = {"version": 99, "size": 1}
            return last

        return f

    cases = []
    for kind in (
        "as_written",
        "no_checksum",
        "required_only",
        "wrong_checksum",
        "stale_checksum",
        "missing_version",
        "not_json",
        "no_file",
    ):
        c = Case("last_checkpoint", kind)
        c.do("CREATE TABLE $T (id INT) USING delta")
        for i in range(4):
            c.do(f"INSERT INTO $T VALUES ({i})")
            if i in (1, 3):
                delta_log.forTable(spark._jsparkSession, c.path).checkpoint()
        c.do("INSERT INTO $T VALUES (4)")
        p = os.path.join(c.path, "_delta_log", "_last_checkpoint")
        with open(p) as f:
            last = json.load(f)
        rec = {"name": kind, "written_keys": sorted(last)}
        os.remove(p)
        crc = os.path.join(c.path, "_delta_log", "._last_checkpoint.crc")
        if os.path.exists(crc):
            os.remove(crc)
        if kind != "no_file":
            with open(p, "w") as f:
                f.write("{" if kind == "not_json" else json.dumps(edit(kind)(last)))
        delta_log.clearCache()
        t0 = time.time()
        try:
            log = delta_log.forTable(spark._jsparkSession, c.path)
            info = log.readLastCheckpointFile()
            rec["hint"] = info.get().toString()[:200] if info.isDefined() else None
            rec["hint_seconds"] = round(time.time() - t0, 1)
            snap = log.update(False, spark._jvm.scala.Option.empty(), spark._jvm.scala.Option.empty())
            rec["version"] = snap.version()
            rec["checkpoint_used"] = snap.logSegment().checkpointProvider().version()
        except Exception as e:
            rec["probe_error"] = str(e)[:600]
        delta_log.clearCache()
        c.do("INSERT INTO $T VALUES (5)")
        rec["insert"] = c.rec["steps"][-1]
        try:
            rec["rows"] = sorted(r[0] for r in spark.read.format("delta").load(c.path).collect())
        except Exception as e:
            rec["read_error"] = str(e)[:600]
        cases.append(rec)
    return cases


def invariants():
    """Columns with ``delta.invariants``: top level and in a struct, writer 2, 3, 6 and 7."""
    from delta.tables import DeltaTable
    from pyspark.sql.types import IntegerType, StructField, StructType

    def field(name, expr):
        return StructField(
            name, IntegerType(), True, {"delta.invariants": json.dumps({"expression": {"expression": expr}})}
        )

    cases = []
    for nested in (False, True):
        for w in (None, 2, 3, 6):
            for up in (False, True):

                def create(p, w=w, nested=nested):
                    col = StructField("s", StructType([field("x", "s.x > 0")])) if nested else field("x", "x > 0")
                    b = (
                        DeltaTable.create(spark)
                        .location(p)
                        .addColumns(StructType([StructField("id", IntegerType()), col]))
                    )
                    if w:
                        b = b.property("delta.minReaderVersion", "1").property("delta.minWriterVersion", str(w))
                    b.execute()

                c = Case("invariants", f"{'nested' if nested else 'top'}_w{w or 'default'}{'_up' if up else ''}")
                c.do(create)
                if up:
                    c.do("ALTER TABLE $T SET TBLPROPERTIES ('delta.feature.domainMetadata'='supported')")
                val = "named_struct('x', {})" if nested else "{}"
                for i, v in enumerate(("1", "-1", "CAST(NULL AS INT)")):
                    c.do(f"INSERT INTO $T SELECT {i}, " + val.format(v))
                cases.append(c.end())
    return cases


failed = []
for part in parts:
    t0 = time.time()
    try:
        result = {"part": part, "cases": globals()[part]()}
    except Exception as e:
        # The golden of an earlier good run stays.
        failed.append(part)
        print("PART", part, round(time.time() - t0), "s", repr(e)[:2000], flush=True)
        continue
    with open(os.path.join(out, f"OWN-COMMIT-{part}.json"), "w") as f:
        json.dump(result, f, indent=1, default=str)
    print("PART", part, round(time.time() - t0), "s ok", flush=True)
if failed:
    sys.exit(f"failed parts: {failed}")
