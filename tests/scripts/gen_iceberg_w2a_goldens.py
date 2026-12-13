# SPDX-License-Identifier: Apache-2.0
"""W2a goldens (design ``0.4-W2-iceberg-v3.md`` section 9: G7, G8, G11, G12) from a real Spark 4.1 + Iceberg 1.12.0 run.

``rewrite_data_files`` with ``partial-progress.*``, ``max-concurrent-file-group-rewrites`` and
``remove-dangling-deletes``; ``rewrite_position_delete_files`` on v2 and on a v3 table upgraded from v2; and the
validation of a rewrite commit with and without ``use-starting-sequence-number`` against a concurrent equality
delete, position delete or deletion vector. The last group drives the Java ``RewriteFiles`` API the way
``RewriteDataFilesCommitManager.commitFileGroups`` does (``validateFromSnapshot(start)``, and
``dataSequenceNumber(start's)`` when the option is true), with the concurrent delete committed in between.

Each scenario builds its table in a Hadoop catalog, runs its statements and records per statement the procedure's
output row or the error, the snapshots the statement added (operation and summary counts: sizes, ids and app
fields are dropped, they depend on the writer and the run), the live files (content, partition, record count, format)
and, where a scenario asks, the rows. Krishiv tests build the same tables and compare counts and texts, not bytes.

Run (no container needed; any writable warehouse directory):

    JAVA_HOME=<jdk 17+> <spark-4.1.x>/bin/spark-submit --master 'local[1]' \
        --jars iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
        tests/scripts/gen_iceberg_w2a_goldens.py "$(mktemp -d)" tests/fixtures/iceberg-1.12.0/w2a_goldens.json
"""

import json
import shutil
import sys
from typing import Any

from pyspark.sql import SparkSession

WH = sys.argv[1]
OUT = sys.argv[2]

spark = (
    SparkSession.builder.appName("w2a-goldens")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.c", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.c.type", "hadoop")
    .config("spark.sql.catalog.c.warehouse", "file://" + WH)
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.default.parallelism", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("OFF")
jvm = spark._jvm
spark.sql("CREATE NAMESPACE IF NOT EXISTS c.db")

MOR = "'write.delete.mode'='merge-on-read', 'write.update.mode'='merge-on-read', 'write.merge.mode'='merge-on-read'"
DROPPED = ("app-id", "app-name", "spark.app.id", "engine-name", "engine-version", "iceberg-version")


def sql(text: str) -> list:
    return spark.sql(text).collect()


def summary(d: dict) -> dict:
    return {k: v for k, v in sorted(d.items()) if k not in DROPPED and "size" not in k}


def snapshot_count(t: str) -> int:
    return sql(f"SELECT count(*) AS n FROM c.db.{t}.snapshots")[0].n


def snapshots_since(t: str, n: int) -> list:
    rows = sql(f"SELECT operation, summary FROM c.db.{t}.snapshots ORDER BY committed_at")
    return [{"operation": r.operation, "summary": summary(r.summary)} for r in rows[n:]]


def live(t: str) -> list:
    rows = sql(
        f"SELECT content, partition, record_count, file_format FROM c.db.{t}.files "
        "ORDER BY content, partition, record_count, file_format"
    )
    return [
        {
            "content": r.content,
            "partition": r.partition.asDict() if r.partition is not None else None,
            "record_count": r.record_count,
            "file_format": r.file_format,
        }
        for r in rows
    ]


def table_rows(t: str) -> list:
    return [list(r) for r in sql(f"SELECT * FROM c.db.{t} ORDER BY 1")]


def error_text(e: Exception) -> dict:
    je = getattr(e, "java_exception", None)
    if je is not None:
        msg = str(je.getMessage()).replace("file:" + WH, "/wh").replace(WH, "/wh")
        return {"class": str(je.getClass().getName()), "message": msg}
    return {"class": type(e).__name__, "message": str(e).split("\n")[0].replace(WH, "/wh")}


def step(t: str, text: str, *, with_rows: bool = False) -> dict:
    n = snapshot_count(t)
    rec: dict[str, Any] = {"sql": text}
    try:
        rec["row"] = [r.asDict() for r in sql(text)]
    except Exception as e:
        rec["error"] = error_text(e)
    rec["snapshots_added"] = snapshots_since(t, n)
    rec["live_files"] = live(t)
    if with_rows:
        rec["rows"] = table_rows(t)
    return rec


def jtable(t: str) -> Any:
    return jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, "c.db." + t)


def eq_delete(t: str, p: int | None, ids: list[int]) -> None:
    """Commit an equality delete on ``id`` (an INT column: py4j passes small ints as Integer)."""
    tbl = jtable(t)
    tbl.refresh()
    schema = tbl.schema()
    del_schema = schema.select(["id"])
    field_ids = spark.sparkContext._gateway.new_array(jvm.int, 1)
    field_ids[0] = schema.findField("id").fieldId()
    factory = (
        jvm.org.apache.iceberg.data.GenericFileWriterFactory.Builder(tbl)
        .equalityFieldIds(field_ids)
        .equalityDeleteRowSchema(del_schema)
        .build()
    )
    spec = tbl.spec()
    name = f"eq-delete-{t}-{'-'.join(map(str, ids))}.parquet"
    if spec.isUnpartitioned():
        part = None
        path = tbl.locationProvider().newDataLocation(name)
    else:
        part = jvm.org.apache.iceberg.data.GenericRecord.create(spec.partitionType())
        part.set(0, p)
        path = tbl.locationProvider().newDataLocation(spec, part, name)
    out = jvm.org.apache.iceberg.encryption.EncryptedFiles.plainAsEncryptedOutput(tbl.io().newOutputFile(path))
    w = factory.newEqualityDeleteWriter(out, spec, part)
    for i in ids:
        r = jvm.org.apache.iceberg.data.GenericRecord.create(del_schema)
        r.set(0, i)
        w.write(r)
    w.close()
    tbl.newRowDelta().addDeletes(w.toDeleteFile()).commit()


def create(t: str, *, partitioned: bool = True, version: int = 2, props: str = MOR) -> None:
    part = " PARTITIONED BY (p)" if partitioned else ""
    cols = "(id INT, p INT)" if partitioned else "(id INT)"
    extra = f", {props}" if props else ""
    sql(f"CREATE TABLE c.db.{t} {cols} USING iceberg{part} TBLPROPERTIES ('format-version'='{version}'{extra})")


def rdf(t: str, options: dict[str, str], where: str | None = None) -> str:
    opts = ", ".join(f"'{k}', '{v}'" for k, v in options.items())
    w = f", where => '{where}'" if where else ""
    return f"CALL c.system.rewrite_data_files(table => 'db.{t}', options => map({opts}){w})"


def rpdf(t: str, options: dict[str, str] | None = None, where: str | None = None) -> str:
    o = ", options => map(" + ", ".join(f"'{k}', '{v}'" for k, v in options.items()) + ")" if options else ""
    w = f", where => '{where}'" if where else ""
    return f"CALL c.system.rewrite_position_delete_files(table => 'db.{t}'{o}{w})"


def partial_progress() -> dict:
    """G7: four partitions of three files each, ``max-commits`` 2 -> two REPLACE commits of two groups."""
    out: dict[str, Any] = {}
    create("pp4", props="")
    for i in range(3):
        sql("INSERT INTO c.db.pp4 VALUES " + ",".join(f"({i * 10 + p},{p})" for p in range(4)))
    opts = {"partial-progress.enabled": "true", "partial-progress.max-commits": "2", "min-input-files": "2"}
    out["max_commits_2_of_4_groups"] = step("pp4", rdf("pp4", opts), with_rows=True)
    create("pp3", props="")
    for i in range(3):
        sql("INSERT INTO c.db.pp3 VALUES " + ",".join(f"({i * 10 + p},{p})" for p in range(3)))
    opts = {"partial-progress.enabled": "true", "partial-progress.max-commits": "10", "min-input-files": "2"}
    out["max_commits_10_of_3_groups"] = step("pp3", rdf("pp3", opts))
    create("ppe", props="")
    for i in range(3):
        sql(f"INSERT INTO c.db.ppe VALUES ({i}, 0)")
    pp = {"partial-progress.enabled": "true"}
    out["max_commits_0"] = step("ppe", rdf("ppe", {**pp, "partial-progress.max-commits": "0"}))
    out["max_commits_0_without_enabled"] = step("ppe", rdf("ppe", {"partial-progress.max-commits": "0"}))
    out["concurrency_0"] = step("ppe", rdf("ppe", {"max-concurrent-file-group-rewrites": "0"}))
    out["max_failed_commits_negative"] = step(
        "ppe", rdf("ppe", {**pp, "partial-progress.max-failed-commits": "-1", "min-input-files": "2"})
    )
    # 5 groups, max-commits 4: groupsPerCommit = ceil(5 / 4) = 2, so 3 commits; Java's failedCommits is
    # min(groups, max-commits) - succeeded commits = 1 with nothing failing (RewriteDataFilesSparkAction:362-363).
    for limit in ("0", None):
        t = "pp5_" + ("f0" if limit else "default")
        create(t, props="")
        for i in range(2):
            sql(f"INSERT INTO c.db.{t} VALUES " + ",".join(f"({i * 10 + p},{p})" for p in range(5)))
        opts = {"partial-progress.enabled": "true", "partial-progress.max-commits": "4", "min-input-files": "2"}
        if limit:
            opts["partial-progress.max-failed-commits"] = limit
        key = "five_groups_max_commits_4_max_failed_0" if limit else "five_groups_max_commits_4"
        out[key] = step(t, rdf(t, opts), with_rows=True)
    return out


def position_deletes() -> dict:
    """G8: ``rewrite_position_delete_files`` on v2, with dangling positions, and on a v3 table upgraded from v2."""
    out: dict[str, Any] = {}
    create("pd2")
    sql("INSERT INTO c.db.pd2 VALUES " + ",".join(f"({i},{i % 2})" for i in range(20)))
    sql("INSERT INTO c.db.pd2 VALUES " + ",".join(f"({i},{i % 2})" for i in range(100, 110)))
    for k in (0, 1, 2, 3, 101):
        sql(f"DELETE FROM c.db.pd2 WHERE id = {k}")
    out["v2_before"] = {"live_files": live("pd2")}
    out["v2_default"] = step("pd2", rpdf("pd2"))
    out["v2_rewrite_all"] = step("pd2", rpdf("pd2", {"rewrite-all": "true"}), with_rows=True)
    out["v2_where"] = step("pd2", rpdf("pd2", {"rewrite-all": "true"}, "p = 0"))
    out["v2_rewrite_data_files_only_option"] = step("pd2", rpdf("pd2", {"remove-dangling-deletes": "true"}))
    # A data file rewritten away while its position deletes stay (another partition holds the minimum sequence
    # number down, so the rewrite commit keeps them): the next call drops the dangling positions.
    create("pdd")
    sql("INSERT INTO c.db.pdd VALUES (100,1),(101,1)")
    sql("INSERT INTO c.db.pdd VALUES (1,0),(2,0),(3,0)")
    sql("INSERT INTO c.db.pdd VALUES (11,0),(12,0),(13,0)")
    sql("DELETE FROM c.db.pdd WHERE id = 1")
    sql("DELETE FROM c.db.pdd WHERE id = 11")
    opts = {"min-input-files": "1", "delete-file-threshold": "1", "remove-dangling-deletes": "false"}
    out["dangling_setup"] = step("pdd", rdf("pdd", opts, "id < 10"))
    out["dangling_rewrite_all"] = step("pdd", rpdf("pdd", {"rewrite-all": "true"}), with_rows=True)
    # v3 upgraded from v2 with v2 position delete files left.
    create("pd3")
    sql("INSERT INTO c.db.pd3 VALUES " + ",".join(f"({i},{i % 2})" for i in range(10)))
    for k in (0, 2, 1):
        sql(f"DELETE FROM c.db.pd3 WHERE id = {k}")
    sql("ALTER TABLE c.db.pd3 SET TBLPROPERTIES ('format-version'='3')")
    out["v3_before"] = {"live_files": live("pd3")}
    out["v3_default"] = step("pd3", rpdf("pd3"))
    out["v3_rewrite_all"] = step("pd3", rpdf("pd3", {"rewrite-all": "true"}), with_rows=True)
    out["v3_only_dvs_rewrite_all"] = step("pd3", rpdf("pd3", {"rewrite-all": "true"}))
    # A DELETE after the upgrade merges the file's v2 positions into a DV; one v2 file is left in the other partition.
    create("pd3b")
    sql("INSERT INTO c.db.pd3b VALUES " + ",".join(f"({i},{i % 2})" for i in range(10)))
    for k in (0, 2, 1):
        sql(f"DELETE FROM c.db.pd3b WHERE id = {k}")
    sql("ALTER TABLE c.db.pd3b SET TBLPROPERTIES ('format-version'='3')")
    out["v3_mixed_delete"] = step("pd3b", "DELETE FROM c.db.pd3b WHERE id = 4")
    out["v3_mixed_rewrite_all"] = step("pd3b", rpdf("pd3b", {"rewrite-all": "true"}), with_rows=True)
    return out


def dangling() -> dict:
    """G11: the rewrite commit itself drops deletes older than every live data file; ``remove-dangling-deletes``
    removes the rest in a second commit (an older partition holds the table's minimum sequence number down)."""
    out: dict[str, Any] = {}
    for kind in ("pos", "eq"):
        for flag in ("true", "false"):
            t = f"dd_{kind}_{flag}"
            create(t)
            sql(f"INSERT INTO c.db.{t} VALUES (100,1),(101,1)")
            sql(f"INSERT INTO c.db.{t} VALUES (1,0),(2,0),(3,0)")
            if kind == "pos":
                sql(f"DELETE FROM c.db.{t} WHERE id = 1")
            else:
                eq_delete(t, 0, [1])
            sql(f"INSERT INTO c.db.{t} VALUES (4,0),(5,0)")
            opts = {"min-input-files": "1", "delete-file-threshold": "1", "remove-dangling-deletes": flag}
            out[f"{kind}_{flag}"] = step(t, rdf(t, opts, "id < 4"), with_rows=True)
    out["no_groups"] = step("dd_pos_false", rdf("dd_pos_false", {"remove-dangling-deletes": "true"}))
    # Every data file of the table rewritten: the rewrite commit drops the older deletes, nothing is left to count.
    create("dd_all")
    sql("INSERT INTO c.db.dd_all VALUES (1,0),(2,0),(3,0)")
    sql("DELETE FROM c.db.dd_all WHERE id = 1")
    sql("INSERT INTO c.db.dd_all VALUES (4,0),(5,0)")
    opts = {"min-input-files": "1", "delete-file-threshold": "1", "remove-dangling-deletes": "true"}
    out["older_deletes_dropped_by_the_rewrite"] = step("dd_all", rdf("dd_all", opts, "id < 4"))
    return out


def starting_sequence_number() -> dict:
    """G12: a rewrite commit against a delete committed after its starting snapshot."""
    out: dict[str, Any] = {}
    cases = [
        ("true_equality_delete", 2, True, "eq"),
        ("false_equality_delete", 2, False, "eq"),
        ("true_position_delete", 2, True, "pos"),
        ("false_position_delete", 2, False, "pos"),
        ("true_v3_dv", 3, True, "pos"),
        ("false_v3_dv", 3, False, "pos"),
        # The append makes the equality delete older than every data file the rewrite does not add.
        ("true_equality_delete_then_append", 2, True, "eq+append"),
    ]
    for name, version, use_start, kind in cases:
        t = "ssn_" + name
        create(t, partitioned=False, version=version)
        sql(f"INSERT INTO c.db.{t} VALUES (1),(2),(3)")
        tbl = jtable(t)
        tbl.refresh()
        start = tbl.currentSnapshot()
        old = next(iter(start.addedDataFiles(tbl.io())))
        src = old.location().removeprefix("file:")
        dst = src.replace(".parquet", "-rewritten.parquet")
        shutil.copy(src, dst)
        new = jvm.org.apache.iceberg.DataFiles.builder(tbl.spec()).copy(old).withPath("file:" + dst).build()
        if kind.startswith("eq"):
            eq_delete(t, None, [1])
            if kind == "eq+append":
                sql(f"INSERT INTO c.db.{t} VALUES (10),(11)")
        else:
            sql(f"DELETE FROM c.db.{t} WHERE id = 1")
        tbl.refresh()
        n = snapshot_count(t)
        rewrite = tbl.newRewrite().validateFromSnapshot(start.snapshotId())
        if use_start:
            rewrite = rewrite.dataSequenceNumber(start.sequenceNumber())
        rec: dict[str, Any] = {
            "format_version": version,
            "use_starting_sequence_number": use_start,
            "concurrent": {
                "eq": "equality delete",
                "eq+append": "equality delete, then append",
                "pos": "deletion vector" if version == 3 else "position delete",
            }[kind],
        }
        try:
            rewrite.deleteFile(old).addFile(new).commit()
            rec["committed"] = True
            rec["entries"] = [
                list(r)
                for r in sql(
                    f"SELECT status, sequence_number, data_file.content FROM c.db.{t}.entries ORDER BY 3, 1, 2"
                )
            ]
        except Exception as e:
            err = error_text(e)
            # The message ends with the replaced file's toString: keep the sentence before it.
            err["message"] = err["message"].split(": GenericDataFile{")[0]
            rec["error"] = err
        rec["snapshots_added"] = snapshots_since(t, n)
        rec["rows"] = table_rows(t)
        out[name] = rec
    return out


goldens = {
    "spark": spark.version,
    "iceberg": str(jvm.org.apache.iceberg.IcebergBuild.version()),
    "partial_progress": partial_progress(),
    "rewrite_position_delete_files": position_deletes(),
    "remove_dangling_deletes": dangling(),
    "use_starting_sequence_number": starting_sequence_number(),
}
with open(OUT, "w") as f:
    json.dump(goldens, f, indent=1, sort_keys=False, default=str)
    f.write("\n")
spark.stop()
