#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# ruff: noqa: E501 (the embedded Scala script has long lines)
"""Generate the partition and column DDL fixture (P3-2 row 9, PR 1137).

`ALTER TABLE .. RECOVER PARTITIONS`, `TRUNCATE TABLE .. PARTITION`, `ALTER TABLE .. ADD COLUMNS` with `FIRST` /
`AFTER` and `ALTER VIEW .. RENAME TO`. Each case is a short script run in a database of its own on a REAL Spark
(`spark-shell`, in-memory catalog, one local core). Per step the fixture records the outcome: rows of the result
(`ok`), or the error class, SQLSTATE, message parameters and message, or for a `parse` step the parsed plan (or the
parse error). `mkdir T/D` is a file-system step that makes directory `D` under the table `T`'s location.

Usage (from repo root; one throw-away `docker run` per version, nothing left behind):

    python3 tests/scripts/gen_ddl_partitions_columns_goldens.py --version 4.2.0
    python3 tests/scripts/gen_ddl_partitions_columns_goldens.py --version 4.3.0   # per-version differences

Writes `tests/fixtures/spark-<version>/ddl-partitions-columns.json`. Spark 3.5 and 4.0-4.2 print the plan nodes
differently; the plan text is recorded as Spark prints it and is informative only (consumers compare the parse
outcome and the error class).
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import tempfile
from pathlib import Path

FORMAT_VERSION = 1
GENERATOR = "tests/scripts/gen_ddl_partitions_columns_goldens.py"

CASES: dict[str, list[str]] = {
    "recover_registers_dirs": [
        "create table p(a int, k string) using parquet partitioned by (k)",
        "insert into p values (1,'a')",
        "mkdir p/k=b",
        "show partitions p",
        "alter table p recover partitions",
        "show partitions p",
        "select a, k from p order by a",
    ],
    "recover_unpartitioned": ["create table np(a int) using parquet", "alter table np recover partitions"],
    "recover_view": ["create view v as select 1 as a", "alter table v recover partitions"],
    "recover_missing": ["alter table nothing recover partitions"],
    "recover_parse": [
        "parse alter table t recover partitions",
        "parse alter table db.t recover partitions",
        "parse truncate table q partition (a=1)",
        "parse truncate table q partition (a=1, b)",
        "parse truncate table q partition (a)",
        "parse alter table t add columns (n1 int, n2 int first, n3 int after b)",
        "parse alter table t add column z int after K",
        "parse alter table t add columns z int first",
        "parse alter view v1 rename to V2",
        "parse alter view db.v1 rename to db.v2",
        "parse alter table t add columns (z int after a.b)",
        "parse alter table t add columns (z int first after a)",
        "parse alter table t add columns (z int not null)",
        "parse alter table t add columns (z int comment 'c' first)",
    ],
    "truncate_partition_data": [
        "create table q(v int, a int, b int) using parquet partitioned by (a, b)",
        "insert into q values (1,1,1),(2,1,2),(3,2,1)",
        "truncate table q partition (a=1)",
        "show partitions q",
        "select v from q order by v",
        "truncate table q partition (b=1)",
        "select count(*) from q",
        "show partitions q",
    ],
    "truncate_partition_errors": [
        "create table q(v int, a int, b int) using parquet partitioned by (a, b)",
        "insert into q values (1,1,1)",
        "truncate table q partition (a=9, b=9)",
        "truncate table q partition (nope=1)",
        "truncate table q partition (v=1)",
        "select v from q",
    ],
    "truncate_partition_unpartitioned": ["create table np(a int) using parquet", "truncate table np partition (a=1)"],
    "truncate_partition_empty_value": [
        "create table q(v int, a int) using parquet partitioned by (a)",
        "insert into q values (1,1)",
        "truncate table q partition (a)",
        "select count(*) from q",
    ],
    "truncate_partition_view": ["create view v as select 1 as a", "truncate table v partition (a=1)"],
    "add_columns_positions": [
        "create table t(a int, b int, k int) using parquet partitioned by (k)",
        "alter table t add columns (n1 int, n2 int first, n3 int after b, n4 int after n1)",
        "select * from t limit 0",
        "describe t",
    ],
    "add_columns_after_missing": [
        "create table t(a int, b int, k int) using parquet partitioned by (k)",
        "alter table t add columns (z int after missing)",
    ],
    "add_columns_first_duplicate": [
        "create table t(a int, b int, k int) using parquet partitioned by (k)",
        "alter table t add columns (a int first)",
    ],
    "add_columns_after_partition_col": [
        "create table t(a int, b int, k int) using parquet partitioned by (k)",
        "alter table t add column z int after K",
        "describe t",
    ],
    "add_columns_after_same_statement_later": [
        "create table t(a int) using parquet",
        "alter table t add columns (x int after y, y int)",
    ],
    "add_columns_after_case": [
        "create table t(a int) using parquet",
        "alter table t add columns (x int after A)",
        "describe t",
    ],
    "add_columns_after_case_sensitive": [
        "set spark.sql.caseSensitive=true",
        "create table t(a int) using parquet",
        "alter table t add columns (x int after A)",
    ],
    "add_columns_first_view": [
        "create view v as select 1 as a",
        "alter table v add columns (z int first)",
        "alter view v add columns (z int)",
    ],
    "alter_view_rename_plain": [
        "create view v1 as select 1 as a",
        "create view taken as select 2 as a",
        "create table tbl(a int) using parquet",
        "alter view v1 rename to V2",
        "select a from v2",
        "select a from v1",
        "alter view v2 rename to taken",
        "alter view v2 rename to v2",
        "alter view tbl rename to w",
        "alter view nothing rename to w",
        "alter table v2 rename to w",
        "show views",
    ],
    # What the two refusals name: the stored table alone for the rename, the full name for the other actions.
    "alter_view_rename_names": [
        "create view pv as select 1 as a",
        "create table tbl(a int) using parquet",
        "alter view {db}.tbl rename to w",
        "alter view spark_catalog.{db}.tbl rename to w",
        "alter view TBL rename to w",
        "alter view tbl as select 1",
        "alter view tbl set tblproperties ('a'='b')",
        "alter table {db}.pv rename to w",
        "alter table PV rename to w",
        "alter view tbl unset tblproperties ('a')",
        "alter view tbl unset tblproperties if exists ('a')",
        "alter view tbl with schema binding",
        "alter view tbl with schema evolution",
        "alter view TBL set tblproperties ('a'='b')",
        "alter view pv rename to global_temp.zz",
        "alter view {db}.pv rename to global_temp.zz",
        "alter view pv rename to nodb.y",
        "alter table tbl rename to nodb.y",
    ],
    # `GlobalTempViewManager.rename`.
    "alter_view_rename_global": [
        "create global temporary view gv as select 1 as a",
        "create global temporary view gw as select 2 as a",
        "alter view global_temp.gv rename to gw",
        "alter view global_temp.gv rename to global_temp.gw",
        "alter view global_temp.gv rename to {db}.x",
        "alter view global_temp.gv rename to gv2",
        "select * from global_temp.gv2",
        "select * from global_temp.gv",
        "alter view global_temp.gv2 rename to global_temp.gv3",
        "select * from global_temp.gv3",
        "alter table global_temp.gv3 rename to gw",
        "alter table global_temp.gv3 rename to {db}.x",
        "alter table global_temp.gv3 rename to gt1",
        "select * from global_temp.gt1",
        "alter view global_temp.gt1 rename to spark_catalog.global_temp.gv10",
        "alter view global_temp.gt1 rename to `a.b`",
        "select * from global_temp.`a.b`",
    ],
    "alter_view_rename_cross_db": [
        "create database other",
        "create view v1 as select 1 as a",
        "alter view v1 rename to other.v2",
    ],
    "alter_view_rename_temp": [
        "create temporary view tv as select 1 as a",
        "alter view tv rename to tv2",
        "select * from tv2",
    ],
    "alter_view_rename_to_table_name": [
        "create view v1 as select 1 as a",
        "create table tbl(a int) using parquet",
        "alter view v1 rename to tbl",
    ],
    "alter_view_local_temp": [
        "create temporary view ltv as select 1 as a",
        "alter view ltv as select 3 as b",
        "select * from ltv",
        "alter view ltv set tblproperties ('a'='b')",
        "alter view ltv unset tblproperties ('a')",
        "alter view ltv unset tblproperties if exists ('a')",
        "alter view ltv with schema binding",
        "alter view ltv as select * from nothing",
        "select * from ltv",
        "alter view ltv as select b + 1 as c from ltv",
        "select * from ltv",
        "alter table ltv set tblproperties ('a'='b')",
        "alter table ltv unset tblproperties ('a')",
        "alter view LTV as select 4 as d",
        "select * from ltv",
        "drop view ltv",
    ],
    "alter_view_global_temp": [
        "create global temporary view gtv as select 1 as a",
        "alter view global_temp.gtv as select 3 as b",
        "select * from global_temp.gtv",
        "alter view global_temp.gtv set tblproperties ('a'='b')",
        "alter view global_temp.gtv unset tblproperties ('a')",
        "alter view global_temp.gtv unset tblproperties if exists ('a')",
        "alter view global_temp.gtv with schema binding",
        "alter view global_temp.gtv as select * from nothing",
        "select * from global_temp.gtv",
        "alter view global_temp.gtv as select b + 1 as c from global_temp.gtv",
        "select * from global_temp.gtv",
        "alter table global_temp.gtv set tblproperties ('a'='b')",
        "alter table global_temp.gtv unset tblproperties ('a')",
        "alter view GLOBAL_TEMP.GTV as select 4 as d",
        "select * from global_temp.gtv",
        "alter view spark_catalog.global_temp.gtv as select 5 as e",
        "select * from global_temp.gtv",
        "alter view global_temp.nothing as select 1",
        "alter view global_temp.nothing set tblproperties ('a'='b')",
        "drop view global_temp.gtv",
    ],
    "alter_view_temp_shadows": [
        "create view shv as select 1 as a",
        "create temporary view shv as select 2 as a",
        "alter view shv as select 3 as a",
        "select * from shv",
        "select * from {db}.shv",
        "alter view {db}.shv as select 4 as a",
        "select * from {db}.shv",
        "alter view shv set tblproperties ('a'='b')",
        "drop view shv",
        "select * from shv",
        "drop view shv",
        "drop view {db}.shv",
    ],
    "alter_view_temp_reads": [
        "create temporary view rsrc as select 7 as a",
        "create view pv as select 1 as a",
        "create temporary view rtv as select 1 as a",
        "alter view rtv as select a from rsrc",
        "select * from rtv",
        "drop view rsrc",
        "select * from rtv",
        "alter view rtv as select * from pv",
        "select * from rtv",
        "drop view rtv",
    ],
    "view_partition_actions": [
        "create view v as select 1 as a",
        "alter table v add partition (a=1)",
        "alter table v drop partition (a=1)",
        "alter table v partition (a=1) rename to partition (a=2)",
        "alter table v set location '/tmp/x'",
        "alter table v set tblproperties ('k'='v')",
        "msck repair table v",
        "show partitions v",
        "alter table v add columns (z int)",
        "alter table v rename to w",
    ],
    "recover_nonexistent_db": ["alter table nodb.t recover partitions"],
    "recover_noop_existing": [
        "create table p(a int, k string) using parquet partitioned by (k)",
        "insert into p values (1,'a')",
        "alter table p recover partitions",
        "show partitions p",
    ],
    "recover_ignores_invalid_dir": [
        "create table p(a int, k int) using parquet partitioned by (k)",
        "mkdir p/k=notint",
        "mkdir p/junk",
        "alter table p recover partitions",
        "show partitions p",
    ],
    "truncate_partition_multi_equal": [
        "create table q(v int, a int, b int) using parquet partitioned by (a, b)",
        "insert into q values (1,1,1),(2,1,2)",
        "truncate table q partition (a=1, a=1)",
        "truncate table q partition (a=1, b=2)",
        "select v from q order by v",
        "show partitions q",
    ],
    "truncate_partition_case_insensitive": [
        "create table q(v int, a int) using parquet partitioned by (a)",
        "insert into q values (1,1)",
        "truncate table q partition (A=1)",
        "select count(*) from q",
    ],
    # A partial spec that matches nothing is a no-op (`TruncateTableCommand`), unlike a full spec.
    "truncate_partition_partial_miss": [
        "create table q(v int, a int, b int) using parquet partitioned by (a, b)",
        "insert into q values (1,1,1)",
        "truncate table q partition (a=9)",
        "select v from q",
        "truncate table q partition (b=9)",
        "select v from q",
    ],
    # `SessionCatalog.renameTable` of a temporary view; `{db}` is the case's own database (`default` in Krishiv).
    "alter_view_rename_temp_errors": [
        "create temporary view tv as select 1 as a",
        "create temporary view tw as select 2 as a",
        "alter view tv rename to tw",
        "alter view tv rename to tv",
        "alter view tv rename to {db}.x",
        "alter view tv rename to nodb.x",
        "alter table tw rename to tw2",
        "select * from tw2",
        "select * from tw",
    ],
    "alter_rename_three_parts": [
        "create table t3(a int) using parquet",
        "create view pv3 as select 1 as a",
        "create temporary view tv3p as select 1 as a",
        "alter table t3 rename to spark_catalog.{db}.y",
        "alter view pv3 rename to spark_catalog.{db}.w",
        "alter view tv3p rename to spark_catalog.{db}.w",
        "alter table tv3p rename to spark_catalog.{db}.w",
        "alter view tv3p rename to a.b.c.d",
        "alter table t3 rename to a.b.c.d",
        "alter table t3 rename to spark_catalog.nodb.y",
        "alter view t3 rename to spark_catalog.{db}.x",
        "alter table pv3 rename to spark_catalog.{db}.x",
        "alter table nothing rename to spark_catalog.{db}.x",
        "alter view nothing rename to a.b.c",
        "select count(*) from t3",
        "select count(*) from pv3",
        "select * from tv3p",
        "drop view tv3p",
    ],
    "alter_view_wrong_kind_written_database": [
        "create table tbl(a int) using parquet",
        "alter view {DB}.TBL set tblproperties ('a'='b')",
        "alter view spark_catalog.{DB}.Tbl unset tblproperties ('a')",
        "alter view {DB}.TBL as select 2",
        "alter view {DB}.tbl rename to w",
    ],
}

SCRIPT = r"""
import scala.collection.JavaConverters._
import scala.io.Source
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.SparkThrowable
def esc(s: String): String = {
  val sb = new StringBuilder("\"")
  s.foreach { c => c match {
    case '"' => sb.append("\\\""); case '\\' => sb.append("\\\\"); case '\n' => sb.append("\\n"); case '\t' => sb.append("\\t"); case '\r' => sb.append("\\r")
    case x if x < 32 => sb.append("\\u%04x".format(x.toInt)); case x => sb.append(x) } }
  sb.append("\"").toString
}
def arr(xs: Seq[String]) = xs.map(esc).mkString("[", ",", "]")
println("@@VERSION " + spark.version)
val lines = Source.fromFile("/w/cases.txt").getLines().toList.map { l => val i = l.indexOf('\t'); (l.substring(0, i), l.substring(i + 1)) }
var n = 0
for ((cname, steps) <- lines.groupBy(_._1).toList.sortBy(g => lines.indexWhere(_._1 == g._1))) {
  n += 1
  val db = "c" + n
  spark.sql("create database " + db); spark.sql("use " + db)
  spark.conf.unset("spark.sql.caseSensitive")
  steps.map(_._2).zipWithIndex.foreach { case (sql, i) =>
    val out = try {
      if (sql.startsWith("parse ")) {
        val q = sql.substring(6)
        try { "{\"parse\":\"ok\",\"plan\":" + esc(spark.sessionState.sqlParser.parsePlan(q).toString) + "}" }
        catch { case e: org.apache.spark.sql.catalyst.parser.ParseException => "{\"parse\":\"error\",\"class\":" + esc(String.valueOf(e.getErrorClass)) + ",\"sqlstate\":" + esc(String.valueOf(e.getSqlState)) + ",\"message\":" + esc(e.getMessage) + "}" }
      } else if (sql.startsWith("mkdir ")) {
        val Array(t, d) = sql.substring(6).split("/", 2)
        val p = spark.sessionState.catalog.defaultTablePath(TableIdentifier(t, Some(db)))
        new java.io.File(new java.net.URI(p.toString + "/" + d)).mkdirs()
        "{\"ok\":true,\"rows\":[]}"
      } else {
        val df = spark.sql(sql.replace("{db}", db).replace("{DB}", db.toUpperCase))
        val rows = df.collect().map(_.toSeq.map(v => if (v == null) "NULL" else v.toString).mkString("\t")).toSeq
        "{\"ok\":true,\"rows\":" + arr(rows) + "}"
      }
    } catch {
      case e: SparkThrowable with Throwable =>
        "{\"ok\":false,\"class\":" + esc(String.valueOf(e.getErrorClass)) + ",\"sqlstate\":" + esc(String.valueOf(e.getSqlState)) + ",\"params\":" + arr(e.getMessageParameters.asScala.toSeq.sortBy(_._1).map { case (k, v) => k + "=" + v }) + ",\"message\":" + esc(e.getMessage) + "}"
      case e: Throwable => "{\"ok\":false,\"class\":" + esc(e.getClass.getName) + ",\"message\":" + esc(String.valueOf(e.getMessage)) + "}"
    }
    println("@@S " + esc(cname) + "\t" + i + "\t" + esc(sql) + "\t" + out)
  }
}
println("@@END")
System.exit(0)
"""


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--version", default="4.2.0")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()
    out = Path(args.out or f"tests/fixtures/spark-{args.version}/ddl-partitions-columns.json")
    image = f"apache/spark:{args.version}"
    work = Path(tempfile.mkdtemp(prefix="krishiv-ddl-"))
    try:
        (work / "cases.txt").write_text(
            "".join(f"{c}\t{s}\n" for c, steps in CASES.items() for s in steps), encoding="utf-8"
        )
        (work / "probe.scala").write_text(SCRIPT, encoding="utf-8")
        for p in (work, *work.iterdir()):
            p.chmod(0o755 if p.is_dir() else 0o644)
        shell = "/opt/spark/bin/spark-shell --master local[1] --driver-memory 1g"
        shell += " --conf spark.sql.warehouse.dir=/tmp/wh --conf spark.sql.catalogImplementation=in-memory"
        run = subprocess.run(
            ["docker", "run", "--rm", "-i", "-e", "HOME=/tmp", "-v", f"{work}:/w:ro", image, "sh", "-c", shell],
            input=SCRIPT,
            capture_output=True,
            text=True,
            timeout=1800,
            check=False,
        )
    finally:
        shutil.rmtree(work, ignore_errors=True)
    version, cases = None, {}
    for line in run.stdout.splitlines():
        at = line.find("@@")
        if at < 0:
            continue
        line = line[at:]
        if line.startswith("@@VERSION "):
            version = line.split(" ", 1)[1]
        elif line.startswith("@@S "):
            name, _idx, sql, result = line[4:].split("\t", 3)
            step = {"sql": json.loads(sql), **json.loads(result)}
            cases.setdefault(json.loads(name), []).append(step)
    if version != args.version or "@@END" not in run.stdout:
        raise SystemExit("spark-shell did not complete:\n" + run.stdout[-1500:] + run.stderr[-1500:])
    doc = {
        "format_version": FORMAT_VERSION,
        "generator": GENERATOR,
        "spark_version": version,
        "image": image,
        "cases": [{"name": n, "steps": s} for n, s in cases.items()],
    }
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(doc, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"wrote {sum(len(s) for s in cases.values())} steps against Spark {version} -> {out}")


if __name__ == "__main__":
    main()
