#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Generate the fixture for writes into temporary, global and permanent views (VIEW-INSERT, VIEW-ERRORS).

A temporary view made with `CREATE TEMPORARY VIEW … USING <format>` stands for the files at its path, and Spark
writes an `INSERT` into it to those files. Every other view refuses a write. Each case runs its setup, one
statement and a read-back in a REAL Spark; the fixture records the outcome (or the error condition, SQLSTATE and
message) and the rows the view returns afterwards. `@D` in a case is a folder of its own.

Usage (from repo root; a throw-away container, removed afterwards; once per Spark version):

    docker run -d --rm --name krishiv-view-insert apache/spark:4.2.1 sleep infinity
    python3 tests/scripts/gen_insert_temp_view.py --container krishiv-view-insert
    docker stop krishiv-view-insert
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

from gen_function_matrix import container_image, spark_shell

FORMAT_VERSION = 1
GENERATOR = "tests/scripts/gen_insert_temp_view.py"
ROWS = "SELECT * FROM VALUES (1,'a'),(2,'b') AS t(id,s)"
PART_ROWS = "SELECT * FROM VALUES (1,'a','x'),(2,'b','y') AS t(id,s,p)"
VIEW = "CREATE TEMPORARY VIEW v"


def files(fmt: str, options: str = "", columns: str = "(id INT, s STRING)", rows: str = ROWS) -> list[str]:
    extra = f", {options}" if options else ""
    dir_options = f" OPTIONS ({options})" if options else ""
    return [
        f"INSERT OVERWRITE DIRECTORY '@D/t' USING {fmt}{dir_options} {rows}",
        f"{VIEW} {columns} USING {fmt} OPTIONS (path '@D/t'{extra})",
    ]


def partitioned(columns: str) -> list[str]:
    return [
        f"CREATE TABLE src USING parquet PARTITIONED BY (p) LOCATION '@D/t' AS {PART_ROWS}",
        f"{VIEW} {columns} USING parquet OPTIONS (path '@D/t')",
    ]


P = files("parquet")
INFERRED = files("parquet", columns="")
PART = partitioned("")
PART_DECLARED = partitioned("(id INT, s STRING, p STRING)")
PLAIN = [f"{VIEW} AS {ROWS}"]
GLOBAL = [f"CREATE GLOBAL TEMPORARY VIEW v AS {ROWS}"]
GLOBAL_FILES = [P[0], "CREATE GLOBAL TEMPORARY VIEW v (id INT, s STRING) USING parquet OPTIONS (path '@D/t')"]
PERMANENT = [f"CREATE TABLE src USING parquet AS {ROWS}", "CREATE VIEW pv AS SELECT * FROM src"]
OVER_TABLE = [PERMANENT[0], f"{VIEW} AS SELECT * FROM src"]
OVER_FILES = [P[0], f"{VIEW} AS SELECT * FROM parquet.`@D/t`"]
STATIC = "SET spark.sql.sources.partitionOverwriteMode=STATIC"
DYNAMIC = "SET spark.sql.sources.partitionOverwriteMode=DYNAMIC"
TWO_VIEWS = [
    *P,
    f"INSERT OVERWRITE DIRECTORY '@D/w' USING json {ROWS}",
    "CREATE TEMPORARY VIEW w (id INT, s STRING) USING json OPTIONS (path '@D/w')",
]
MERGE = "USING (SELECT 1 AS id, 'q' AS s) x ON v.id = x.id WHEN MATCHED THEN"

# name, setup, statement, view read back
CASES: list[tuple[str, list[str], str, str]] = [
    ("into", P, "INSERT INTO v VALUES (3,'c')", "v"),
    ("into_table_keyword", P, "INSERT INTO TABLE v SELECT 3,'c'", "v"),
    ("into_inferred", INFERRED, "INSERT INTO v VALUES (3,'c')", "v"),
    ("into_columns", P, "INSERT INTO v (s, id) VALUES ('c', 3)", "v"),
    ("into_columns_missing", P, "INSERT INTO v (id) VALUES (3)", "v"),
    ("into_columns_unknown", P, "INSERT INTO v (id, nope) VALUES (3,'c')", "v"),
    ("into_columns_duplicate", P, "INSERT INTO v (id, id) VALUES (3,4)", "v"),
    ("into_by_name", P, "INSERT INTO v BY NAME SELECT 'c' AS s, 3 AS id", "v"),
    ("into_by_name_missing", P, "INSERT INTO v BY NAME SELECT 3 AS id", "v"),
    ("into_by_name_unknown", P, "INSERT INTO v BY NAME SELECT 3 AS id, 'c' AS nope", "v"),
    ("into_default", P, "INSERT INTO v VALUES (3, DEFAULT)", "v"),
    ("into_too_few", P, "INSERT INTO v VALUES (3)", "v"),
    ("into_too_many", P, "INSERT INTO v VALUES (3,'c',4)", "v"),
    ("into_cast_string", P, "INSERT INTO v VALUES ('x','c')", "v"),
    ("into_cast_overflow", P, "INSERT INTO v VALUES (3000000000,'c')", "v"),
    ("into_cast_widen", P, "INSERT INTO v VALUES (CAST(3 AS SMALLINT), 7)", "v"),
    ("into_self", P, "INSERT INTO v SELECT id + 10, s FROM v", "v"),
    ("into_empty_source", P, "INSERT INTO v SELECT 3,'c' WHERE false", "v"),
    ("overwrite", P, "INSERT OVERWRITE v VALUES (3,'c')", "v"),
    ("overwrite_self", P, "INSERT OVERWRITE v SELECT id + 10, s FROM v", "v"),
    ("overwrite_self_path", P, "INSERT OVERWRITE v SELECT id + 10, s FROM parquet.`@D/t`", "v"),
    ("overwrite_empty_source", P, "INSERT OVERWRITE v SELECT 3,'c' WHERE false", "v"),
    ("into_then_twice", [*P, "INSERT INTO v VALUES (3,'c')"], "INSERT INTO v VALUES (4,'d')", "v"),
    ("into_cached", [*P, "CACHE TABLE v"], "INSERT INTO v VALUES (3,'c')", "v"),
    ("into_csv", files("csv"), "INSERT INTO v VALUES (3,'c')", "v"),
    ("into_csv_options", files("csv", "header 'true', sep '|'"), "INSERT INTO v VALUES (3,'c|d')", "v"),
    ("into_json", files("json"), "INSERT INTO v VALUES (3,'c')", "v"),
    ("into_orc", files("orc"), "INSERT INTO v VALUES (3,'c')", "v"),
    (
        "into_text",
        files("text", columns="", rows="SELECT * FROM VALUES ('a'),('b') AS t(value)"),
        "INSERT INTO v VALUES ('c')",
        "v",
    ),
    ("into_no_path", [f"{VIEW} (id INT) USING json"], "INSERT INTO v VALUES (3)", "v"),
    (
        "into_glob",
        [P[0], f"{VIEW} (id INT, s STRING) USING parquet OPTIONS (path '@D/t*')"],
        "INSERT INTO v VALUES (3,'c')",
        "v",
    ),
    (
        "into_glob_two_folders",
        [
            P[0],
            f"INSERT OVERWRITE DIRECTORY '@D/t2' USING parquet {ROWS}",
            f"{VIEW} (id INT, s STRING) USING parquet OPTIONS (path '@D/t*')",
        ],
        "INSERT INTO v VALUES (3,'c')",
        "v",
    ),
    (
        "overwrite_glob_two_folders",
        [
            P[0],
            f"INSERT OVERWRITE DIRECTORY '@D/t2' USING parquet {ROWS}",
            f"{VIEW} (id INT, s STRING) USING parquet OPTIONS (path '@D/t*')",
        ],
        "INSERT OVERWRITE v VALUES (3,'c')",
        "v",
    ),
    (
        "into_too_few_two_folders",
        [
            P[0],
            f"INSERT OVERWRITE DIRECTORY '@D/t2' USING parquet {ROWS}",
            f"{VIEW} (id INT, s STRING) USING parquet OPTIONS (path '@D/t*')",
        ],
        "INSERT INTO v VALUES (3)",
        "v",
    ),
    ("into_declared_subset", files("parquet", columns="(id INT)"), "INSERT INTO v VALUES (3)", "v"),
    ("into_declared_reordered", files("parquet", columns="(s STRING, id INT)"), "INSERT INTO v VALUES ('c',3)", "v"),
    (
        "into_two_paths",
        [
            P[0],
            f"INSERT OVERWRITE DIRECTORY '@D/u' USING parquet {ROWS}",
            f'{VIEW} (id INT, s STRING) USING parquet OPTIONS (paths \'["@D/t","@D/u"]\')',
        ],
        "INSERT INTO v VALUES (3,'c')",
        "v",
    ),
    ("into_global_files", GLOBAL_FILES, "INSERT INTO global_temp.v VALUES (3,'c')", "global_temp.v"),
    ("overwrite_global_files", GLOBAL_FILES, "INSERT OVERWRITE global_temp.v VALUES (3,'c')", "global_temp.v"),
    ("multi_insert", TWO_VIEWS, f"FROM ({ROWS}) INSERT INTO v SELECT id, s INSERT INTO w SELECT id, s", "w"),
    ("with_partition_unpartitioned", P, "INSERT INTO v PARTITION (id = 3) SELECT 'c'", "v"),
    ("if_not_exists", PART, "INSERT OVERWRITE v PARTITION (p = 'x') IF NOT EXISTS SELECT 3,'c'", "v"),
]
for prefix, setup in (("part", PART), ("part_declared", PART_DECLARED)):
    CASES += [
        (f"{prefix}_into", setup, "INSERT INTO v VALUES (3,'c','x')", "v"),
        (f"{prefix}_into_static", setup, "INSERT INTO v PARTITION (p = 'z') VALUES (3,'c')", "v"),
        (f"{prefix}_into_dynamic", setup, "INSERT INTO v PARTITION (p) VALUES (3,'c','z')", "v"),
        (f"{prefix}_overwrite_static_mode", [*setup, STATIC], "INSERT OVERWRITE v VALUES (3,'c','x')", "v"),
        (f"{prefix}_overwrite_dynamic_mode", [*setup, DYNAMIC], "INSERT OVERWRITE v VALUES (3,'c','x')", "v"),
        (f"{prefix}_overwrite_partition", setup, "INSERT OVERWRITE v PARTITION (p = 'x') VALUES (3,'c')", "v"),
    ]
for kind, setup, name in (
    ("files", P, "v"),
    ("query", PLAIN, "v"),
    ("global", GLOBAL, "global_temp.v"),
    ("permanent", PERMANENT, "pv"),
):
    target = "" if name == "v" else f"{name} AS "
    CASES += [
        (f"{kind}_replace_where", setup, f"INSERT INTO {name} REPLACE WHERE id = 1 SELECT 3,'c'", name),
        (
            f"{kind}_replace_on",
            setup,
            f"INSERT INTO {name} AS t REPLACE ON t.id = q.id (SELECT 1 AS id,'c' AS s) AS q",
            name,
        ),
        (f"{kind}_replace_using", setup, f"INSERT INTO {name} REPLACE USING (id) SELECT 1 AS id,'c' AS s", name),
        (f"{kind}_update", setup, f"UPDATE {name} SET s = 'z' WHERE id = 1", name),
        (f"{kind}_update_unknown_column", setup, f"UPDATE {name} SET nope = 'z'", name),
        (f"{kind}_delete", setup, f"DELETE FROM {name} WHERE id = 1", name),
        (f"{kind}_delete_unknown_column", setup, f"DELETE FROM {name} WHERE nope = 1", name),
        (f"{kind}_merge", setup, f"MERGE INTO {target}v {MERGE} DELETE", name),
        (f"{kind}_merge_unknown_column", setup, f"MERGE INTO {target}v {MERGE} UPDATE SET nope = 'z'", name),
        (f"{kind}_truncate", setup, f"TRUNCATE TABLE {name}", name),
    ]
for kind, setup, name in (
    ("query", PLAIN, "v"),
    ("global", GLOBAL, "global_temp.v"),
    ("permanent", PERMANENT, "pv"),
    ("over_table", OVER_TABLE, "v"),
    ("over_files", OVER_FILES, "v"),
):
    CASES += [
        (f"{kind}_into", setup, f"INSERT INTO {name} VALUES (3,'c')", name),
        (f"{kind}_overwrite", setup, f"INSERT OVERWRITE {name} VALUES (3,'c')", name),
        (f"{kind}_into_too_few", setup, f"INSERT INTO {name} VALUES (3)", name),
    ]
# `df.write.mode(m).insertInto(view)`: the statement is the query, the mode is in front of it.
CASES += [
    ("insert_into_api_append", P, "@append SELECT 3,'c'", "v"),
    ("insert_into_api_overwrite", P, "@overwrite SELECT 3,'c'", "v"),
    ("insert_into_api_query_view", PLAIN, "@append SELECT 3,'c'", "v"),
    ("insert_into_api_partitioned", PART, "@append SELECT 3,'c','x'", "v"),
    ("insert_into_api_frame", [f"@frame {ROWS}"], "@append SELECT 3,'c'", "v"),
    ("insert_into_api_frame_overwrite", [f"@frame {ROWS}"], "@overwrite SELECT 3,'c'", "v"),
]

# A setup step `@parquet <paths>` is `spark.read.parquet(paths).createOrReplaceTempView("v")`, `@global_parquet` the
# same with `createOrReplaceGlobalTempView`, and `@frame <query>` is `spark.sql(query).createOrReplaceTempView("v")`.
SECOND = f"INSERT OVERWRITE DIRECTORY '@D/u' USING parquet {ROWS}"
for kind, setup, name in (
    ("frame_files", [P[0], "@parquet @D/t"], "v"),
    ("frame_two_paths", [P[0], SECOND, "@parquet @D/t @D/u"], "v"),
    ("frame_global_files", [P[0], "@global_parquet @D/t"], "global_temp.v"),
    ("frame_select_path", [P[0], "@frame SELECT * FROM parquet.`@D/t`"], "v"),
    ("frame_filter_path", [P[0], "@frame SELECT * FROM parquet.`@D/t` WHERE id > 0"], "v"),
    ("frame_table", [PERMANENT[0], "@frame SELECT * FROM src"], "v"),
    ("frame_values", [f"@frame {ROWS}"], "v"),
):
    CASES += [
        (f"{kind}_into", setup, f"INSERT INTO {name} VALUES (3,'c')", name),
        (f"{kind}_overwrite", setup, f"INSERT OVERWRITE {name} VALUES (3,'c')", name),
        (f"{kind}_into_too_few", setup, f"INSERT INTO {name} VALUES (3)", name),
        (f"{kind}_replace_where", setup, f"INSERT INTO {name} REPLACE WHERE id = 1 SELECT 3,'c'", name),
        (f"{kind}_update", setup, f"UPDATE {name} SET s = 'z' WHERE id = 1", name),
        (f"{kind}_truncate", setup, f"TRUNCATE TABLE {name}", name),
    ]
# The remaining refusals over what a view reads: which table `UPDATE`, `DELETE` and `MERGE` name.
OVER_JOIN = [PERMANENT[0], "CREATE TEMPORARY VIEW v AS SELECT a.id, b.s FROM src a JOIN src b ON a.id = b.id"]
OVER_FILTER = [PERMANENT[0], "CREATE TEMPORARY VIEW v AS SELECT * FROM src WHERE id > 0"]
OVER_PROJECT = [PERMANENT[0], "CREATE TEMPORARY VIEW v AS SELECT id + 1 AS id, s FROM src"]
OVER_REORDER = [PERMANENT[0], "CREATE TEMPORARY VIEW v AS SELECT s, id FROM src"]
OVER_TRUE = [PERMANENT[0], "CREATE TEMPORARY VIEW v AS SELECT id, s FROM (SELECT * FROM src) WHERE true"]
for kind, setup in (
    ("frame_files", [P[0], "@parquet @D/t"]),
    ("frame_table", [PERMANENT[0], "@frame SELECT * FROM src"]),
    ("frame_values", [f"@frame {ROWS}"]),
    ("over_table", OVER_TABLE),
    ("over_join", OVER_JOIN),
    ("over_filter", OVER_FILTER),
    ("over_project", OVER_PROJECT),
    ("over_reorder", OVER_REORDER),
    ("over_star_where_true", OVER_TRUE),
):
    on = "INSERT INTO v AS t REPLACE ON t.id = q.id (SELECT 1 AS id,'c' AS s) AS q"
    CASES += [
        (f"{kind}_replace_on", setup, on, "v"),
        (f"{kind}_replace_using", setup, "INSERT INTO v REPLACE USING (id) SELECT 1 AS id,'c' AS s", "v"),
        (f"{kind}_delete", setup, "DELETE FROM v WHERE id = 1", "v"),
        (f"{kind}_merge", setup, f"MERGE INTO v {MERGE} DELETE", "v"),
    ]
for kind, setup in (
    ("over_table", OVER_TABLE),
    ("over_join", OVER_JOIN),
    ("over_filter", OVER_FILTER),
    ("over_project", OVER_PROJECT),
    ("over_reorder", OVER_REORDER),
    ("over_star_where_true", OVER_TRUE),
):
    CASES += [(f"{kind}_update", setup, "UPDATE v SET s = 'z' WHERE id = 1", "v")]

SCRIPT = r"""
import org.json4s._
import org.json4s.jackson.JsonMethods._
import org.json4s.JsonDSL._
import scala.io.Source
println("@@VERSION " + spark.version)
def condition(e: org.apache.spark.SparkThrowable): String = {
  val m = e.getClass.getMethods
  m.find(_.getName == "getCondition").orElse(m.find(_.getName == "getErrorClass")).get.invoke(e).asInstanceOf[String]
}
def failure(e: Throwable, d: String): JObject = {
  val message = Option(e.getMessage).getOrElse("").replace(d, "@D")
  e match {
    case s: org.apache.spark.SparkThrowable =>
      ("condition" -> Option(condition(s))) ~ ("sqlstate" -> Option(s.getSqlState)) ~ ("message" -> message)
    case o => ("exception" -> o.getClass.getName) ~ ("message" -> message)
  }
}
Source.fromFile("/tmp/krishiv_cases.jsonl").getLines().toList.foreach { line =>
  implicit val formats: Formats = DefaultFormats
  val c = parse(line)
  val i = (c \ "i").extract[Int]
  val d = "/tmp/krishiv_vi/" + i
  Seq("DROP VIEW IF EXISTS v", "DROP VIEW IF EXISTS w", "DROP VIEW IF EXISTS global_temp.v", "DROP VIEW IF EXISTS pv",
    "DROP TABLE IF EXISTS src").foreach(q => spark.sql(q))
  spark.catalog.clearCache()
  spark.conf.unset("spark.sql.sources.partitionOverwriteMode")
  val out: JObject = try {
    (c \ "setup").extract[List[String]].map(_.replace("@D", d)).foreach { q =>
      val Array(verb, rest) = q.split(" ", 2)
      verb match {
        case "@parquet" => spark.read.parquet(rest.split(" "): _*).createOrReplaceTempView("v")
        case "@global_parquet" => spark.read.parquet(rest.split(" "): _*).createOrReplaceGlobalTempView("v")
        case "@frame" => spark.sql(rest).createOrReplaceTempView("v")
        case _ => spark.sql(q)
      }
    }
    val q = (c \ "sql").extract[String].replace("@D", d)
    val result: JObject = try {
      if (q.startsWith("@")) {
        val Array(mode, query) = q.drop(1).split(" ", 2)
        spark.sql(query).write.mode(mode).insertInto("v")
      } else spark.sql(q).collect()
      JObject("ok" -> JBool(true))
    } catch { case e: Throwable => JObject("error" -> failure(e, d)) }
    val rows: JObject = try {
      val r = spark.sql("SELECT * FROM " + (c \ "read").extract[String]).collect()
      JObject("rows" -> JArray(r.map(x => compact(render(JArray(x.toSeq.toList.map {
        case null => JNull
        case n: Int => JInt(n)
        case o => JString(o.toString)
      })))).sorted.toList.map(parse(_))))
    } catch { case e: Throwable => JObject("read_error" -> failure(e, d)) }
    result ~ rows
  } catch { case e: Throwable => JObject("setup_error" -> failure(e, d)) }
  println("@@R " + compact(render(("i" -> i) ~ out)))
}
println("@@END")
System.exit(0)
"""


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--container", default="krishiv-view-insert")
    ap.add_argument("--out", help="default: tests/fixtures/spark-<version>/insert-temp-view.json")
    args = ap.parse_args()

    data = "".join(
        json.dumps({"i": i, "setup": setup, "sql": sql, "read": read}) + "\n"
        for i, (_, setup, sql, read) in enumerate(CASES)
    )
    lines = spark_shell(args.container, SCRIPT, data)
    version = next(line.split(" ", 1)[1] for line in lines if line.startswith("@@VERSION "))
    results = {r.pop("i"): r for r in (json.loads(line[4:]) for line in lines if line.startswith("@@R "))}
    if len(results) != len(CASES):
        raise SystemExit(f"spark-shell printed {len(results)} results for {len(CASES)} cases")
    head = {
        "spark_version": version,
        "image": container_image(args.container),
        "generator": GENERATOR,
        "notes": "One case per line: the setup and the statement run in Spark, the outcome or error, and the sorted "
        "rows of the view afterwards. @D is the folder of the case; a statement `@<mode> <query>` is "
        "df.write.mode(mode).insertInto('v'); a setup step starting with @ makes a DataFrame view (see the generator).",
    }
    # One line per case keeps the fixture reviewable.
    out = [f'{{"format_version": {FORMAT_VERSION},']
    out += [f" {json.dumps(k)}: {json.dumps(v, ensure_ascii=False)}," for k, v in head.items()]
    out.append(' "cases": [')
    rows = [
        {"name": name, "setup": setup, "sql": sql, "read": read, **results[i]}
        for i, (name, setup, sql, read) in enumerate(CASES)
    ]
    out.append(",\n".join("  " + json.dumps(row, ensure_ascii=False) for row in rows))
    out.append(" ]\n}")
    path = Path(args.out or f"tests/fixtures/spark-{version}/insert-temp-view.json")
    path.write_text("\n".join(out) + "\n", encoding="utf-8")
    print(f"wrote {len(CASES)} cases against Spark {version} -> {path}")


if __name__ == "__main__":
    main()
