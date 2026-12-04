// SPDX-License-Identifier: Apache-2.0
// Reads tests/fixtures/parquet/variant/$NAME.parquet (written by Krishiv, see
// crates/krishiv-session/tests/variant_parquet.rs; NAME defaults to krishiv-written) with Spark and
// writes what Spark reads to $NAME.json, as variant_parquet_fixture.scala does for Spark's own
// files. Run (repo root): krishiv-written with apache/spark:4.2.0, krishiv-written-4.0 (the 4.0
// profile's file) with apache/spark:4.0.0:
//   echo ':load /s/variant_parquet_read.scala' | docker run --rm -i -e NAME=krishiv-written -e HOME=/tmp \
//     -v "$PWD/tests/fixtures/parquet/variant:/out" -v "$PWD/tests/scripts:/s:ro" \
//     apache/spark:4.2.0 /opt/spark/bin/spark-shell --conf spark.ui.enabled=false
// (`-i` quits 4.0.0's shell before the script runs.)
import java.nio.file.{Files, Paths}

val name = sys.env.getOrElse("NAME", "krishiv-written")
spark.conf.set("spark.sql.session.timeZone", "UTC")
val back = spark.read.parquet(s"/out/$name.parquet").selectExpr("id",
  "to_json(v) AS json", "try_variant_get(v, '$.a', 'bigint') AS a",
  "try_variant_get(v, '$.b', 'string') AS b", "CAST(v AS STRING) AS s",
  "schema_of_variant(v) AS schema").orderBy("id").collect()
def q(x: Any): String = if (x == null) "null" else "\"" + x.toString.flatMap {
  case '"' => "\\\""; case '\\' => "\\\\"; case '\n' => "\\n"; case c => c.toString } + "\""
val lines = back.map { r =>
  s"""  {"id": ${r.getLong(0)}, "json": ${q(r.get(1))}, "a": ${if (r.isNullAt(2)) "null" else r.getLong(2)}, "b": ${q(r.get(3))}, "s": ${q(r.get(4))}, "schema": ${q(r.get(5))}}"""
}
Files.write(Paths.get(s"/out/$name.json"), ("[\n" + lines.mkString(",\n") + "\n]\n").getBytes("UTF-8"))
System.exit(0)
