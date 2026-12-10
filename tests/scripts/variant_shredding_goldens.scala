// SPDX-License-Identifier: Apache-2.0
// VARIANT shredding goldens (0.4 VS-0a): what Spark writes and reads for shredded VARIANT Parquet, from real runs.
// Writes tests/fixtures/spark-<ver>/variant-shredding/{EXPECTED.json, <case>.parquet}.
//   mkdir -p tests/fixtures/spark-4.2.0/variant-shredding
//   echo ':load /s/variant_shredding_goldens.scala' | docker run --rm -i -e HOME=/tmp \
//     -v "$PWD/tests/fixtures/spark-4.2.0/variant-shredding:/out" -v "$PWD/tests/scripts:/s:ro" \
//     apache/spark:4.2.0 /opt/spark/bin/spark-shell --conf spark.ui.enabled=false --conf spark.driver.memory=3g
// (stdin, not `-i`: 4.0.0's shell quits before a `-i` script runs.) The Spark version is read from `spark.version`.
// Sections: footers (VS-4), reads (VS-2), pruning (VS-3), interop-write (V-A; files read back by
// variant_shredding_interop_read.scala on 4.0.0), buffer (what counts toward the 64 MiB buffer).
import java.nio.file.{Files, Paths, StandardCopyOption}
import org.apache.hadoop.fs.Path
import org.apache.hadoop.conf.Configuration
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile

spark.conf.set("spark.sql.session.timeZone", "UTC")
val ver = spark.version
val major = ver.split("\\.")(1).toInt // 4.<minor>
val out = "/out"
val tmp = "/tmp/vsg"
def q(x: Any): String = if (x == null) "null" else "\"" + x.toString.flatMap {
  case '"' => "\\\""; case '\\' => "\\\\"; case '\n' => "\\n"; case '\t' => "\\t"; case c => c.toString } + "\""
val entries = scala.collection.mutable.ArrayBuffer[String]()
def entry(section: String, name: String, fields: (String, String)*): Unit =
  entries += s"""  {"section": ${q(section)}, "case": ${q(name)}, ${fields.map { case (k, v) => q(k) + ": " + v }.mkString(", ")}}"""
def jarr(xs: Seq[String]): String = xs.map(q).mkString("[", ", ", "]")
def partFile(dir: String): java.io.File = new java.io.File(dir).listFiles().filter(_.getName.endsWith(".parquet")).head
def footer(path: String): String = {
  val r = ParquetFileReader.open(HadoopInputFile.fromPath(new Path(path), new Configuration()))
  try r.getFooter.getFileMetaData.getSchema.toString finally r.close()
}
def keepFile(dir: String, name: String): String = {
  Files.copy(partFile(dir).toPath, Paths.get(s"$out/$name.parquet"), StandardCopyOption.REPLACE_EXISTING)
  s"$name.parquet"
}
def withConfs[T](confs: Seq[(String, String)])(body: => T): T = {
  val old = confs.map { case (k, _) => k -> spark.conf.getOption(k) }
  confs.foreach { case (k, v) => spark.conf.set(k, v) }
  try body finally old.foreach { case (k, o) => o match { case Some(v) => spark.conf.set(k, v); case None => spark.conf.unset(k) } }
}
def cond(t: Throwable): String = t match {
  case s: org.apache.spark.SparkThrowable => s"${s.getCondition} (${s.getSqlState})"
  case _ => t.getClass.getSimpleName
}
// Result of a query: rows as strings, or the error chain (class, SQLSTATE, first message line of each link).
def run(sql: String): String = try {
  val rows = spark.sql(sql).collect().map(_.toString).toSeq
  s"""{"rows": ${jarr(rows)}}"""
} catch { case e: Throwable =>
  var c: Throwable = e; val chain = scala.collection.mutable.ArrayBuffer[String]()
  while (c != null && chain.size < 6) { chain += cond(c) + ": " + Option(c.getMessage).getOrElse("").split("\n")(0).take(200); c = c.getCause }
  s"""{"error": ${jarr(chain.toSeq)}}"""
}
def writeDf(df: org.apache.spark.sql.DataFrame, name: String, confs: Seq[(String, String)] = Seq(), blockSize: Int = 1 << 20): String = {
  val dir = s"$tmp/$name"
  withConfs(confs) { df.coalesce(1).write.mode("overwrite").option("parquet.block.size", blockSize).parquet(dir) }
  keepFile(dir, name)
}
val N = 200 // under 4,096 rows: the goldens do not depend on the row-count or 64 MiB buffer rules

// ---------------- 1. footers (VS-4): the writer's Parquet footer schema, one case per research-note section 2 row
def footerCase(name: String, expr: String, confs: Seq[(String, String)] = Seq(), rows: Int = N, extraCols: String = ""): Unit = {
  val df = spark.sql(s"SELECT id, $expr AS v FROM range(0, $rows)")
  val f = writeDf(df, name, confs)
  val back = spark.read.parquet(s"$out/$f").selectExpr("id", "to_json(v)").orderBy("id").collect().map(_.getString(1))
  entry("footer", name, "file" -> q(f), "expr" -> q(expr), "confs" -> jarr(confs.map { case (k, v) => s"$k=$v" }),
    "rows" -> rows.toString, "footer_schema" -> q(footer(s"$out/$f")),
    "to_json_first3" -> jarr(back.take(3).toSeq), "to_json_last" -> q(back.last))
}
val footerCases = Seq(
  "obj-int-str" -> """parse_json(format_string('{"a":%d,"b":"s%d"}', id, id))""",
  "mixed-type-field" -> """parse_json(CASE WHEN id % 2 = 0 THEN format_string('{"a":%d}', id) ELSE format_string('{"a":"x%d"}', id) END)""",
  "root-conflict" -> """parse_json(CASE WHEN id % 10 = 0 THEN format_string('"s%d"', id) ELSE format_string('{"a":%d}', id) END)""",
  "rare-keys" -> """parse_json(format_string('{"a":%d,"k%d":1}', id, id % 20))""",
  "nested" -> """parse_json(format_string('{"o":{"x":%d,"y":[%d,%d]},"d":1.5}', id, id, id + 1))""",
  "typed-objects" -> """to_variant_object(named_struct('t', TIMESTAMP'2024-01-01 10:00:00' + make_interval(0, 0, 0, 0, 0, 0, id),
      'dec', CAST(id AS DECIMAL(10, 2)), 'd', date_add(DATE'2024-01-01', CAST(id AS INT))))""")
if (true) { // 4.0.0 too: it writes unshredded, which the footers record
  footerCases.foreach { case (n, e) => footerCase(n, e) }
  // VARIANT inside a struct: the same shredding at depth.
  val df = spark.sql(s"""SELECT id, named_struct('v', parse_json(format_string('{"a":%d,"b":"s%d"}', id, id)), 'n', id) AS s FROM range(0, $N)""")
  val f = writeDf(df, "in-struct")
  entry("footer", "in-struct", "file" -> q(f), "expr" -> q("named_struct('v', parse_json({a:id,b:s<id>}), 'n', id)"), "confs" -> "[]",
    "rows" -> N.toString, "footer_schema" -> q(footer(s"$out/$f")))
  val forced = "a int, b string, c array<int>"
  footerCase("forced-schema", """parse_json(format_string('{"a":%d,"b":"s%d","c":[%d,%d],"z":true}', id, id, id, id + 1))""",
    Seq("spark.sql.variant.forceShreddingSchemaForTest" -> forced))
  // Width budget: 320 always-present keys k000..k319 (one column). The alphabetically later keys drop.
  val keys = (0 until 320).map(i => f"k$i%03d")
  val jsonExpr = "parse_json(concat('{', " + keys.map(k => s"""'"$k":', id""").mkString(", ',', ") + ", '}'))"
  footerCase("width-budget", jsonExpr)
  // Two variant columns share the one width budget (columns in schema order): 200 keys each.
  val k200 = (0 until 200).map(i => f"m$i%03d")
  val j200 = "parse_json(concat('{', " + k200.map(k => s"""'"$k":', id""").mkString(", ',', ") + ", '}'))"
  val df2 = spark.sql(s"SELECT id, $j200 AS v1, $j200 AS v2 FROM range(0, 50)")
  val f2 = writeDf(df2, "width-budget-two-columns")
  entry("footer", "width-budget-two-columns", "file" -> q(f2), "expr" -> q("two columns, 200 keys m000..m199 each"), "confs" -> "[]",
    "rows" -> "50", "footer_schema" -> q(footer(s"$out/$f2")))
  // Shredding off: the layout every Spark version can write.
  footerCase("shredding-off", """parse_json(format_string('{"a":%d,"b":"s%d"}', id, id))""",
    Seq("spark.sql.variant.writeShredding.enabled" -> "false"))
}

// ---------------- 2. reads (VS-2), Spark 4.2.0+ (the rewrite and its 4.3 knobs); data and queries of research note 9.1
if (major >= 2) {
  val rd = spark.sql("""SELECT id k, parse_json(CASE WHEN id = 150 THEN '{"a":"x"}' ELSE concat('{"a":', id, '}') END) v FROM range(0, 200)""")
  writeDf(rd, "read-int-with-residual")
  val loc = s"$out/read-int-with-residual.parquet"
  val queries = Seq(
    "strict-cast-filtered-out" -> "select variant_get(v,'$.a','int') a from t where k < 10 order by k",
    "strict-cast-in-filter" -> "select k from t where variant_get(v,'$.a','int') > 190",
    "try-cast-residual-row" -> "select try_variant_get(v,'$.a','int') a from t where k = 150",
    "two-types-one-path" -> "select variant_get(v,'$.a','string') s, try_variant_get(v,'$.a','int') i from t where k in (3, 150) order by k",
    "whole-variant-and-path" -> "select to_json(v) j, try_variant_get(v,'$.a','int') a from t where k in (3, 150) order by k",
    "is-null-whole" -> "select count(*) c, count(v) cv from t where v is null")
  val pushConfs = Seq(Seq("spark.sql.variant.pushVariantIntoScan" -> "true"), Seq("spark.sql.variant.pushVariantIntoScan" -> "false")) ++
    (if (major >= 3) Seq(
      Seq("spark.sql.variant.pushVariantIntoScan" -> "true", "spark.sql.variant.pushVariantIntoScan.deferCastError" -> "true"),
      Seq("spark.sql.variant.pushVariantIntoScan" -> "true", "spark.sql.variant.pushVariantIntoScan.pullOutExtractions" -> "false"))
    else Seq())
  for (cs <- pushConfs; (qn, sql) <- queries) {
    val res = withConfs(cs) { spark.read.parquet(loc).createOrReplaceTempView("t"); run(sql) }
    entry("read", qn, "file" -> q("read-int-with-residual.parquet"), "confs" -> jarr(cs.map { case (k, v) => s"$k=${v}" }),
      "sql" -> q(sql), "result" -> res)
  }
  // Mixed layout: two files of one table with different inferred schemas (a int64 vs a string).
  val dirM = s"$tmp/mixed"
  spark.sql("SELECT id k, parse_json(concat('{\"a\":', id, '}')) v FROM range(0, 20)").coalesce(1).write.mode("overwrite").parquet(dirM)
  spark.sql("SELECT id k, parse_json(concat('{\"a\":\"s', id, '\"}')) v FROM range(20, 40)").coalesce(1).write.mode("append").parquet(dirM)
  val mixedFiles = new java.io.File(dirM).listFiles().filter(_.getName.endsWith(".parquet")).sortBy(f => footer(f.getPath).length)
  new java.io.File(s"$out/mixed").mkdirs()
  mixedFiles.zipWithIndex.foreach { case (f, i) => Files.copy(f.toPath, Paths.get(s"$out/mixed/part-$i.parquet"), StandardCopyOption.REPLACE_EXISTING) }
  val mixedFooters = new java.io.File(s"$out/mixed").listFiles().filter(_.getName.endsWith(".parquet")).sortBy(_.getName).map(f => footer(f.getPath)).toSeq
  for (push <- Seq("true", "false"); (qn, sql) <- Seq(
    "mixed-to-json" -> "select k, to_json(v) j from t order by k limit 3 offset 18",
    "mixed-try-int" -> "select count(try_variant_get(v,'$.a','int')) c from t",
    "mixed-try-string" -> "select count(try_variant_get(v,'$.a','string')) c from t",
    "mixed-strict-string" -> "select k, variant_get(v,'$.a','string') s from t order by k limit 3 offset 19")) {
    val cs = Seq("spark.sql.variant.pushVariantIntoScan" -> push)
    val res = withConfs(cs) { spark.read.parquet(s"$out/mixed").createOrReplaceTempView("t"); run(sql) }
    entry("read", qn, "file" -> q("mixed/"), "confs" -> jarr(cs.map { case (k, v) => s"$k=$v" }), "sql" -> q(sql), "result" -> res)
  }
  entry("read", "mixed-footers", "file" -> q("mixed/"), "footer_schemas" -> jarr(mixedFooters))
  // IS NULL on a missing field against an explicit JSON null.
  val nd = spark.sql("""SELECT id k, parse_json(CASE id WHEN 0 THEN '{"a":1}' WHEN 1 THEN '{"a":null}' WHEN 2 THEN '{}' WHEN 3 THEN 'null' ELSE '{"a":5}' END) v FROM range(0, 5)""")
  writeDf(nd, "null-vs-missing")
  for (push <- Seq("true", "false"); (qn, sql) <- Seq(
    "null-vs-missing-try-int" -> "select k, try_variant_get(v,'$.a','int') a, try_variant_get(v,'$.a','int') is null n from t order by k",
    "null-vs-missing-variant" -> "select k, variant_get(v,'$.a','variant') is null n, to_json(variant_get(v,'$.a','variant')) j from t order by k",
    "null-vs-missing-colon" -> "select k, v:a is null n, cast(v:a as string) s from t order by k",
    "null-vs-missing-strict-string" -> "select k, variant_get(v,'$.a','string') s from t order by k")) {
    val cs = Seq("spark.sql.variant.pushVariantIntoScan" -> push)
    val res = withConfs(cs) { spark.read.parquet(s"$out/null-vs-missing.parquet").createOrReplaceTempView("t"); run(sql) }
    entry("read", qn, "file" -> q("null-vs-missing.parquet"), "confs" -> jarr(cs.map { case (k, v) => s"$k=$v" }), "sql" -> q(sql), "result" -> res)
  }
  val nf = footer(s"$out/null-vs-missing.parquet")
  entry("read", "null-vs-missing-footer", "footer_schema" -> q(nf))

  // ---------------- 3. pruning (VS-3): a filter on a shredded leaf, with and without residual values in the row group
  // Small row groups (parquet.block.size 4 KiB) so the file has several; rows only (skipped groups are not a golden).
  val pa = spark.sql("SELECT id k, parse_json(concat('{\"a\":', id, ',\"s\":\"p', id, '\"}')) v FROM range(0, 400)")
  writeDf(pa, "prune-clean", blockSize = 4096)
  val pb = spark.sql("SELECT id k, parse_json(CASE WHEN id IN (7, 250) THEN concat('{\"a\":\"r', id, '\",\"s\":\"p', id, '\"}') ELSE concat('{\"a\":', id, ',\"s\":\"p', id, '\"}') END) v FROM range(0, 400)")
  writeDf(pb, "prune-residual", blockSize = 4096)
  val groups = Seq("prune-clean", "prune-residual").map { n =>
    val r = ParquetFileReader.open(HadoopInputFile.fromPath(new Path(s"$out/$n.parquet"), new Configuration()))
    try n -> r.getRowGroups.size finally r.close()
  }
  for (n <- Seq("prune-clean", "prune-residual"); push <- Seq("true", "false");
       (qn, sql) <- Seq(
         "gt-try" -> "select k from t where try_variant_get(v,'$.a','int') > 390 order by k",
         "eq-try" -> "select k from t where try_variant_get(v,'$.a','int') = 7 order by k",
         "lt-try-residual-range" -> "select k from t where try_variant_get(v,'$.a','int') < 10 order by k",
         "gt-strict" -> "select k from t where variant_get(v,'$.a','int') > 390 order by k",
         "string-leaf-eq" -> "select k from t where variant_get(v,'$.s','string') = 'p250' order by k",
         "not-null-try" -> "select count(*) c from t where try_variant_get(v,'$.a','int') is not null")) {
    val cs = Seq("spark.sql.variant.pushVariantIntoScan" -> push)
    val res = withConfs(cs) { spark.read.parquet(s"$out/$n.parquet").createOrReplaceTempView("t"); run(sql) }
    entry("prune", s"$n/$qn", "file" -> q(s"$n.parquet"), "confs" -> jarr(cs.map { case (k, v) => s"$k=$v" }), "sql" -> q(sql), "result" -> res)
  }
  entry("prune", "row-groups", groups.map { case (n, c) => n -> c.toString }: _*)
}

// ---------------- 4. interop-write (V-A): the four file kinds Spark 4.0.0 is asked to read (written by 4.2.0 only)
if (major == 2) {
  val df = spark.range(0, 20).selectExpr("id k", "parse_json(concat('{\"a\":', id, '}')) v")
  Seq(
    ("annotated-shredded", Seq[(String, String)]()),
    ("annotated-unshredded", Seq("spark.sql.variant.writeShredding.enabled" -> "false")),
    ("unannotated-shredded", Seq("spark.sql.parquet.variant.annotateLogicalType.enabled" -> "false")),
    ("unannotated-unshredded", Seq("spark.sql.parquet.variant.annotateLogicalType.enabled" -> "false", "spark.sql.variant.writeShredding.enabled" -> "false"))
  ).foreach { case (n, cs) =>
    val f = writeDf(df, s"interop-$n", cs)
    entry("interop-write", n, "file" -> q(f), "confs" -> jarr(cs.map { case (k, v) => s"$k=$v" }), "footer_schema" -> q(footer(s"$out/$f")),
      "expected_to_json_k3" -> q("""{"a":3}"""))
  }
}

// ---------------- 5. buffer: what counts toward the 64 MiB buffer (4.1.0+; row count stays under 4,096)
// 70 rows with a 1.2 MiB string column `pad` (row size ~84 MiB in all, over 64 MiB) and a tiny variant: rows 0..59 {"a"},
// rows 60..69 {"b"} (b in 14% of rows). If the buffer counted variant bytes, all 70 rows would be seen and both a and b would
// shred. If it counts the row size, it fills at ~53 rows, only {"a"} is seen and only a shreds.
if (major >= 1) {
  val df = spark.sql("""SELECT id k, parse_json(CASE WHEN id < 60 THEN concat('{"a":', id, '}') ELSE concat('{"b":', id, '}') END) v,
    repeat('x', 1258291) pad FROM range(0, 70)""")
  val f = writeDf(df, "buffer-row-size")
  val schema = footer(s"$out/$f")
  entry("buffer", "row-size-vs-variant-bytes", "file" -> q(f), "footer_schema" -> q(schema.replaceAll("(?s)\\s+", " ")),
    "b_shredded" -> (schema.contains("group b")).toString, "a_shredded" -> (schema.contains("group a")).toString)
  new java.io.File(s"$out/$f").delete()
}

Files.write(Paths.get(s"$out/EXPECTED.json"),
  (s"""{"spark": ${q(ver)}, "generator": "tests/scripts/variant_shredding_goldens.scala", "entries": [\n""" + entries.mkString(",\n") + "\n]}\n").getBytes("UTF-8"))
System.exit(0)
