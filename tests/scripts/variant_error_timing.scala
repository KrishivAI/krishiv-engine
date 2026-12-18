// SPDX-License-Identifier: Apache-2.0
// Spark goldens for when a strict variant_get raises once spark.sql.variant.pushVariantIntoScan
// pushes it into the Parquet scan (design 0.4-VS1 §4). Writes the tables t1, t2, t3, t4 and u under
// /out/<table>/ and the results of each query, under both pushVariantIntoScan settings, to
// /out/expected-$VER.json. Run (repo root), for 4.2.0 (4.1.0 gives the same results; 4.3.0 differs
// where it pulls an extraction through a join):
//   echo ':paste /s/variant_error_timing.scala' | docker run --rm -i -e HOME=/tmp -e VER=4.2.0 \
//     -v "$PWD/tests/fixtures/parquet/variant-error-timing:/out" -v "$PWD/tests/scripts:/s:ro" \
//     apache/spark:4.2.0 /opt/spark/bin/spark-shell --master 'local[1]' --conf spark.ui.enabled=false
// A table is written only when its directory is missing, so a run against another version reads the
// committed files. Tables:
// - t1: 200 rows, one row group; row k = 150 holds {"a":"x"}, which does not cast to INT.
// - t2: 3000 rows sorted by k, row groups of about 1235 rows, 50-row pages; k = 1500 holds
//   {"a":3000000000}, which overflows INT. Page-index pruning on k decides whether it is read.
// - t3: 200 rows partitioned by p = k % 10; k = 77 (p = 7) holds {"a":3000000000}.
// - t4: 2000 rows, two variant columns that each hold one value overflowing INT: v1 at k = 900,
//   v2 at k = 10. Which value the error names shows the order: the vectorized reader assembles one
//   column at a time (v1's, whatever the select order); with the rewrite off it is the first row's.
// - u: 10 rows (p, k, x); x = 1 on p = 1 and 2, the dynamic partition pruning side.
import java.nio.file.{Files, Paths}
import org.apache.spark.SparkThrowable

val ver = sys.env.getOrElse("VER", spark.version)
spark.conf.set("spark.sql.session.timeZone", "UTC")
if (!Files.exists(Paths.get("/out/t1"))) {
  spark.range(0, 200).selectExpr("id k", "parse_json(case when id = 150 then '{\"a\":\"x\"}' else concat('{\"a\":', id, '}') end) v")
    .coalesce(1).write.parquet("/out/t1")
}
if (!Files.exists(Paths.get("/out/t2"))) {
  spark.range(0, 3000).selectExpr("id k", "parse_json(case when id = 1500 then '{\"a\":3000000000}' else concat('{\"a\":', id, ',\"pad\":\"', repeat('z', 40), '\"}') end) v")
    .coalesce(1).sortWithinPartitions("k").write.option("parquet.block.size", "16384")
    .option("parquet.page.row.count.limit", "50").option("parquet.page.size", "1024").parquet("/out/t2")
}
if (!Files.exists(Paths.get("/out/t3"))) {
  spark.range(0, 200).selectExpr("id k", "id % 10 p", "parse_json(case when id = 77 then '{\"a\":3000000000}' else concat('{\"a\":', id, '}') end) v")
    .coalesce(1).write.partitionBy("p").parquet("/out/t3")
}
if (!Files.exists(Paths.get("/out/t4"))) {
  spark.range(0, 2000).selectExpr("id k",
      "parse_json(case when id = 900 then '{\"a\":3000000900}' else concat('{\"a\":', id, '}') end) v1",
      "parse_json(case when id = 10 then '{\"a\":3000000010}' else concat('{\"a\":', id, '}') end) v2")
    .coalesce(1).write.parquet("/out/t4")
}
if (!Files.exists(Paths.get("/out/u"))) {
  spark.range(0, 10).selectExpr("id p", "id k", "case when id in (1, 2) then 1 else 0 end x").coalesce(1).write.parquet("/out/u")
}
def q(x: String): String = "\"" + x.flatMap { case '"' => "\\\""; case '\\' => "\\\\"; case '\n' => "\\n"; case c => c.toString } + "\""
// The error classes from the outermost exception inward, e.g. FAILED_READ_FILE.NO_HINT then INVALID_VARIANT_CAST.
def chain(e: Throwable): Seq[String] = Iterator.iterate(e)(_.getCause).takeWhile(_ != null)
  .collect { case s: SparkThrowable if s.getCondition != null => s.getCondition }.toSeq
val queries = Seq(
  "select variant_get(v, '$.a', 'int') a from t1 where k < 10",
  "select v, variant_get(v, '$.a', 'int') a from t1 where k < 10",
  "select v, variant_get(v, '$.a', 'int') a from t1",
  "select variant_get(t1.v, '$.a', 'int') a from t1 join u on t1.k = u.k",
  "select /*+ BROADCAST(u) */ variant_get(t1.v, '$.a', 'int') a from t1 join u on t1.k = u.k where u.x = 1",
  "select x.a from (select k, variant_get(v, '$.a', 'int') a from t1) x join u on x.k = u.k",
  "select x.a from (select k, variant_get(v, '$.a', 'int') a from t2) x join u on x.k = u.k",
  "select variant_get(v, '$.a', 'int') a from t2 where k < 10",
  "select variant_get(v, '$.a', 'int') a from t2 where k = 1240",
  "select variant_get(v, '$.a', 'int') a from t2 where k = 1300",
  "select variant_get(v, '$.a', 'int') a from t2 where k >= 2400 and k < 2410",
  "select variant_get(v, '$.a', 'int') a from t2 where k >= 1490 and k < 1495",
  "select variant_get(v, '$.a', 'int') a from t2 where k = 1500",
  "select variant_get(v, '$.a', 'int') a from t2 where k = 1520",
  "select variant_get(v, '$.a', 'int') a from t2 where k > 1000000",
  "select variant_get(t3.v, '$.a', 'int') a from t3 join u on t3.p = u.p where u.x = 1",
  "select x.a from (select p, variant_get(v, '$.a', 'int') a from t3) x join u on x.p = u.p where u.x = 1",
  "select /*+ BROADCAST(u) */ x.a from (select p, variant_get(v, '$.a', 'int') a from t3) x join u on x.p = u.p where u.x = 1",
  "select variant_get(t3.v, '$.a', 'int') a from t3 where p = 3",
  "select variant_get(v1, '$.a', 'int') a, variant_get(v2, '$.a', 'int') b from t4",
  "select variant_get(v2, '$.a', 'int') b, variant_get(v1, '$.a', 'int') a from t4")
val cases = for (push <- Seq(true, false); query <- queries) yield {
  spark.conf.set("spark.sql.variant.pushVariantIntoScan", push.toString)
  Seq("t1", "t2", "t3", "t4", "u").foreach(n => spark.read.parquet(s"/out/$n").createOrReplaceTempView(n))
  val outcome = try {
    val rows = spark.sql(query).collect().map(r => if (r.isNullAt(r.length - 1)) "null" else r.get(r.length - 1).toString).sorted
    s""""rows": ${rows.length}, "last_column": [${rows.map(q).mkString(", ")}]"""
  } catch { case e: Throwable =>
    val value = "The variant value `([^`]*)`".r
    val named = Iterator.iterate(e)(_.getCause).takeWhile(_ != null).flatMap(x => Option(x.getMessage))
      .flatMap(value.findFirstMatchIn(_)).map(_.group(1)).take(1).toSeq
    val extra = if (query.contains(" from t4")) named.map(v => s""", "value": ${q(v)}""").mkString else ""
    s""""error": [${chain(e).map(q).mkString(", ")}]$extra""" }
  s"""  {"push": $push, "sql": ${q(query)}, $outcome}"""
}
Files.write(Paths.get(s"/out/expected-$ver.json"),
  (s"""{"spark": ${q(spark.version)}, "cases": [\n""" + cases.mkString(",\n") + "\n]}\n").getBytes("UTF-8"))
System.exit(0)
