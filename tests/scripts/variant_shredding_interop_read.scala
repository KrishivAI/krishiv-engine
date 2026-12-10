// SPDX-License-Identifier: Apache-2.0
// Reads the four interop-* files that variant_shredding_goldens.scala wrote with Spark 4.2.0 and records what
// the running Spark (4.0.0) does with each, under spark.sql.variant.allowReadingShredded false and true.
// Writes /out/INTEROP_READ.json. Run (repo root), the 4.2.0 fixture directory mounted read-write:
//   echo ':load /s/variant_shredding_interop_read.scala' | docker run --rm -i -e HOME=/tmp \
//     -v "$PWD/tests/fixtures/spark-4.0.0/variant-shredding:/out" \
//     -v "$PWD/tests/fixtures/spark-4.2.0/variant-shredding:/in:ro" -v "$PWD/tests/scripts:/s:ro" \
//     apache/spark:4.0.0 /opt/spark/bin/spark-shell --conf spark.ui.enabled=false
import java.nio.file.{Files, Paths}
def q(x: Any): String = if (x == null) "null" else "\"" + x.toString.flatMap { case '"' => "\\\""; case '\\' => "\\\\"; case '\n' => "\\n"; case c => c.toString } + "\""
val lines = scala.collection.mutable.ArrayBuffer[String]()
val combos = for (n <- Seq("annotated-shredded", "annotated-unshredded", "unannotated-shredded", "unannotated-unshredded"); allow <- Seq("false", "true")) yield (n, allow)
combos.foreach { case (n, allow) =>
  spark.conf.set("spark.sql.variant.allowReadingShredded", allow)
  val r = try { "{\"rows\": " + q(spark.read.parquet(s"/in/interop-$n.parquet").selectExpr("to_json(v)").where("k = 3").collect.mkString(",")) + "}" }
  catch { case e: Throwable =>
    var c: Throwable = e; while (c.getCause != null) c = c.getCause
    val chain = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).toSeq
    val cond = chain.collect { case t: org.apache.spark.SparkThrowable if t.getCondition != null => t.getCondition + " (" + t.getSqlState + ")" }.mkString(" <- ")
    "{\"error\": " + q(cond) + ", \"root\": " + q(c.getClass.getSimpleName + ": " + Option(c.getMessage).getOrElse("").split("\n")(0).take(200)) + "}" }
  lines += s"""  {"spark": ${q(spark.version)}, "file": ${q(s"interop-$n.parquet")}, "allowReadingShredded": $allow, "query": "to_json(v) where k = 3", "result": $r}"""
}
Files.write(Paths.get("/out/INTEROP_READ.json"), ("[\n" + lines.mkString(",\n") + "\n]\n").getBytes("UTF-8"))
System.exit(0)
