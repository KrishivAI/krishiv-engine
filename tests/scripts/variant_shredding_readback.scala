// SPDX-License-Identifier: Apache-2.0
// Checks that Spark reads the shredded VARIANT files Krishiv writes: for every
// case of tests/fixtures/parquet/variant-shredding-inference/, the rows Spark reads from the file
// Krishiv wrote (/krishiv/<case>.parquet) must equal the rows it reads from the shredded file
// Spark 4.2.0 wrote for the same input (spark-4.2.0/<case>.parquet): values, their variant types
// (shredding changes a rescaled number's type, in both) and a pushed-down extraction. Run (from the repo root,
// with Spark 4.2.0 and 4.3.0):
//   out=$(mktemp -d)
//   KRISHIV_SHREDDED_OUT=$out cargo nextest run -p krishiv-io --run-ignored only write_shredded_files_for_spark
//   docker run --rm -v "$PWD/tests/fixtures/parquet/variant-shredding-inference:/fixtures:ro" \
//     -v "$out:/krishiv:ro" -v "$PWD/tests/scripts:/s:ro" apache/spark:4.3.0 /opt/spark/bin/spark-shell \
//     --master 'local[1]' --conf spark.ui.enabled=false -i /s/variant_shredding_readback.scala
import java.io.File
try {
  spark.conf.set("spark.sql.session.timeZone", "UTC")
  def rows(path: String, expr: String): Seq[String] =
    spark.read.parquet(path).selectExpr(expr).collect().map(r => String.valueOf(r.get(0))).toSeq
  val exprs = Seq("to_json(v)", "schema_of_variant(v)", "to_json(try_variant_get(v, '$.a', 'variant'))")
  val inputs = new File("/fixtures/spark-4.2.0").listFiles.filter(_.getName.endsWith(".parquet")).sortBy(_.getName)
  val wrong = for {
    f <- inputs.toSeq
    expr <- exprs
    want = rows(f.getPath, expr)
    got = rows(s"/krishiv/${f.getName}", expr)
    if got != want
  } yield s"${f.getName} $expr: ${got.zip(want).find(p => p._1 != p._2)} (${got.size} rows, want ${want.size})"
  wrong.foreach(println)
  println(s"Spark ${spark.version}: ${inputs.size} files, ${wrong.size} differences")
  sys.exit(if (wrong.isEmpty && inputs.nonEmpty) 0 else 1)
} catch { case e: Throwable => e.printStackTrace(); sys.exit(2) }
