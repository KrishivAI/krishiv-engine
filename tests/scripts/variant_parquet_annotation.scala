// SPDX-License-Identifier: Apache-2.0
// The Parquet `VARIANT(1)` annotation as Spark writes and reads it (V-A): the fixtures
// spark-4.0.0-written, spark-4.2.0-written and spark-4.2.0-no-spark-schema, and what each release's
// reads of them give (annotation-reads-<version>.txt, asserted by
// crates/krishiv-session/tests/variant_parquet.rs and crates/krishiv-io/src/parquet/variant_check/tests.rs).
// Run (repo root) on a copy of the fixtures the container's user may write to, `write` with 4.0.0 and 4.2.0 first,
// then `read` with each of 4.0.0, 4.1.0 and 4.2.0, and copy the wanted files back:
//   out=$(mktemp -d) && cp tests/fixtures/parquet/variant/*.parquet "$out" && chmod -R a+rwX "$out"
//   echo ':load /s/variant_parquet_annotation.scala' | docker run --rm -i -e DO=read -e VERSION=4.2.0 -e HOME=/tmp \
//     -v "$out:/out" -v "$PWD/tests/scripts:/s:ro" apache/spark:4.2.0 /opt/spark/bin/spark-shell --conf spark.ui.enabled=false
// (`-i` quits 4.0.0's shell before the script runs.)
import java.nio.file.{Files, Paths, StandardCopyOption}
import scala.collection.mutable.ArrayBuffer
import scala.util.Try

val version = sys.env("VERSION")
val ignoreKey = "spark.sql.parquet.ignoreVariantAnnotation"
spark.conf.set("spark.sql.session.timeZone", "UTC")

// Shredding is off; the annotation is the release's default.
def write(): Unit = {
  spark.conf.set("spark.sql.variant.writeShredding.enabled", "false")
  val dir = s"/tmp/annotation-$version"
  spark.sql("""SELECT id AS k, parse_json(concat('{"a":', id, '}')) AS v,
    named_struct('x', parse_json('1')) AS s FROM range(0, 3)""").coalesce(1).write.mode("overwrite").parquet(dir)
  val part = new java.io.File(dir).listFiles().filter(_.getName.endsWith(".parquet")).head
  Files.copy(part.toPath, Paths.get(s"/out/spark-$version-written.parquet"), StandardCopyOption.REPLACE_EXISTING)
  // The same row groups under a footer without Spark's schema, as a non-Spark writer leaves it.
  if (version == "4.2.0") {
    import org.apache.hadoop.fs.Path
    import org.apache.parquet.hadoop.{ParquetFileReader, ParquetFileWriter}
    import org.apache.parquet.hadoop.util.{HadoopInputFile, HadoopOutputFile}
    val conf = spark.sparkContext.hadoopConfiguration
    val in = HadoopInputFile.fromPath(new Path(part.getPath), conf)
    val reader = ParquetFileReader.open(in)
    val schema = reader.getFileMetaData.getSchema
    reader.close()
    val out = HadoopOutputFile.fromPath(new Path("/tmp/no-spark-schema.parquet"), conf)
    val w = new ParquetFileWriter(out, schema, ParquetFileWriter.Mode.OVERWRITE, 134217728L, 8388608)
    w.start()
    w.appendFile(in)
    w.end(new java.util.HashMap[String, String]())
    Files.copy(Paths.get("/tmp/no-spark-schema.parquet"), Paths.get("/out/spark-4.2.0-no-spark-schema.parquet"),
      StandardCopyOption.REPLACE_EXISTING)
  }
}

def one(s: String): String = s.replace("\n", "\\n")
// The exception's chain of classes, with Spark's condition where it has one, and the root's message
// (an internal error's message is left out of the text only past its first line).
def failure(e: Throwable): String = {
  val chain = Iterator.iterate(e)(_.getCause).takeWhile(_ != null).toSeq
  val names = chain.map { x =>
    val c = x match { case s: org.apache.spark.SparkThrowable => Option(s.getCondition).getOrElse(""); case _ => "" }
    x.getClass.getSimpleName + (if (c.isEmpty) "" else s"[$c]")
  }
  s"ERROR ${names.mkString(" <- ")}: ${one(String.valueOf(chain.last.getMessage))}"
}
def result(body: => String): String = Try(body).fold(failure, identity)

def read(): Unit = {
  val lines = ArrayBuffer[String]()
  val ddls = Seq("k BIGINT, v STRUCT<value: BINARY>", "k BIGINT, v STRUCT<value: BINARY, metadata: BINARY>",
    "k BIGINT, v STRUCT<metadata: BINARY, value: BINARY>", "k BIGINT, v STRING", "k BIGINT, v VARIANT",
    "k BIGINT, s STRUCT<x: STRUCT<value: BINARY>>", "k BIGINT, s STRUCT<x: STRUCT<value: BINARY, missing: BINARY>>",
    "k BIGINT, v STRUCT<value: BINARY, t: TIMESTAMP, n: TIMESTAMP_NTZ, d: DECIMAL(9, 2), e: DECIMAL(18, 4), " +
      "f: DECIMAL(38, 6), o: DATE, a: ARRAY<INT>, m: MAP<STRING, INT>, r: STRUCT<y: INT>>",
    "k BIGINT, v ARRAY<BINARY>", "k BIGINT, v ARRAY<STRUCT<value: BINARY>>", "k BIGINT, v MAP<STRING, BINARY>",
    "k BIGINT")
  for (file <- Seq("spark-4.0.0-written", "spark-4.2.0-written", "spark-4.2.0-no-spark-schema", "krishiv-written");
       ignore <- Seq("false", "true")) {
    spark.conf.set(ignoreKey, ignore)
    val path = s"/out/$file.parquet"
    lines += s"$file | ignore=$ignore | schema | " + result(spark.read.parquet(path).schema.toDDL)
    lines += s"$file | ignore=$ignore | collect | " +
      result(spark.read.parquet(path).collect().length + " rows")
    if (file != "krishiv-written") for (ddl <- ddls)
      lines += s"$file | ignore=$ignore | $ddl | " +
        result(spark.read.schema(ddl).parquet(path).collect().length + " rows")
  }
  spark.conf.unset(ignoreKey)
  lines += "spark-4.2.0-written | read option ignore=true | k BIGINT, v STRUCT<value: BINARY> | " + result(
    spark.read.option(ignoreKey, "true").schema("k BIGINT, v STRUCT<value: BINARY>")
      .parquet("/out/spark-4.2.0-written.parquet").collect().length + " rows")
  Files.write(Paths.get(s"/out/annotation-reads-$version.txt"), (lines.mkString("\n") + "\n").getBytes("UTF-8"))
}
if (sys.env("DO") == "write") write() else read()
System.exit(0)
