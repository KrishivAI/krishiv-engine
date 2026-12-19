// SPDX-License-Identifier: Apache-2.0
// Writes the goldens of `spark.sql.variant.forceShreddingSchemaForTest` into
// tests/fixtures/parquet/variant-shredding-inference/forced-<version>.txt: one
// `case<TAB>DDL<TAB>confs<TAB>result` line per case. The result is the shredding schema read from
// the footer of the file Spark wrote for a column `v`, or `error:<condition>` when the write fails.
// Run once per version 4.1.0, 4.2.0 and 4.3.0 (from the repo root):
//   docker run --rm -u root -v "$PWD/tests/fixtures/parquet/variant-shredding-inference:/out" \
//     -v "$PWD/tests/scripts:/s" apache/spark:4.2.0 /opt/spark/bin/spark-shell --master 'local[1]' \
//     --conf spark.ui.enabled=false -i /s/variant_shredding_forced.scala
import java.nio.file.{Files, Paths}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.{GroupType, LogicalTypeAnnotation => L, Type => PType}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName._
import scala.jdk.CollectionConverters._

def scalar(t: PType): String = {
  val p = t.asPrimitiveType
  (p.getPrimitiveTypeName, p.getLogicalTypeAnnotation) match {
    case (_, d: L.DecimalLogicalTypeAnnotation) => s"decimal(${d.getPrecision},${d.getScale})"
    case (INT32, _: L.DateLogicalTypeAnnotation) => "date"
    case (INT32, i: L.IntLogicalTypeAnnotation) if i.getBitWidth == 8 => "tinyint"
    case (INT32, i: L.IntLogicalTypeAnnotation) if i.getBitWidth == 16 => "smallint"
    case (INT32, _) => "int"
    case (INT64, ts: L.TimestampLogicalTypeAnnotation) =>
      if (ts.isAdjustedToUTC) "timestamp" else "timestamp_ntz"
    case (INT64, _) => "bigint"
    case (BOOLEAN, _) => "boolean"
    case (DOUBLE, _) => "double"
    case (FLOAT, _) => "float"
    case (BINARY, _: L.StringLogicalTypeAnnotation) => "string"
    case (BINARY, _) => "binary"
    case other => s"other:$other"
  }
}
def node(g: GroupType): String = {
  if (!g.containsField("typed_value")) return "variant"
  val t = g.getType("typed_value")
  if (t.isPrimitive) scalar(t)
  else {
    val tg = t.asGroupType
    if (tg.getLogicalTypeAnnotation.isInstanceOf[L.ListLogicalTypeAnnotation])
      "[" + node(tg.getType(0).asGroupType.getType(0).asGroupType) + "]"
    else "{" + tg.getFields.asScala.map(f => f.getName + ": " + node(f.asGroupType)).mkString(", ") + "}"
  }
}
def condition(e: Throwable): String = e match {
  case t: org.apache.spark.SparkThrowable if t.getCondition != null => t.getCondition
  case _ if e.getCause != null => condition(e.getCause)
  case _ => e.getClass.getName
}
val F = "spark.sql.variant.forceShreddingSchemaForTest"
val On = "spark.sql.variant.writeShredding.enabled"
val I = "spark.sql.variant.inferShreddingSchema"
val on = Seq(On -> "true")
type Case = (String, String, Seq[(String, String)])
val scalars = Seq("boolean", "tinyint", "smallint", "int", "bigint", "float", "double", "string", "binary",
  "date", "timestamp", "timestamp_ntz", "decimal(5,2)", "decimal(18,4)", "decimal(38,10)")
val cases: Seq[Case] = scalars.map(t => (t, t, on)) ++ Seq(
  ("upper_case", "BIGINT", on),
  ("variant", "variant", on),
  ("table_schema", "a int, b string", on),
  ("struct", "struct<a: int, b: string>", on),
  ("field_order", "b string, a int", on),
  ("field_case", "Zed int, alpha string", on),
  ("quoted_field", "`a b` int", on),
  ("nested", "a struct<x: int, y: array<string>>, b variant", on),
  ("array", "array<bigint>", on),
  ("array_of_struct", "array<struct<a: int>>", on),
  ("map", "map<string, int>", on),
  ("map_field", "a map<string, int>", on),
  ("interval", "interval day", on),
  ("garbage", "a int int", on),
  ("unknown_type", "nosuchtype", on),
  ("infer_off", "a int", on :+ (I -> "false")),
  ("shredding_off", "a int", Seq(On -> "false")),
  ("shredding_off_bad", "map<string, int>", Seq(On -> "false"))
)
def write(dir: String, select: Seq[String], ddl: String, confs: Seq[(String, String)]): GroupType = {
  val all = confs :+ (F -> ddl)
  all.foreach { case (k, v) => spark.conf.set(k, v) }
  try spark.range(0, 3, 1, 1).selectExpr(select: _*).write.mode("overwrite").parquet(dir)
  finally all.foreach { case (k, _) => spark.conf.unset(k) }
  val f = new java.io.File(dir).listFiles().filter(_.getName.endsWith(".parquet")).head
  val r = ParquetFileReader.open(HadoopInputFile.fromPath(new Path(f.getPath), new Configuration()))
  try r.getFileMetaData.getSchema finally r.close()
}
try {
  val lines = cases.zipWithIndex.map { case ((name, ddl, confs), i) =>
    val result =
      try node(write(s"/tmp/forced-$i", Seq("""parse_json('{"a":1}') AS v"""), ddl, confs).getType("v").asGroupType)
      catch { case e: Throwable => "error:" + condition(e) }
    val c = confs.map { case (k, v) => s"${k.split('.').last}=$v" }.mkString(",")
    s"$name\t$ddl\t$c\t$result"
  }
  Files.write(Paths.get(s"/out/forced-${spark.version}.txt"), (lines.mkString("\n") + "\n").getBytes("UTF-8"))
  // Not a golden: Spark zips the table's columns with the shredding struct's fields.
  val wide = write("/tmp/forced-wide", Seq("id AS a", "id AS b", "id AS c", "id AS d", "parse_json('1') AS v"), "int", on)
  println("WIDE " + wide.getFields.asScala.map(_.getName).mkString(","))
  sys.exit(0)
} catch { case e: Throwable => e.printStackTrace(); sys.exit(1) }
