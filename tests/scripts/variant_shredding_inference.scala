// SPDX-License-Identifier: Apache-2.0
// Writes the goldens of VARIANT shredding-schema inference into
// tests/fixtures/parquet/variant-shredding-inference/: per case, the input rows as an unshredded
// Parquet file (inputs/<case>.parquet) and the shredding schema Spark infers for them
// (expected-<version>.txt, one `case<TAB>confs<TAB>schema` line, read from the footer of the file
// Spark wrote) and, from 4.2.0, that file itself (spark-4.2.0/<case>.parquet). Run once per version 4.1.0, 4.2.0 and 4.3.0 (from the repo root):
//   docker run --rm -u root -v "$PWD/tests/fixtures/parquet/variant-shredding-inference:/out" \
//     -v "$PWD/tests/scripts:/s" apache/spark:4.2.0 /opt/spark/bin/spark-shell --master 'local[1]' \
//     --conf spark.ui.enabled=false -i /s/variant_shredding_inference.scala
import java.nio.file.{Files, Paths, StandardCopyOption}
import scala.jdk.CollectionConverters._
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.parquet.schema.{GroupType, LogicalTypeAnnotation => L, Type => PType}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName._

def json(expr: String): String = s"parse_json($expr)"
def lit(s: String): String = json("'" + s + "'")
def keys(n: Int, fmt: String): String =
  json("'{" + (0 until n).map(i => "\"" + fmt.format(i) + "\":" + i).mkString(",") + "}'")

val W = "spark.sql.variant.shredding.maxSchemaWidth"
val D = "spark.sql.variant.shredding.maxSchemaDepth"
type Case = (String, Int, String, Seq[(String, String)])
val cases: Seq[Case] = Seq(
  ("flat", 20, json("""format_string('{"a":%d,"b":"s%d","c":true}', id, id)"""), Seq()),
  ("root_long", 10, "CAST(id AS VARIANT)", Seq()),
  ("root_string", 10, "CAST(CAST(id AS STRING) AS VARIANT)", Seq()),
  ("root_null_only", 5, lit("null"), Seq()),
  ("all_sql_null", 5, "CAST(NULL AS VARIANT)", Seq()),
  ("empty_object", 5, lit("{}"), Seq()),
  ("empty_array", 5, lit("[]"), Seq()),
  ("big_long", 5, "CAST(9000000000000000000 + id AS VARIANT)", Seq()),
  ("long18", 5, "CAST(999999999999999999 AS VARIANT)", Seq()),
  ("long_and_big", 6, "CAST(IF(id % 2 = 0, id, 9000000000000000000) AS VARIANT)", Seq()),
  ("big_and_decimal", 6, "IF(id % 2 = 0, CAST(9000000000000000000 AS VARIANT), CAST(1.25BD AS VARIANT))", Seq()),
  ("decimal_small", 5, "CAST(0.001BD AS VARIANT)", Seq()),
  ("decimal_scales", 6, "IF(id % 2 = 0, CAST(1.5BD AS VARIANT), CAST(12.345BD AS VARIANT))", Seq()),
  ("decimal_long", 6, "IF(id % 2 = 0, CAST(id AS VARIANT), CAST(1.50BD AS VARIANT))", Seq()),
  ("decimal_scale0", 6, "CAST(CAST(id AS DECIMAL(20, 0)) AS VARIANT)", Seq()),
  ("decimal_19", 5, "CAST(1234567890123456.789BD AS VARIANT)", Seq()),
  ("decimal_overflow", 6, "IF(id % 2 = 0, CAST(12345678901234567890123456789012345678BD AS VARIANT), CAST(0.5BD AS VARIANT))", Seq()),
  ("double", 5, "CAST(CAST(id AS DOUBLE) AS VARIANT)", Seq()),
  ("double_long", 6, "IF(id % 2 = 0, CAST(id AS VARIANT), CAST(1.5D AS VARIANT))", Seq()),
  ("float", 5, "CAST(CAST(id AS FLOAT) AS VARIANT)", Seq()),
  ("float_double", 6, "IF(id % 2 = 0, CAST(CAST(1 AS FLOAT) AS VARIANT), CAST(1.5D AS VARIANT))", Seq()),
  ("date", 5, "CAST(DATE'2024-01-01' AS VARIANT)", Seq()),
  ("timestamp", 5, "CAST(TIMESTAMP'2024-01-01 10:00:00' AS VARIANT)", Seq()),
  ("timestamp_ntz", 5, "CAST(TIMESTAMP_NTZ'2024-01-01 10:00:00' AS VARIANT)", Seq()),
  ("timestamp_mixed", 6, "IF(id % 2 = 0, CAST(TIMESTAMP'2024-01-01 10:00:00' AS VARIANT), CAST(TIMESTAMP_NTZ'2024-01-01 10:00:00' AS VARIANT))", Seq()),
  ("binary", 5, "CAST(X'0102' AS VARIANT)", Seq()),
  ("null_and_string", 10, "IF(id = 0, " + lit("null") + ", CAST('x' AS VARIANT))", Seq()),
  ("string_and_bool", 10, "IF(id = 9, CAST(true AS VARIANT), CAST('x' AS VARIANT))", Seq()),
  ("field_at_10pct", 20, "IF(id < 2, " + lit("""{"a":1,"rare":1}""") + ", " + lit("""{"a":1}""") + ")", Seq()),
  ("field_below_10pct", 21, "IF(id < 2, " + lit("""{"a":1,"rare":1}""") + ", " + lit("""{"a":1}""") + ")", Seq()),
  ("sql_null_not_counted", 40, "IF(id < 2, " + lit("""{"a":1,"rare":1}""") + ", IF(id < 20, " + lit("""{"a":1}""") + ", NULL))", Seq()),
  ("all_fields_rare", 20, json("""format_string('{"k%02d":1}', id)"""), Seq()),
  ("object_and_scalar", 10, "IF(id = 9, " + lit("7") + ", " + lit("""{"a":1}""") + ")", Seq()),
  ("object_and_array", 10, "IF(id = 9, " + lit("[1]") + ", " + lit("""{"a":1}""") + ")", Seq()),
  ("field_conflict", 10, "IF(id = 9, " + lit("""{"a":"x","b":1}""") + ", " + lit("""{"a":1,"b":1}""") + ")", Seq()),
  ("field_null", 10, "IF(id = 9, " + lit("""{"a":null}""") + ", " + lit("""{"a":1}""") + ")", Seq()),
  ("field_only_null", 10, lit("""{"a":null,"b":1}"""), Seq()),
  ("field_empty_object", 10, lit("""{"a":{},"b":1}"""), Seq()),
  ("field_empty_array", 10, lit("""{"a":[],"b":1}"""), Seq()),
  ("nested", 10, lit("""{"a":{"x":1,"y":{"z":"s"}},"b":2.5}"""), Seq()),
  ("nested_rare", 30, "IF(id < 2, " + lit("""{"a":{"x":1,"r":1}}""") + ", " + lit("""{"a":{"x":1}}""") + ")", Seq()),
  ("nested_parent_rare", 30, "IF(id < 4, " + lit("""{"a":{"x":1},"b":1}""") + ", " + lit("""{"b":1}""") + ")", Seq()),
  ("key_order", 10, lit("""{"é":1,"Z":1,"a":1,"_":1,"10":1,"2":1}"""), Seq()),
  ("key_order_utf16", 10, lit("{\"\\\\uff41\":1,\"\\\\ud800\\\\udc00\":1,\"a\":1}"), Seq()),
  ("array_long", 10, lit("[1,2,3]"), Seq()),
  ("array_mixed", 10, lit("""[1,"a"]"""), Seq()),
  ("array_scalar_object", 10, lit("""[1,{"a":1}]"""), Seq()),
  ("array_object_scalar", 10, lit("""[{"a":1},1]"""), Seq()),
  ("array_objects", 10, lit("""[{"a":1},{"a":2,"b":"x"}]"""), Seq()),
  ("array_objects_rare", 10, "IF(id < 1, " + lit("""[{"a":1,"r":1}]""") + ", " + lit("""[{"a":1},{"a":1},{"a":1},{"a":1}]""") + ")", Seq()),
  ("array_objects_rare_rows", 40, "IF(id < 3, " + lit("""[{"a":1,"r":1},{"a":1,"r":1}]""") + ", " + lit("""[{"a":1}]""") + ")", Seq()),
  ("array_of_arrays", 10, lit("[[1,2],[3]]"), Seq()),
  ("array_of_arrays_mixed", 10, lit("[[1,2],3]"), Seq()),
  ("array_of_array_and_object", 10, lit("""[[1],{"a":1}]"""), Seq()),
  ("array_of_nulls", 10, lit("[null,null]"), Seq()),
  ("array_empty_and_full", 10, "IF(id = 9, " + lit("""["x"]""") + ", " + lit("[]") + ")", Seq()),
  ("array_rare_root", 20, "IF(id = 0, " + lit("[1]") + ", " + lit("null") + ")", Seq()),
  ("array_rare_root_objects", 20, "IF(id = 0, " + lit("""[{"a":1}]""") + ", " + lit("null") + ")", Seq()),
  ("array_field_rare_rows", 40, "IF(id < 4, " + lit("""{"a":[1],"b":1}""") + ", IF(id < 8, " + lit("""{"a":null,"b":1}""") + ", " + lit("""{"b":1}""") + "))", Seq()),
  ("array_field_below", 40, "IF(id = 0, " + lit("""{"a":[1],"b":1}""") + ", IF(id < 8, " + lit("""{"a":null,"b":1}""") + ", " + lit("""{"b":1}""") + "))", Seq()),
  ("array_in_array_field", 10, lit("""[{"t":[1,2]},{"t":[3]}]"""), Seq()),
  ("width_default_301", 3, keys(301, "k%03d"), Seq()),
  ("width_8", 10, lit("""{"a":1,"b":1,"c":1,"d":1,"e":1}"""), Seq(W -> "8")),
  ("width_8_frequency", 10, "IF(id < 3, " + lit("""{"a":1,"b":1,"c":1,"d":1,"e":1,"f":1,"g":1,"h":1,"i":1}""") + ", " + lit("""{"b":1,"c":1,"d":1,"e":1,"f":1,"g":1,"h":1,"i":1}""") + ")", Seq(W -> "8")),
  ("width_3", 10, lit("""{"a":1,"b":1}"""), Seq(W -> "3")),
  ("width_2", 10, lit("""{"a":1}"""), Seq(W -> "2")),
  ("width_1", 10, "CAST(id AS VARIANT)", Seq(W -> "1")),
  ("width_array", 10, lit("""{"a":[1],"b":1}"""), Seq(W -> "5")),
  ("depth_0_scalar", 10, "CAST(id AS VARIANT)", Seq(D -> "0")),
  ("depth_0_object", 10, lit("""{"a":1}"""), Seq(D -> "0")),
  ("depth_1", 10, lit("""{"a":1,"b":{"x":1},"c":[1]}"""), Seq(D -> "1")),
  ("depth_2", 10, lit("""{"a":1,"b":{"x":1,"y":{"z":1}},"c":[1,[2]]}"""), Seq(D -> "2")),
  ("depth_1_array", 10, lit("[1,2]"), Seq(D -> "1")),
  ("depth_1_array_nested", 10, lit("""[[1],[2]]"""), Seq(D -> "1")),
  ("sample_4096", 5000, "IF(id < 4096, " + lit("""{"a":1}""") + ", " + lit("""{"a":"x","late":1}""") + ")", Seq()),
  ("sample_4096_in", 5000, "IF(id < 4095, " + lit("""{"a":1}""") + ", " + lit("""{"a":"x"}""") + ")", Seq())
)

def scalar(t: PType): String = {
  val p = t.asPrimitiveType
  (p.getPrimitiveTypeName, p.getLogicalTypeAnnotation) match {
    case (_, d: L.DecimalLogicalTypeAnnotation) => s"decimal(${d.getPrecision},${d.getScale})"
    case (INT32, _: L.DateLogicalTypeAnnotation) => "date"
    case (INT64, ts: L.TimestampLogicalTypeAnnotation) =>
      if (ts.isAdjustedToUTC) "timestamp" else "timestamp_ntz"
    case (INT64, _) => "bigint"
    case (BOOLEAN, _) => "boolean"
    case (DOUBLE, _) => "double"
    case (FLOAT, _) => "float"
    case (BINARY, _: L.StringLogicalTypeAnnotation) => "string"
    case (BINARY, _) => "binary"
    case other => sys.error(s"unexpected $other")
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
def part(dir: String) =
  new java.io.File(dir).listFiles().filter(_.getName.endsWith(".parquet")).toSeq match {
    case Seq(one) => one
    case many => sys.error(s"$dir has ${many.size} files")
  }
def write(dir: String, n: Int, expr: String, confs: Seq[(String, String)]): java.io.File = {
  confs.foreach { case (k, v) => spark.conf.set(k, v) }
  spark.range(0, n, 1, 1).selectExpr(s"$expr AS v").write.mode("overwrite").parquet(dir)
  confs.foreach { case (k, _) => spark.conf.unset(k) }
  part(dir)
}
try {
  Files.createDirectories(Paths.get("/out/inputs"))
  Files.createDirectories(Paths.get("/out/spark-4.2.0"))
  val lines = cases.map { case (name, n, expr, confs) =>
    if (spark.version == "4.2.0") {
      val in = write(s"/tmp/in-$name", n, expr, Seq("spark.sql.variant.writeShredding.enabled" -> "false"))
      Files.copy(in.toPath, Paths.get(s"/out/inputs/$name.parquet"), StandardCopyOption.REPLACE_EXISTING)
    }
    val f = write(s"/tmp/out-$name", n, expr, confs)
    if (spark.version == "4.2.0") {
      Files.copy(f.toPath, Paths.get(s"/out/spark-4.2.0/$name.parquet"), StandardCopyOption.REPLACE_EXISTING)
    }
    val r = ParquetFileReader.open(HadoopInputFile.fromPath(new Path(f.getPath), new Configuration()))
    val s = try node(r.getFileMetaData.getSchema.asInstanceOf[GroupType].getType("v").asGroupType) finally r.close()
    val c = confs.map { case (k, v) => s"${k.split('.').last}=$v" }.mkString(",")
    s"$name\t${if (c.isEmpty) "-" else c}\t$s"
  }
  Files.write(Paths.get(s"/out/expected-${spark.version}.txt"), (lines.mkString("\n") + "\n").getBytes("UTF-8"))
  sys.exit(0)
} catch { case e: Throwable => e.printStackTrace(); sys.exit(1) }
