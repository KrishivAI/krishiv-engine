// SPDX-License-Identifier: Apache-2.0
// timeParserPolicy=EXCEPTION, part 8: an upgrade error that Spark's moved parser never reaches (after the map, before
// it in the schema, nested), one it reaches though a value read in place before it fails (FAILFAST), a string column
// read at a closing bracket, and an empty string for a struct read inside the map's object (review of 2e8495cf1).
// Run: docker run --rm -i -e HOME=/tmp apache/spark:4.3.0 /opt/spark/bin/spark-shell --master 'local[1]'
//   < tests/scripts/probe_time_parser_exception_8.scala | grep -o '@@.*'
import org.apache.spark.SparkThrowable
spark.conf.set("spark.sql.legacy.timeParserPolicy","EXCEPTION")
spark.conf.set("spark.sql.session.timeZone","UTC")
def show(name: String, f: => String): Unit = {
  try { println(s"@@$name => OK ${f}") }
  catch { case e: Throwable =>
    var c: Throwable = e; while (c.getCause != null && !(c.isInstanceOf[SparkThrowable] && c.asInstanceOf[SparkThrowable].getErrorClass != null)) c = c.getCause
    val cls = c match { case s: SparkThrowable => s.getErrorClass; case o => o.getClass.getName }
    println(s"@@$name => ERR ${cls}") }
}
val dir = java.nio.file.Files.createTempDirectory("probe8").toString
def file(n: String, line: String): String = { val p = s"$dir/$n.json"; java.nio.file.Files.write(java.nio.file.Paths.get(p), (line + "\n").getBytes); p }
val bad = "\"32/01/2020\""
val lines = Seq(
  ("skipped", s"""{"m":{"a":{"d":$bad}},"t":$bad}""", "m map<string,struct<d: date>>, t date"),
  ("skippedfirst", s"""{"m":{"a":{"d":$bad}},"t":$bad}""", "t date, m map<string,struct<d: date>>"),
  ("skippednested", s"""{"m":{"a":{"d":$bad}},"s":{"t":$bad},"x":1}""", "m map<string,struct<d: date>>, s struct<t: date>, x int"),
  ("failbefore", s"""{"m":{"a":{"d":$bad},"t":$bad},"x":"no"}""", "x int, m map<string,struct<d: date>>, t date"),
  ("strend", s"""{"m":{"a":[{"d":$bad},5]},"x":1}""", "m map<string,array<struct<d: date>>>, a string, x int"),
  ("emptystr", s"""{"m":{"a":{"d":$bad},"l":["",{"y":1}]},"x":1}""", "m map<string,struct<d: date>>, l array<struct<y: int>>, x int"))
for ((n, line, schema) <- lines) {
  for (mode <- Seq("PERMISSIVE", "FAILFAST")) {
    val p = file(s"$n-$mode", line)
    show(s"file $n $mode", spark.read.schema(schema + ", _corrupt_record string").option("dateFormat","dd/MM/yyyy").option("mode",mode).json(p).collect().map(_.toString).mkString(";"))
    val esc = line.replace("'", "\\'")
    show(s"fj $n $mode", spark.sql(s"select cast(from_json('$esc', '$schema', map('dateFormat','dd/MM/yyyy','mode','$mode')) as string)").collect().map(_.toString).mkString(";"))
  }
}
System.exit(0)
