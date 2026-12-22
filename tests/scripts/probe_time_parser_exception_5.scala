// SPDX-License-Identifier: Apache-2.0
// timeParserPolicy=EXCEPTION, part 5: the upgrade error inside a JSON map's struct or array value. JacksonParser's
// convertMap catches it where the parser stands (inside the value), so the converters above read on from there.
// Run: docker run --rm -v $PWD/tests/scripts/probe_time_parser_exception_5.scala:/p.scala:ro -e HOME=/tmp
//   apache/spark:4.3.0 /opt/spark/bin/spark-shell --master local[1] -I /p.scala < /dev/null; grep the @@ lines.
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
val dir = java.nio.file.Files.createTempDirectory("probe5").toString
def file(n: String, line: String): String = { val p = s"$dir/$n.json"; java.nio.file.Files.write(java.nio.file.Paths.get(p), (line + "\n").getBytes); p }
val lines = Seq(
  ("mapstruct", """{"m":{"a":{"d":"32/01/2020"}},"x":1}""", "m map<string,struct<d: date>>, x int"),
  ("mapstruct2", """{"m":{"a":{"d":"32/01/2020"},"b":{"d":"01/02/2020"}},"x":1}""", "m map<string,struct<d: date>>, x int"),
  ("mapstructmore", """{"m":{"a":{"d":"32/01/2020","e":5}},"x":1}""", "m map<string,struct<d: date, e: int>>, x int"),
  ("maparray", """{"m":{"a":["32/01/2020","01/02/2020"]},"x":1}""", "m map<string,array<date>>, x int"),
  ("maparray1", """{"m":{"a":["32/01/2020"]},"x":1}""", "m map<string,array<date>>, x int"),
  ("structmapstruct", """{"s":{"m":{"a":{"d":"32/01/2020"}},"y":2},"x":1}""", "s struct<m: map<string,struct<d: date>>, y: int>, x int"),
  ("mapkeyx", """{"m":{"a":{"d":"32/01/2020"},"x":7},"x":1}""", "m map<string,struct<d: date>>, x int"),
  ("arraymapstruct", """{"m":[{"a":{"d":"32/01/2020"}}],"x":1}""", "m array<map<string,struct<d: date>>>, x int"),
  ("xfirst", """{"x":1,"m":{"a":{"d":"32/01/2020"}},"y":2}""", "x int, m map<string,struct<d: date>>, y int"),
  ("mapmapstruct", """{"m":{"a":{"b":{"d":"32/01/2020"}},"c":{"b":{"d":"01/02/2020"}}},"x":1}""", "m map<string,map<string,struct<d: date>>>, x int"))
for ((n, line, schema) <- lines) {
  for (mode <- Seq("PERMISSIVE", "FAILFAST")) {
    val p = file(s"$n-$mode", line)
    show(s"file $n $mode", spark.read.schema(schema + ", _corrupt_record string").option("dateFormat","dd/MM/yyyy").option("mode",mode).json(p).collect().map(_.toString).mkString(";"))
  }
  val esc = line.replace("'", "\\'")
  show(s"fj $n", spark.sql(s"select cast(from_json('$esc', '$schema', map('dateFormat','dd/MM/yyyy')) as string)").collect().map(_.toString).mkString(";"))
}
System.exit(0)
