// SPDX-License-Identifier: Apache-2.0
// timeParserPolicy=EXCEPTION, part 7: what the converters read after a map caught the upgrade error inside its
// value (probe 5): lists, maps, strings over objects and failing members read from inside the map's object, a
// duplicate root member, a date the root reads there (the error leaves the root), and from_json under FAILFAST.
// Run: docker run --rm -i -e HOME=/tmp apache/spark:4.3.0 /opt/spark/bin/spark-shell --master 'local[1]'
//   < tests/scripts/probe_time_parser_exception_7.scala | grep -o '@@.*'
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
val dir = java.nio.file.Files.createTempDirectory("probe7").toString
def file(n: String, line: String): String = { val p = s"$dir/$n.json"; java.nio.file.Files.write(java.nio.file.Paths.get(p), (line + "\n").getBytes); p }
val bad = "\"32/01/2020\""
val lines = Seq(
  ("after", s"""{"m":{"a":{"d":$bad},"l":[1,2],"n":{"k":"v"},"s":{"y":3}},"x":1}""", "m map<string,struct<d: date>>, l array<int>, n map<string,string>, s struct<y: int>, x int"),
  ("before", s"""{"l":[1,null],"n":{"k":"v","j":null},"s":{"y":3,"z":4},"m":{"a":{"d":$bad}},"x":1}""", "l array<int>, n map<string,string>, s struct<y: int>, m map<string,struct<d: date>>, x int"),
  ("strobj", s"""{"m":{"a":{"d":$bad},"t":{"k": [1, 2]}},"x":1}""", "m map<string,struct<d: date>>, t string, x int"),
  ("failmember", s"""{"m":{"a":{"d":$bad},"s":{"y":"no","z":2}},"x":1}""", "m map<string,struct<d: date>>, s struct<y: int, z: int>, x int"),
  ("dupfail", s"""{"x":5,"m":{"a":{"d":$bad},"x":"no"}}""", "x int, m map<string,struct<d: date>>"),
  ("rootdate", s"""{"m":{"a":{"d":$bad},"t":$bad},"x":1}""", "m map<string,struct<d: date>>, t date, x int"),
  ("listofstruct", s"""{"m":{"a":{"d":$bad},"l":[{"y":1},{"y":"no"}]},"x":1}""", "m map<string,struct<d: date>>, l array<struct<y: int>>, x int"))
for ((n, line, schema) <- lines) {
  for (mode <- Seq("PERMISSIVE", "FAILFAST")) {
    val p = file(s"$n-$mode", line)
    show(s"file $n $mode", spark.read.schema(schema + ", _corrupt_record string").option("dateFormat","dd/MM/yyyy").option("mode",mode).json(p).collect().map(_.toString).mkString(";"))
    val esc = line.replace("'", "\\'")
    show(s"fj $n $mode", spark.sql(s"select cast(from_json('$esc', '$schema', map('dateFormat','dd/MM/yyyy','mode','$mode')) as string)").collect().map(_.toString).mkString(";"))
  }
}
System.exit(0)
