// SPDX-License-Identifier: Apache-2.0
// timeParserPolicy=EXCEPTION, part 9: a partly read struct or list inside a map, a calendar interval next to a moved
// map, and a syntax error after the value that raises the upgrade error.
// Run: docker run --rm -v $PWD/tests/scripts/probe_time_parser_exception_9.scala:/p.scala:ro -e HOME=/tmp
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
val dir = java.nio.file.Files.createTempDirectory("probe9").toString
def file(n: String, line: String): String = { val p = s"$dir/$n.json"; java.nio.file.Files.write(java.nio.file.Paths.get(p), (line + "\n").getBytes); p }
val lines = Seq(
  ("partstruct", """{"m":{"a":{"i":7,"d":"32/01/2020"}},"x":1}""", "m map<string,struct<i: int, d: date>>, x int"),
  ("partlist", """{"m":{"a":[{"i":7,"d":"01/02/2020"},{"i":8,"d":"32/01/2020"}]},"x":1}""", "m map<string,array<struct<i: int, d: date>>>, x int"),
  ("interval", """{"i":"1 day","m":{"a":{"d":"32/01/2020"}}}""", "i interval, m map<string,struct<d: date>>"),
  ("suffix", """{"d":"32/01/2020","x": }""", "d date, x int"),
  ("suffixcut", """{"d":"32/01/2020","x":1""", "d date, x int"),
  ("suffixstruct", """{"s":{"d":"32/01/2020","x": }}""", "s struct<d: date, x: int>"),
  ("suffixmap", """{"m":{"a":"32/01/2020","b": }}""", "m map<string,date>"),
  ("prefix", """{"x": ,"d":"32/01/2020"}""", "x int, d date"),
  ("prefixbad", """{"x":nul,"d":"32/01/2020"}""", "x int, d date"),
  ("garbage", """{"d":"32/01/2020"} zz""", "d date"),
  // A repeated root member: each value converts when the parser stands on it.
  ("dupfirst", """{"d":"32/01/2020","d":"01/02/2020"}""", "d date"),
  ("duplast", """{"d":"01/02/2020","d":"32/01/2020"}""", "d date"),
  ("dupcut", """{"d":"32/01/2020","d":"01/02/2020","x": }""", "d date, x int"),
  ("dupnull", """{"d":"01/02/2020","d":null}""", "d date"),
  ("dupfails", """{"d":"01/02/2020","d":[1]}""", "d date"),
  ("dupfailsfirst", """{"d":[1],"d":"01/02/2020"}""", "d date"),
  ("dupmap", """{"m":{"a":{"d":"32/01/2020"},"x":3},"m":{"b":{"d":"01/02/2020"}},"x":1}""", "m map<string,struct<d: date>>, x int"),
  // A top-level array cut by a syntax error.
  ("arrcut", """[{"d":"32/01/2020"},{"x": ]""", "d date, x int"),
  ("arrcutlast", """[{"d":"01/02/2020"},{"d":"32/01/2020","x": ]""", "d date, x int"),
  ("arrother", """[1,{"d":"32/01/2020"},{"x": ]""", "d date, x int"))
for ((n, line, schema) <- lines) {
  for (mode <- Seq("PERMISSIVE", "FAILFAST")) {
    val p = file(s"$n-$mode", line)
    show(s"file $n $mode", spark.read.schema(if (n == "interval") schema.replace("i interval", "i string") else schema).option("dateFormat","dd/MM/yyyy").option("mode",mode).json(p).collect().map(_.toString).mkString(";"))
    show(s"fj $n $mode", spark.sql(s"select cast(from_json('$line', '$schema', map('dateFormat','dd/MM/yyyy','mode','$mode')) as string)").collect().map(_.toString).mkString(";"))
  }
}
// Two rows in one batch: the row after a partly read value.
show("fj tworows", spark.sql("""select cast(from_json(j, 'MAP<STRING,ARRAY<STRUCT<i: INT, d: DATE>>>', map('dateFormat','dd/MM/yyyy')) as string) from values ('{"a":[{"i":8,"d":"32/01/2020"}]}'), ('{"b":[{"i":9,"d":"01/02/2020"}]}') t(j)""").collect().map(_.toString).mkString(";"))
show("fj nested2", spark.sql("""select cast(from_json(j, 'MAP<STRING,ARRAY<ARRAY<STRUCT<i: INT, d: DATE>>>>', map('dateFormat','dd/MM/yyyy')) as string) from values ('{"a":[[{"i":8,"d":"32/01/2020"}]]}'), ('{"b":[[{"i":9,"d":"01/02/2020"}]]}') t(j)""").collect().map(_.toString).mkString(";"))
show("fj nestedstruct", spark.sql("""select cast(from_json(j, 'MAP<STRING,ARRAY<STRUCT<a: ARRAY<STRUCT<i: INT, d: DATE>>>>>', map('dateFormat','dd/MM/yyyy')) as string) from values ('{"a":[{"a":[{"i":8,"d":"32/01/2020"}]}]}'), ('{"b":[{"a":[{"i":9,"d":"01/02/2020"}]}]}') t(j)""").collect().map(_.toString).mkString(";"))
show("fj arraysuffix", spark.sql("""select cast(from_json('[{"d":"32/01/2020","x": }]', 'ARRAY<STRUCT<d: DATE, x: INT>>', map('dateFormat','dd/MM/yyyy')) as string)""").collect().map(_.toString).mkString(";"))
System.exit(0)
