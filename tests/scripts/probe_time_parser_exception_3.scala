// SPDX-License-Identifier: Apache-2.0
// timeParserPolicy=EXCEPTION, part 3: a JSON map value only the legacy parser reads, in a file read and in from_json,
// PERMISSIVE and FAILFAST (JacksonParser.convertMap catches the upgrade error). Run as probe_time_parser_exception.scala;
// grep the @@ lines.
import org.apache.spark.SparkThrowable
spark.conf.set("spark.sql.legacy.timeParserPolicy","EXCEPTION")
spark.conf.set("spark.sql.session.timeZone","UTC")
def show(name: String, f: => String): Unit = {
  try { println(s"@@$name => OK ${f}") }
  catch { case e: Throwable =>
    var c: Throwable = e; while (c.getCause != null && !(c.isInstanceOf[SparkThrowable] && c.asInstanceOf[SparkThrowable].getErrorClass != null)) c = c.getCause
    val cls = c match { case s: SparkThrowable => s.getErrorClass + " " + s.getMessageParameters; case o => o.getClass.getName }
    println(s"@@$name => ERR ${cls} | ${c.getMessage.split("\n")(0)}") }
}
val dir = java.nio.file.Files.createTempDirectory("probe3").toString
def file(n: String, line: String): String = { val p = s"$dir/$n.json"; java.nio.file.Files.write(java.nio.file.Paths.get(p), (line + "\n").getBytes); p }
val lines = Seq(
  ("map", """{"m":{"a":"32/01/2020","b":"01/02/2020"},"x":1}""", "m map<string,date>, x int, _corrupt_record string"),
  ("arraymap", """{"m":[{"a":"32/01/2020"}],"x":1}""", "m array<map<string,date>>, x int, _corrupt_record string"),
  ("structmap", """{"m":{"s":{"a":"32/01/2020"}},"x":1}""", "m struct<s: map<string,date>>, x int, _corrupt_record string"),
  ("mapstruct", """{"m":{"a":{"d":"32/01/2020"}},"x":1}""", "m map<string,struct<d: date>>, x int, _corrupt_record string"))
for ((n, line, schema) <- lines; mode <- Seq("PERMISSIVE", "FAILFAST", "DROPMALFORMED")) {
  val p = file(s"$n-$mode", line)
  show(s"file $n $mode", spark.read.schema(schema).option("dateFormat","dd/MM/yyyy").option("mode",mode).json(p).collect().map(_.toString).mkString(";"))
}
for (mode <- Seq("PERMISSIVE", "FAILFAST")) {
  show(s"fj map $mode", spark.sql(s"""select from_json('{"a":"32/01/2020"}','map<string,date>',map('dateFormat','dd/MM/yyyy','mode','$mode'))""").collect().map(_.toString).mkString(";"))
  show(s"fj structmap $mode", spark.sql(s"""select from_json('{"m":{"a":"32/01/2020"},"x":1}','m map<string,date>, x int',map('dateFormat','dd/MM/yyyy','mode','$mode'))""").collect().map(_.toString).mkString(";"))
}
System.exit(0)
