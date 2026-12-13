// SPDX-License-Identifier: Apache-2.0
// timeParserPolicy=EXCEPTION, part 2: from_json, from_csv, from_xml and XML file reads (Spark 3.5.7 and 4.2.1 agree on
// from_json/from_csv; 3.5.7 has no from_xml or XML source). Run as probe_time_parser_exception.scala; grep the @@ lines.
import org.apache.spark.SparkThrowable
spark.conf.set("spark.sql.legacy.timeParserPolicy","EXCEPTION")
spark.conf.set("spark.sql.session.timeZone","UTC")
def run(name: String, q: String): Unit = {
  try { val r = spark.sql(s"select $q").collect().map(_.toString).mkString(";"); println(s"@@$name => OK $r") }
  catch { case e: Throwable =>
    var c: Throwable = e; while (c.getCause != null && !(c.isInstanceOf[SparkThrowable] && c.asInstanceOf[SparkThrowable].getErrorClass != null)) c = c.getCause
    val cls = c match { case s: SparkThrowable => s.getErrorClass + " " + s.getMessageParameters; case o => o.getClass.getName }
    println(s"@@$name => ERR ${cls} | ${c.getMessage.split("\n")(0)}") }
}
val texts = Seq("2020-01-01 10:00:61","32/01/2020","2020-01-32","2020-02-30","2020-1-1 1:2:3","1","abc","2020-01-01T10:00:00.000+00:00")
for (t <- texts; typ <- Seq("timestamp","date","timestamp_ntz")) {
  run(s"fj-nopat $typ '$t'", s"""from_json('{"t":"$t"}','t $typ')""")
  run(s"fc-nopat $typ '$t'", s"""from_csv('$t','t $typ')""")
  run(s"fx-nopat $typ '$t'", s"""from_xml('<r><t>$t</t></r>','t $typ')""")
}
for ((typ,opt) <- Seq(("timestamp","timestampFormat"),("date","dateFormat"),("timestamp_ntz","timestampNTZFormat")); pat <- Seq("dd/MM/yyyy","yyyy-MM-dd HH:mm:ss.SSSSSS"); t <- Seq("32/01/2020","2020-01-01 10:00:61.000000")) {
  for (extra <- Seq("", ",'mode','FAILFAST'", ",'enableDateTimeParsingFallback','true'")) {
    run(s"fj $typ $pat '$t' $extra", s"""from_json('{"t":"$t"}','t $typ',map('$opt','$pat'$extra))""")
    run(s"fc $typ $pat '$t' $extra", s"""from_csv('$t','t $typ',map('$opt','$pat'$extra))""")
    run(s"fx $typ $pat '$t' $extra", s"""from_xml('<r><t>$t</t></r>','t $typ',map('$opt','$pat'$extra))""")
  }
}
run("fj nested array", """from_json('{"t":["32/01/2020"]}','t array<date>',map('dateFormat','dd/MM/yyyy'))""")
run("fj top array", """from_json('["32/01/2020"]','array<date>',map('dateFormat','dd/MM/yyyy'))""")
run("fj map", """from_json('{"a":"32/01/2020"}','map<string,date>',map('dateFormat','dd/MM/yyyy'))""")
run("fj corrupt", """from_json('{"t":"32/01/2020"}','t date, _corrupt_record string',map('dateFormat','dd/MM/yyyy'))""")
run("fj try", """try_eval(1)""")
run("schema_of_json", """schema_of_json('{"t":"32/01/2020"}',map('timestampFormat','dd/MM/yyyy','inferTimestamp','true'))""")
run("schema_of_csv", """schema_of_csv('32/01/2020',map('timestampFormat','dd/MM/yyyy','inferTimestamp','true'))""")
import spark.implicits._
def runDf(name: String, f: => org.apache.spark.sql.DataFrame): Unit = {
  try { val r = f.collect().map(_.toString).mkString(";"); println(s"@@$name => OK $r") }
  catch { case e: Throwable =>
    var c: Throwable = e; while (c.getCause != null && !(c.isInstanceOf[SparkThrowable] && c.asInstanceOf[SparkThrowable].getErrorClass != null)) c = c.getCause
    val cls = c match { case s: SparkThrowable => s.getErrorClass + " " + s.getMessageParameters; case o => o.getClass.getName }
    println(s"@@$name => ERR ${cls} | ${c.getMessage.split("\n")(0)}") }
}
val d = java.nio.file.Files.createTempDirectory("x").toString
for (t <- Seq("32/01/2020","2020-01-01 10:00:61","2020-01-32"); typ <- Seq("timestamp","date","timestamp_ntz")) {
  val p = s"$d/f${t.hashCode.abs}.xml"; java.nio.file.Files.write(java.nio.file.Paths.get(p), s"<rows><row><t>$t</t></row></rows>".getBytes)
  runDf(s"xmlfile-nopat $typ '$t'", spark.read.option("rowTag","row").schema(s"t $typ").xml(p))
  runDf(s"xmlfile dd/MM $typ '$t'", spark.read.option("rowTag","row").option("dateFormat","dd/MM/yyyy").option("timestampFormat","dd/MM/yyyy").option("timestampNTZFormat","dd/MM/yyyy").schema(s"t $typ").xml(p))
}
