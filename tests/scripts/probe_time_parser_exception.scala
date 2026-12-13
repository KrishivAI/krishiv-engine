// SPDX-License-Identifier: Apache-2.0
// spark.sql.legacy.timeParserPolicy=EXCEPTION probes behind krishiv-session/tests/time_parser_exception.rs.
// Run: docker run --rm -i -e HOME=/tmp apache/spark:<v> /opt/spark/bin/spark-shell --master local[1] < this file
// (Spark 3.5.7, 4.0.0, 4.2.1, 4.3.0 gave the same results); grep the @@ lines.
// Part 1: named patterns, the fallback, parse modes, inference and the datetime functions.
import org.apache.spark.SparkThrowable
spark.conf.set("spark.sql.legacy.timeParserPolicy","EXCEPTION")
spark.conf.set("spark.sql.session.timeZone","UTC")
def run(name: String, f: => org.apache.spark.sql.DataFrame): Unit = {
  try { val r = f.collect().map(_.toString).mkString(";"); println(s"@@$name => OK $r") }
  catch { case e: Throwable =>
    var c: Throwable = e; while (c.getCause != null && !(c.isInstanceOf[SparkThrowable] && c.asInstanceOf[SparkThrowable].getErrorClass != null)) c = c.getCause
    val cls = c match { case s: SparkThrowable => s.getErrorClass + " " + s.getMessageParameters; case o => o.getClass.getName }
    println(s"@@$name => ERR ${cls} | ${c.getMessage.split("\n")(0)}") }
}
import spark.implicits._
val js = Seq("""{"t":"2020-01-01 10:00:61.000000"}""","""{"t":"32/01/2020"}""","""{"t":"2020-01-01 10:00:00.000000"}""").toDS
val cs = Seq("2020-01-01 10:00:61.000000","32/01/2020").toDS
for ((typ, opt) <- Seq(("timestamp","timestampFormat"),("date","dateFormat"),("timestamp_ntz","timestampNTZFormat"))) {
  for (pat <- Seq("yyyy-MM-dd HH:mm:ss.SSSSSS","dd/MM/yyyy")) {
    for (fb <- Seq("unset","true")) {
      def jr = { val r = spark.read.schema(s"t $typ").option(opt, pat); if (fb=="true") r.option("enableDateTimeParsingFallback","true") else r }
      run(s"json $typ $pat fb=$fb", jr.json(js.filter(_.contains(if (pat.startsWith("dd")) "32/" else ":61"))))
      def cr = { val r = spark.read.schema(s"t $typ").option(opt, pat); if (fb=="true") r.option("enableDateTimeParsingFallback","true") else r }
      run(s"csv $typ $pat fb=$fb", cr.csv(cs.filter(_.contains(if (pat.startsWith("dd")) "32/" else ":61"))))
    }
  }
}
run("json ts dropmalformed", spark.read.schema("t timestamp").option("timestampFormat","dd/MM/yyyy").option("mode","DROPMALFORMED").json(js.filter(_.contains("32/"))))
run("json ts failfast", spark.read.schema("t timestamp").option("timestampFormat","dd/MM/yyyy").option("mode","FAILFAST").json(js.filter(_.contains("32/"))))
run("json ts nopattern", spark.read.schema("t timestamp").json(js))
run("json infer", spark.read.option("timestampFormat","dd/MM/yyyy").json(js))
run("csv infer", spark.read.option("inferSchema","true").option("timestampFormat","dd/MM/yyyy").csv(cs))
for (q <- Seq("to_timestamp('32/01/2020','dd/MM/yyyy')","to_date('32/01/2020','dd/MM/yyyy')","unix_timestamp('32/01/2020','dd/MM/yyyy')","to_unix_timestamp('32/01/2020','dd/MM/yyyy')","unix_timestamp('2020-01-01 10:00:61')","to_timestamp('2020-01-01 10:00:61')","to_timestamp_ntz('32/01/2020','dd/MM/yyyy')","try_to_timestamp('32/01/2020','dd/MM/yyyy')","to_timestamp('abc','dd/MM/yyyy')","from_json('{\"t\":\"32/01/2020\"}','t timestamp',map('timestampFormat','dd/MM/yyyy'))","from_csv('32/01/2020','t date',map('dateFormat','dd/MM/yyyy'))","to_timestamp('2020-01-01 10:00:61','yyyy-MM-dd HH:mm:ss')","date_format(to_timestamp('2020-01-01','yyyy-MM-dd'),'yyyy')","to_timestamp('1','yyyy-MM-dd')")) {
  run(s"sql $q", spark.sql(s"select $q"))
  spark.conf.set("spark.sql.ansi.enabled","false"); run(s"sql-noansi $q", spark.sql(s"select $q")); spark.conf.set("spark.sql.ansi.enabled","true")
}
// Part 2: no pattern named (Spark's default formatters), every text kind.

val texts = Seq("2020-01-01 10:00:61.000000","2020-01-01 10:00:61","32/01/2020","2020-01-32","2020-02-30","2020-01-01T10:00:00.000+00:00","1","abc", "2020-1-1 1:2:3", "2020-01-01 25:00:00")
for (t <- texts; typ <- Seq("timestamp","date","timestamp_ntz")) {
  run(s"json-nopat $typ '$t'", spark.read.schema(s"t $typ").json(Seq(s"""{"t":"$t"}""").toDS))
  run(s"csv-nopat $typ '$t'", spark.read.schema(s"t $typ").csv(Seq(t).toDS))
}
for (q <- Seq("to_timestamp('32/01/2020','dd/MM/yyyy')","unix_timestamp('2020-01-01 10:00:61')","from_json('{\"t\":\"2020-01-01 10:00:61\"}','t timestamp')","from_csv('2020-01-32','t date')")) {
  spark.conf.set("spark.sql.ansi.enabled","false"); run(s"sql-noansi $q", spark.sql(s"select $q"))
}
