// SPDX-License-Identifier: Apache-2.0
// timeParserPolicy=EXCEPTION, part 4: nanosecond timestamps (Spark 4.3 parseNanos / parseWithoutTimeZoneNanos run
// checkParsedDiff too). Run as probe_time_parser_exception.scala on Spark 4.3.0; grep the @@ lines.
import org.apache.spark.SparkThrowable
spark.conf.set("spark.sql.legacy.timeParserPolicy","EXCEPTION")
spark.conf.set("spark.sql.session.timeZone","UTC")
spark.conf.set("spark.sql.timestampNanosTypes.enabled","true")
def run(name: String, f: => org.apache.spark.sql.DataFrame): Unit = {
  try { val r = f.selectExpr("*").collect().map(_.toString).mkString(";"); println(s"@@$name => OK $r") }
  catch { case e: Throwable =>
    var c: Throwable = e; while (c.getCause != null && !(c.isInstanceOf[SparkThrowable] && c.asInstanceOf[SparkThrowable].getErrorClass != null)) c = c.getCause
    val cls = c match { case s: SparkThrowable => s.getErrorClass + " " + s.getMessageParameters; case o => o.getClass.getName }
    println(s"@@$name => ERR ${cls} | ${c.getMessage.split("\n")(0)}") }
}
import spark.implicits._
val texts = Seq("32/01/2020", "2020-01-01 10:00:61.000000", "2020-01-01 10:00:61", "2020-01-32", "abc")
for (t <- texts; (typ, opt) <- Seq(("timestamp_ltz(9)", "timestampFormat"), ("timestamp_ntz(9)", "timestampNTZFormat"), ("timestamp_ltz(7)", "timestampFormat"));
     pat <- Seq("none", "dd/MM/yyyy", "yyyy-MM-dd HH:mm:ss.SSSSSS"); fb <- Seq("unset", "true")) {
  def opts(r: org.apache.spark.sql.DataFrameReader) = {
    val a = if (pat == "none") r else r.option(opt, pat)
    if (fb == "true") a.option("enableDateTimeParsingFallback", "true") else a
  }
  run(s"json $typ pat=$pat fb=$fb '$t'", opts(spark.read.schema(s"t $typ, x int")).json(Seq(s"""{"t":"$t","x":1}""").toDS).selectExpr("cast(t as string) t", "x"))
  run(s"csv $typ pat=$pat fb=$fb '$t'", opts(spark.read.schema(s"t $typ, x int")).csv(Seq(s"$t,1").toDS).selectExpr("cast(t as string) t", "x"))
}
for (mode <- Seq("PERMISSIVE", "FAILFAST", "DROPMALFORMED")) {
  run(s"json ltz9 dd/MM $mode corrupt", spark.read.schema("t timestamp_ltz(9), x int, _corrupt_record string").option("timestampFormat","dd/MM/yyyy").option("mode",mode).json(Seq("""{"t":"32/01/2020","x":1}""").toDS).selectExpr("cast(t as string) t","x","_corrupt_record"))
  run(s"csv ntz9 dd/MM $mode corrupt", spark.read.schema("t timestamp_ntz(9), x int, _corrupt_record string").option("timestampNTZFormat","dd/MM/yyyy").option("mode",mode).csv(Seq("32/01/2020,1").toDS).selectExpr("cast(t as string) t","x","_corrupt_record"))
}
for (q <- Seq(
  "cast(from_json('{\"t\":\"32/01/2020\"}','t timestamp_ltz(9)',map('timestampFormat','dd/MM/yyyy')).t as string)",
  "cast(from_json('{\"t\":\"32/01/2020\"}','t timestamp_ntz(9)',map('timestampNTZFormat','dd/MM/yyyy')).t as string)",
  "cast(from_json('{\"t\":\"2020-01-01 10:00:61\"}','t timestamp_ltz(9)').t as string)",
  "cast(from_json('{\"t\":\"2020-01-01 10:00:61\"}','t timestamp_ntz(9)').t as string)",
  "cast(from_csv('32/01/2020','t timestamp_ltz(9)',map('timestampFormat','dd/MM/yyyy')).t as string)",
  "cast(from_csv('32/01/2020','t timestamp_ntz(9)',map('timestampNTZFormat','dd/MM/yyyy')).t as string)",
  "cast(from_csv('2020-01-01 10:00:61','t timestamp_ltz(9)').t as string)",
  "cast(from_xml('<r><t>32/01/2020</t></r>','t timestamp_ltz(9)',map('timestampFormat','dd/MM/yyyy')).t as string)",
  "cast(from_xml('<r><t>2020-01-01 10:00:61</t></r>','t timestamp_ntz(9)').t as string)",
  "cast(from_json('{\"m\":{\"a\":\"32/01/2020\"}}','m map<string,timestamp_ltz(9)>',map('timestampFormat','dd/MM/yyyy')).m as string)")) {
  run(s"sql $q", spark.sql(s"select $q"))
}
System.exit(0)
