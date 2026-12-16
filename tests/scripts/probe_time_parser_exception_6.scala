// SPDX-License-Identifier: Apache-2.0
// timeParserPolicy=EXCEPTION, part 6: from_xml of nanosecond timestamps (Spark 4.3). Run on Spark 4.3.0
// (`spark-shell -i`); grep the @@ lines. The second pass runs under CORRECTED for the values.
import org.apache.spark.SparkThrowable
spark.conf.set("spark.sql.session.timeZone","UTC")
spark.conf.set("spark.sql.timestampNanosTypes.enabled","true")
def run(name: String, f: => org.apache.spark.sql.DataFrame): Unit = {
  try { val r = f.collect().map(_.toString).mkString(";"); println(s"@@$name => OK $r") }
  catch { case e: Throwable =>
    var c: Throwable = e; while (c.getCause != null && !(c.isInstanceOf[SparkThrowable] && c.asInstanceOf[SparkThrowable].getErrorClass != null)) c = c.getCause
    val cls = c match { case s: SparkThrowable => s.getErrorClass; case o => o.getClass.getName }
    println(s"@@$name => ERR ${cls}") }
}
val ts = "map('timestampFormat','dd/MM/yyyy')"
val ntz = "map('timestampNTZFormat','dd/MM/yyyy')"
val qs = Seq(
  s"cast(from_xml('<r><t>32/01/2020</t></r>','t timestamp_ltz(9)',$ts).t as string)",
  s"cast(from_xml('<r><t>32/01/2020</t></r>','t timestamp_ntz(9)',$ntz).t as string)",
  "cast(from_xml('<r><t>2020-01-01 10:00:61</t></r>','t timestamp_ltz(9)').t as string)",
  "cast(from_xml('<r><t>2020-01-01 10:00:61</t></r>','t timestamp_ntz(9)').t as string)",
  "cast(from_xml('<r><t>abc</t></r>','t timestamp_ltz(9)').t as string)",
  "cast(from_xml('<r><t>abc</t></r>','t timestamp_ntz(9)').t as string)",
  "cast(from_xml('<r><t>2020-01-01 10:00:00.123456789</t></r>','t timestamp_ltz(9)').t as string)",
  "cast(from_xml('<r><t>2020-01-01 10:00:00.123456789</t></r>','t timestamp_ntz(9)').t as string)",
  "cast(from_xml('<r><t>2020-01-01 10:00:00.123456789</t></r>','t timestamp_ltz(7)').t as string)",
  "cast(from_xml('<r><t>2020-01-01 10:00:00.123456789</t></r>','t timestamp_ntz(8)').t as string)",
  "cast(from_xml('<r><t>2020-01-01T10:00:00.1234567+02:00</t></r>','t timestamp_ltz(9)').t as string)",
  "cast(from_xml('<r><t>01/02/2020 10:11:12.123456789</t></r>','t timestamp_ltz(9)',map('timestampFormat','dd/MM/yyyy HH:mm:ss.SSSSSSSSS')).t as string)",
  "cast(from_xml('<r><t>01/02/2020 10:11:12.123456789</t></r>','t timestamp_ntz(9)',map('timestampNTZFormat','dd/MM/yyyy HH:mm:ss.SSSSSSSSS')).t as string)",
  "cast(from_xml('<r a=\"2020-01-01 10:00:00.5\"><t>1</t></r>','_a timestamp_ltz(9), t int') as string)",
  "cast(from_xml('<r><s><t>2020-01-01 10:00:00.987654321</t></s><t2>2020-01-02 00:00:00.1</t2><t2>2020-01-03</t2></r>','s struct<t: timestamp_ntz(7)>, t2 array<timestamp_ltz(9)>') as string)",
  "cast(from_xml('<r><m><a>2020-01-01 10:00:00.5</a></m></r>','m map<string,timestamp_ntz(9)>') as string)",
  "cast(from_xml('<r><t>abc</t><x>1</x></r>','t timestamp_ltz(9), x int') as string)",
  s"cast(from_xml('<r><t>32/01/2020</t><x>1</x></r>','t timestamp_ltz(9), x int',map('timestampFormat','dd/MM/yyyy','mode','PERMISSIVE')) as string)",
  "cast(from_xml('<r><t>abc</t></r>','t timestamp_ltz(9)',map('mode','FAILFAST')) as string)",
  "typeof(from_xml('<r><t>1</t></r>','t timestamp_ltz(8), u timestamp_ntz(7)'))")
for (policy <- Seq("EXCEPTION", "CORRECTED"); q <- qs) {
  spark.conf.set("spark.sql.legacy.timeParserPolicy", policy)
  run(s"$policy $q", spark.sql(s"select $q"))
}
System.exit(0)
