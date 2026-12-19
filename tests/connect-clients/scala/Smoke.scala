// SPDX-License-Identifier: Apache-2.0

// Smoke run of the Apache Spark Connect Scala client (spark-connect-client-jvm) against a
// Spark Connect server (Krishiv, or real Spark for a baseline). Report-only: it always writes
// its results file. Run with scala-cli: see run.sh.
//> using scala 2.13
//> using dep org.apache.spark:spark-connect-client-jvm_2.13:4.0.0
//> using dep com.lihaoyi::ujson:4.0.2
//> using javaOpt --add-opens=java.base/java.nio=ALL-UNNAMED

import java.nio.file.{Files, Paths}
import org.apache.spark.sql.SparkSession
import scala.util.{Failure, Success, Try}

object Smoke {
  final case class Res(name: String, status: String, detail: String, ms: Long)

  // The shared text form of a value: NULL for null, String.valueOf otherwise (the Go client's %v
  // agrees for the types the queries return).
  def render(v: Any): String = if (v == null) "NULL" else String.valueOf(v)

  def firstLine(s: String): String = {
    val l = Option(s).getOrElse("").linesIterator.nextOption().getOrElse("")
    if (l.length > 300) l.take(300) else l
  }

  def timed(name: String)(body: => (String, String)): Res = {
    val start = System.nanoTime()
    val (status, detail) = Try(body) match {
      case Success(r) => r
      case Failure(e) => ("error", firstLine(e.toString))
    }
    Res(name, status, detail, (System.nanoTime() - start) / 1000000)
  }

  def runQuery(spark: SparkSession, q: ujson.Value): (String, String) = {
    val sqlText = q("sql").str
    val outcome = Try {
      val rows = spark.sql(sqlText).collect()
      val cols = rows.headOption.map(_.schema.fieldNames.toList)
      (cols, rows.map(r => (0 until r.length).map(i => render(r.get(i))).toList).toList)
    }
    q.obj.get("error") match {
      case Some(code) =>
        outcome match {
          case Success(_) => ("fail", s"expected error ${code.str}, the query succeeded")
          case Failure(e) if String.valueOf(e).contains(code.str) => ("pass", "")
          case Failure(e) => ("fail", s"expected error ${code.str}, got: ${firstLine(e.toString)}")
        }
      case None =>
        outcome match {
          case Failure(e) => ("error", firstLine(e.toString))
          case Success((cols, rows)) =>
            val want = q("rows").arr.map(_.arr.map(_.str).toList).toList
            val wantCols = q.obj.get("columns").map(_.arr.map(_.str).toList)
            if (rows != want) ("fail", s"rows: want $want, got $rows")
            else if (wantCols.isDefined && rows.nonEmpty && cols != wantCols)
              ("fail", s"columns: want ${wantCols.get}, got ${cols.get}")
            else ("pass", "")
        }
    }
  }

  def apiChecks(spark: SparkSession): Seq[Res] = Seq(
    timed("api_df_count") {
      val n = spark.sql("SELECT id FROM range(25)").count()
      if (n == 25L) ("pass", "") else ("fail", s"count: want 25, got $n")
    },
    timed("api_df_schema_names") {
      val names = spark.sql("SELECT 1 AS a, 'x' AS b").schema.fieldNames.toList
      if (names == List("a", "b")) ("pass", "") else ("fail", s"field names: $names")
    },
    timed("api_config_round_trip") {
      spark.conf.set("spark.sql.shuffle.partitions", "7")
      val got = spark.conf.get("spark.sql.shuffle.partitions")
      if (got == "7") ("pass", "") else ("fail", s"config value: $got")
    },
    timed("api_range_collect") {
      val rows = spark.range(3).collect()
      if (rows.length == 3) ("pass", "") else ("fail", s"rows: ${rows.length}")
    }
  )

  // DataFrame relation checks (IE-7a): plans built from API calls (local relation, filter, project,
  // aggregate, join, sort, limit, union, distinct, temp view), the relations a SQL string never
  // sends. The server must answer them as it answers the same query in SQL. Mirrors go/relations.go.
  def relationChecks(spark: SparkSession): Seq[Res] = {
    import org.apache.spark.sql.functions.{col, sum, upper}
    import spark.implicits._
    val data = Seq((1L, "a"), (2L, "b"), (3L, "a"))
    def flat(df: => org.apache.spark.sql.DataFrame): List[String] =
      df.collect().map(r => (0 until r.length).map(i => render(r.get(i))).mkString("[", " ", "]")).toList
    def want(name: String, exp: String*)(df: => org.apache.spark.sql.DataFrame): Res =
      timed("rel_" + name) {
        val got = flat(df)
        if (got == exp.toList) ("pass", "") else ("fail", s"rows: want ${exp.toList}, got $got")
      }
    Seq(
      want("local_relation_collect", "[1 a]", "[2 b]", "[3 a]")(data.toDF("i", "s")),
      want("filter_select", "[B]", "[A]")(
        data.toDF("i", "s").filter(col("i") > 1L).select(upper(col("s")).as("u"))),
      want("group_by_agg", "[a 4]", "[b 2]")(
        data.toDF("i", "s").groupBy("s").agg(sum("i").as("t")).orderBy(col("s").asc)),
      want("order_by_limit", "[3 a]", "[2 b]")(data.toDF("i", "s").orderBy(col("i").desc).limit(2)),
      want("inner_join", "[2 b 2 x]", "[3 a 3 y]")(
        data.toDF("i", "s").join(Seq((2L, "x"), (3L, "y")).toDF("j", "t"), col("i") === col("j"))
          .orderBy(col("i").asc)),
      want("union_distinct", "[a]", "[b]") {
        val u = data.toDF("i", "s").select("s")
        u.union(u).distinct().orderBy(col("s").asc)
      },
      want("temp_view_round_trip", "[3]") {
        data.toDF("i", "s").createOrReplaceTempView("i5_view")
        spark.sql("SELECT count(*) FROM i5_view")
      }
    )
  }

  def main(args: Array[String]): Unit = {
    val Seq(remote, queriesFile, outFile) = args.toSeq
    val queries = ujson.read(Files.readString(Paths.get(queriesFile))).arr
    val results = Try(SparkSession.builder().remote(remote).getOrCreate()) match {
      case Failure(e) => Seq(Res("connect", "error", firstLine(e.toString), 0))
      case Success(spark) =>
        try queries.map(q => timed(q("name").str)(runQuery(spark, q))).toSeq ++ apiChecks(spark) ++ relationChecks(spark)
        finally Try(spark.close())
    }
    val out = ujson.Obj(
      "client" -> "scala",
      "version" -> "spark-connect-client-jvm 4.0.0",
      "remote" -> remote,
      "results" -> ujson.Arr.from(results.map(r =>
        ujson.Obj("name" -> r.name, "status" -> r.status, "detail" -> r.detail, "ms" -> r.ms)))
    )
    Files.writeString(Paths.get(outFile), ujson.write(out, indent = 2))
    println(s"scala client: ${results.count(_.status == "pass")}/${results.size} pass")
    sys.exit(0)
  }
}
