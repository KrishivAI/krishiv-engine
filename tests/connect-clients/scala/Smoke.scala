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
    timed("api_values_collect") {
      val rows = spark.sql("SELECT * FROM VALUES (1, 'a'), (2, 'b') AS t(i, s)").collect()
      if (rows.length == 2) ("pass", "") else ("fail", s"rows: ${rows.length}")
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
      },
      want("left_outer_join", "[1 a NULL]", "[2 b x]")(
        Seq((1L, "a"), (2L, "b")).toDF("i", "s")
          .join(Seq((2L, "x")).toDF("j", "t"), col("i") === col("j"), "left_outer")
          .select(col("i"), col("s"), col("t")).orderBy(col("i").asc)),
      want("with_column_drop", "[1 2]", "[2 3]", "[3 4]") {
        data.toDF("i", "s").withColumn("n", col("i") + 1L).drop("s").orderBy(col("i").asc)
      },
      want("window_row_number", "[1 a 1]", "[3 a 2]", "[2 b 1]") {
        import org.apache.spark.sql.expressions.Window
        import org.apache.spark.sql.functions.row_number
        data.toDF("i", "s")
          .withColumn("rn", row_number().over(Window.partitionBy("s").orderBy(col("i").asc)))
          .orderBy(col("s").asc, col("i").asc)
      },
      want("explode", "[1]", "[2]", "[3]") {
        import org.apache.spark.sql.functions.{array, explode, lit}
        spark.range(1).select(explode(array(lit(1L), lit(2L), lit(3L))).as("e"))
      },
      want("drop_duplicates", "[a]", "[b]")(
        data.toDF("i", "s").select("s").dropDuplicates().orderBy(col("s").asc)),
      want("na_fill", "[1 a]", "[0 b]") {
        Seq((Some(1L), "a"), (None, "b")).toDF("i", "s").na.fill(0L).orderBy(col("s").asc)
      },
      want("with_column_renamed", "[1 a]", "[2 b]", "[3 a]")(
        data.toDF("i", "s").withColumnRenamed("i", "k").orderBy(col("k").asc)),
      want("range_sample_count", "[10]")(
        spark.range(10).sample(withReplacement = false, 1.0, 1L).groupBy().count()),
      want("range_sample_none", "[0]")(
        spark.range(10).sample(withReplacement = false, 0.0, 1L).groupBy().count()),
      want("describe_count", "[3]") {
        data.toDF("i", "s").describe("i").filter(col("summary") === "count").select("i")
      },
      want("join_using", "[2 b x]") {
        Seq((1L, "a"), (2L, "b")).toDF("i", "s")
          .join(Seq((2L, "x")).toDF("i", "t"), Seq("i"))
      }
    )
  }

  // Config and artifact RPC checks (IE-7a): the ConfigRequest operations beyond set/get (getOption,
  // getAll, unset, isModifiable) and the artifact upload path (AddArtifacts) a SQL string never uses.
  def rpcChecks(spark: SparkSession): Seq[Res] = Seq(
    timed("rpc_config_get_option") {
      spark.conf.set("i5.probe", "on")
      val some = spark.conf.getOption("i5.probe")
      val none = spark.conf.getOption("i5.never_set")
      if (some.contains("on") && none.isEmpty) ("pass", "") else ("fail", s"getOption: $some / $none")
    },
    timed("rpc_config_unset") {
      spark.conf.set("i5.unset", "x")
      spark.conf.unset("i5.unset")
      val after = spark.conf.getOption("i5.unset")
      if (after.isEmpty) ("pass", "") else ("fail", s"after unset: $after")
    },
    timed("rpc_config_get_all") {
      spark.conf.set("i5.all.a", "1")
      spark.conf.set("i5.all.b", "2")
      val all = spark.conf.getAll.filter(_._1.startsWith("i5.all.")).toMap
      if (all == Map("i5.all.a" -> "1", "i5.all.b" -> "2")) ("pass", "")
      else ("fail", s"getAll: $all")
    },
    timed("rpc_config_is_modifiable") {
      val m = spark.conf.isModifiable("spark.sql.shuffle.partitions")
      if (m) ("pass", "") else ("fail", "spark.sql.shuffle.partitions reported not modifiable")
    },
    timed("rpc_add_artifact_jar_refused") {
      val f = java.nio.file.Files.createTempFile("i5-artifact", ".jar")
      val jar = new java.util.jar.JarOutputStream(java.nio.file.Files.newOutputStream(f))
      jar.putNextEntry(new java.util.zip.ZipEntry("i5.txt"))
      jar.write("hello".getBytes("UTF-8"))
      jar.closeEntry()
      jar.close()
      // Krishiv runs no JVM, so a jar is refused on purpose: the refusal must carry its error class
      // and leave the session usable.
      val refused = Try(spark.addArtifact(f.toString)) match {
        case Failure(e) if e.toString.contains("KRISHIV_UNSUPPORTED_FEATURE") => true
        case _ => false
      }
      val n = spark.sql("SELECT 1").count()
      if (refused && n == 1L) ("pass", "") else ("fail", s"refused=$refused, count after: $n")
    }
  )

  def main(args: Array[String]): Unit = {
    val Seq(remote, queriesFile, outFile) = args.toSeq
    val queries = ujson.read(Files.readString(Paths.get(queriesFile))).arr
    val results = Try(SparkSession.builder().remote(remote).getOrCreate()) match {
      case Failure(e) => Seq(Res("connect", "error", firstLine(e.toString), 0))
      case Success(spark) =>
        try queries.map(q => timed(q("name").str)(runQuery(spark, q))).toSeq ++ apiChecks(spark) ++ relationChecks(spark) ++ rpcChecks(spark)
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
