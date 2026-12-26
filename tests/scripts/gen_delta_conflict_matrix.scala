// SPDX-License-Identifier: Apache-2.0
// Conflict matrix of delta-spark (Spark 4.2.0 + delta-spark 4.4.1): each case runs two statements on its own copy of
// one table; the winner commits while the loser, already past its reads and writes, is about to. The order comes from
// Delta's TransactionExecutionObserver, not from timing.
//
// Writes $OUT/CONFLICT-dv-<true|false>.json: `base` (the table's commit files), `winners` (the commit file each winner
// wrote, by `<winner>/<at>`) and `cases` (one per loser, winner and place, sorted: what became of the loser, the
// table's history and its rows). Copy both files to tests/fixtures/delta-4.4.1/own-commit/. $JARS holds the jars of
// io.delta:delta-spark_2.13:4.4.1 and its dependencies. Run once with `false`, once with `true`:
//
//   docker run --rm --tmpfs /work:size=1g,mode=1777 --user "$(id -u)" -e HOME=/tmp -e TZ=UTC \
//     -v /etc/passwd:/etc/passwd:ro -v /etc/group:/etc/group:ro \
//     -v "$OUT":/out -v "$JARS":/dj:ro -v "$PWD/tests/scripts":/scripts:ro --entrypoint bash apache/spark:4.2.0 -c '
//     mkdir /tmp/c && java -cp "/opt/spark/jars/*:/dj/*" scala.tools.nsc.Main -usejavacp -d /tmp/c \
//       /scripts/gen_delta_conflict_matrix.scala && jar cf /tmp/m.jar -C /tmp/c . &&
//     /opt/spark/bin/spark-submit --class org.apache.spark.sql.delta.DeltaConflictMatrix --master "local[4]" \
//       --jars "$(ls /dj/io.delta*.jar /dj/io.unity*.jar | paste -sd,)" \
//       --driver-class-path "$(ls /dj/io.delta*.jar /dj/io.unity*.jar | paste -sd:)" \
//       --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
//       --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
//       --conf spark.local.dir=/work --conf spark.sql.warehouse.dir=/work/wh \
//       --conf spark.sql.shuffle.partitions=1 --conf spark.databricks.delta.snapshotPartitions=1 \
//       /tmp/m.jar /out false'
package org.apache.spark.sql.delta

import java.io.{File, FileWriter}
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import org.apache.commons.io.FileUtils
import org.apache.spark.SparkThrowable
import org.apache.spark.sql.SparkSession
import org.json4s._
import org.json4s.jackson.JsonMethods.{compact, parse, render}

class WinnerFirst(fired: AtomicBoolean, winner: () => Unit) extends TransactionExecutionObserver {
  override def createChild(): TransactionExecutionObserver = this
  override def startingTransaction(f: => OptimisticTransaction): OptimisticTransaction = f
  override def preparingCommit[T](f: => T): T = { if (fired.compareAndSet(false, true)) winner(); f }
  override def beginDoCommit(): Unit = ()
  override def beginBackfill(): Unit = ()
  override def beginPostCommit(): Unit = ()
  override def transactionCommitted(): Unit = ()
  override def transactionAborted(): Unit = ()
}

object DeltaConflictMatrix {
  // The loser always works on partition 0, id 1. Where the winner works: its partition and the id it touches.
  // Base files: {1,2} and {3,4} in p=0, {11,12} and {13,14} in p=1.
  val where = Seq("same_file" -> (0, 2), "same_partition" -> (0, 3), "other_partition" -> (1, 11))
  val rowOps = Seq("delete", "update", "merge")
  val partOps = Seq("append", "append_read", "replace_where", "optimize")
  val tableOps = Seq("overwrite", "metadata", "protocol")

  def sql(op: String, t: String, p: Int, id: Int, who: String): String = {
    val n = if (who == "winner") 100 + p else 200 + p
    op match {
      case "append" => s"INSERT INTO $t VALUES ($n, $p, '$who')"
      case "append_read" => s"INSERT INTO $t SELECT id + ${n * 10}, p, '$who' FROM $t WHERE p = $p"
      case "replace_where" => s"INSERT INTO $t REPLACE WHERE p = $p VALUES ($n, $p, '$who')"
      case "overwrite" => s"INSERT OVERWRITE $t VALUES ($n, $p, '$who')"
      case "delete" => s"DELETE FROM $t WHERE p = $p AND id = $id"
      case "update" => s"UPDATE $t SET v = '$who' WHERE p = $p AND id = $id"
      case "merge" => s"MERGE INTO $t t USING (SELECT $id AS id) s ON t.id = s.id AND t.p = $p " +
        s"WHEN MATCHED THEN UPDATE SET v = '$who' WHEN NOT MATCHED THEN INSERT (id, p, v) VALUES (s.id, $p, '$who')"
      case "optimize" => s"OPTIMIZE $t WHERE p = $p"
      case "metadata" => s"ALTER TABLE $t SET TBLPROPERTIES ('krishiv.$who' = 'x')"
      case "protocol" => s"ALTER TABLE $t SET TBLPROPERTIES ('delta.feature.vacuumProtocolCheck' = 'supported')"
    }
  }

  def attempt(dir: File)(f: => Unit): JObject = try { f; JObject("ok" -> JBool(true)) } catch {
    case e: Throwable =>
      var c: Throwable = e
      while (!c.isInstanceOf[SparkThrowable] && c.getCause != null) c = c.getCause
      val (k, s) = c match {
        case t: SparkThrowable => (String.valueOf(t.getCondition), String.valueOf(t.getSqlState))
        case _ => ("", "")
      }
      JObject("ok" -> JBool(false), "class" -> JString(k), "sqlstate" -> JString(s),
        "exception" -> JString(c.getClass.getName), "message" -> JString(String.valueOf(c.getMessage).replace(dir.toString, "<path>").take(300)))
  }

  // The actions of commit file `v`, or None without one.
  def commitFile(dir: File, v: Long): Option[JValue] =
    Some(new File(dir, f"_delta_log/$v%020d.json")).filter(_.exists).map { f =>
      val s = scala.io.Source.fromFile(f, "UTF-8")
      try JArray(s.getLines().filter(_.nonEmpty).map(l => parse(l)).toList) finally s.close()
    }

  def main(args: Array[String]): Unit = {
    val out = args(0); val dv = args(1).toBoolean
    val spark = SparkSession.builder().getOrCreate()
    val base = s"/work/base-dv$dv"; FileUtils.deleteQuietly(new File(base))
    spark.sql(s"CREATE TABLE delta.`$base` (id BIGINT, p INT, v STRING) USING delta PARTITIONED BY (p) " +
      s"TBLPROPERTIES ('delta.enableDeletionVectors' = '$dv')")
    spark.sql(s"INSERT INTO delta.`$base` SELECT /*+ COALESCE(1) */ * FROM VALUES (1L,0,'b'),(2L,0,'b'),(11L,1,'b'),(12L,1,'b')")
    spark.sql(s"INSERT INTO delta.`$base` SELECT /*+ COALESCE(1) */ * FROM VALUES (3L,0,'b'),(4L,0,'b'),(13L,1,'b'),(14L,1,'b')")
    val winners = rowOps.flatMap(o => where.map(w => (o, w))) ++
      partOps.flatMap(o => Seq(where(1), where(2)).map(w => (o, w))) ++ tableOps.map(o => (o, "table" -> (0, 0)))
    val losers = if (dv) rowOps ++ Seq("optimize") else rowOps ++ partOps ++ tableOps
    val commits = new ConcurrentHashMap[String, JValue](); val results = new ConcurrentHashMap[Int, JValue]()
    val cases = for (l <- losers; x <- winners if !dv || rowOps.contains(x._1) || x._1 == "optimize") yield (l, x)
    val t0 = System.nanoTime()
    // Each case has its own table; a case's two transactions are ordered by the observer, not by timing.
    val pool = java.util.concurrent.Executors.newFixedThreadPool(6)
    val tasks = for (((l, (wop, (at, (p, id)))), i) <- cases.zipWithIndex) yield pool.submit((() => {
      SparkSession.setActiveSession(spark)
      val dir = new File(s"/work/t-dv$dv-$i"); FileUtils.deleteQuietly(dir); FileUtils.copyDirectory(new File(base), dir)
      val t = s"delta.`$dir`"; val before = DeltaLog.forTable(spark, dir.getPath).update().version
      var won: JObject = JObject("ok" -> JBool(false), "class" -> JString("NOT_RUN"))
      val fired = new AtomicBoolean(false)
      val obs = new WinnerFirst(fired, () => {
        val th = new Thread(() => { SparkSession.setActiveSession(spark); won = attempt(dir)(spark.sql(sql(wop, t, p, id, "winner"))) })
        th.start(); th.join()
      })
      val lost = attempt(dir)(TransactionExecutionObserver.withObserver(obs) { spark.sql(sql(l, t, 0, 1, "loser")) })
      val hist = spark.sql(s"DESCRIBE HISTORY $t").where(s"version > $before").orderBy("version")
        .selectExpr("concat_ws(' ', version, operation, isolationLevel, isBlindAppend)").collect().map(r => JString(r.getString(0))).toList
      val rows = spark.sql(s"SELECT concat_ws(':', id, p, v) FROM $t ORDER BY id, p, v").collect().map(r => JString(r.getString(0))).toList
      // The base table is one copy for every case, so a winner writes the same commit whoever loses.
      if (l == losers.head) commitFile(dir, before + 1).foreach(commits.put(s"$wop/$at", _))
      results.put(i, JObject("loser" -> JString(l), "winner" -> JString(wop), "at" -> JString(at),
        "winner_ran_in_commit" -> JBool(fired.get), "winner_result" -> won, "loser_result" -> lost,
        "commits" -> JArray(hist), "rows" -> JArray(rows)))
      FileUtils.deleteQuietly(dir)
    }): Runnable)
    tasks.foreach(_.get()); pool.shutdown()
    def lines(vs: Seq[String]): String = vs.mkString("\n", ",\n", "\n")
    val log = Iterator.from(0).map(v => commitFile(new File(base), v)).takeWhile(_.isDefined).flatten.toSeq
    val w = new FileWriter(s"$out/CONFLICT-dv-$dv.json")
    w.write("{\"base\": [" + lines(log.map(c => compact(render(c)))) + "],\n\"winners\": {" +
      lines(winners.map { case (o, (at, _)) => s"$o/$at" }.filter(commits.containsKey)
        .map(k => "\"" + k + "\": " + compact(render(commits.get(k))))) +
      "},\n\"cases\": [" + lines(cases.indices.map(i => compact(render(results.get(i))))) + "]}\n")
    w.close()
    println(s"DONE dv=$dv cases=${tasks.size} seconds=${(System.nanoTime() - t0) / 1000000000L}"); spark.stop()
  }
}
