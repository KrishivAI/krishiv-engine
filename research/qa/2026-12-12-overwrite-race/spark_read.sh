#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# What Apache Spark 4.x reads from every directory under DIRS (<store>/<scenario>/<protocol>/<iter>).
# usage: spark_read.sh DIRS OUT.jsonl [spark-image]   (needs docker; the image is apache/spark:4.2.0 by default)
set -euo pipefail
dirs=$(readlink -f "$1"); out=$(readlink -f "$2"); img=${3:-apache/spark:4.2.0}
chmod -R a+rX "$dirs"
(cd "$dirs" && find . -mindepth 4 -maxdepth 4 -type d | sed 's|^\./||' | sort) > "$dirs/.list"
chmod a+r "$dirs/.list"
cat > "$dirs/.read.scala" <<'SCALA'
import org.apache.spark.sql.functions._
val rel = scala.io.Source.fromFile("/w/.list").getLines().toList
for (r <- rel) {
  val line = try {
    val rows = spark.read.parquet("/w/" + r).groupBy("run").agg(count(lit(1)).as("n"), countDistinct("id").as("d")).orderBy("run").collect()
    "{\"dir\":\"" + r + "\",\"spark\":\"" + (if (rows.isEmpty) "empty" else rows.map(x => "run" + x.get(0) + "=" + x.get(1) + "rows/" + x.get(2) + "distinct").mkString(" ")) + "\"}"
  } catch { case e: Throwable => "{\"dir\":\"" + r + "\",\"spark\":\"error: " + e.getClass.getSimpleName + "\"}" }
  println("@@" + line)
}
System.exit(0)
SCALA
chmod a+r "$dirs/.read.scala"
docker run --rm -i -e HOME=/tmp -v "$dirs":/w:ro "$img" /opt/spark/bin/spark-shell --master 'local[2]' --driver-memory 2g \
  --conf spark.ui.enabled=false --conf spark.sql.shuffle.partitions=2 < "$dirs/.read.scala" 2>/dev/null | grep -o '@@.*' | sed 's/^@@//' > "$out"
wc -l "$out"
