# SPDX-License-Identifier: Apache-2.0
"""Writes `out/`: a streaming file sink directory of Spark 4.2.0 and one file its log does not list.

Run: docker run --rm -e HOME=/tmp -v <empty dir>:/work -v <this dir>:/scripts apache/spark:4.2.0 \
    /opt/spark/bin/spark-submit /scripts/generate.py

Spark reads ids 0..3 through the log, and 3 twice with `ignoreMetadata`.
"""

import glob, shutil
from pyspark.sql import SparkSession
s = (SparkSession.builder.master("local[1]")
     .config("spark.sql.streaming.fileSink.log.compactInterval", "3").getOrCreate())
w = "/work"
for i in range(4):
    s.range(i, i + 1).coalesce(1).write.mode("append").parquet(w + "/src")
q = (s.readStream.schema("id long").option("maxFilesPerTrigger", 1).parquet(w + "/src")
     .coalesce(1).writeStream.format("parquet").option("checkpointLocation", w + "/ck")
     .trigger(availableNow=True).start(w + "/out"))
q.awaitTermination()
# What a failed micro-batch leaves: a data file the log does not list.
part = sorted(glob.glob(w + "/out/part-*.parquet"))[0]
shutil.copy(part, w + "/out/part-99999-unlisted.snappy.parquet")
read = lambda: sorted(x.id for x in s.read.parquet(w + "/out").collect())
print("RESULT log", read())
s.conf.set("spark.sql.streaming.fileStreamSink.ignoreMetadata", "true")
print("RESULT ignore", read())
