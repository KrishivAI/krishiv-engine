- A temporary view over a persisted file read (`spark.read.csv(p).persist()` then `createOrReplaceTempView`) reads
  the cached rows; it used to list and scan the files at every query.
