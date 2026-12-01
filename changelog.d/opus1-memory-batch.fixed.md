- A temporary view over a persisted file read (`spark.read.csv(p).persist()` then `createOrReplaceTempView`) reads
  the cached rows; it used to list and scan the files at every query.
- A spilled sort on a narrow key (one `BIGINT` column, whose key rows take twice the data's bytes) no longer fails with
  `UNABLE_TO_ACQUIRE_MEMORY` under a small memory limit while another partition's sort holds the rest of the pool: a
  merge's budget now counts the key rows of each spilled run as measured when the run was written.
