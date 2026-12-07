- A temporary view over a persisted file read (`spark.read.csv(p).persist()` then `createOrReplaceTempView`) reads
  the cached rows; it used to list and scan the files at every query.
- A spilled sort on a narrow key (one `BIGINT` column, whose key rows take twice the data's bytes) no longer fails with
  `UNABLE_TO_ACQUIRE_MEMORY` under a small memory limit while another partition's sort holds the rest of the pool: a
  merge's budget now counts the key rows of each spilled run as measured when the run was written.
- A forward `ASOF JOIN` whose `ON` residual raises (`10 / (r.v * l.id)` with `v = 0`) raises exactly where Spark 4.3
  does: on the right rows up to the next passing row after the match, and not on rows past it (it used to raise on
  any row of the batch of pairs it evaluated, and to miss the stopping row when that started the next batch).
- A backward `ASOF JOIN` with an `ON` residual whose left rows share one nearest right row copies that row once and
  reserves the copy before making it; 2,000 rows picking one 64 KiB row used to allocate 125 MiB outside the memory
  pool and then fail with `UNABLE_TO_ACQUIRE_MEMORY` under a small limit.
