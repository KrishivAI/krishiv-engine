Queries that spill now run in a container started with `--read-only --tmpfs /tmp`: when the home cache directory and
`/var/tmp` cannot be written, the default spill directory is the temporary directory, as Spark's is (QA3-1). A spill
directory writable by group or others is still refused, and the error now says to run `chmod go-w` on it (QA3-3). A
script that leaves `with krishiv.start_local()` without calling `spark.stop()` exits at once instead of hanging: the
server stops its `pyspark-client` sessions before it stops (QA2-5).
