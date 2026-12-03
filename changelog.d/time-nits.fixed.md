A field a `TIME` does not hold (`extract(DAY FROM t)`, `date_part('EPOCH', t)`) is `INVALID_EXTRACT_FIELD`, as in Spark 4.2
and 4.3, instead of a cast error. With `spark.sql.timeType.enabled` off, `date_part(NULL, t)` is `NULL`, and a SQL function
that returns or takes a `TIME` is refused with `UNSUPPORTED_TIME_TYPE`.
