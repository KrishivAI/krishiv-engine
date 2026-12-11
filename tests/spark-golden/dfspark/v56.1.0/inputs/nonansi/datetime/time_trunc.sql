--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT time_trunc('HOUR', CAST('09:32:05.123456' AS time));

SELECT time_trunc('MINUTE', CAST('09:32:05.123456' AS time));

SELECT time_trunc('minute', CAST('09:32:05.123456' AS time));

SELECT time_trunc('MINS', CAST('09:32:05.123456' AS time));

SELECT time_trunc('SECOND', CAST('09:32:05.123456' AS time));

SELECT time_trunc('MILLISECOND', CAST('09:32:05.123456' AS time));

SELECT time_trunc('MICROSECOND', CAST('09:32:05.123456' AS time));

SELECT time_trunc('HOUR', col1)
FROM VALUES
(CAST('09:32:05.123456' AS time)),
(CAST('22:45:30.654321' AS time)),
(CAST('14:20:10.000001' AS time)),
(CAST(NULL AS time));

SELECT time_trunc(NULL, CAST('09:32:05.123456' AS time));

SELECT time_trunc('HOUR', CAST(NULL AS time));

SELECT time_trunc('test', CAST('09:32:05.123456' AS time));
