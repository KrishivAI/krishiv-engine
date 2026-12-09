--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT printf(CAST('Hello World %d %s' AS string), CAST(100 AS int), CAST('days' AS string));
