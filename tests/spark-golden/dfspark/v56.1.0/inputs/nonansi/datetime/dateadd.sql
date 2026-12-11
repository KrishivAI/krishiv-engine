--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT dateadd(CAST('2016-07-30' AS date), CAST(1 AS int));

SELECT dateadd(CAST('2016-07-30' AS date), CAST(0 AS int));

SELECT dateadd(CAST('2016-07-30' AS date), -CAST(5 AS int));

SELECT dateadd(CAST(NULL AS date), CAST(1 AS int));

SELECT dateadd(CAST('2016-07-30' AS date), CAST(NULL AS int));

SELECT dateadd(CAST(NULL AS date), CAST(NULL AS int));
