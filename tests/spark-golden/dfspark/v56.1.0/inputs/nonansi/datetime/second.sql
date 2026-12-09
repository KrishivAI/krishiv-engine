--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT second(CAST('2009-07-30 12:58:59' AS timestamp));

SELECT second(CAST('2009-07-30 12:58:00' AS timestamp));

SELECT second(CAST('2009-07-30 12:58:30' AS timestamp));

SELECT second(CAST('2009-07-30 12:58:59.999' AS timestamp));

SELECT second(CAST(NULL AS timestamp));

SELECT second('2024-01-01 12:34:56');
