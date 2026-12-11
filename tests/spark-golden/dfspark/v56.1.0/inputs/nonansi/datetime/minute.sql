--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT minute(CAST('2009-07-30 12:58:59' AS timestamp));

SELECT minute(CAST('2009-07-30 12:00:00' AS timestamp));

SELECT minute(CAST('2009-07-30 12:59:59' AS timestamp));

SELECT minute(CAST(NULL AS timestamp));

SELECT minute('2024-01-01 12:34:56');
