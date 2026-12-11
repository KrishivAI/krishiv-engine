--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT hour(CAST('2009-07-30 12:58:59' AS timestamp));

SELECT hour(CAST('2009-07-30 00:00:00' AS timestamp));

SELECT hour(CAST('2009-07-30 23:59:59' AS timestamp));

SELECT hour(CAST(NULL AS timestamp));

SELECT hour('2024-01-01 12:34:56');
