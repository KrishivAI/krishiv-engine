--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT add_months(CAST('2016-07-30' AS date), CAST(1 AS int));

SELECT add_months(CAST('2016-07-30' AS date), CAST(0 AS int));

SELECT add_months(CAST('2016-07-30' AS date), CAST(10000 AS int));

SELECT add_months(CAST('2016-07-30' AS date), CAST(2147483647 AS int));

SELECT add_months(CAST('2016-07-30' AS date), -CAST(5 AS int));

SELECT add_months(CAST(NULL AS date), CAST(1 AS int));

SELECT add_months(CAST('2016-07-30' AS date), CAST(NULL AS int));

SELECT add_months(CAST(NULL AS date), CAST(NULL AS int));

SELECT add_months('2024-01-31', CAST(1 AS INT));

SELECT add_months(DATE '2024-01-31', 1);
