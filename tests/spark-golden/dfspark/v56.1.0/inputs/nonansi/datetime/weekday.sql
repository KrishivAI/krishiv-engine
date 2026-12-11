--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT weekday(CAST('2009-07-30' AS DATE));

SELECT weekday(CAST('2024-01-01' AS DATE));

SELECT weekday(CAST('2024-01-02' AS DATE));

SELECT weekday(CAST('2024-01-03' AS DATE));

SELECT weekday(CAST('2024-01-04' AS DATE));

SELECT weekday(CAST('2024-01-05' AS DATE));

SELECT weekday(CAST('2024-01-06' AS DATE));

SELECT weekday(CAST('2024-01-07' AS DATE));

SELECT weekday(date_from_unix_date(-2147483648)), weekday(date_from_unix_date(2147483647));

SELECT weekday(d) FROM (VALUES (date_from_unix_date(-2147483648)), (date_from_unix_date(2147483647))) AS t(d);

SELECT weekday(CAST(NULL AS DATE));

SELECT weekday(d) FROM (VALUES (CAST('2024-01-01' AS DATE)), (CAST('2024-01-06' AS DATE)), (CAST('2024-01-07' AS DATE)), (CAST(NULL AS DATE))) AS t(d);

SELECT weekday(CAST('2009-07-30 12:34:56' AS TIMESTAMP));

SELECT weekday(CAST(NULL AS TIMESTAMP));

SELECT weekday(ts) FROM (VALUES
  (CAST('2024-01-01 01:02:03' AS TIMESTAMP)),
  (CAST('2024-01-06 10:20:30' AS TIMESTAMP)),
  (CAST('2024-01-07 23:59:59' AS TIMESTAMP)),
  (CAST(NULL AS TIMESTAMP))
) AS t(ts);

SELECT weekday(CAST('2009-07-30 09:15:00' AS TIMESTAMP));

SELECT weekday(CAST('2024-01-07 03:00:00' AS TIMESTAMP));

SELECT weekday('not-a-date');

SELECT weekday(123);

SELECT weekday();
