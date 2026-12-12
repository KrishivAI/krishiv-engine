--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT dayofweek(CAST('2009-07-30' AS string));

SELECT dayofweek(CAST('2009-07-30' AS DATE));

SELECT dayofweek(CAST('2024-01-07' AS DATE)), dayofweek(CAST('2024-01-08' AS DATE)), dayofweek(CAST('2024-01-09' AS DATE)),
       dayofweek(CAST('2024-01-10' AS DATE)), dayofweek(CAST('2024-01-11' AS DATE)), dayofweek(CAST('2024-01-12' AS DATE)),
       dayofweek(CAST('2024-01-13' AS DATE));

SELECT dayofweek(CAST('1970-01-01' AS DATE)), dayofweek(CAST('1969-12-31' AS DATE)), dayofweek(CAST('2024-02-29' AS DATE));

SELECT dayofweek(CAST('0001-01-01' AS DATE)), dayofweek(CAST('9999-12-31' AS DATE)),
       dayofweek(CAST('1582-10-04' AS DATE)), dayofweek(CAST('1582-10-15' AS DATE));

SELECT dayofweek(date_from_unix_date(-2147483648)), dayofweek(date_from_unix_date(2147483647));

SELECT dayofweek(d) FROM (VALUES (date_from_unix_date(-2147483648)), (date_from_unix_date(2147483647))) AS t(d);

SELECT dayofweek(CAST(NULL AS DATE));

SELECT dayofweek(NULL), arrow_typeof(dayofweek(NULL));

SELECT arrow_typeof(dayofweek(CAST('2024-01-01' AS DATE)));

SELECT dayofweek(d) FROM (VALUES (CAST('2024-01-01' AS DATE)), (CAST(NULL AS DATE)), (CAST('2024-01-07' AS DATE))) AS t(d);

SELECT dayofweek(CAST('2024-05-20 23:30:00' AS STRING));

SELECT dayofweek(d) FROM (VALUES (CAST('2024-01-01' AS STRING)), (CAST(NULL AS STRING)), (CAST('2024-01-07' AS STRING))) AS t(d);

SET spark.sql.ansi.enabled=true;

SELECT dayofweek(CAST('abc' AS STRING));

SET spark.sql.ansi.enabled=false;

SELECT dayofweek(CAST('2024-01-07 23:59:59' AS TIMESTAMP));

SELECT dayofweek(ts) FROM (VALUES
  (CAST('2024-01-01 01:02:03' AS TIMESTAMP)),
  (CAST('2024-01-06 10:20:30' AS TIMESTAMP)),
  (CAST('2024-01-07 23:59:59' AS TIMESTAMP)),
  (CAST(NULL AS TIMESTAMP))
) AS t(ts);

SELECT dayofweek(CAST('2024-05-21T02:00:00Z' AS TIMESTAMP));

SET spark.sql.session.timeZone=America/New_York;

SET spark.sql.session.timeZone=UTC;

SELECT dayofweek(CAST(1 AS INT));

SELECT dayofweek();
