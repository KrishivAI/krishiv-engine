--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT dayname(CAST('2008-02-20' AS DATE));

SELECT dayname(CAST('2024-01-01' AS DATE));

SELECT dayname(CAST('2024-01-02' AS DATE));

SELECT dayname(CAST('2024-01-03' AS DATE));

SELECT dayname(CAST('2024-01-04' AS DATE));

SELECT dayname(CAST('2024-01-05' AS DATE));

SELECT dayname(CAST('2024-01-06' AS DATE));

SELECT dayname(CAST('2024-01-07' AS DATE));

SELECT dayname(CAST('1970-01-01' AS DATE));

SELECT dayname(CAST('1969-12-31' AS DATE));

SELECT dayname(CAST('2024-02-29' AS DATE));

SELECT dayname(CAST(NULL AS DATE));

SELECT dayname(CAST('0001-01-01' AS DATE)), dayname(CAST('9999-12-31' AS DATE)), dayname(CAST('1582-10-04' AS DATE));

SELECT dayname(CAST('2024-01-15' AS DATE)), dayname(CAST('2024-06-30' AS DATE)), dayname(CAST('2020-12-31' AS DATE));

SELECT dayname(NULL), arrow_typeof(dayname(NULL));

SELECT dayname(CAST('2008-02-20' AS STRING));

SELECT dayname(CAST('2024-05-20 23:30:00' AS STRING));

SELECT dayname(d) FROM (VALUES (CAST('2024-01-01' AS STRING)), (CAST(NULL AS STRING)), (CAST('2024-01-07' AS STRING))) AS t(d);

SET spark.sql.ansi.enabled=true;

SELECT dayname(CAST('abc' AS STRING));

SET spark.sql.ansi.enabled=false;

SELECT dayname(CAST('2024-05-20 23:59:59' AS TIMESTAMP));

SELECT dayname(CAST('2024-05-21T02:00:00Z' AS TIMESTAMP));

SET spark.sql.session.timeZone=America/New_York;

SET spark.sql.session.timeZone=UTC;

SELECT arrow_typeof(dayname(CAST('2024-01-01' AS DATE)));

SELECT dayname(d) FROM (VALUES (CAST('2024-01-01' AS DATE)), (CAST(NULL AS DATE)), (CAST('2024-01-07' AS DATE))) AS t(d);

SELECT dayname(CAST(1 AS INT));

SELECT dayname();
