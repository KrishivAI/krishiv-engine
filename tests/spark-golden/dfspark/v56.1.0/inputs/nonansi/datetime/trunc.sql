--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT trunc(CAST('2009-02-12' AS date), CAST('YEAR' AS string));

SELECT trunc(CAST('2009-02-12' AS date), CAST('YYYY' AS string));

SELECT trunc(CAST('2009-02-12' AS date), CAST('YY' AS string));

SELECT trunc(CAST('2009-02-12' AS date), CAST('QUARTER' AS string));

SELECT trunc(CAST('2009-02-12' AS date), CAST('MONTH' AS string));

SELECT trunc(CAST('2009-02-12' AS date), CAST('MM' AS string));

SELECT trunc(CAST('2009-02-12' AS date), CAST('MON' AS string));

SELECT trunc(CAST('2009-02-12' AS date), CAST('MONTHS' AS string));

SELECT trunc(CAST('2009-02-12' AS date), CAST('WEEK' AS string));

SELECT trunc(CAST('2009-02-12' AS string), CAST('YEAR' AS string));

SELECT trunc(col1, CAST('YEAR' AS string))
FROM VALUES
(CAST('2009-02-12' AS date)),
(CAST('2000-02-12' AS date)),
(CAST('2042-02-12' AS date)),
(CAST(NULL AS date));

SELECT trunc(CAST(NULL AS date), CAST('YEAR' AS string));

SELECT trunc(CAST('2009-02-12' AS date), CAST(NULL AS string));

SELECT trunc(CAST('2009-02-12' AS date), CAST('test' AS string));
