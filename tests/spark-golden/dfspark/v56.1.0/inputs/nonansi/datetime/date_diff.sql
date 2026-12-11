--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT date_diff(CAST('2009-07-30' AS date), CAST('2009-07-31' AS date));

SELECT date_diff(CAST('2009-07-31' AS date), CAST('2009-07-30' AS date));

SELECT date_diff(CAST('2009-07-31' AS string), CAST('2009-07-30' AS date));

SELECT date_diff(CAST('2009-07-31' AS timestamp), CAST('2009-07-30' AS date));

SELECT date_diff(CAST('2009-07-31' AS DATE), CAST('2009-07-30' AS DATE));

SELECT date_diff(CAST('2009-07-30' AS DATE), CAST('2009-07-31' AS DATE));

SELECT date_diff(CAST('2009-07-31' AS date), CAST('2009-07-30' AS DATE));

SELECT date_diff(CAST('2009-07-31' AS DATE), CAST('2009-07-30' AS date));

SELECT date_diff(CAST('2009-07-30' AS date), CAST('2009-07-30' AS date));

SELECT date_diff(CAST('2020-01-01' AS date), CAST('1970-01-01' AS date));

SELECT date_diff(CAST('2009-07-30 12:34:56' AS timestamp), CAST('2009-07-31 23:45:01' AS timestamp));

SELECT date_diff(CAST('2009-07-31 23:45:01' AS timestamp), CAST('2009-07-30 12:34:56' AS timestamp));

SELECT date_diff(CAST('2009-07-31 23:45:01' AS string), CAST('2009-07-30 12:34:56' AS timestamp));

SELECT date_diff('2009-07-30', '2009-07-31');

SELECT date_diff('2009-07-31', '2009-07-30');

SELECT date_diff(CAST(NULL AS date), CAST('2009-07-30' AS date));

SELECT date_diff(CAST('2009-07-31' AS date), CAST(NULL AS date));

SELECT date_diff(CAST(NULL AS date), CAST(NULL AS date));

SELECT date_diff(col1, col2)
FROM VALUES
(CAST('2009-07-30' AS date), CAST('2009-07-31' AS date)),
(CAST('2009-07-31' AS date), CAST('2009-07-30' AS date)),
(CAST(NULL AS date), CAST('2009-07-30' AS date)),
(CAST('2009-07-31' AS date), CAST(NULL AS date)),
(CAST(NULL AS date), CAST(NULL AS date));

SELECT datediff(CAST('2009-07-30' AS date), CAST('2009-07-31' AS date));

SELECT datediff(col1, col2)
FROM VALUES
(CAST('2009-07-30' AS date), CAST('2009-07-31' AS date)),
(CAST('2009-07-31' AS date), CAST('2009-07-30' AS date)),
(CAST(NULL AS date), CAST('2009-07-30' AS date)),
(CAST('2009-07-31' AS date), CAST(NULL AS date)),
(CAST(NULL AS date), CAST(NULL AS date));
