--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT date_trunc('YEAR', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('YYYY', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('YY', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('QUARTER', CAST('2015-05-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('MONTH', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('MM', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('MON', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('MONTHS', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('WEEK', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('DAY', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('DD', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('HOUR', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('MINUTE', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('SECOND', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('MILLISECOND', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('MICROSECOND', CAST('2015-03-05T09:32:05.123456' AS timestamp));

SELECT date_trunc('YEAR', col1)
FROM VALUES
(CAST('2015-03-05T09:32:05.123456' AS timestamp)),
(CAST('2020-11-15T22:45:30.654321' AS timestamp)),
(CAST('1999-07-20T14:20:10.000001' AS timestamp)),
(CAST(NULL AS timestamp));

SELECT date_trunc('YEAR', '2015-03-05T09:32:05.123456');

SELECT date_trunc(NULL, '2015-03-05T09:32:05.123456');

SELECT date_trunc('YEAR', CAST(NULL AS timestamp));

SELECT date_trunc('test', '2015-03-05T09:32:05.123456');

SELECT date_trunc('DAY', CAST('2024-07-15T03:30:00' AS TIMESTAMP));

SELECT date_trunc('DAY', CAST('2024-07-15T03:30:00' AS TIMESTAMP));

SET spark.sql.session.timeZone=America/New_York;

SET spark.sql.session.timeZone=UTC;
