--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT date_part(CAST('YEAR' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('YEARS' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('Y' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('YR' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('YRS' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('YEAROFWEEK' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('QUARTER' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('QTR' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('QUARTERS' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('MONTH' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('MON' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('MONS' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('MONTHS' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('WEEK' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('WEEKS' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('W' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('DAY' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('D' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('DAYS' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('DAYOFWEEK' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('DOW' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('DAYOFWEEK_ISO' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('DOW_ISO' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('DOY' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('DAYOFYEAR' AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('HOUR' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('H' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('HOURS' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('HR' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('HRS' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('MINUTE' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('M' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('MIN' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('MINS' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('MINUTES' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('SECOND' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('S' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('SEC' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('SECONDS' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('SECS' AS string), CAST('2000-01-01 12:30:45' AS timestamp));

SELECT date_part(CAST('SECOND' AS string), CAST('2000-01-01 12:30:45.999' AS timestamp));

SELECT date_part(CAST('year' AS string), CAST(NULL AS timestamp));

SELECT date_part(CAST(NULL AS string), CAST('2000-01-01' AS date));

SELECT date_part(CAST('test' AS string), CAST('2000-01-01' AS date));

SELECT date_part('year', col1)
FROM VALUES
(CAST('2022-03-15' AS date)),
(CAST('1999-12-31' AS date)),
(CAST('2000-01-01' AS date)),
(CAST(NULL AS date));

SELECT date_part('minutes', col1)
FROM VALUES
(CAST('2022-03-15 12:30:45' AS timestamp)),
(CAST('1999-12-31 12:32:45' AS timestamp)),
(CAST('2000-01-01 12:00:45' AS timestamp)),
(CAST(NULL AS timestamp));

SELECT datepart(CAST('YEAR' AS string), CAST('2000-01-01' AS date));

SELECT datepart('year', col1)
FROM VALUES
(CAST('2022-03-15' AS date)),
(CAST('1999-12-31' AS date)),
(CAST('2000-01-01' AS date)),
(CAST(NULL AS date));

SELECT date_part(col1, col2) FROM VALUES ('year', CAST('2000-01-01' AS date));

SELECT date_part(col1, col2) FROM VALUES ('year', CAST('2000-01-01' AS date)) WHERE false;

PREPARE extract_field(VARCHAR) AS SELECT date_part($1, CAST('2000-01-01' AS date));

EXECUTE extract_field('YEAR');

DEALLOCATE extract_field;
