--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT next_day(CAST('2015-01-14' AS DATE), CAST('TU' AS string));

SELECT next_day(CAST('2015-07-27' AS DATE), CAST('Sun' AS string));

SELECT next_day(CAST('2015-07-27' AS DATE), CAST('Sat' AS string));

SELECT next_day(CAST('2015-01-14' AS DATE), CAST(' MO ' AS string));

SELECT next_day(CAST('2015-07-27' AS DATE));

SELECT next_day(CAST('Sun' AS string));

SELECT next_day();

SELECT next_day(CAST(1 AS int), CAST('Sun' AS string));

SELECT next_day(CAST('2015-07-27' AS DATE), CAST('Sat' AS string), CAST('Sun' AS string));

SELECT next_day(CAST('invalid_date' AS string), CAST('Mon' AS string));

SELECT next_day(CAST('2000-01-01' AS DATE), CAST(2.0 AS float));

SELECT next_day(DATE '2015-07-23', CAST('Mon' AS BINARY));

SELECT next_day(DATE '2015-07-23', true);

SELECT next_day(CAST('2020-01-01' AS DATE), CAST('invalid_day' AS string));

SELECT next_day(CAST('2015-13-32' AS DATE), CAST('Sun' AS string));

SELECT next_day(a, b)
FROM VALUES
    (CAST('2000-01-01' AS DATE), CAST('Mon' AS string)),
    (CAST(NULL AS DATE), CAST(NULL AS string)),
    (CAST(NULL AS DATE), CAST('Mon' AS string)),
    (CAST('2015-01-14' AS DATE), CAST(NULL AS string)) as t(a, b);

SELECT unix_date(next_day(date_from_unix_date(95026236), CAST('Mon' AS string)));

SELECT unix_date(next_day(date_from_unix_date(95026230), CAST('Tue' AS string)));

SELECT next_day(CAST('2015-07-23' AS string), CAST('Mon' AS string));

SELECT next_day(CAST('2015-07-23 12:12:12' AS string), CAST('Mon' AS string));

SELECT next_day(CAST('2015-07-23 12:12:12' AS timestamp), CAST('Mon' AS string));

SELECT next_day(TIMESTAMP '1969-12-31 23:59:59', 'Thu');

SELECT next_day(a, CAST('Mon' AS string))
FROM VALUES
    (CAST('2015-07-23' AS string)),
    (CAST(NULL AS string)) as t(a);

SELECT next_day(a, b)
FROM VALUES
    (CAST('2015-07-23 12:12:12' AS timestamp), CAST('Mon' AS string)),
    (CAST('2015-07-23 23:59:59' AS timestamp), CAST('Fri' AS string)),
    (CAST(NULL AS timestamp), CAST('Mon' AS string)) as t(a, b);

SELECT next_day(CAST('2015-07-23' AS STRING), 'Mon');

SELECT next_day(CAST('2015-07-23' AS STRING), 'Mon');

SELECT next_day('2015-07-23', CAST('Mon' AS STRING));

SELECT next_day('2015-07-23', CAST('Mon' AS STRING));

SET spark.sql.ansi.enabled=true;

SELECT next_day(DATE '2024-01-01', 'xx');

SELECT next_day(DATE '2015-01-14', ' MO ');

SELECT next_day(DATE '2015-01-14', ' MO');

SELECT next_day(DATE '2015-01-14', 'MO ');

SELECT next_day(DATE '2024-01-01', '');

SELECT next_day(DATE '2024-01-01', 'TUES');

SELECT next_day(CAST(NULL AS DATE), 'xx');

SELECT next_day(DATE '2024-01-01', NULL);

SELECT next_day(DATE '2024-01-01', 'TU');

SELECT next_day(DATE '2024-01-01', 'Tuesday');

SELECT next_day(DATE '2024-01-01', 'tu');

SELECT next_day(DATE '2024-01-01', 'mOnDaY');

SELECT next_day('2024-01-01', CAST('invalid_day' AS STRING));

SELECT next_day('2024-01-01', CAST('invalid_day' AS STRING));

SELECT next_day(DATE '2024-01-01', 'ſu');

SELECT next_day(DATE '2024-01-01', 'frı');

SELECT next_day(a, b) FROM VALUES (CAST(NULL AS DATE), 'xx'), (DATE '2024-01-01', 'TU') AS t(a, b);

SELECT next_day(a, b) FROM VALUES (DATE '2024-01-01', 'xx'), (DATE '2024-01-01', 'TU') AS t(a, b);

SET spark.sql.ansi.enabled=false;

SELECT next_day(DATE '2024-01-01', 'xx');

SELECT next_day(DATE '2015-01-14', ' MO ');

SELECT next_day(DATE '2015-01-14', ' MO');

SELECT next_day(DATE '2015-01-14', 'MO ');

SELECT next_day(DATE '2024-01-01', '');

SELECT next_day(DATE '2024-01-01', 'TUES');

SELECT next_day(DATE '2024-01-01', 'tu');

SELECT next_day(DATE '2024-01-01', 'mOnDaY');

SELECT next_day(DATE '2024-01-01', 'ſu');

SELECT next_day(DATE '2024-01-01', 'frı');
