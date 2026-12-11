--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT negative(CAST(1 AS int));

SELECT negative(CAST(42 AS int));

SELECT negative(-CAST(10 AS int));

SELECT negative(CAST(0 AS int));

SELECT negative(CAST(9223372036854775807 AS bigint));

SELECT negative(-CAST(100 AS bigint));

SELECT negative(CAST(32767 AS smallint));

SELECT negative(CAST(3.14 AS float));

SELECT negative(-CAST(2.5 AS float));

SELECT negative(CAST(3.14159265358979 AS double));

SELECT negative(-CAST(1.5 AS double));

SELECT negative(CAST(123.456 AS decimal(10,3)));

SELECT negative(-CAST(99.99 AS decimal(10,2)));

SELECT negative(CAST(NULL AS int));

SELECT negative(d32), negative(d64), negative(d128), negative(d256)
FROM decimal_negative;

SELECT CAST(negative(d32) AS DOUBLE), CAST(negative(d64) AS DOUBLE),
       CAST(negative(d128) AS DOUBLE), CAST(negative(d256) AS DOUBLE)
FROM decimal_negative;

SELECT negative(d32), negative(d64), negative(d128), negative(d256)
FROM decimal_negative_scales;

CREATE TEMPORARY VIEW test_negative AS SELECT CAST(id AS int) AS id, CAST(value AS int) AS value FROM (VALUES (1, 10), (2, -20), (3, 0), (4, NULL)) AS __slt_values(id, value);

SELECT id, negative(value) FROM test_negative;

DROP VIEW test_negative;

SELECT negative(5) + 3;

SELECT negative(negative(7));

SELECT negative(CAST(1234567890.123456 AS double));

CREATE TEMPORARY VIEW min_values_int AS VALUES (-2147483648);

SELECT negative(CAST(col1 AS int)) FROM min_values_int;

DROP VIEW min_values_int;

CREATE TEMPORARY VIEW min_values_bigint AS VALUES (-9223372036854775808);

SELECT negative(CAST(col1 AS bigint)) FROM min_values_bigint;

DROP VIEW min_values_bigint;

CREATE TEMPORARY VIEW min_values_smallint AS VALUES (-32768);

SELECT negative(CAST(col1 AS smallint)) FROM min_values_smallint;

DROP VIEW min_values_smallint;

CREATE TEMPORARY VIEW min_values_tinyint AS VALUES (-128);

SELECT negative(CAST(col1 AS tinyint)) FROM min_values_tinyint;

DROP VIEW min_values_tinyint;

SELECT negative(CAST('Infinity' AS float));

SELECT negative(CAST('-Infinity' AS float));

SELECT negative(CAST('Infinity' AS double));

SELECT negative(CAST('-Infinity' AS double));

SELECT negative(CAST('NaN' AS float));

SELECT negative(CAST('NaN' AS double));

SELECT negative(CAST(3.4028235e38 AS float));

SELECT negative(-CAST(3.4028235e38 AS float));

SELECT negative(CAST(1.7976931348623157e308 AS double));

SELECT negative(-CAST(1.7976931348623157e308 AS double));

SELECT negative(make_interval(1, 2, 3, 4, 5, 6, 7.5));

SELECT negative(make_interval(-2, -5, -1, -10, -3, -30, -15.25));

CREATE TEMPORARY VIEW interval_test AS VALUES
  (make_interval(1, 2, 0, 5, 0, 0, 0.0)),
  (make_interval(-3, -1, 0, -2, 0, 0, 0.0));

SELECT negative(col1) FROM interval_test;

DROP VIEW interval_test;

SET spark.sql.ansi.enabled=true;

SELECT negative(d32), negative(d64), negative(d128), negative(d256)
FROM decimal_negative;

SELECT CAST(negative(d32) AS DOUBLE), CAST(negative(d64) AS DOUBLE),
       CAST(negative(d128) AS DOUBLE), CAST(negative(d256) AS DOUBLE)
FROM decimal_negative;

SELECT negative(d32), negative(d64), negative(d128), negative(d256)
FROM decimal_negative_scales;

DROP VIEW decimal_negative;

DROP VIEW decimal_negative_scales;

SELECT negative(CAST(-128 AS tinyint));

SELECT negative(CAST(-32768 AS smallint));

SELECT negative(CAST(-2147483648 AS int));

SELECT negative(CAST(-9223372036854775808 AS bigint));

SELECT negative(CAST(-127 AS tinyint));

SELECT negative(CAST(-32767 AS smallint));

SELECT negative(CAST(-2147483647 AS int));

SELECT negative(CAST(-9223372036854775807 AS bigint));

CREATE TEMPORARY VIEW min_values_ansi AS VALUES (-2147483648);

SELECT negative(CAST(col1 AS int)) FROM min_values_ansi;

DROP VIEW min_values_ansi;

SET spark.sql.ansi.enabled=false;
