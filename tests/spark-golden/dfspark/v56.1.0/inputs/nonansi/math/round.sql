--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT round(CAST(2.5 AS double));

SELECT round(CAST(3.5 AS double));

SELECT round(-CAST(2.5 AS double));

SELECT round(-CAST(3.5 AS double));

SELECT round(CAST(1.4 AS double));

SELECT round(CAST(1.6 AS double));

SELECT round(CAST(2.345 AS double), CAST(2 AS int));

SELECT round(CAST(2.355 AS double), CAST(2 AS int));

SELECT round(CAST(123.456 AS double), CAST(1 AS int));

SELECT round(CAST(2.5 AS FLOAT));

SELECT round(CAST(-2.5 AS FLOAT));

SELECT round(CAST(2.345 AS FLOAT), CAST(2 AS int));

SELECT round(CAST(125.0 AS FLOAT), -CAST(1 AS int));

SELECT round(CAST(125.0 AS double), -CAST(1 AS int));

SELECT round(CAST(125.0 AS double), -CAST(2 AS int));

SELECT round(CAST(0.0 AS double));

SELECT round(CAST('Infinity' AS double));

SELECT round(CAST('-Infinity' AS double));

SELECT round(CAST('NaN' AS double));

SELECT round(CAST('Infinity' AS double), CAST(2 AS int));

SELECT round(CAST('NaN' AS double), CAST(2 AS int));

SELECT round(CAST(42.0 AS double), -CAST(400 AS int));

SELECT round(CAST(2.5 AS double), CAST(400 AS int));

SELECT round(CAST(25 AS int), -CAST(1 AS int));

SELECT round(CAST(24 AS int), -CAST(1 AS int));

SELECT round(-CAST(25 AS int), -CAST(1 AS int));

SELECT round(CAST(123 AS int), -CAST(1 AS int));

SELECT round(CAST(150 AS int), -CAST(2 AS int));

SELECT round(CAST(149 AS int), -CAST(2 AS int));

SELECT round(CAST(42 AS int), CAST(2 AS int));

SELECT round(CAST(42 AS int));

SELECT round(CAST(25 AS bigint), -CAST(1 AS int));

SELECT round(CAST(9007199254740993 AS BIGINT)), arrow_typeof(round(CAST(9007199254740993 AS BIGINT)));

SELECT round(CAST(9007199254740993 AS BIGINT), CAST(2 AS int)), arrow_typeof(round(CAST(9007199254740993 AS BIGINT), CAST(2 AS int)));

SELECT round(CAST(25 AS smallint), -CAST(1 AS int));

SELECT round(CAST(25 AS TINYINT), -CAST(1 AS int));

SELECT round(CAST(42 AS int), -CAST(10 AS int));

SELECT round(CAST(2.5 AS DECIMAL(9, 1)), CAST(0 AS int));

SELECT round(CAST(-2.5 AS DECIMAL(9, 1)), CAST(0 AS int));

SELECT round(CAST(2.345 AS DECIMAL(9, 3)), CAST(2 AS int));

SELECT round(CAST(3.5 AS DECIMAL(9, 1)));

SELECT round(CAST(2.5 AS DECIMAL(18, 1)), CAST(0 AS int));

SELECT round(CAST(-2.5 AS DECIMAL(18, 1)), CAST(0 AS int));

SELECT round(CAST(2.345 AS DECIMAL(18, 3)), CAST(2 AS int));

SELECT round(CAST(3.5 AS DECIMAL(18, 1)));

SELECT round(CAST(2.5 AS decimal(2,1)), CAST(0 AS int));

SELECT round(CAST(3.5 AS decimal(2,1)), CAST(0 AS int));

SELECT round(-CAST(2.5 AS decimal(2,1)), CAST(0 AS int));

SELECT round(CAST(2.5 AS decimal(2,1)));

SELECT round(CAST(2.345 AS decimal(10,3)), CAST(2 AS int));

SELECT round(CAST(2.355 AS decimal(10,3)), CAST(2 AS int));

SELECT round(CAST(2.5 AS decimal(2,1)), CAST(5 AS int));

SELECT round(CAST(123.456 AS decimal(10,3)), CAST(1 AS int));

SELECT round(CAST(125.0 AS decimal(10,1)), -CAST(1 AS int));

SELECT round(CAST(2.5 AS decimal(10,1)), -CAST(400 AS int));

SELECT round(CAST(2.5 AS DECIMAL(38, 1)), CAST(0 AS int));

SELECT round(CAST(-2.5 AS DECIMAL(38, 1)), CAST(0 AS int));

SELECT round(CAST(2.345 AS DECIMAL(38, 3)), CAST(2 AS int));

SELECT round(CAST(3.5 AS DECIMAL(38, 1)));

SELECT round(CAST(NULL AS int));

SELECT round(CAST(NULL AS double));

SELECT round(CAST(NULL AS decimal(10,2)));

SELECT round(CAST(42 AS int), CAST(NULL AS int));

SELECT round(CAST(2.5 AS double), CAST(NULL AS int));

CREATE TEMPORARY VIEW test_round AS SELECT CAST(id AS int) AS id, CAST(int_val AS int) AS int_val, CAST(float_val AS double) AS float_val, CAST(dec_val AS decimal(10,3)) AS dec_val FROM (VALUES
  (1, 25, 2.5, 2.345),
  (2, 35, 3.5, 3.555),
  (3, -25, -2.5, -2.345),
  (4, 123, 1.4, 1.005),
  (5, NULL, NULL, NULL)) AS __slt_values(id, int_val, float_val, dec_val);

SELECT id, round(int_val, -CAST(1 AS int)), round(float_val), round(dec_val, CAST(2 AS int)) FROM test_round;

DROP VIEW test_round;

SELECT round(CAST(3.14159 AS double), CAST(2 AS int)) + 1.0;

SELECT round(CAST(127 AS TINYINT), -CAST(1 AS int));

SELECT round(CAST(32767 AS SMALLINT), -CAST(1 AS int));

SELECT round(CAST(2147483647 AS int), -CAST(1 AS int));

SELECT round(CAST(9223372036854775807 AS bigint), -CAST(1 AS int));

SET spark.sql.ansi.enabled=true;

SELECT round(CAST(25 AS int), -CAST(1 AS int));

SELECT round(-CAST(25 AS int), -CAST(1 AS int));

SELECT round(CAST(150 AS int), -CAST(2 AS int));

SELECT round(CAST(42 AS int), CAST(2 AS int));

SELECT round(CAST(2.5 AS double));

SELECT round(CAST(2.5 AS decimal(2,1)), CAST(0 AS int));

SELECT round(CAST(9223372036854775807 AS bigint), -CAST(1 AS int));

SELECT round(CAST(2147483647 AS int), -CAST(1 AS int));

SELECT round(CAST(32767 AS SMALLINT), -CAST(1 AS int));

SELECT round(CAST(127 AS TINYINT), -CAST(1 AS int));

SET spark.sql.ansi.enabled=false;

SELECT round(CAST('hello' AS STRING));

SELECT round(true);

SELECT round(CAST('2023-01-01T00:00:00' AS timestamp));
