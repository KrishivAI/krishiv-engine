--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT pmod(CAST(10 AS int), CAST(3 AS int)) as pmod_1;

SELECT pmod(CAST(7 AS int), CAST(2 AS int)) as pmod_2;

SELECT pmod(CAST(15 AS int), CAST(4 AS int)) as pmod_3;

SELECT pmod(-CAST(10 AS int), CAST(3 AS int)) as pmod_negative_1;

SELECT pmod(-CAST(7 AS int), CAST(3 AS int)) as pmod_negative_2;

SELECT pmod(-CAST(15 AS int), CAST(4 AS int)) as pmod_negative_3;

SELECT pmod(-CAST(5 AS int), CAST(5 AS int)) as pmod_negative_4;

SELECT pmod(CAST(0 AS int), CAST(5 AS int)) as pmod_zero_1;

SELECT pmod(CAST(10 AS int), CAST(0 AS int)) as pmod_zero_2;

SELECT pmod(-CAST(7 AS int), CAST(0 AS int)) as pmod_zero_3;

SELECT pmod(CAST(10.5 AS DOUBLE), -CAST(0.0 AS DOUBLE)) as pmod_div_zero_neg_float;

SET spark.sql.ansi.enabled=true;

SELECT pmod(CAST(10 AS int), CAST(0 AS int));

SELECT pmod(-CAST(7 AS int), CAST(0 AS int));

SELECT pmod(CAST(10.5 AS DOUBLE), CAST(0.0 AS DOUBLE));

SELECT pmod(CAST(10.5 AS DOUBLE), -CAST(0.0 AS DOUBLE));

SELECT pmod(-CAST(0.1 AS decimal(3,1)), CAST(9999.9 AS decimal(5,1)));

SELECT pmod(CAST(NULL AS int), CAST(0 AS int)) as pmod_null_dividend_ansi;

SELECT pmod(CAST(NULL AS DOUBLE), CAST(0.0 AS DOUBLE)) as pmod_null_dividend_ansi_float;

SET spark.sql.ansi.enabled=false;

SELECT pmod(CAST(NULL AS int), CAST(3 AS int)) as pmod_null_1;

SELECT pmod(CAST(10 AS int), CAST(NULL AS int)) as pmod_null_2;

SELECT pmod(CAST(NULL AS int), CAST(NULL AS int)) as pmod_null_3;

SELECT arrow_typeof(pmod(NULL, NULL));

SELECT arrow_typeof(pmod(CAST(2.5 AS decimal(3,1)), NULL));

SELECT pmod(NULL, CAST(3 AS int));

SELECT pmod(CAST(100 AS int), CAST(30 AS int)) as pmod_large_1;

SELECT pmod(-CAST(100 AS int), CAST(30 AS int)) as pmod_large_2;

SELECT pmod(CAST(200 AS int), CAST(60 AS int)) as pmod_large_3;

SELECT pmod(-CAST(200 AS int), CAST(60 AS int)) as pmod_large_4;

SELECT pmod(-CAST(1 AS int), CAST(5 AS int)) as pmod_edge_1;

SELECT pmod(CAST(1 AS int), CAST(5 AS int)) as pmod_edge_2;

SELECT pmod(-CAST(5 AS int), CAST(5 AS int)) as pmod_edge_3;

SELECT pmod(CAST(5 AS int), CAST(5 AS int)) as pmod_edge_4;

SELECT pmod(-CAST(6 AS int), CAST(5 AS int)) as pmod_edge_5;

SELECT pmod(CAST(6 AS int), CAST(5 AS int)) as pmod_edge_6;

SELECT pmod(CAST(10 AS int), -CAST(3 AS int)) as pmod_neg_div_1;

SELECT pmod(-CAST(7 AS int), -CAST(3 AS int)) as pmod_neg_div_2;

SELECT pmod(CAST(15 AS int), -CAST(4 AS int)) as pmod_neg_div_3;

SELECT pmod(CAST(10.5 AS DOUBLE), CAST(3.0 AS DOUBLE)) as pmod_float_1;

SELECT pmod(-CAST(7.2 AS DOUBLE), CAST(3.0 AS DOUBLE)) as pmod_float_2;

SELECT pmod(CAST(15.8 AS DOUBLE), CAST(4.2 AS DOUBLE)) as pmod_float_3;

SELECT pmod(-CAST(15.8 AS DOUBLE), CAST(4.2 AS DOUBLE)) as pmod_float_4;

SELECT pmod(CAST(5.0 AS DOUBLE), CAST(2.5 AS DOUBLE)) as pmod_float_5;

SELECT pmod(CAST(10.5 AS FLOAT), CAST(3.0 AS FLOAT)) as pmod_float32_1;

SELECT CAST(pmod(CAST(-7.2 AS FLOAT), CAST(3.0 AS FLOAT)) AS DECIMAL(3,1)) as pmod_float32_2;

SELECT CAST(pmod(CAST(15.8 AS FLOAT), CAST(4.2 AS FLOAT)) AS DECIMAL(3,1)) as pmod_float32_3;

SELECT CAST(pmod(-CAST(15.8 AS FLOAT), CAST(4.2 AS FLOAT)) AS DECIMAL(3,1)) as pmod_float32_4;

SELECT pmod(CAST('NaN' AS DOUBLE), CAST(2.0 AS DOUBLE)) as pmod_nan_1;

SELECT pmod(CAST(5.0 AS DOUBLE), CAST('NaN' AS DOUBLE)) as pmod_nan_2;

SELECT pmod(CAST('Infinity' AS DOUBLE), CAST(2.0 AS DOUBLE)) as pmod_inf_1;

SELECT pmod(CAST(5.0 AS DOUBLE), CAST('Infinity' AS DOUBLE)) as pmod_inf_2;

SELECT pmod(-CAST(5.0 AS DOUBLE), CAST('Infinity' AS DOUBLE)) as pmod_inf_3;

SELECT pmod(CAST('NaN' AS DOUBLE), CAST('Infinity' AS DOUBLE)) as pmod_nan_inf_1;

SELECT pmod(CAST('Infinity' AS DOUBLE), CAST('NaN' AS DOUBLE)) as pmod_inf_nan_1;

SELECT pmod(CAST(2.5 AS decimal(3,1)), CAST(1.2 AS decimal(2,1))) as pmod_decimal_1;

SELECT pmod(-CAST(2.5 AS decimal(3,1)), CAST(1.2 AS decimal(2,1))) as pmod_decimal_2;

SELECT pmod(CAST(10.0 AS decimal(3,1)), CAST(3.0 AS decimal(2,1))) as pmod_decimal_3;

SELECT pmod(-CAST(10.0 AS decimal(3,1)), CAST(3.0 AS decimal(2,1))) as pmod_decimal_4;

SELECT arrow_typeof(pmod(CAST(2.5 AS decimal(3,1)), CAST(1.2 AS decimal(2,1))));

SELECT arrow_typeof(pmod(CAST(10.0 AS decimal(5,2)), CAST(3.0 AS decimal(4,1))));

SELECT arrow_typeof(pmod(CAST(1.234 AS decimal(6,3)), CAST(2.1 AS decimal(4,1))));

SELECT arrow_typeof(pmod(CAST(99.9 AS decimal(3,1)), CAST(2.5 AS decimal(2,1))));

SELECT pmod(CAST(99.9 AS decimal(3,1)), CAST(2.5 AS decimal(2,1)));

SELECT arrow_typeof(pmod(-CAST(0.1 AS decimal(3,1)), CAST(9999.9 AS decimal(5,1))));

SELECT pmod(-CAST(0.1 AS decimal(3,1)), CAST(9999.9 AS decimal(5,1)));

SELECT pmod(CAST(10 AS BIGINT), CAST(3 AS BIGINT)) as pmod_int8_1;

SELECT pmod(-CAST(10 AS BIGINT), CAST(3 AS BIGINT)) as pmod_int8_2;

SELECT pmod(CAST(10 AS SMALLINT), CAST(3 AS SMALLINT)) as pmod_int16_1;

SELECT pmod(CAST(-10 AS SMALLINT), CAST(3 AS SMALLINT)) as pmod_int16_2;

SELECT pmod(CAST(10 AS BIGINT), CAST(3 AS BIGINT)) as pmod_int64_1;

SELECT pmod(CAST(-10 AS BIGINT), CAST(3 AS BIGINT)) as pmod_int64_2;

SELECT pmod(CAST(-1 AS INT), CAST(-2147483648 AS INT));

SELECT pmod(CAST(-2 AS INT), CAST(-2147483648 AS INT));

SELECT pmod(CAST(2147483647 AS INT), CAST(-2147483648 AS INT));

SELECT pmod(CAST(-2147483648 AS INT), CAST(-1 AS INT));

SELECT pmod(CAST(-2147483648 AS INT), CAST(3 AS INT));

SELECT pmod(CAST(-1 AS BIGINT), CAST(-9223372036854775808 AS BIGINT));

SELECT pmod(CAST(-9223372036854775808 AS BIGINT), CAST(-1 AS BIGINT));

SELECT pmod(CAST(2 AS BIGINT), CAST(9223372036854775807 AS BIGINT));

SELECT pmod(CAST(-1 AS TINYINT), CAST(-128 AS TINYINT));

SELECT pmod(CAST(-128 AS TINYINT), CAST(-1 AS TINYINT));

SELECT pmod(CAST(-1 AS SMALLINT), CAST(-32768 AS SMALLINT));

SELECT pmod(CAST(-32768 AS SMALLINT), CAST(-1 AS SMALLINT));

SELECT pmod(CAST(128 AS SMALLINT), CAST(-32768 AS SMALLINT));

SELECT a, pmod(a, CAST(-2147483648 AS INT)) FROM (VALUES
  (CAST(-1 AS INT)),
  (CAST(-2 AS INT)),
  (CAST(2147483647 AS INT)),
  (CAST(NULL AS INT))
) AS t(a);

SET spark.sql.ansi.enabled=true;

SELECT pmod(CAST(-1 AS INT), CAST(-2147483648 AS INT));

SELECT pmod(CAST(-1 AS BIGINT), CAST(-9223372036854775808 AS BIGINT));

SELECT pmod(CAST(-1 AS TINYINT), CAST(-128 AS TINYINT));

SELECT pmod(CAST(-1 AS SMALLINT), CAST(-32768 AS SMALLINT));

SELECT a, pmod(a, CAST(-2147483648 AS INT)) FROM (VALUES
  (CAST(-1 AS INT)),
  (CAST(-2 AS INT)),
  (CAST(2147483647 AS INT)),
  (CAST(NULL AS INT))
) AS t(a);

SET spark.sql.ansi.enabled=false;

SELECT pmod(10, 3) as pmod_scalar_1;

SELECT pmod(-10, 3) as pmod_scalar_2;

SELECT pmod(10.5, 3.0) as pmod_scalar_3;

SELECT pmod(-7.2, 3.0) as pmod_scalar_4;

SELECT pmod(col1, CAST(NULL AS int)), pmod(CAST(NULL AS int), col1)
FROM VALUES (CAST(7 AS int)), (CAST(NULL AS int));

SELECT pmod(CAST(7 AS int), CAST(NULL AS int));
