--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT MOD(CAST(2 AS int), CAST(1.8 AS decimal(2,1)));

SELECT MOD(CAST(10 AS int), CAST(3 AS int)) as mod_1;

SELECT MOD(CAST(7 AS int), CAST(2 AS int)) as mod_2;

SELECT MOD(CAST(15 AS int), CAST(4 AS int)) as mod_3;

SELECT MOD(CAST(100 AS int), CAST(30 AS int)) as mod_4;

SELECT MOD(CAST(50 AS int), CAST(25 AS int)) as mod_5;

SELECT MOD(CAST(200 AS int), CAST(60 AS int)) as mod_6;

SELECT MOD(CAST(10.5 AS DOUBLE), CAST(3.0 AS DOUBLE)) as mod_float_1;

SELECT MOD(CAST(7.2 AS DOUBLE), CAST(2.5 AS DOUBLE)) as mod_float_2;

SELECT MOD(CAST(15.8 AS DOUBLE), CAST(4.2 AS DOUBLE)) as mod_float_3;

SELECT MOD(CAST(10 AS int), CAST(3.0 AS DOUBLE)) as mod_mixed_1;

SELECT MOD(CAST(10.5 AS DOUBLE), CAST(3 AS int)) as mod_mixed_2;

SELECT MOD(CAST(NULL AS int), CAST(3 AS int)) as mod_null_1;

SELECT MOD(CAST(10 AS int), CAST(NULL AS int)) as mod_null_2;

SELECT MOD(CAST(NULL AS int), CAST(NULL AS int)) as mod_null_3;

SELECT MOD(NULL, 3);

SELECT MOD(10, NULL);

SELECT MOD(NULL, NULL);

SELECT MOD(CAST(5.0 AS DOUBLE), CAST('NaN' AS DOUBLE)) as mod_nan_1;

SELECT MOD(CAST('NaN' AS DOUBLE), CAST(2.0 AS DOUBLE)) as mod_nan_2;

SELECT MOD(CAST('NaN' AS DOUBLE), CAST('Infinity' AS DOUBLE)) as mod_nan_3;

SELECT MOD(CAST('Infinity' AS DOUBLE), CAST('NaN' AS DOUBLE)) as mod_nan_4;

SELECT MOD(CAST(5.0 AS DOUBLE), CAST('Infinity' AS DOUBLE)) as mod_inf_1;

SELECT MOD(CAST('Infinity' AS DOUBLE), CAST(2.0 AS DOUBLE)) as mod_inf_2;

SELECT MOD(CAST(2.5 AS decimal(3,1)), CAST(1.2 AS decimal(2,1))) as mod_decimal_1;

SELECT MOD(CAST(10.0 AS decimal(3,1)), CAST(3.0 AS decimal(2,1))) as mod_decimal_2;

SELECT MOD(CAST(10 AS int), CAST(0 AS int)) as mod_div_zero_1;

SELECT MOD(-CAST(7 AS int), CAST(0 AS int)) as mod_div_zero_2;

SELECT MOD(CAST(10.5 AS DOUBLE), CAST(0.0 AS DOUBLE)) as mod_div_zero_float;

SELECT MOD(CAST(10.5 AS DOUBLE), -CAST(0.0 AS DOUBLE)) as mod_div_zero_neg_float;

SELECT MOD(CAST(NULL AS int), CAST(0 AS int)) as mod_null_dividend_legacy;

SET spark.sql.ansi.enabled=true;

SELECT MOD(CAST(10 AS int), CAST(0 AS int));

SELECT MOD(-CAST(7 AS int), CAST(0 AS int));

SELECT MOD(CAST(10.5 AS DOUBLE), CAST(0.0 AS DOUBLE));

SELECT MOD(CAST(10.5 AS DOUBLE), -CAST(0.0 AS DOUBLE));

SELECT MOD(CAST(NULL AS int), CAST(0 AS int)) as mod_null_dividend_ansi;

SELECT MOD(CAST(NULL AS DOUBLE), CAST(0.0 AS DOUBLE)) as mod_null_dividend_ansi_float;

SET spark.sql.ansi.enabled=false;

SELECT MOD(CAST(0 AS int), CAST(5 AS int)) as mod_zero_1;

SELECT MOD(CAST(5 AS int), CAST(1 AS int)) as mod_zero_2;

SELECT MOD(-CAST(10 AS int), CAST(3 AS int)) as mod_negative_1;

SELECT MOD(CAST(10 AS int), -CAST(3 AS int)) as mod_negative_2;

SELECT MOD(-CAST(10 AS int), -CAST(3 AS int)) as mod_negative_3;

SELECT MOD(MOD(CAST(100 AS int), CAST(30 AS int)), CAST(5 AS int)) as mod_nested_1;

SELECT MOD(CAST(10 AS int), MOD(CAST(7 AS int), CAST(3 AS int))) as mod_nested_2;

SELECT MOD(CAST(10 AS BIGINT), CAST(3 AS BIGINT)) as mod_int8;

SELECT MOD(CAST(10 AS SMALLINT), CAST(3 AS SMALLINT)) as mod_int16;

SELECT MOD(CAST(10 AS INT), CAST(3 AS INT)) as mod_int32;

SELECT MOD(CAST(10 AS BIGINT), CAST(3 AS BIGINT)) as mod_int64;

SELECT MOD(CAST(10 AS FLOAT), CAST(3 AS FLOAT)) as mod_float4;

SELECT MOD(CAST(10 AS DOUBLE), CAST(3 AS DOUBLE)) as mod_float8;

SELECT MOD(CAST(10 AS int) + CAST(5 AS int), CAST(3 AS int)) as mod_expr_1;

SELECT MOD(CAST(10 AS int), CAST(2 AS int) + CAST(1 AS int)) as mod_expr_2;

SELECT MOD(CAST(10 AS int) * CAST(2 AS int), CAST(5 AS int)) as mod_expr_3;
