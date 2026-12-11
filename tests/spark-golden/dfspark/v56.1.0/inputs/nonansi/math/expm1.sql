--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT expm1(CAST(0 AS INT));

SELECT expm1(CAST(1 AS INT));

SELECT expm1(a) FROM (VALUES (CAST(0 AS INT)), (CAST(1 AS INT))) AS t(a);

SELECT expm1(CAST(0.0 AS double));

SELECT expm1(a) FROM (VALUES (-CAST(2.5 AS DOUBLE)), (CAST(0.9 AS DOUBLE)), (CAST(1.7 AS DOUBLE))) AS t(a);

SELECT expm1(a) FROM (VALUES (-CAST(0.5 AS DOUBLE)), (CAST(1e-10 AS DOUBLE)), (CAST(710.0 AS DOUBLE)), (-CAST(800.0 AS DOUBLE))) AS t(a);

SELECT expm1(a) FROM (VALUES (CAST('NaN' AS DOUBLE)), (CAST('Infinity' AS DOUBLE)), (CAST('-Infinity' AS DOUBLE))) AS t(a);

SELECT expm1(-(CAST(0.0 AS DOUBLE)));

SELECT expm1(CAST(5e-324 AS DOUBLE));

SELECT expm1(CAST(NULL AS DOUBLE));
