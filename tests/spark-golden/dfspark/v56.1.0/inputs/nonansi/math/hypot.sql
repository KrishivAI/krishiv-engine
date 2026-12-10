--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT hypot(3, 4);

SELECT hypot(5, 12);

SELECT hypot(CAST(3.0 AS double), CAST(4.0 AS double));

SELECT hypot(CAST(NULL AS double), CAST(4.0 AS double));

SELECT hypot(CAST(3.0 AS double), CAST(NULL AS double));

SELECT hypot(a, b) FROM (VALUES (CAST(3.0 AS double), CAST(4.0 AS double)), (CAST(6.0 AS double), CAST(8.0 AS double)), (CAST(NULL AS double), CAST(1.0 AS double))) AS t(a, b);

SELECT hypot(CAST(3e200 AS double), CAST(4e200 AS double)) < CAST('Infinity' AS double);

SELECT hypot(CAST('Infinity' AS double), CAST(4.0 AS double));

SELECT hypot(CAST(4.0 AS double), CAST('-Infinity' AS double));

SELECT hypot(CAST('Infinity' AS double), CAST('NaN' AS double));

SELECT hypot(CAST('NaN' AS double), CAST(4.0 AS double));

SELECT hypot(CAST(0.0 AS double), CAST(0.0 AS double)), hypot(-CAST(0.0 AS double), CAST(0.0 AS double)), hypot(CAST(3.0 AS double), -CAST(0.0 AS double));

SELECT hypot(CAST(NULL AS double), CAST('Infinity' AS double));

SELECT hypot(-CAST(3.0 AS double), -CAST(4.0 AS double)), hypot(-CAST(3.0 AS double), CAST(4.0 AS double));

SELECT hypot(CAST(3e-200 AS double), CAST(4e-200 AS double)) > 0;

SELECT hypot(a, b) FROM (VALUES
  (CAST(3.0 AS double), CAST(4.0 AS double)),
  (CAST('Infinity' AS double), CAST(1.0 AS double)),
  (CAST('NaN' AS double), CAST(1.0 AS double)),
  (CAST(NULL AS double), CAST(1.0 AS double))) AS t(a, b);

SELECT hypot(CAST('NaN' AS double), CAST('NaN' AS double));

SELECT hypot(CAST('Infinity' AS double), CAST('-Infinity' AS double));
