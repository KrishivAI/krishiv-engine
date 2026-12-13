--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT atan2(0, 0);

SELECT atan2(0, 1);

SELECT atan2(1, 1);

SELECT atan2(1, -1);

SELECT atan2(-1, -1);

SELECT atan2(-1, 1);

SELECT atan2(1, 0);

SELECT atan2(0, -1);

SELECT atan2(CAST(NULL AS double), CAST(1.0 AS double));

SELECT atan2(CAST(1.0 AS double), CAST(NULL AS double));

SELECT atan2(CAST('NaN' AS double), CAST(1.0 AS double));

SELECT atan2(CAST(1.0 AS double), CAST('NaN' AS double));

SELECT atan2(CAST('NaN' AS double), CAST('NaN' AS double));

SELECT atan2(CAST('NaN' AS double), CAST('Infinity' AS double));

SELECT atan2(CAST(NULL AS double), CAST('Infinity' AS double));

SELECT atan2(CAST('Infinity' AS double), CAST('Infinity' AS double));

SELECT atan2(CAST('-Infinity' AS double), CAST('Infinity' AS double));

SELECT atan2(CAST('Infinity' AS double), CAST('-Infinity' AS double));

SELECT atan2(CAST('-Infinity' AS double), CAST('-Infinity' AS double));

SELECT atan2(CAST('Infinity' AS double), CAST(1.0 AS double));

SELECT atan2(CAST('-Infinity' AS double), CAST(1.0 AS double));

SELECT atan2(CAST(1.0 AS double), CAST('Infinity' AS double));

SELECT atan2(CAST(1.0 AS double), CAST('-Infinity' AS double));

SELECT atan2(-CAST(1.0 AS double), CAST('-Infinity' AS double));

SELECT atan2(-CAST(0.0 AS double), -CAST(1.0 AS double));

SELECT atan2(-CAST(0.0 AS double), CAST(1.0 AS double));

SELECT atan2(CAST(0.0 AS double), -CAST(0.0 AS double));

SELECT atan2(-CAST(0.0 AS double), -CAST(0.0 AS double));

SELECT atan2(a, b) FROM (VALUES (CAST(0.0 AS double), CAST(1.0 AS double)), (CAST(1.0 AS double), CAST(1.0 AS double)), (CAST(NULL AS double), CAST(1.0 AS double)), (-CAST(0.0 AS double), -CAST(1.0 AS double))) AS t(a, b);

SELECT atan2(col1, CAST(NULL AS double)), atan2(CAST(NULL AS double), col1)
FROM VALUES (CAST(1.0 AS double)), (CAST(NULL AS double));
