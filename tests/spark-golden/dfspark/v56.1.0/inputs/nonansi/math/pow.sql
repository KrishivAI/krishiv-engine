--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT pow(CAST(2 AS int), CAST(3 AS int));

SELECT pow(CAST(0 AS double), -CAST(1 AS double));

SELECT power(CAST(0 AS double), -CAST(1 AS double));

SELECT pow(0.0, -1.0);

SELECT pow(CAST(NULL AS DOUBLE), 1.0);

SELECT pow(1.0, CAST(NULL AS DOUBLE));

SELECT pow(CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE));

SELECT pow(CAST('NaN' AS DOUBLE), 1.0);

SELECT pow(1.0, CAST('NaN' AS DOUBLE));

SELECT pow(CAST('NaN' AS DOUBLE), 0.0);

SELECT pow(0.0, 1.0);

SELECT pow(CAST('-0.0' AS DOUBLE), 1.0);

SELECT pow(0.0, -1.0);

SELECT pow(CAST('-0.0' AS DOUBLE), -1.0);

SELECT pow(CAST('-0.0' AS DOUBLE), -2.0);

SELECT pow(CAST('-0.0' AS DOUBLE), -3.0);

SELECT pow(CAST('Infinity' AS DOUBLE), 1.0);

SELECT pow(CAST('Infinity' AS DOUBLE), -1.0);

SELECT pow(CAST('-Infinity' AS DOUBLE), 1.0);

SELECT pow(CAST('-Infinity' AS DOUBLE), 2.0);

SELECT pow(2.0, CAST('Infinity' AS DOUBLE));

SELECT pow(0.5, CAST('Infinity' AS DOUBLE));

SELECT pow(2.0, CAST('-Infinity' AS DOUBLE));

SELECT pow(0.5, CAST('-Infinity' AS DOUBLE));

SELECT pow(1.0, CAST('Infinity' AS DOUBLE));

SELECT pow(-1.0, CAST('Infinity' AS DOUBLE));

SELECT pow(1.0, CAST('-Infinity' AS DOUBLE));

SELECT pow(-1.0, CAST('-Infinity' AS DOUBLE));

CREATE TEMPORARY VIEW t1 AS SELECT CAST(a AS DOUBLE) AS a, CAST(b AS DOUBLE) AS b FROM (VALUES
(0.0, -1.0),
(2.0, 3.0),
(CAST(NULL AS DOUBLE), 1.0),
(CAST('-0.0' AS DOUBLE), -3.0),
(1.0, CAST('NaN' AS DOUBLE)),
(-1.0, CAST('Infinity' AS DOUBLE))) AS __slt_values(a, b);

SELECT pow(a, b) FROM t1;

SELECT pow(1.0, b), pow(a, CAST('Infinity' AS DOUBLE)) FROM t1;

DROP VIEW t1;

CREATE TEMPORARY VIEW t2 AS SELECT CAST(b AS DOUBLE) AS b FROM (VALUES
(-1.0),
(2.0)) AS __slt_values(b);

SELECT pow(0.0, b) FROM t2;

DROP VIEW t2;
