--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT 1 / 2;

SELECT 10 / 4, 3 / 2;

SELECT 5 / CAST(2 AS DOUBLE);

SELECT a / b FROM (VALUES (1, 2), (3, 4)) t(a, b);

SELECT CAST(1 AS FLOAT) / CAST(2 AS FLOAT) AS r, arrow_typeof(CAST(1 AS FLOAT) / CAST(2 AS FLOAT)) AS t;

SELECT a / b, arrow_typeof(a / b) FROM (VALUES (CAST(1 AS INT), CAST(2 AS BIGINT))) t(a, b);

SELECT 1 / 0, 1 / 0.0;

SELECT 1 / CAST(-0.0 AS DOUBLE);

SELECT arrow_typeof(CAST(NULL AS DOUBLE) / 0), CAST(NULL AS DOUBLE) / 0;

SET spark.sql.ansi.enabled=true;

SELECT 1 / 0;

SELECT arrow_typeof(CAST(NULL AS DOUBLE) / 0), CAST(NULL AS DOUBLE) / 0;

SET spark.sql.ansi.enabled=false;

SELECT arrow_typeof(CAST(1 AS DECIMAL(10,2)) / 2) AS t;

SELECT CAST(1 AS DECIMAL(10,2)) / 2;

SELECT arrow_typeof(CAST(1 AS DECIMAL(10,2)) / CAST(2 AS DOUBLE)) AS t,
       CAST(1 AS DECIMAL(10,2)) / CAST(2 AS DOUBLE) AS r;

SELECT arrow_typeof(CAST(1 AS DECIMAL(10,2)) / CAST(0 AS DOUBLE)) AS t,
       CAST(1 AS DECIMAL(10,2)) / CAST(0 AS DOUBLE) AS r;

SELECT INTERVAL '2' DAY / 2;
