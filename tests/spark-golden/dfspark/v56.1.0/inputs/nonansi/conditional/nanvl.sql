--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT nanvl(CAST('NaN' AS DOUBLE), 123);

SELECT nanvl(CAST(5.0 AS double), CAST(NULL AS DOUBLE));

SELECT nanvl(CAST(NULL AS DOUBLE), CAST(5.0 AS double));

SELECT nanvl(CAST('NaN' AS DOUBLE), CAST(NULL AS DOUBLE));

SELECT nanvl(CAST('NaN' AS DOUBLE), CAST('NaN' AS DOUBLE));

SELECT nanvl(CAST('Infinity' AS DOUBLE), CAST(0.0 AS double));

SELECT nanvl(CAST('-Infinity' AS DOUBLE), CAST(0.0 AS double));

SELECT CAST(nanvl(CAST('-0.0' AS double), CAST(1.0 AS double)) AS STRING) LIKE '-%';

SELECT nanvl(CAST('NaN' AS FLOAT), CAST('NaN' AS FLOAT));

SELECT nanvl(CAST('NaN' AS FLOAT), CAST(1.0 AS double));

SELECT nanvl(CAST(1.0 AS double), CAST('NaN' AS FLOAT));

SELECT nanvl(1, 2);

SELECT nanvl(CAST(1 AS DECIMAL(10,2)), 2);

SELECT nanvl(CAST(123.456 AS DECIMAL(20,5)), CAST(999 AS double));

SELECT nanvl(CAST('NaN' AS DOUBLE), CAST(42.5 AS DECIMAL(10,2)));

SELECT nanvl(CAST(7 AS DECIMAL(3,0)), CAST(1 AS double));

SELECT arrow_typeof(nanvl(CAST(1 AS DECIMAL(5,2)), CAST(2 AS DECIMAL(5,2))));

SELECT arrow_typeof(nanvl(NULL, CAST(1 AS FLOAT)));

SELECT arrow_typeof(nanvl(CAST(1 AS FLOAT), NULL));

SELECT nanvl(c2, CAST(1.0 AS double)) FROM (VALUES (CAST(0.0 AS double)), (CAST(1.0 AS double)), (CAST(1.0 AS double)), (CAST(0.0 AS double))) t(c2) ORDER BY 1;

SET spark.sql.ansi.enabled=true;

SELECT nanvl(c2, 1 / 0) FROM (VALUES (0), (1), (1), (0)) t(c2) ORDER BY 1;

SELECT nanvl(c2, CAST(99.0 AS double)) FROM (VALUES (CAST('NaN' AS DOUBLE)), (CAST(1.0 AS double)), (CAST('NaN' AS DOUBLE)), (CAST(0.0 AS double))) t(c2);

SELECT nanvl(c2, CAST(99.0 AS float)) FROM (VALUES (CAST('NaN' AS FLOAT)), (CAST(1.0 AS float)), (CAST('NaN' AS FLOAT)), (CAST(0.0 AS float))) t(c2);

SELECT nanvl(c2, 1 / 0) FROM (VALUES (CAST('NaN' AS DOUBLE)), (CAST(1.0 AS double))) t(c2);

SELECT nanvl(1 - 0, 1 / 0) FROM (VALUES (0), (1), (1), (0)) t(c2);

SET spark.sql.ansi.enabled=false;

SELECT nanvl(true, 1);

SELECT nanvl('123.5', CAST(1.0 AS double));

SELECT nanvl('abc', CAST(1.0 AS double));

SET spark.sql.ansi.enabled=true;

SELECT nanvl('abc', CAST(1.0 AS double));

SELECT d, nanvl(d, s) FROM (VALUES (CAST(1.0 AS double), 'abc'), (CAST('NaN' AS DOUBLE), '2')) t(d, s);

SELECT arrow_typeof(nanvl(random(), s)) FROM (VALUES ('1')) t(s);

SET spark.sql.ansi.enabled=false;
