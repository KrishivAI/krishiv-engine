--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT rint(12.3456);

SELECT rint(-12.3456);

SELECT rint(CAST(-12.3456 AS FLOAT));

SELECT rint(CAST(-12 AS TINYINT));

SELECT rint(CAST(-12 AS SMALLINT));

SELECT rint(CAST(-12 AS INT));

SELECT rint(CAST(-12 AS BIGINT));

SELECT rint(2.5);

SELECT rint(3.5);

SELECT rint(-2.5);

SELECT rint(-3.5);

SELECT rint(0.0);

SELECT rint(42);

SELECT rint(NULL);
