--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT sha('Spark');

SELECT sha(NULL);

SELECT sha('');

SELECT sha(CAST('Spark' AS STRING));

SELECT sha(CAST('Spark' AS STRING));

SELECT sha(CAST('Spark' AS BINARY));

SELECT sha(CAST('Spark' AS BINARY));

SELECT sha(CAST('Spark' AS BINARY));
