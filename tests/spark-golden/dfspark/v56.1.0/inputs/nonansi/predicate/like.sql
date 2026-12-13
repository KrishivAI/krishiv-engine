--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT like(CAST('Spark' AS string), CAST('_park' AS string));

SELECT ilike('Spark',  CAST('_park' AS STRING));

SELECT ilike(CAST('Spark' AS STRING),  CAST('_park' AS STRING));

SELECT like(CAST('Spark' AS string), CAST('_Park' AS string));

SELECT like(CAST('SPARK' AS string), CAST('_park' AS string));

SELECT like(CAST('Spark' AS string), CAST('Sp%' AS string));

SELECT like(CAST('Spark' AS string), CAST('SP%' AS string));

SELECT like(CAST('Spark' AS string), CAST('%ark' AS string));

SELECT like(CAST('Spark' AS string), CAST('%ARK' AS string));

SELECT like(CAST('Spark' AS string), CAST('xyz' AS string));

SELECT like(CAST(NULL AS string), CAST('_park' AS string));

SELECT like(CAST('Spark' AS string), CAST(NULL AS string));

SELECT like(col1, CAST(NULL AS string))
FROM VALUES (CAST('Spark SQL' AS string)), (CAST(NULL AS string));
