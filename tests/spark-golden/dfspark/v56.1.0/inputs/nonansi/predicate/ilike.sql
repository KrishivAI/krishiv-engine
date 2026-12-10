--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT ilike(CAST('Spark' AS string), CAST('_Park' AS string));

SELECT ilike('Spark',  CAST('_Park' AS STRING));

SELECT ilike(CAST('Spark' AS STRING),  CAST('_Park' AS STRING));

SELECT ilike(CAST('Spark' AS string), CAST('_park' AS string));

SELECT ilike(CAST('SPARK' AS string), CAST('_park' AS string));

SELECT ilike(CAST('Spark' AS string), CAST('SP%' AS string));

SELECT ilike(CAST('Spark' AS string), CAST('%ARK' AS string));

SELECT ilike(CAST('Spark' AS string), CAST('xyz' AS string));

SELECT ilike(CAST(NULL AS string), CAST('_park' AS string));

SELECT ilike(CAST('Spark' AS string), CAST(NULL AS string));
