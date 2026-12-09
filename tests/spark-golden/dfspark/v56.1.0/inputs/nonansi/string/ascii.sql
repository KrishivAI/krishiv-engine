--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT ascii('234');

SELECT ascii('');

SELECT ascii('222');

SELECT ascii('😀');

SELECT ascii(CAST(2 AS INT));

SELECT ascii(a) FROM (VALUES ('Spark'), ('PySpark'), ('Pandas API')) AS t(a);
