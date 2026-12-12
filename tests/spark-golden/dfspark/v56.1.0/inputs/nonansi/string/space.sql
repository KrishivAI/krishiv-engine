--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT concat(space(CAST(1 AS INT)), 'Spark');

SELECT concat(space(CAST(5 AS INT)), 'Spark');

SELECT space(CAST(0 AS INT));

SELECT space(-CAST(1 AS INT));

SELECT space(NULL);

SELECT space(2);
