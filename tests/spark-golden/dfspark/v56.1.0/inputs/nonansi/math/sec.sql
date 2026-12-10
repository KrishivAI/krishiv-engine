--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT sec(CAST(0 AS int));

SELECT sec(a) FROM (VALUES (CAST(0 AS INT)), (CAST(1 AS INT)), (-CAST(1 AS INT)), (null)) AS t(a);

SELECT sec(a) FROM (VALUES (pi()), (3 * pi()/2), (pi()/2) , (CAST('NAN' AS FLOAT))) AS t(a);
