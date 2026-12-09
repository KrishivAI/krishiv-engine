--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT csc(CAST(1 AS INT));

SELECT csc(a) FROM (VALUES (CAST(0 AS INT)), (CAST(1 AS INT)), (-CAST(1 AS INT)), (null)) AS t(a);

SELECT csc(a) FROM (VALUES (pi()), (-pi()), (pi()/2) , (CAST('NAN' AS FLOAT))) AS t(a);
