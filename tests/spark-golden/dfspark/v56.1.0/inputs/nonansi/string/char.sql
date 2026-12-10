--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT char(CAST(65 AS INT));

SELECT char(CAST(321 AS INT));

SELECT char(CAST(NULL AS INT));

SELECT char(a) FROM (VALUES (-CAST(1 AS INT)), (CAST(0 AS INT)), (CAST(65 AS INT)), (CAST(321 AS INT))) AS t(a);
