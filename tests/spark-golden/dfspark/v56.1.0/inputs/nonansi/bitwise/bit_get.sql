--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT bit_get(11, 0);

SELECT bit_get(11, 2);

SELECT bit_get(11, 3);

SELECT bit_get(255, 7);

SELECT bit_get(255, 8);

SELECT bit_get(0, 0);

SELECT bit_get(11, -1);

SELECT bit_get(11, 64);

SELECT bit_get(NULL, 0);

SELECT bit_get(CAST(NULL AS int), 0);

SELECT bit_get(11, NULL);

SELECT bit_get(11, CAST(NULL AS int));

SELECT bit_get(CAST(11 AS tinyint), 0);

SELECT bit_get(CAST(11 AS bigint), 0);

SELECT bit_get(11, CAST(3 AS bigint));

SELECT bit_get(col1, CAST(NULL AS int))
FROM VALUES (11), (NULL);
