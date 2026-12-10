--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT avg(a) FROM (VALUES (CAST(10 AS INT)), (CAST(20 AS INT)), (CAST(30 AS INT)), (CAST(40 AS INT)), (CAST(50 AS INT))) AS t(a);

SELECT avg(a) FROM (VALUES (CAST(40 AS INT)), (CAST(23 AS INT)), (CAST(17 AS INT)), (CAST(40 AS INT)), (NULL)) AS t(a);

SELECT avg(a) FROM (VALUES (CAST(0 AS INT)), (CAST(0 AS INT))) AS t(a);

SELECT a % 2 AS g, avg(a)
FROM (VALUES (40), (23), (17), (40), (30)) AS t(a)
GROUP BY g
ORDER BY g;

SELECT a % 2 AS g, avg(a)
FROM (VALUES (CAST(10 AS INT)), (CAST(20 AS INT)), (CAST(30 AS INT)), (CAST(40 AS INT)), (CAST(50 AS INT))) AS t(a)
GROUP BY g
ORDER BY g;

SELECT a, avg(a)
FROM (VALUES (CAST(0 AS INT)), (CAST(0 AS INT))) AS t(a)
GROUP BY a
ORDER BY a;

SELECT a % 2 AS g, avg(a ORDER BY b)
FROM (VALUES (40, 1), (23, 2), (17, 3), (40, 4), (30, 5)) AS t(a, b)
GROUP BY g
ORDER BY g;

SELECT arrow_typeof(avg(a)), avg(a) FROM (VALUES (CAST(1.00 AS DECIMAL(10, 2))), (CAST(2.00 AS DECIMAL(10, 2)))) AS t(a);
