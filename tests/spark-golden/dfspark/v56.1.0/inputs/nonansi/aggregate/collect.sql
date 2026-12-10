--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT collect_list(a) FROM (VALUES (1), (2), (3)) AS t(a);

SELECT collect_list(a) FROM (VALUES (1), (2), (2), (3), (1)) AS t(a);

SELECT collect_list(a) FROM (VALUES (1), (NULL), (3)) AS t(a);

SELECT collect_list(a) FROM (VALUES (CAST(NULL AS INT)), (NULL), (NULL)) AS t(a);

SELECT g, collect_list(a)
FROM (VALUES (1, 10), (1, 20), (2, 30), (2, 30), (1, 10)) AS t(g, a)
GROUP BY g
ORDER BY g;

SELECT g, collect_list(a)
FROM (VALUES (1, 10), (1, NULL), (2, 20), (2, NULL)) AS t(g, a)
GROUP BY g
ORDER BY g;

SELECT array_sort(collect_set(a)) FROM (VALUES (1), (2), (3)) AS t(a);

SELECT array_sort(collect_set(a)) FROM (VALUES (1), (2), (2), (3), (1)) AS t(a);

SELECT array_sort(collect_set(a)) FROM (VALUES (1), (NULL), (3)) AS t(a);

SELECT array_sort(collect_set(a)) FROM (VALUES (CAST(NULL AS INT)), (NULL), (NULL)) AS t(a);

SELECT g, array_sort(collect_set(a))
FROM (VALUES (1, 10), (1, 20), (2, 30), (2, 30), (1, 10)) AS t(g, a)
GROUP BY g
ORDER BY g;

SELECT g, array_sort(collect_set(a))
FROM (VALUES (1, 10), (1, NULL), (1, NULL), (2, 20), (2, NULL)) AS t(g, a)
GROUP BY g
ORDER BY g;

SELECT g, array_sort(collect_set(a))
FROM (VALUES (CAST(1 AS INT), CAST(10 AS INT)), (CAST(1 AS INT), CAST(20 AS INT)), (CAST(2 AS INT), CAST(NULL AS INT)), (CAST(2 AS INT), CAST(NULL AS INT))) AS t(g, a)
GROUP BY g
ORDER BY g;

SELECT g, array_sort(collect_set(v))
FROM (VALUES (CAST('a' AS STRING), CAST('x' AS STRING)), (CAST('a' AS STRING), CAST('y' AS STRING)), (CAST('a' AS STRING), CAST('x' AS STRING)), (CAST('b' AS STRING), CAST('z' AS STRING)), (CAST('b' AS STRING), CAST('z' AS STRING))) AS t(g, v)
GROUP BY g
ORDER BY g;

SELECT g, array_sort(collect_set(a))
FROM (VALUES (CAST(1 AS INT), CAST(5 AS INT)), (CAST(1 AS INT), CAST(5 AS INT)), (CAST(1 AS INT), CAST(NULL AS INT)), (CAST(2 AS INT), CAST(10 AS INT)), (CAST(2 AS INT), CAST(20 AS INT)), (CAST(2 AS INT), CAST(10 AS INT)), (CAST(3 AS INT), CAST(NULL AS INT)), (CAST(3 AS INT), CAST(NULL AS INT))) AS t(g, a)
GROUP BY g
ORDER BY g;

SELECT collect_list(a ORDER BY a DESC) FROM (VALUES (3), (1), (2)) AS t(a);
