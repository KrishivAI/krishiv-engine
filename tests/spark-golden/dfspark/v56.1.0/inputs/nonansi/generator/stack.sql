--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT stack(1, 1, 2, 3);

SELECT stack(2, 1, 2, 3);

SELECT stack(4, 1, 2, 3);

SELECT arrow_typeof(stack(2, a, b, c)), arrow_field(stack(2, a, b, c))['nullable'] FROM (VALUES (1, 2, 3)) AS t(a, b, c);

SELECT stack(2, CAST(1.5 AS DECIMAL(10, 2)), CAST('2024-01-01' AS DATE), true, [1, 2], named_struct('a', 1), NULL, NULL, false, [3], named_struct('a', 2));

SELECT stack(3, 1, 1.1, NULL, 2, NULL, 'b', NULL, 3.3, 'c'), arrow_typeof(stack(3, 1, 1.1, NULL, 2, NULL, 'b', NULL, 3.3, 'c'));

SELECT stack(2, NULL, NULL), arrow_typeof(stack(2, NULL, NULL));

SELECT stack(2, NULL, a), stack(2, a, b) FROM (VALUES (1, NULL), (NULL, NULL)) AS t(a, b);

SELECT stack(2, b, NOT b) FROM (VALUES (true), (NULL)) AS t(b);

SELECT stack(2, [1, NULL], NULL), stack(2, named_struct('a', CAST(NULL AS INT)), NULL);

SELECT stack(2, a, b, c), stack(1, a, 'x') FROM (VALUES (1, 2, 3), (4, 5, 6)) AS t(a, b, c);

SELECT stack(3, i, 'a', s, -1, NULL, 'b', i) FROM (VALUES (1, 's1'), (NULL, 's2'), (3, NULL)) AS t(i, s);

SELECT stack(2, 'a', v), stack(2, d, 'a'), arrow_typeof(stack(2, d, 'a')) FROM (VALUES (CAST('b' AS STRING), CAST('b' AS STRING))) AS t(v, d);

SELECT stack(2, array(1), [2]), stack(2, named_struct('a', array(1)), named_struct('a', [2])), stack(2, map_from_arrays(array('a'), array(1)), CAST(map_from_arrays(array('b'), array(2)) AS MAP<STRING, BIGINT>));

SELECT stack(2, CAST([1] AS ARRAY<BIGINT>), [2, NULL]);

SELECT stack(2, a, 0), arrow_typeof(stack(2, a, 0)) FROM (VALUES (CAST(1 AS INT))) AS t(a);

SELECT stack(2, a, 3000000000) FROM (VALUES (CAST(1 AS INT))) AS t(a);

SELECT stack(2, a, 0) FROM (VALUES (CAST(1 AS SMALLINT))) AS t(a);

SELECT stack(2, 0, a), arrow_typeof(stack(2, 0, a)) FROM (VALUES (CAST(1 AS INT))) AS t(a);

SELECT stack(2, 'x', 1, 'y', a), arrow_typeof(stack(2, 'x', 1, 'y', a)) FROM (VALUES (CAST(2 AS INT))) AS t(a);

SELECT stack(2, 3000000000, a) FROM (VALUES (CAST(1 AS INT))) AS t(a);

SELECT c1, unnest(unnest(stack(2, 'Key', c1, 'Value', c2))) FROM (VALUES (0, NULL), (NULL, 2)) AS t(c1, c2);

SELECT sum(CASE WHEN s['col0'] = 'k1' THEN s['col1'] ELSE -s['col1'] END) FROM (SELECT unnest(stack(2, 'k1', value, 'k2', -value)) AS s FROM generate_series(1, 1000));

SELECT stack();

SELECT stack(1);

SELECT stack(NULL, 1, 2);

SELECT stack(1.1, 1, 2, 3);

SELECT stack(-1, 1, 2, 3);

SELECT stack(2147483648, 1);

SELECT stack(n, a, b, c) FROM (VALUES (2, 1, 2, 3)) AS t(n, a, b, c);

SELECT stack(3 - 1, 1, '2', NULL, NULL);

SELECT stack(2, 1, '2.2');

SELECT stack(3, 1, 'a', 2, 5, 'x', 'b');
