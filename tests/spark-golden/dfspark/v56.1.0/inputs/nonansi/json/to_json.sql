--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT to_json(named_struct('a', CAST(1 AS INT), 'b', CAST('x' AS STRING)));

SELECT to_json(named_struct('a', CAST(1 AS INT), 'b', CAST(NULL AS STRING)));

SELECT to_json(named_struct('a', CAST(NULL AS INT)));

SELECT to_json(CASE WHEN false THEN named_struct('a', CAST(1 AS INT)) END);

SELECT to_json(named_struct('b', true, 'i', CAST(42 AS BIGINT), 's', CAST('text' AS STRING)));

SELECT to_json(named_struct('id', id, 'name', name))
FROM (VALUES (CAST(1 AS INT), CAST('a' AS STRING)), (CAST(2 AS INT), CAST(NULL AS STRING)), (CAST(NULL AS INT), CAST('c' AS STRING))) AS t(id, name);

SELECT to_json(named_struct('n', named_struct('a', CAST(1 AS INT), 'b', CAST(NULL AS INT))));

SELECT to_json(named_struct('l', [CAST(1 AS INT), CAST(NULL AS INT), CAST(3 AS INT)]));

SELECT to_json(named_struct('l', [named_struct('a', CAST(1 AS INT)), named_struct('a', CAST(NULL AS INT))]));

SELECT to_json(named_struct('m', map(['k'], [named_struct('a', CAST(1 AS INT))])));

SELECT to_json(named_struct('l', [map(['k'], [CAST(1 AS INT)])]));

SELECT to_json(named_struct('m', map(['k'], [CAST(NULL AS INT)])));

SELECT to_json(named_struct('m', map(['a', 'b'], [CAST(1 AS INT), CAST(NULL AS INT)])));

SELECT to_json(named_struct('m', map([CAST(1 AS INT)], ['v'])));

SELECT to_json(named_struct('m', map([true], ['v'])));

SELECT to_json(named_struct('m', map([DATE '2024-01-01'], [CAST(1 AS INT)])));

SELECT to_json(named_struct('m', map([TIMESTAMP '2024-01-01 01:02:03.123456'], [CAST(1 AS INT)])));

SELECT to_json(named_struct('m', map([CAST(1e10 AS DOUBLE)], [CAST(1 AS INT)])));

SELECT to_json(named_struct('m', map([CAST('NaN' AS DOUBLE)], [CAST(1 AS INT)])));

SELECT to_json(named_struct('m', map([CAST(0.0000001 AS DECIMAL(10, 8))], [CAST(1 AS INT)])));

SELECT to_json(named_struct('b', X'0001FF'));

SELECT to_json(named_struct('b', CAST('abc' AS BINARY)));

SELECT to_json(named_struct('b', CAST('abc' AS BINARY)));

SELECT to_json(named_struct('b', CAST('abc' AS BINARY)));

SELECT to_json(named_struct('l', [CAST('abc' AS BINARY), CAST(NULL AS BINARY)]));

SELECT to_json(named_struct('x', CAST(1.0 AS DOUBLE)));

SELECT to_json(named_struct('x', CAST(0.001 AS DOUBLE)));

SELECT to_json(named_struct('x', CAST(1e-5 AS DOUBLE)));

SELECT to_json(named_struct('x', CAST(123456789 AS DOUBLE)));

SELECT to_json(named_struct('x', CAST(1e10 AS DOUBLE)));

SELECT to_json(named_struct('x', -CAST(2.5 AS DOUBLE)));

SELECT to_json(named_struct('x', CAST(0.1 AS FLOAT)));

SELECT to_json(named_struct('x', CAST(1e10 AS FLOAT)));

SELECT to_json(named_struct('x', CAST('NaN' AS DOUBLE)));

SELECT to_json(named_struct('x', CAST('Infinity' AS DOUBLE)));

SELECT to_json(named_struct('x', CAST('-Infinity' AS DOUBLE)));

SELECT to_json(named_struct('x', CAST('NaN' AS FLOAT)));

SELECT to_json(named_struct('x', x))
FROM (VALUES (CAST(1e-5 AS DOUBLE)), (CAST(1.0 AS DOUBLE)), (CAST('NaN' AS DOUBLE)), (CAST(NULL AS DOUBLE))) AS t(x);

SELECT to_json(named_struct('d', CAST(1.5 AS DECIMAL(10, 2))));

SELECT to_json(named_struct('d', CAST(123 AS DECIMAL(10, 0))));

SELECT to_json(named_struct('d', -CAST(0.05 AS DECIMAL(10, 2))));

SELECT to_json(named_struct('d', CAST(0.000001 AS DECIMAL(10, 6))));

SELECT to_json(named_struct('d', CAST(0.0000001 AS DECIMAL(10, 8))));

SELECT to_json(named_struct('d', CAST(0 AS DECIMAL(38, 10))));

SELECT to_json(named_struct('t', CAST('2024-01-01T01:02:03.123456Z' AS TIMESTAMP)));

SELECT to_json(named_struct('t', TIMESTAMP '2024-01-01 01:02:03.123456'));

SELECT to_json(named_struct('t', TIMESTAMP '2024-01-01 01:02:03'));

SET spark.sql.session.timeZone=+02:00;

SELECT to_json(named_struct('t', TIMESTAMP '2024-01-01 01:02:03.123456'));

SET spark.sql.session.timeZone=UTC;

SET spark.sql.session.timeZone=America/Los_Angeles;

SELECT to_json(named_struct('t', CAST('1800-01-01T07:52:58Z' AS TIMESTAMP)));

SELECT to_json(named_struct('t', CAST('2024-01-01T01:02:03.123456Z' AS TIMESTAMP)));

SET spark.sql.session.timeZone=UTC;

SELECT to_json(named_struct('d', DATE '2024-01-01'));

SELECT to_json(named_struct('d', CAST('2024-01-01' AS DATE)));

SELECT to_json(named_struct('s', 'a' || chr(31) || 'b'));

SELECT to_json(named_struct('s', 'q"' || chr(10) || 'é'));

SELECT to_json(named_struct('m', map([chr(31)], [chr(1)])));

SELECT to_json(named_struct('s', CAST('a' AS STRING)));

SELECT to_json(CAST('abc' AS STRING));

SELECT to_json();

SELECT to_json(named_struct('a', CAST(1 AS INT)), named_struct('b', CAST(2 AS INT)));

SELECT to_json(named_struct('i', INTERVAL '1' DAY));

SELECT to_json(named_struct('s', named_struct('l', [INTERVAL '1' DAY])));

SELECT to_json(named_struct('m', map([[CAST(1 AS INT)]], [CAST(1 AS INT)])));
