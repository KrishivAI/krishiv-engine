--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT sha2('Spark', CAST(0 AS INT));

SELECT sha2('Spark', CAST(256 AS INT));

SELECT sha2('Spark', CAST(224 AS INT));

SELECT sha2('Spark', CAST(384 AS INT));

SELECT sha2('Spark', CAST(512 AS INT));

SELECT sha2('Spark', CAST(128 AS INT));

SELECT sha2(expr, CAST(256 AS INT)) FROM VALUES ('foo'), ('bar') AS t(expr);

SELECT sha2(expr, CAST(128 AS INT)) FROM VALUES ('foo'), ('bar') AS t(expr);

SELECT sha2('foo', bit_length) FROM VALUES (CAST(0 AS INT)), (CAST(256 AS INT)), (CAST(224 AS INT)), (CAST(384 AS INT)), (CAST(512 AS INT)), (CAST(128 AS INT)) AS t(bit_length);

SELECT sha2(expr, bit_length) FROM VALUES ('foo',CAST(0 AS INT)), ('bar',CAST(224 AS INT)), ('baz',CAST(384 AS INT)), ('qux',CAST(512 AS INT)), ('qux',CAST(128 AS INT)) AS t(expr, bit_length);

SELECT sha2(CAST('foo' AS STRING), bit_length) FROM VALUES (CAST(224 AS INT)), (CAST(256 AS INT)) AS t(bit_length);

SELECT sha2(CAST('foo' AS STRING), bit_length) FROM VALUES (CAST(224 AS INT)), (CAST(256 AS INT)) AS t(bit_length);

SELECT sha2(CAST('foo' AS STRING), bit_length) FROM VALUES (CAST(224 AS INT)), (CAST(256 AS INT)) AS t(bit_length);

SELECT sha2(CAST('foo' AS BINARY), bit_length) FROM VALUES (CAST(224 AS INT)), (CAST(256 AS INT)) AS t(bit_length);

SELECT sha2(CAST('foo' AS BINARY), bit_length) FROM VALUES (CAST(224 AS INT)), (CAST(256 AS INT)) AS t(bit_length);

SELECT sha2(CAST('foo' AS BINARY), bit_length) FROM VALUES (CAST(224 AS INT)), (CAST(256 AS INT)) AS t(bit_length);

select sha2(null, 0);

select sha2('a', null);

select sha2('a', CAST(null AS int));

SELECT sha2('Spark', 256);

SELECT sha2('Spark', '256');

SELECT sha2('Spark', CAST(256 AS SMALLINT));

SELECT sha2('Spark', CAST(0 AS TINYINT));

SELECT sha2('Spark', CAST(256.7 AS DOUBLE));

SELECT sha2('Spark', CAST(256.7 AS FLOAT));

SELECT sha2('Spark', CAST(256.0 AS DECIMAL(10, 2)));

SELECT sha2(CAST(NULL AS STRING), 256);

SELECT sha2(CAST('Spark' AS STRING), 256);

SELECT sha2(CAST(X'537061726b' AS BINARY), 256);

SELECT sha2(c, 256) FROM (VALUES (CAST(X'537061726b' AS BINARY)), (CAST(X'666f6f2062' AS BINARY))) AS t(c);

SELECT sha2(CAST(1 AS INT), 256);

SELECT sha2(CAST(1.5 AS DOUBLE), 256);

SELECT sha2(true, 256);

SELECT sha2(DATE '2024-01-01', 256);

SELECT sha2(array('a'), 256);

SELECT sha2('Spark', true);

SELECT sha2('Spark', DATE '2024-01-01');

SELECT sha2(make_dt_interval(1), 256);

SELECT sha2(named_struct('a b', CAST(NULL AS INT)), 256);

SELECT sha2('Spark');

SELECT sha2('Spark', 256, 1);

SET spark.sql.ansi.enabled=true;

SELECT sha2('Spark', '256');

SELECT sha2('Spark', CAST(256.7 AS DOUBLE));

SELECT sha2(CAST(1 AS INT), 256);

SELECT sha2('Spark', true);

SET spark.sql.ansi.enabled=false;
