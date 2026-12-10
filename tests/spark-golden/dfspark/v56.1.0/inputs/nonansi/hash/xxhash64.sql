--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT xxhash64(1);

SELECT xxhash64(0);

SELECT xxhash64(-1);

SELECT xxhash64(CAST(2147483647 AS INT));

SELECT xxhash64(CAST(-2147483648 AS INT));

SELECT xxhash64(CAST(9223372036854775807 AS BIGINT));

SELECT xxhash64(CAST(-9223372036854775808 AS BIGINT));

SELECT xxhash64('hello');

SELECT xxhash64('');

SELECT xxhash64('abc');

SELECT xxhash64('😁');

SELECT xxhash64('天地');

SELECT xxhash64(NULL);

SELECT xxhash64(1, 2);

SELECT xxhash64('a', 'b', 'c');

SELECT xxhash64(1, 'hello');

SELECT xxhash64(CAST(1 AS BIGINT));

SELECT xxhash64(CAST(0 AS BIGINT));

SELECT xxhash64(1.0);

SELECT xxhash64(0.0);

SELECT xxhash64(-0.0);

SELECT xxhash64(-1.0);

SELECT xxhash64(CAST(1.0E20 AS DOUBLE));

SELECT xxhash64(true);

SELECT xxhash64(false);

SELECT xxhash64(CAST('hello' AS BINARY));

SELECT xxhash64(CAST('2023-01-15' AS DATE));

SELECT xxhash64(named_struct('a', 1, 'b', 2));

SELECT xxhash64(CAST(make_array(1, 2, 3) AS ARRAY<INT>));

CREATE TEMPORARY VIEW xxhash_test AS SELECT * FROM (VALUES
    (1, 'a'),
    (2, 'b'),
    (3, 'c')
) AS t(id, name);

SELECT id, xxhash64(id, name) FROM xxhash_test ORDER BY id;

DROP VIEW xxhash_test;

SELECT s IS NULL,
       xxhash64(s),
       xxhash64(CAST(NULL AS STRUCT<`a`: BIGINT, `b`: STRING>))
FROM (SELECT nullif(s, s) AS s FROM (SELECT named_struct('a', 1, 'b', 'x') AS s));

SELECT xxhash64(7, nullif(s, s)), xxhash64(7)
FROM (SELECT named_struct('a', 1, 'b', 'x') AS s);

SELECT xxhash64('Spark', [CAST(123 AS INT)], CAST(2 AS INT));

SELECT xxhash64(CAST(123.45 AS DECIMAL(10, 2)));

SELECT xxhash64(CAST(-123.45 AS DECIMAL(10, 2)));

SELECT xxhash64(CAST(1 AS DECIMAL(20, 0)));

SELECT xxhash64(CAST(0 AS DECIMAL(20, 0)));

SELECT xxhash64(CAST(-1 AS DECIMAL(20, 0)));

SELECT xxhash64(CAST(127 AS DECIMAL(20, 0)));

SELECT xxhash64(CAST(128 AS DECIMAL(20, 0)));

SELECT xxhash64(CAST(-128 AS DECIMAL(20, 0)));

SELECT xxhash64(CAST(-129 AS DECIMAL(20, 0)));

SELECT xxhash64(CAST(1.5 AS DECIMAL(20, 1)));

SELECT xxhash64(CAST('12345678901234567890.1234567890' AS DECIMAL(38, 10)));

SELECT xxhash64(CAST('-12345678901234567890.1234567890' AS DECIMAL(38, 10)));

SELECT xxhash64(CAST('99999999999999999999999999999999999999' AS DECIMAL(38, 0)));

SELECT xxhash64(CAST('-99999999999999999999999999999999999999' AS DECIMAL(38, 0)));

SELECT xxhash64(CAST(NULL AS DECIMAL(20, 0)));

SELECT xxhash64([CAST(1 AS DECIMAL(20, 0)), CAST(-129 AS DECIMAL(20, 0))]);

SELECT xxhash64(named_struct('a', CAST(1 AS DECIMAL(20, 0))));

SELECT xxhash64(TIMESTAMP '2020-01-01 00:00:00');

SELECT xxhash64(CAST('2020-01-01 00:00:00' AS TIMESTAMP));

SELECT xxhash64(CAST('2020-01-01 00:00:00' AS TIMESTAMP));

SELECT xxhash64(CAST('2020-01-01 00:00:00' AS TIMESTAMP));

SELECT xxhash64([TIMESTAMP '2020-01-01 00:00:00']);

SELECT xxhash64(timestamp_seconds(-1));

SELECT xxhash64(DATE '2020-01-01');

SELECT xxhash64(CAST('2020-01-01' AS DATE));

SELECT xxhash64(CAST('NaN' AS DOUBLE));

SELECT xxhash64(-CAST('NaN' AS DOUBLE));

SELECT xxhash64(CAST('NaN' AS FLOAT));

SELECT xxhash64(-CAST('NaN' AS FLOAT));

SELECT xxhash64([CAST('NaN' AS DOUBLE), -CAST('NaN' AS DOUBLE)]);

SELECT xxhash64([-CAST('NaN' AS FLOAT)]);

SELECT xxhash64();
