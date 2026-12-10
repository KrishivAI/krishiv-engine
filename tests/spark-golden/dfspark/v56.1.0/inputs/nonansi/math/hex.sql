--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT hex('Spark SQL');

SELECT hex(CAST(1234 AS INT));

SELECT hex(a) from VALUES (CAST(1234 AS INT)), (NULL), (CAST(456 AS INT)) AS t(a);

SELECT hex(a) from VALUES ('foo'), (NULL), ('foobarbaz') AS t(a);

CREATE TEMPORARY VIEW t_utf8view AS VALUES (CAST('foo' AS STRING)), (NULL), (CAST('foobarbaz' AS STRING));

SELECT hex(col1) FROM t_utf8view;

SELECT hex(col1) FROM VALUES (CAST('hello' AS BINARY)), (NULL), (CAST('world' AS BINARY));

SELECT hex(1, 2);

SELECT hex(CAST('test' AS BINARY)) as lar_b;

CREATE TEMPORARY VIEW t_dict_binary AS SELECT CAST(col1 AS BINARY) as dict_col
FROM VALUES ('foo'), ('bar'), ('foo'), (NULL), ('baz'), ('bar');

SELECT hex(dict_col) FROM t_dict_binary;

SELECT arrow_typeof(hex(dict_col)) FROM t_dict_binary LIMIT 1;
