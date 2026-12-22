--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT contains(CAST('Spark SQL' AS string), CAST('Spark' AS string));

SELECT contains(CAST('Spark SQL' AS string), CAST('SPARK' AS string));

SELECT contains(CAST('Spark SQL' AS string), NULL);

SELECT contains(X'537061726B2053514C', X'537061726B');

SELECT contains(NULL, CAST('a' AS string)), contains(NULL, NULL), contains(X'537061726B', NULL);

SELECT contains(CAST('' AS string), CAST('' AS string)), contains(CAST('abc' AS string), CAST('' AS string)), contains(CAST('' AS string), CAST('a' AS string)), contains(X'', X''), contains(X'01', X'');

SELECT contains(CAST('a' AS string), CAST('A' AS string)), contains(CAST('héllo wörld' AS string), CAST('ö' AS string)), contains(CAST('日本語' AS string), CAST('本' AS string)), contains(CAST('abc' AS string), CAST('abcd' AS string)), contains(CAST('aaa' AS string), CAST('aa' AS string));

SELECT contains(X'00FF01', X'FF'), contains(X'00FF01', X'FE');

SELECT contains(X'C328', X'28');

SELECT contains(X'537061726B', CAST('Spa' AS string)), contains(CAST('Spark' AS string), X'537061');

SELECT contains(12345, 23), contains(12345, CAST('34' AS string)), contains(true, CAST('ru' AS string));

SELECT contains(DATE '2024-01-15', CAST('-01-' AS string));

SELECT contains(s, p) FROM VALUES ('hello world', 'world'), ('hello', ''), (NULL, 'a'), ('abc', NULL), ('abc', 'd') AS t(s, p);

SELECT contains(s, 'o') FROM VALUES ('hello'), ('abc'), (NULL), ('') AS t(s);

SELECT contains(CAST('hello world' AS string), p) FROM VALUES ('hello'), ('xyz'), (NULL), ('') AS t(p);

SELECT contains(b, X'FF') FROM VALUES (X'00FF01'), (X'0102'), (NULL), (X'') AS t(b);

SELECT contains(CAST('abc' AS string));

SELECT contains(array('a'), CAST('a' AS string));

SELECT contains(CAST(1.5 AS double), '.');

SELECT contains(CAST('Spark SQL' AS STRING), CAST('SQL' AS string)), contains(CAST('Spark SQL' AS STRING), CAST('k S' AS STRING)), contains(CAST('Spark SQL' AS STRING), CAST('x' AS STRING));

SELECT contains(CAST(X'00FF01' AS BINARY), X'FF01'), contains(CAST(X'00FF01' AS BINARY), X'00'), contains(CAST(X'00FF01' AS BINARY), CAST('a' AS string));

SELECT contains(CAST(s AS STRING), CAST(p AS STRING)) FROM VALUES ('hello world', 'world'), ('hello', ''), (NULL, 'a'), ('abc', NULL), ('abc', 'd') AS t(s, p);

SELECT contains(col1, CAST(NULL AS string)), contains(CAST(NULL AS string), col1)
FROM VALUES (CAST('Spark SQL' AS string)), (CAST(NULL AS string));
