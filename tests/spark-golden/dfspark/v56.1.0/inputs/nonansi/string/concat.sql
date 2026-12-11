--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT concat('Spark', 'SQL');

SELECT concat(CAST('Spark' AS STRING), CAST('SQL' AS STRING)), arrow_typeof(concat(CAST('Spark' AS STRING), CAST('SQL' AS STRING)));

SELECT concat('Spark', 'SQL', NULL);

SELECT concat('', '1', '', '2');

SELECT concat();

SELECT concat('');

SELECT concat(a, b, c) from (select 'a' a, 'b' b, 'c' c union all select null a, 'b', 'c') order by 1 nulls last;

SELECT concat(CAST('hello' AS STRING), ' world'), arrow_typeof(concat(CAST('hello' AS STRING), ' world'));

SELECT concat('a', CAST('b' AS STRING)), arrow_typeof(concat('a', CAST('b' AS STRING)));

SELECT concat('a', CAST('b' AS STRING), CAST('c' AS STRING)), arrow_typeof(concat('a', CAST('b' AS STRING), CAST('c' AS STRING)));

SELECT concat(CAST('hello' AS STRING), CAST(' world' AS BINARY)), arrow_typeof(concat(CAST('hello' AS STRING), CAST(' world' AS BINARY)));

SELECT concat(CAST('hello' AS STRING), CAST(' world' AS BINARY)), arrow_typeof(concat(CAST('hello' AS STRING), CAST(' world' AS BINARY)));

SELECT concat(CAST('hello' AS BINARY), CAST(' world' AS BINARY)), arrow_typeof(concat(CAST('hello' AS BINARY), CAST(' world' AS BINARY)));

SELECT concat(x'636166c3', x'a968656c6c6f');
