--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT crc32('Spark');

SELECT crc32('');

SELECT crc32(CAST('' AS BINARY));

SELECT crc32(NULL);

SELECT crc32(CAST('Spark' AS STRING));

SELECT crc32(CAST('Spark' AS STRING));

SELECT crc32(CAST('Spark' AS STRING));

SELECT crc32(CAST('Spark' AS BINARY));

SELECT crc32(CAST(CAST('Spark' AS BINARY) AS BINARY));

SELECT crc32(CAST('Spark' AS BINARY));

SELECT crc32(CAST('Spark' AS BINARY));

select crc32(CAST(null AS STRING));

SELECT crc32(CAST('Spark' AS STRING));

SELECT crc32(v) FROM (VALUES ('Spark'), (NULL), ('Spark')) AS t(v);

SELECT crc32(CAST(1 AS INT));

SELECT crc32(1);

SELECT crc32(CAST(1.5 AS DOUBLE));

SELECT crc32(true);

SELECT crc32(DATE '2024-01-01');

SELECT crc32(array('a'));

SELECT crc32('a', 'b');

SET spark.sql.ansi.enabled=true;

SELECT crc32('Spark');

SELECT crc32(CAST(1 AS INT));

SET spark.sql.ansi.enabled=false;
