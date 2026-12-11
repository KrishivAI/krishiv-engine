--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT sha1('Spark');

SELECT sha('Spark');

SELECT sha1('');

SELECT sha1(NULL);

SELECT sha1(CAST('Spark' AS STRING));

SELECT sha1(CAST('Spark' AS STRING));

SELECT sha1(CAST('Spark' AS STRING));

SELECT sha1(CAST('Spark' AS BINARY));

SELECT sha1(CAST(CAST('Spark' AS BINARY) AS BINARY));

SELECT sha1(CAST('Spark' AS BINARY));

SELECT sha1(CAST('Spark' AS BINARY));

SELECT sha1(CAST('Spark' AS STRING));

SELECT sha1(v) FROM (VALUES ('Spark'), (NULL), ('Spark')) AS t(v);

SELECT sha1(CAST(1 AS INT));

SELECT sha1(1);

SELECT sha1(CAST(1.5 AS DOUBLE));

SELECT sha1(true);

SELECT sha1(DATE '2024-01-01');

SELECT sha1(array('a'));

SELECT sha1('a', 'b');

SET spark.sql.ansi.enabled=true;

SELECT sha1('Spark');

SELECT sha1(CAST(1 AS INT));

SET spark.sql.ansi.enabled=false;
