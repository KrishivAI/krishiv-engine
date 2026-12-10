--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT array_repeat('123', 2);

SELECT array_repeat('123', 0);

SELECT array_repeat('123', -1);

SELECT array_repeat('123', CAST('2' AS INT));

SELECT array_repeat(123, 3);

SELECT array_repeat(CAST('2001-09-28T01:00:00' AS timestamp), 2);

SELECT array_repeat(array_repeat('123', CAST('2' AS INT)), CAST('3' AS INT));

SELECT array_repeat(['123'], 2);

SELECT array_repeat(NULL, 2);

SELECT array_repeat(NULL, 1);

SELECT array_repeat(NULL, 0);

SELECT array_repeat([NULL], 2);

SELECT array_repeat(['123', NULL], 2);

SELECT array_repeat('123', CAST(NULL AS INT));

SELECT array_repeat(col1, col2)
FROM VALUES
('123', 2),
('123', 0),
('123', -1),
(NULL, 1),
('123', NULL);

SELECT array_repeat(col1, col2)
FROM VALUES
(['123'], 2),
([], 2),
([NULL], 2);

select array_repeat('a', NULL);

SELECT array_repeat('a', CAST(2 AS TINYINT));

SELECT array_repeat('a', CAST(2 AS SMALLINT));

SELECT array_repeat('a', CAST(2 AS BIGINT));

SELECT array_repeat(1, c) FROM (VALUES (2), (NULL), (0)) AS t(c);

SELECT array_repeat('a', CAST(2 AS BIGINT));

SELECT array_repeat('a', CAST('2' AS STRING));

SELECT array_repeat('a', 3000000000);

SELECT array_repeat('a', '2');

SELECT array_repeat('a', CAST(2.7 AS DOUBLE));

SELECT array_repeat('a', CAST(2.7 AS DECIMAL(2, 1)));

SELECT array_repeat('a', true);

SET spark.sql.ansi.enabled=true;

SELECT array_repeat('a', 2);

SELECT array_repeat('a', '2');

SET spark.sql.ansi.enabled=false;
