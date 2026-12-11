--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT slice([], 2, 2);

SELECT slice([1, 2, 3, 4], 2, 2);

SELECT slice([1, 2, 3, 4], 1, 100);

SELECT slice([1, 2, 3, 4], -2, 2);

SELECT slice([1, 2, 3, 4], 100, 2);

SELECT slice([1, 2, 3, 4], -200, 2);

SELECT slice([1, 2, 3, 4], 2, -2);

SELECT slice([1, 2, 3, 4], -2, -2);

SELECT slice([1, 2, 3, 4], 0, -2);

SELECT slice([NULL, NULL, NULL, NULL, NULL], 2, 2);

SELECT slice(CAST(NULL AS ARRAY<BIGINT>), 2, 2);

SELECT slice([1, 2, 3, 4], NULL, 2);

SELECT slice([1, 2, 3, 4], 2, NULL);

SELECT slice(col1, col2, col3)
FROM VALUES
([1, 2, 3, 4], 2, 2),
([1, 2, 3, 4], 1, 100),
([1, 2, 3, 4], -2, 2),
([], 2, 2),
([1, 2, 3, 4], 100, 2),
([1, 2, 3, 4], -200, 2),
([NULL, NULL, NULL, NULL, NULL], 2, 2),
(CAST(NULL AS ARRAY<BIGINT>), 2, 2),
([1, 2, 3, 4], NULL, 2),
([1, 2, 3, 4], 2, NULL);

SELECT slice([CAST('2001-09-28T01:00:00' AS timestamp), CAST('2001-08-28T01:00:00' AS timestamp), CAST('2001-07-28T01:00:00' AS timestamp), CAST('2001-06-28T01:00:00' AS timestamp), CAST('2001-05-28T01:00:00' AS timestamp)], 1, 3);

SELECT slice(slice([1, 2, 3, 4], 1, 3), 1, 2);

SELECT slice([1, 2, 3, 4], CAST('2' AS INT), 4);

SELECT slice(col1, col2, col3)
FROM VALUES
(NULL, 1, 2),
(NULL, 1, -2),
(NULL, -1, 2),
(NULL, 0, 2);

SELECT slice(slice(NULL, 1, 2), 1, 2);

SELECT slice(slice(make_array(NULL), 1, 2), 1, 2);

SELECT slice(make_array(1), -2, 2);

SELECT slice(make_array(1, 2, 3, 4), -5, 2);

SELECT slice(make_array(1), 3, 4);

SELECT slice(array(1, 2, 3, 4), 2, 2), arrow_typeof(slice(array(1, 2, 3, 4), 2, 2));

SELECT slice(col1, CAST(NULL AS int), CAST(2 AS int)), slice(col1, CAST(1 AS int), CAST(NULL AS int))
FROM VALUES (array(1, 2, 3)), (NULL);

SELECT slice(array(1, 2, 3), CAST(0 AS int), CAST(NULL AS int));

SELECT slice(col1, CAST(0 AS int), CAST(NULL AS int)) FROM VALUES (array(1, 2, 3));
