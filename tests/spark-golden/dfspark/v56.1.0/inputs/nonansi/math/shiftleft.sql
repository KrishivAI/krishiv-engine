--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT shiftleft(CAST(2 AS int), CAST(1 AS int));

SELECT shiftleft(CAST(1 AS int), CAST(2 AS int));

SELECT shiftleft(CAST(3 AS int), CAST(3 AS int));

SELECT shiftleft(CAST(2 AS bigint), CAST(1 AS int));

SELECT shiftleft(CAST(1 AS bigint), CAST(2 AS int));

SELECT shiftleft(CAST(2 AS int), CAST(1 AS bigint));

SELECT shiftleft(CAST(1 AS int), CAST(32 AS int));

SELECT shiftleft(CAST(2 AS int), CAST(33 AS int));

SELECT shiftleft(CAST(3 AS int), CAST(64 AS int));

SELECT shiftleft(CAST(4 AS int), -CAST(1 AS int));

SELECT shiftleft(CAST(8 AS int), -CAST(2 AS int));

SELECT shiftleft(CAST(16 AS int), -CAST(3 AS int));

SELECT shiftleft(CAST(5 AS int), CAST(0 AS int));

SELECT shiftleft(CAST(0 AS int), CAST(5 AS int));

SELECT shiftleft(CAST(2147483647 AS int), CAST(1 AS int));

SELECT shiftleft(-CAST(1 AS int), CAST(1 AS int));

SELECT shiftleft(value, shift) FROM (VALUES (1, 1), (2, 2), (3, 3), (4, 4)) AS t(value, shift);

SELECT shiftleft(CAST(NULL AS int), CAST(1 AS int));

SELECT shiftleft(CAST(1 AS int), CAST(NULL AS int));

SELECT shiftleft(CAST(NULL AS int), CAST(NULL AS int));

select shiftleft(CAST(3 AS int),-31);

select shiftleft(CAST(3 AS int),-32);

SELECT
	shiftleft(CAST(value AS INT), shift),
	arrow_typeof(shiftleft(CAST(value AS INT), shift))
FROM VALUES
(1, 1),
(2, 2),
(3, 3),
(4, 4),
(null, 2),
(8, null)
t(value, shift);

SELECT
	shiftleft(CAST(value AS INT), shift),
	arrow_typeof(shiftleft(CAST(value AS INT), shift))
FROM VALUES
(1, 32),
(2, 33),
(3, 64)
t(value, shift);

SELECT
	shiftleft(CAST(value AS INT), shift),
	arrow_typeof(shiftleft(CAST(value AS INT), shift))
FROM VALUES
(4, -1),
(8, -2),
(16, -3)
t(value, shift);

SELECT
	shiftleft(CAST(value AS BIGINT), shift),
	arrow_typeof(shiftleft(CAST(value AS BIGINT), shift))
FROM VALUES (1, 1), (2, 2), (3, 3) t(value, shift);

SELECT shiftleft(null, 1), arrow_typeof(shiftleft(null, 1));

SELECT shiftleft(null, null), arrow_typeof(shiftleft(null, null));

SELECT shiftleft(CAST(1 AS bigint), null), arrow_typeof(shiftleft(CAST(1 AS bigint), null));
