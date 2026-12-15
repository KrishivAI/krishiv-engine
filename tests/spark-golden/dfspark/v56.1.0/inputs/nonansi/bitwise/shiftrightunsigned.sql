--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT shiftrightunsigned(CAST(4 AS int), CAST(1 AS int));

SELECT shiftrightunsigned(CAST(8 AS int), CAST(2 AS int));

SELECT shiftrightunsigned(CAST(16 AS int), CAST(3 AS int));

SELECT shiftrightunsigned(CAST(4 AS bigint), CAST(1 AS int));

SELECT shiftrightunsigned(CAST(8 AS bigint), CAST(2 AS int));

SELECT shiftrightunsigned(CAST(4 AS int), CAST(1 AS bigint));

SELECT shiftrightunsigned(CAST(1 AS int), CAST(32 AS int));

SELECT shiftrightunsigned(CAST(2 AS int), CAST(33 AS int));

SELECT shiftrightunsigned(CAST(3 AS int), CAST(64 AS int));

SELECT shiftrightunsigned(CAST(4 AS int), -CAST(1 AS int));

SELECT shiftrightunsigned(CAST(8 AS int), -CAST(2 AS int));

SELECT shiftrightunsigned(CAST(16 AS int), -CAST(3 AS int));

SELECT shiftrightunsigned(CAST(5 AS int), CAST(0 AS int));

SELECT shiftrightunsigned(CAST(0 AS int), CAST(5 AS int));

SELECT shiftrightunsigned(-CAST(4 AS int), CAST(1 AS int));

SELECT shiftrightunsigned(-CAST(8 AS int), CAST(2 AS int));

SELECT shiftrightunsigned(-CAST(16 AS int), CAST(3 AS int));

SELECT shiftrightunsigned(CAST(2147483647 AS int), CAST(1 AS int));

SELECT shiftrightunsigned(CAST(NULL AS int), CAST(1 AS int));

SELECT shiftrightunsigned(CAST(1 AS int), CAST(NULL AS int));

SELECT shiftrightunsigned(CAST(NULL AS int), CAST(NULL AS int));

select shiftrightunsigned(CAST(3 AS int),-31);

select shiftrightunsigned(CAST(3 AS int),-32);

SELECT
	shiftrightunsigned(CAST(value AS INT), shift),
	arrow_typeof(shiftrightunsigned(CAST(value AS INT), shift))
FROM VALUES
(4, 1),
(8, 2),
(16, 3),
(32, 4),
(null, 2),
(8, null)
t(value, shift);

SELECT
	shiftrightunsigned(CAST(value AS INT), shift),
	arrow_typeof(shiftrightunsigned(CAST(value AS INT), shift))
FROM VALUES
(4, -1),
(8, -2),
(16, -3)
t(value, shift);

SELECT
	shiftrightunsigned(CAST(value AS INT), shift),
	arrow_typeof(shiftrightunsigned(CAST(value AS INT), shift))
FROM VALUES
(-4, 1),
(-8, 2),
(-16, 3)
t(value, shift);

SELECT
	shiftrightunsigned(CAST(value AS BIGINT), shift),
	arrow_typeof(shiftrightunsigned(CAST(value AS BIGINT), shift))
FROM VALUES (4, 1), (8, 2), (16, 3) t(value, shift);

SELECT shiftrightunsigned(null, 1), arrow_typeof(shiftrightunsigned(null, 1));

SELECT shiftrightunsigned(null, null), arrow_typeof(shiftrightunsigned(null, null));

SELECT shiftrightunsigned(CAST(1 AS bigint), null), arrow_typeof(shiftrightunsigned(CAST(1 AS bigint), null));
