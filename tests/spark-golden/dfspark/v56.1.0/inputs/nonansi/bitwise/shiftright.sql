--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT shiftright(CAST(4 AS int), CAST(1 AS int));

SELECT shiftright(CAST(8 AS int), CAST(2 AS int));

SELECT shiftright(CAST(16 AS int), CAST(3 AS int));

SELECT shiftright(CAST(4 AS bigint), CAST(1 AS int));

SELECT shiftright(CAST(8 AS bigint), CAST(2 AS int));

SELECT shiftright(CAST(4 AS int), CAST(1 AS bigint));

SELECT shiftright(CAST(1 AS int), CAST(32 AS int));

SELECT shiftright(CAST(2 AS int), CAST(33 AS int));

SELECT shiftright(CAST(3 AS int), CAST(64 AS int));

SELECT shiftright(CAST(4 AS int), -CAST(1 AS int));

SELECT shiftright(CAST(8 AS int), -CAST(2 AS int));

SELECT shiftright(CAST(16 AS int), -CAST(3 AS int));

SELECT shiftright(CAST(5 AS int), CAST(0 AS int));

SELECT shiftright(CAST(0 AS int), CAST(5 AS int));

SELECT shiftright(-CAST(4 AS int), CAST(1 AS int));

SELECT shiftright(-CAST(8 AS int), CAST(2 AS int));

SELECT shiftright(-CAST(16 AS int), CAST(3 AS int));

SELECT shiftright(CAST(2147483647 AS int), CAST(1 AS int));

SELECT shiftright(CAST(NULL AS int), CAST(1 AS int));

SELECT shiftright(CAST(1 AS int), CAST(NULL AS int));

SELECT shiftright(CAST(NULL AS int), CAST(NULL AS int));

select shiftright(CAST(3 AS int),-31);

select shiftright(CAST(3 AS int),-32);

SELECT
	shiftright(CAST(value AS INT), shift),
	arrow_typeof(shiftright(CAST(value AS INT), shift))
FROM VALUES
(4, 1),
(8, 2),
(16, 3),
(32, 4),
(null, 2),
(8, null)
t(value, shift);

SELECT
	shiftright(CAST(value AS INT), shift),
	arrow_typeof(shiftright(CAST(value AS INT), shift))
FROM VALUES
(1, 32),
(2, 33),
(3, 64)
t(value, shift);

SELECT
	shiftright(CAST(value AS INT), shift),
	arrow_typeof(shiftright(CAST(value AS INT), shift))
FROM VALUES
(4, -1),
(8, -2),
(16, -3)
t(value, shift);

SELECT
	shiftright(CAST(value AS INT), shift),
	arrow_typeof(shiftright(CAST(value AS INT), shift))
FROM VALUES
(-4, 1),
(-8, 2),
(-16, 3)
t(value, shift);

SELECT
	shiftright(CAST(value AS BIGINT), shift),
	arrow_typeof(shiftright(CAST(value AS BIGINT), shift))
FROM VALUES (4, 1), (8, 2), (16, 3) t(value, shift);

SELECT shiftright(null, 1), arrow_typeof(shiftright(null, 1));

SELECT shiftright(null, null), arrow_typeof(shiftright(null, null));

SELECT shiftright(CAST(1 AS bigint), null), arrow_typeof(shiftright(CAST(1 AS bigint), null));
