--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT
  y, m, w, d, h, mi, s,
  make_interval(y, m, w, d, h, mi, s) AS interval
FROM VALUES
  (NULL,2,   3,   4,   5,   6,   7.5),
  (1,   NULL,3,   4,   5,   6,   7.5),
  (1,   2,   NULL,4,   5,   6,   7.5),
  (1,   2,   3,   NULL,5,   6,   7.5),
  (1,   2,   3,   4,   NULL,6,   7.5),
  (1,   2,   3,   4,   5,   NULL,7.5),
  (1,   2,   3,   4,   5,   6,   CAST(NULL AS DOUBLE)),
  (1,   1,   1,   1,   1,   1,   1.0)
AS v(y, m, w, d, h, mi, s);

SELECT
  y, m, w, d, h, mi, s,
  make_interval(y, m, w, d, h, mi, s) AS interval
FROM VALUES
  (0,   0,   0,   0,   0,   0,   CAST('NaN' AS DOUBLE))
AS v(y, m, w, d, h, mi, s);

SELECT
  y, m, w, d, h, mi, s,
  make_interval(y, m, w, d, h, mi, s) AS interval
FROM VALUES
  (0,   0,   0,   0,   0,   0,   CAST('Infinity' AS DOUBLE))
AS v(y, m, w, d, h, mi, s);

SELECT
  y, m, w, d, h, mi, s,
  make_interval(y, m, w, d, h, mi, s) AS interval
FROM VALUES
  (0,   0,   0,   0,   0,   0,   CAST('-Infinity' AS DOUBLE))
AS v(y, m, w, d, h, mi, s);

SELECT make_interval(2147483647, 1, 0, 0, 0, 0, 0.0);

SELECT make_interval(0, 0, 2147483647, 1, 0, 0, 0.0);

SELECT make_interval(0, 0, 0, 0, 2147483647, 1, 0.0);

SELECT make_interval(0, 0, 0, 0, 0, 0, 0.0) || '';

SELECT make_interval() || '';

SELECT INTERVAL '1' SECOND AS iv;
