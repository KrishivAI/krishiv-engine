--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

CREATE TEMPORARY VIEW t AS SELECT CAST(ts AS INT) AS ts, CAST(val AS STRING) AS val FROM (VALUES
  (1, 'A'), (2, 'B'), (3, 'C'), (4, 'D'), (5, 'E')) AS __slt_values(ts, val);

SELECT collect_list(val)
  OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM t;

SELECT collect_list(val)
  OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
FROM t;

SELECT collect_list(val)
  OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
FROM t;

SELECT collect_list(val)
  OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)
FROM t;

SELECT collect_list(val)
  OVER (ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
FROM t;

SELECT collect_list(val)
  OVER (ORDER BY ts ROWS BETWEEN CURRENT ROW AND CURRENT ROW)
FROM t;

SELECT collect_list(val)
  OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING)
FROM t;

SELECT collect_list(val)
  OVER (ORDER BY ts ROWS BETWEEN 1 FOLLOWING AND 2 FOLLOWING)
FROM t;

CREATE TEMPORARY VIEW t_nulls AS SELECT CAST(ts AS INT) AS ts, CAST(val AS STRING) AS val FROM (VALUES
  (1, 'A'), (2, NULL), (3, 'C'), (4, NULL), (5, 'E')) AS __slt_values(ts, val);

SELECT collect_list(val)
  OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
FROM t_nulls;

SELECT collect_list(val)
  OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
FROM t_nulls;

CREATE TEMPORARY VIEW t_allnull AS SELECT CAST(ts AS INT) AS ts, CAST(val AS STRING) AS val FROM (VALUES
  (1, NULL), (2, NULL), (3, NULL)) AS __slt_values(ts, val);

SELECT collect_list(val)
  OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
FROM t_allnull;

CREATE TEMPORARY VIEW t_parts AS SELECT CAST(grp AS INT) AS grp, CAST(ts AS INT) AS ts, CAST(val AS STRING) AS val FROM (VALUES
  (1, 1, 'A'), (1, 2, 'B'), (1, 3, 'C'),
  (2, 1, 'X'), (2, 2, 'Y'), (2, 3, 'Z')) AS __slt_values(grp, ts, val);

SELECT grp, collect_list(val)
  OVER (PARTITION BY grp ORDER BY ts
        ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
FROM t_parts
ORDER BY grp, ts;

CREATE TEMPORARY VIEW t_range AS SELECT CAST(ts AS INT) AS ts, CAST(val AS STRING) AS val FROM (VALUES
  (1, 'A'), (2, 'B'), (3, 'C'), (4, 'D'), (100, 'E')) AS __slt_values(ts, val);

SELECT collect_list(val)
  OVER (ORDER BY ts RANGE BETWEEN 2 PRECEDING AND 2 FOLLOWING)
FROM t_range;

CREATE TEMPORARY VIEW t_groups AS SELECT CAST(ts AS INT) AS ts, CAST(val AS STRING) AS val FROM (VALUES
  (1, 'A'), (1, 'B'), (2, 'C'), (2, 'D'), (3, 'E')) AS __slt_values(ts, val);

SELECT collect_list(val)
  OVER (ORDER BY ts GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW)
FROM t_groups;

CREATE TEMPORARY VIEW t_int AS SELECT CAST(ts AS INT) AS ts, CAST(val AS INT) AS val FROM (VALUES
  (1, 10), (2, 20), (3, 30), (4, 40), (5, 50)) AS __slt_values(ts, val);

SELECT collect_list(val)
  OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
FROM t_int;

CREATE TEMPORARY VIEW t_set AS SELECT CAST(ts AS INT) AS ts, CAST(val AS STRING) AS val FROM (VALUES
  (1,'A'),(2,'A'),(3,'B'),(4,'C'),(5,'B')) AS __slt_values(ts, val);

SELECT array_sort(collect_set(val)
  OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW))
FROM t_set;

SELECT array_sort(collect_set(val)
  OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW))
FROM t_set;

SELECT array_sort(collect_set(val)
  OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW))
FROM t_set;

CREATE TEMPORARY VIEW t_set_nulls AS SELECT CAST(ts AS INT) AS ts, CAST(val AS STRING) AS val FROM (VALUES
  (1,'A'),(2,NULL),(3,'A'),(4,NULL),(5,'B')) AS __slt_values(ts, val);

SELECT array_sort(collect_set(val)
  OVER (ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW))
FROM t_set_nulls;

CREATE TEMPORARY VIEW t_set_parts AS SELECT CAST(grp AS INT) AS grp, CAST(ts AS INT) AS ts, CAST(val AS STRING) AS val FROM (VALUES
  (1, 1, 'A'), (1, 2, 'A'), (1, 3, 'B'),
  (2, 1, 'B'), (2, 2, 'C'), (2, 3, 'C')) AS __slt_values(grp, ts, val);

SELECT grp, array_sort(collect_set(val)
  OVER (PARTITION BY grp ORDER BY ts
        ROWS BETWEEN 1 PRECEDING AND CURRENT ROW))
FROM t_set_parts
ORDER BY grp, ts;

SELECT array_sort(collect_set(val)
  OVER (ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING))
FROM t_set;

SELECT array_sort(collect_set(val)
  OVER (ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW))
FROM t_allnull;

DROP VIEW t;

DROP VIEW t_nulls;

DROP VIEW t_allnull;

DROP VIEW t_parts;

DROP VIEW t_range;

DROP VIEW t_groups;

DROP VIEW t_int;

DROP VIEW t_set;

DROP VIEW t_set_nulls;

DROP VIEW t_set_parts;
