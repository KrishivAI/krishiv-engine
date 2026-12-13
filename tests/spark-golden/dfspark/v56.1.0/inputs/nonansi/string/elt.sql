--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT elt(CAST(1 AS int), CAST('scala' AS string), CAST('java' AS string));

SELECT elt(CAST(2 AS int), CAST('a' AS string), CAST(1 AS int));

SELECT elt(CAST(11 AS int), 10, 20);

SELECT elt(CAST(1 AS int), 10, 20);

SELECT elt(CAST(1 AS int), null, 20);

SELECT elt(CAST(1 AS int), 10, null);

SELECT elt(1, 10, null);

SELECT elt(CAST(0 AS int), 'a', 'b');

SELECT elt(-CAST(1 AS int), 'a', 'b');

SELECT elt(CAST(100 AS int), 'a', 'b', 'c');

SELECT elt(CAST(NULL AS int), 'a', 'b');

SELECT elt(CAST(2 AS int), 'a', NULL);

SELECT elt(CAST(2 AS int), 'scala', 'java', 'python');

SELECT elt(CAST(3 AS int), 'scala', 'java', 'python');

SELECT elt(CAST(2 AS int), 1, 2, 3);

CREATE TEMPORARY VIEW elt_rows AS SELECT CAST(idx AS INT) AS idx, CAST(a AS STRING) AS a, CAST(b AS STRING) AS b, CAST(c AS STRING) AS c FROM (VALUES
    (1, 'a1', 'b1', 'c1'),
    (2, 'a2', 'b2', 'c2'),
    (3, 'a3', 'b3', 'c3'),
    (0, 'a4', 'b4', 'c4'),
    (-1, 'a5', 'b5', 'c5'),
    (4, 'a6', 'b6', 'c6'),
    (NULL, 'a7', 'b7', 'c7')) AS __slt_values(idx, a, b, c);

SELECT elt(idx, a, b, c) FROM elt_rows ORDER BY a;

DROP VIEW elt_rows;

SET spark.sql.ansi.enabled=true;

SELECT elt(CAST(1 AS int), 'scala', 'java');

SELECT elt(CAST(2 AS int), 'scala', 'java');

SELECT elt(CAST(NULL AS int), 'a', 'b');

SELECT elt(CAST(1 AS int), NULL, 'b');

SELECT elt(CAST(3 AS int), 'scala', 'java');

SELECT elt(CAST(0 AS int), 'scala', 'java');

SELECT elt(-CAST(1 AS int), 'scala', 'java');

SELECT elt(CAST(100 AS int), 'a', 'b', 'c');

CREATE TEMPORARY VIEW elt_ansi AS SELECT CAST(idx AS INT) AS idx, CAST(a AS STRING) AS a, CAST(b AS STRING) AS b FROM (VALUES
    (1, 'a1', 'b1'),
    (2, 'a2', 'b2'),
    (3, 'a3', 'b3')) AS __slt_values(idx, a, b);

SELECT elt(idx, a, b) FROM elt_ansi;

DROP VIEW elt_ansi;

SET spark.sql.ansi.enabled=false;
