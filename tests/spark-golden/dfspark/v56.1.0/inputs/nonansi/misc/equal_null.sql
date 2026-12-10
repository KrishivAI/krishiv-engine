--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT equal_null(CAST(1 AS int), CAST('11' AS string));

SELECT equal_null(CAST(3 AS int), CAST(3 AS int));

SELECT equal_null(NULL, CAST('abc' AS string));

SELECT equal_null(NULL, NULL);

SELECT equal_null(CAST(true AS boolean), NULL);

SELECT equal_null(NULL, CAST(true AS boolean));

SELECT equal_null(CAST(1 AS int), CAST(1 AS int)), equal_null(CAST(1 AS int), CAST(2 AS int));

SELECT equal_null(CAST(NULL AS int), CAST(1 AS int)), equal_null(CAST(NULL AS int), CAST(NULL AS int));

SELECT equal_null(CAST(NULL AS int), CAST(NULL AS int)) IS NULL;

SELECT equal_null(CAST('abc' AS string), CAST('abc' AS string)), equal_null(CAST('abc' AS string), CAST('abd' AS string));

SELECT equal_null(CAST('a' AS string), CAST('A' AS string));

SELECT equal_null(true, true), equal_null(true, false);

SELECT equal_null(CAST(1 AS int), CAST(1 AS bigint)), equal_null(CAST(1 AS int), CAST(1.0 AS double));

SELECT equal_null(CAST('NaN' AS double), CAST('NaN' AS double)) AS d, equal_null(CAST('NaN' AS float), CAST('NaN' AS float)) AS f;

SELECT equal_null(CAST('NaN' AS double), CAST(1.0 AS double)), equal_null(CAST('NaN' AS double), NULL), equal_null(CAST('NaN' AS double), CAST('Infinity' AS double));

SELECT equal_null(CAST(0.0 AS double), -CAST(0.0 AS double)) AS d, equal_null(CAST(0.0 AS float), -CAST(0.0 AS float)) AS f;

SELECT equal_null(CAST('Infinity' AS double), CAST('Infinity' AS double)), equal_null(CAST('Infinity' AS double), CAST('-Infinity' AS double));

CREATE TEMPORARY VIEW equal_null_ints AS SELECT CAST(id AS INT) AS id, CAST(a AS INT) AS a, CAST(b AS INT) AS b FROM (VALUES
(1, 1, 1),
(2, 1, 2),
(3, CAST(NULL AS INT), 1),
(4, 1, CAST(NULL AS INT)),
(5, CAST(NULL AS INT), CAST(NULL AS INT))) AS __slt_values(id, a, b);

SELECT equal_null(a, b) FROM equal_null_ints ORDER BY id;

DROP VIEW equal_null_ints;

CREATE TEMPORARY VIEW equal_null_doubles AS SELECT CAST(id AS INT) AS id, CAST(a AS DOUBLE) AS a, CAST(b AS DOUBLE) AS b FROM (VALUES
(1, CAST('NaN' AS double), CAST('NaN' AS double)),
(2, 0.0, -0.0),
(3, 1.0, CAST(NULL AS DOUBLE)),
(4, CAST(NULL AS DOUBLE), CAST(NULL AS DOUBLE))) AS __slt_values(id, a, b);

SELECT equal_null(a, b) FROM equal_null_doubles ORDER BY id;

DROP VIEW equal_null_doubles;

SELECT equal_null(array(1, 2), array(1, 2)), equal_null(array(1, 2), array(1, 2, 3));

SELECT equal_null(array(1, NULL), array(1, NULL)), equal_null(array(1, NULL), array(1, 2));

SELECT equal_null(named_struct('a', 1), named_struct('a', 1));

SELECT equal_null(array(CAST(0.0 AS double)), array(-CAST(0.0 AS double))), equal_null(named_struct('a', CAST(0.0 AS double)), named_struct('a', -CAST(0.0 AS double)));

SELECT equal_null(CAST(1.0 AS decimal(2,1)), CAST(1.00 AS decimal(3,2)));

SELECT equal_null(CAST(1 AS int));

SELECT equal_null(CAST(1 AS int), CAST(2 AS int), CAST(3 AS int));

SELECT equal_null(NULL, NULL), equal_null(CAST(0.0 AS double), -CAST(0.0 AS double)), equal_null(CAST('NaN' AS double), CAST('NaN' AS double)), equal_null(array(1, NULL), array(1, NULL)), equal_null(array(CAST(0.0 AS double)), array(-CAST(0.0 AS double)));

CREATE TEMPORARY VIEW equal_null_physical AS SELECT CAST(id AS INT) AS id, CAST(a AS INT) AS a, CAST(b AS INT) AS b FROM (VALUES
(1, 1, 1),
(2, 1, CAST(NULL AS INT)),
(3, CAST(NULL AS INT), CAST(NULL AS INT))) AS __slt_values(id, a, b);

SELECT equal_null(a, b) FROM equal_null_physical ORDER BY id;

DROP VIEW equal_null_physical;
