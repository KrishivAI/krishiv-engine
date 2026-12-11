--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT substring(CAST('Spark SQL' AS string), CAST(0 AS int));

SELECT substring(CAST('Spark SQL' AS string), CAST(5 AS int));

SELECT substring(CAST('Spark SQL' AS string), CAST(3 AS int), CAST(1 AS int));

SELECT substring(CAST('Spark SQL' AS string), -CAST(3 AS int));

SELECT substring(CAST('Spark SQL' AS string), -CAST(3 AS int), CAST(2 AS int));

SELECT substring(CAST('abc' AS string), -CAST(3 AS int), CAST(6 AS int));

SELECT substring(CAST('Spark SQL' AS string), CAST(2 AS int), CAST(700 AS int));

SELECT substring(CAST('Spark SQL' AS string), CAST(30 AS int));

SELECT substring(CAST('Spark SQL' AS string), -CAST(30 AS int));

SELECT substring(CAST('Spark SQL' AS string), CAST(3 AS int), -CAST(1 AS int));

SELECT substring(CAST('Spark SQL' AS string), CAST(3 AS int), CAST(0 AS int));

SELECT substring(CAST('joséésoj' AS string), CAST(5 AS int));

SELECT substring(CAST('joséésoj' AS string), CAST(5 AS int), CAST(2 AS int));

SELECT substring(CAST('Spark SQL' AS string), CAST(NULL AS int));

SELECT substring(CAST(NULL AS string), CAST(5 AS int));

SELECT substring(CAST(NULL AS string), CAST(3 AS int), CAST(1 AS int));

SELECT substring(CAST('Spark SQL' AS string), CAST(NULL AS int), CAST(1 AS int));

SELECT substring(CAST('Spark SQL' AS string), CAST(3 AS int), CAST(NULL AS int));

SELECT substring(col1, col2)
FROM VALUES
(CAST('Spark SQL' AS string), CAST(0 AS int)),
(CAST('Spark SQL' AS string), CAST(5 AS int)),
(CAST('Spark SQL' AS string), -CAST(3 AS int)),
(CAST('Spark SQL' AS string), CAST(500 AS int)),
(CAST('Spark SQL' AS string), -CAST(300 AS int)),
(CAST(NULL AS string), CAST(5 AS int)),
(CAST('Spark SQL' AS string), CAST(NULL AS int));

SELECT substring(col1, col2, col3)
FROM VALUES
(CAST('Spark SQL' AS string), -CAST(3 AS int), CAST(2 AS int)),
(CAST('Spark SQL' AS string), CAST(3 AS int), CAST(1 AS int)),
(CAST('Spark SQL' AS string), CAST(3 AS int), CAST(700 AS int)),
(CAST('Spark SQL' AS string), CAST(3 AS int), -CAST(1 AS int)),
(CAST('Spark SQL' AS string), CAST(3 AS int), CAST(0 AS int)),
(CAST('Spark SQL' AS string), CAST(300 AS int), CAST(3 AS int)),
(CAST('Spark SQL' AS string), -CAST(300 AS int), CAST(3 AS int)),
(CAST(NULL AS string), CAST(3 AS int), CAST(1 AS int)),
(CAST('Spark SQL' AS string), CAST(NULL AS int), CAST(1 AS int)),
(CAST('Spark SQL' AS string), CAST(3 AS int), CAST(NULL AS int));

SELECT substr(CAST('Spark SQL' AS string), CAST(0 AS int));

SELECT substr(col1, col2)
FROM VALUES
(CAST('Spark SQL' AS string), CAST(0 AS int)),
(CAST('Spark SQL' AS string), CAST(5 AS int)),
(CAST('Spark SQL' AS string), -CAST(3 AS int)),
(CAST('Spark SQL' AS string), CAST(500 AS int)),
(CAST('Spark SQL' AS string), -CAST(300 AS int)),
(CAST(NULL AS string), CAST(5 AS int)),
(CAST('Spark SQL' AS string), CAST(NULL AS int));

SELECT substr(col1, col2, col3)
FROM VALUES
(CAST('Spark SQL' AS string), -CAST(3 AS int), CAST(2 AS int)),
(CAST('Spark SQL' AS string), CAST(3 AS int), CAST(1 AS int)),
(CAST('Spark SQL' AS string), CAST(3 AS int), CAST(700 AS int)),
(CAST('Spark SQL' AS string), CAST(3 AS int), -CAST(1 AS int)),
(CAST('Spark SQL' AS string), CAST(3 AS int), CAST(0 AS int)),
(CAST('Spark SQL' AS string), CAST(300 AS int), CAST(3 AS int)),
(CAST('Spark SQL' AS string), -CAST(300 AS int), CAST(3 AS int)),
(CAST(NULL AS string), CAST(3 AS int), CAST(1 AS int)),
(CAST('Spark SQL' AS string), CAST(NULL AS int), CAST(1 AS int)),
(CAST('Spark SQL' AS string), CAST(3 AS int), CAST(NULL AS int));

SELECT substr(col1, -10, 3)
FROM VALUES
(CAST('abc' AS string));

SELECT substring(CAST('Spark SQL' AS BINARY), CAST(5 AS int));

SELECT substring(CAST('Spark SQL' AS BINARY), CAST(3 AS int), CAST(1 AS int));

SELECT substring(CAST('Spark SQL' AS BINARY), CAST(0 AS int));

SELECT substring(CAST('Spark SQL' AS BINARY), -CAST(3 AS int));

SELECT substring(CAST('Spark SQL' AS BINARY), -CAST(3 AS int), CAST(2 AS int));

SELECT substring(CAST('Spark SQL' AS BINARY), CAST(2 AS int), CAST(700 AS int));

SELECT character_length(substring(CAST('Spark SQL' AS BINARY), CAST(30 AS int)));

SELECT substring(CAST('Spark SQL' AS BINARY), -CAST(30 AS int));

SELECT character_length(substring(CAST('Spark SQL' AS BINARY), CAST(3 AS int), -CAST(1 AS int)));

SELECT character_length(substring(CAST('Spark SQL' AS BINARY), CAST(3 AS int), CAST(0 AS int)));

SELECT substring(CAST('Spark SQL' AS BINARY), CAST(NULL AS int));

SELECT substring(CAST(NULL AS BINARY), CAST(5 AS int));

SELECT substring(CAST('Spark SQL' AS BINARY), CAST(NULL AS int), CAST(1 AS int));

SELECT substring(CAST('Spark SQL' AS BINARY), CAST(3 AS int), CAST(NULL AS int));

SELECT substring(CAST('Spark SQL' AS BINARY), CAST(3 AS int), CAST(2 AS int)),
       arrow_typeof(substring(CAST('Spark SQL' AS BINARY), CAST(3 AS int), CAST(2 AS int)));

SELECT substring(CAST('Spark SQL' AS BINARY), CAST(3 AS int), CAST(2 AS int)),
       arrow_typeof(substring(CAST('Spark SQL' AS BINARY), CAST(3 AS int), CAST(2 AS int)));

SELECT substring(CAST('Spark SQL' AS BINARY), CAST(3 AS int), CAST(2 AS int)),
       arrow_typeof(substring(CAST('Spark SQL' AS BINARY), CAST(3 AS int), CAST(2 AS int)));

SELECT substring(X'ff00aabb1122', CAST(2 AS int), CAST(3 AS int));

SELECT substring(X'ff00aabb1122', -CAST(2 AS int), CAST(2 AS int));

SELECT substr(CAST('Spark SQL' AS BINARY), CAST(5 AS int));

SELECT substr(CAST('Spark SQL' AS BINARY), CAST(3 AS int), CAST(1 AS int));

SELECT substring(col1, col2, col3),
       character_length(substring(col1, col2, col3))
FROM VALUES
(CAST('Spark SQL' AS BINARY), -CAST(3 AS int), CAST(2 AS int)),
(CAST('Spark SQL' AS BINARY), CAST(3 AS int), CAST(1 AS int)),
(CAST('Spark SQL' AS BINARY), CAST(3 AS int), CAST(700 AS int)),
(CAST('Spark SQL' AS BINARY), CAST(3 AS int), -CAST(1 AS int)),
(CAST('Spark SQL' AS BINARY), CAST(3 AS int), CAST(0 AS int)),
(CAST('Spark SQL' AS BINARY), CAST(300 AS int), CAST(3 AS int)),
(CAST('Spark SQL' AS BINARY), -CAST(300 AS int), CAST(3 AS int)),
(CAST(NULL AS BINARY), CAST(3 AS int), CAST(1 AS int)),
(CAST('Spark SQL' AS BINARY), CAST(NULL AS int), CAST(1 AS int)),
(CAST('Spark SQL' AS BINARY), CAST(3 AS int), CAST(NULL AS int));

SELECT substring(col1, CAST(NULL AS int)), substring(col1, CAST(2 AS int), CAST(NULL AS int))
FROM VALUES (CAST('Spark SQL' AS string)), (CAST(NULL AS string));
