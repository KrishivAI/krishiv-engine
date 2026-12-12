--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT date_add(CAST('2016-07-30' AS date), CAST(1 AS int));

SELECT date_add(CAST('2016-07-30' AS date), CAST(1 AS TINYINT));

SELECT date_add(CAST('2016-07-30' AS date), CAST(1 AS TINYINT));

SELECT date_add(CAST('2016-07-30' AS date), CAST(0 AS int));

SELECT CAST(date_add(CAST('2016-07-30' AS date), CAST(2147483647 AS int)) AS int);

SELECT CAST(date_add(CAST('1969-01-01' AS date), CAST(2147483647 AS int)) AS int);

SELECT date_add(CAST('2016-07-30' AS date), CAST(100000 AS int));

SELECT date_add(CAST('2016-07-30' AS date), -CAST(5 AS int));

SELECT date_add(CAST(NULL AS date), CAST(1 AS int));

SELECT date_add(CAST('2016-07-30' AS date), CAST(NULL AS int));

SELECT date_add(CAST(NULL AS date), CAST(NULL AS int));

SELECT date_add('2024-01-01', CAST(1 AS INT));

SELECT date_add(DATE '2024-01-01', 1);

SELECT date_add(col1, CAST(NULL AS int))
FROM VALUES (DATE '2024-01-01'), (NULL);
