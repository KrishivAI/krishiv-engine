--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT ceil(-CAST(0.1 AS decimal(1,1))), arrow_typeof(ceil(-CAST(0.1 AS decimal(1,1))));

SELECT ceil(CAST(5 AS int)), arrow_typeof(ceil(CAST(5 AS int)));

SELECT ceil(CAST(125.2345 AS DOUBLE)), ceil(CAST(15.0001 AS DOUBLE)), ceil(CAST(0.1 AS DOUBLE)), ceil(-CAST(0.9 AS DOUBLE)), ceil(-CAST(1.1 AS DOUBLE)), ceil(CAST(123.0 AS DOUBLE)), ceil(CAST(NULL AS DOUBLE)), arrow_typeof(ceil(CAST(125.2345 AS DOUBLE)));

SELECT ceil(CAST(125.2345 AS FLOAT)), ceil(CAST(15.0001 AS FLOAT)), ceil(CAST(0.1 AS FLOAT)), ceil(-CAST(0.9 AS FLOAT)), ceil(-CAST(1.1 AS FLOAT)), ceil(CAST(123.0 AS FLOAT)), ceil(CAST(NULL AS FLOAT)), arrow_typeof(ceil(CAST(125.2345 AS FLOAT)));

SELECT ceil(CAST(5 AS TINYINT)), ceil(-CAST(3 AS TINYINT)), ceil(CAST(NULL AS TINYINT)), arrow_typeof(ceil(CAST(5 AS TINYINT)));

SELECT ceil(CAST(5 AS SMALLINT)), ceil(-CAST(3 AS SMALLINT)), ceil(CAST(NULL AS SMALLINT)), arrow_typeof(ceil(CAST(5 AS SMALLINT)));

SELECT ceil(CAST(5 AS INT)), ceil(-CAST(3 AS INT)), ceil(CAST(NULL AS INT)), arrow_typeof(ceil(CAST(5 AS INT)));

SELECT ceil(CAST(5 AS BIGINT)), ceil(-CAST(3 AS BIGINT)), ceil(CAST(NULL AS BIGINT)), arrow_typeof(ceil(CAST(5 AS BIGINT)));

SELECT ceil(CAST(1.50 AS DECIMAL(10, 2))), ceil(-CAST(1.50 AS DECIMAL(10, 2))), ceil(CAST(1.00 AS DECIMAL(10, 2))), arrow_typeof(ceil(CAST(1.50 AS DECIMAL(10, 2))));

SELECT ceil(-CAST(0.1 AS DECIMAL(3, 1))), ceil(CAST(NULL AS DECIMAL(10, 2))), arrow_typeof(ceil(-CAST(0.1 AS DECIMAL(3, 1))));

SELECT ceil(CAST(3.1411 AS DECIMAL(5, 4))), arrow_typeof(ceil(CAST(3.1411 AS DECIMAL(5, 4))));

SELECT ceil(CAST(5 AS DECIMAL(10, 0))), ceil(-CAST(3 AS DECIMAL(10, 0))), ceil(CAST(NULL AS DECIMAL(10, 0))), arrow_typeof(ceil(CAST(5 AS DECIMAL(10, 0))));

SELECT ceil(a) FROM (VALUES (CAST(125.2345 AS DOUBLE)), (CAST(15.0001 AS DOUBLE)), (CAST(0.1 AS DOUBLE)), (-CAST(0.9 AS DOUBLE)), (-CAST(1.1 AS DOUBLE)), (CAST(123.0 AS DOUBLE)), (CAST(NULL AS DOUBLE))) AS t(a);

SELECT ceil(a) FROM (VALUES (CAST(125.2345 AS FLOAT)), (CAST(15.0001 AS FLOAT)), (CAST(0.1 AS FLOAT)), (-CAST(0.9 AS FLOAT)), (-CAST(1.1 AS FLOAT)), (CAST(123.0 AS FLOAT)), (CAST(NULL AS FLOAT))) AS t(a);

SELECT ceil(a) FROM (VALUES (CAST(5 AS INT)), (-CAST(3 AS INT)), (CAST(NULL AS INT))) AS t(a);

SELECT ceil(a) FROM (VALUES (CAST(1.50 AS DECIMAL(10, 2))), (-CAST(1.50 AS DECIMAL(10, 2))), (CAST(1.00 AS DECIMAL(10, 2))), (CAST(NULL AS DECIMAL(10, 2)))) AS t(a);
