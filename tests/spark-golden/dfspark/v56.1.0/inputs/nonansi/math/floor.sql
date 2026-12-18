--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT floor(1.1), arrow_typeof(floor(1.1));

SELECT floor(-1.1), arrow_typeof(floor(-1.1));

SELECT floor(0.0), arrow_typeof(floor(0.0));

SELECT floor(CAST(1.5 AS FLOAT)), arrow_typeof(floor(CAST(1.5 AS FLOAT)));

SELECT floor(CAST(-1.5 AS FLOAT)), arrow_typeof(floor(CAST(-1.5 AS FLOAT)));

SELECT floor(CAST(5 AS TINYINT)), arrow_typeof(floor(CAST(5 AS TINYINT)));

SELECT floor(CAST(-5 AS SMALLINT)), arrow_typeof(floor(CAST(-5 AS SMALLINT)));

SELECT floor(CAST(1000 AS INT)), arrow_typeof(floor(CAST(1000 AS INT)));

SELECT floor(CAST(-1000 AS BIGINT)), arrow_typeof(floor(CAST(-1000 AS BIGINT)));

SELECT floor(CAST(123.45 AS DECIMAL(5, 2))), arrow_typeof(floor(CAST(123.45 AS DECIMAL(5, 2))));

SELECT floor(CAST(-123.45 AS DECIMAL(5, 2))), arrow_typeof(floor(CAST(-123.45 AS DECIMAL(5, 2))));

SELECT floor(CAST(123 AS DECIMAL(10, 0))), arrow_typeof(floor(CAST(123 AS DECIMAL(10, 0))));

SELECT floor(CAST(NULL AS double)), arrow_typeof(floor(CAST(NULL AS double)));

CREATE TEMPORARY VIEW floor_test AS SELECT CAST(f64_col AS DOUBLE) AS f64_col, CAST(f32_col AS FLOAT) AS f32_col, CAST(i32_col AS INT) AS i32_col, CAST(dec_col AS DECIMAL(5,2)) AS dec_col FROM (VALUES
    (1.1, 1.5, 5, 123.45),
    (-1.1, -1.5, -5, -123.45),
    (0.0, 0.0, 0, 125.00),
    (NULL, NULL, NULL, NULL)) AS __slt_values(f64_col, f32_col, i32_col, dec_col);

SELECT floor(f64_col) FROM floor_test;

SELECT floor(f32_col) FROM floor_test;

SELECT floor(i32_col) FROM floor_test;

SELECT floor(dec_col) FROM floor_test;

SELECT
    arrow_typeof(floor(f64_col)),
    arrow_typeof(floor(f32_col)),
    arrow_typeof(floor(i32_col)),
    arrow_typeof(floor(dec_col))
FROM floor_test LIMIT 1;

DROP VIEW floor_test;

SELECT floor(CAST(1.9 AS DOUBLE)), floor(-CAST(1.9 AS DOUBLE));

SELECT floor(CAST(1.9 AS FLOAT)), floor(-CAST(1.9 AS FLOAT));

SELECT floor(CAST(127 AS TINYINT)), floor(CAST(-128 AS TINYINT)), floor(CAST(NULL AS TINYINT));

SELECT floor(CAST(9223372036854775807 AS BIGINT)), floor(CAST(-9223372036854775808 AS BIGINT));

SELECT floor(CAST(NULL AS DECIMAL(5,2))), arrow_typeof(floor(CAST(NULL AS DECIMAL(5,2))));

SELECT floor(a) FROM (VALUES (CAST(123.45 AS DECIMAL(5,2))), (CAST(125.00 AS DECIMAL(5,2))), (-CAST(129.99 AS DECIMAL(5,2))), (CAST(NULL AS DECIMAL(5,2)))) AS t(a);

SELECT floor(a), arrow_typeof(floor(a))
FROM (VALUES (CAST(123 AS DECIMAL(10,0))), (-CAST(456 AS DECIMAL(10,0))), (CAST(NULL AS DECIMAL(10,0)))) AS t(a);

SELECT floor(CAST(56.7 AS DECIMAL(3,1))), arrow_typeof(floor(CAST(56.7 AS DECIMAL(3,1))));

SELECT floor(-CAST(56.7 AS DECIMAL(3,1))), arrow_typeof(floor(-CAST(56.7 AS DECIMAL(3,1))));

SELECT floor(CAST('NaN' AS DOUBLE)), floor(CAST('Infinity' AS DOUBLE)), floor(CAST('-Infinity' AS DOUBLE));

SELECT floor(CAST('NaN' AS FLOAT)), floor(CAST('Infinity' AS FLOAT)), floor(CAST('-Infinity' AS FLOAT));

SELECT floor(a) FROM (VALUES (CAST('NaN' AS DOUBLE)), (CAST('Infinity' AS DOUBLE)), (CAST('-Infinity' AS DOUBLE)), (CAST(NULL AS DOUBLE))) AS t(a);

SELECT floor(CAST(32767 AS SMALLINT)), floor(CAST(-32768 AS SMALLINT)), floor(CAST(NULL AS SMALLINT));

SELECT floor(CAST(2147483647 AS INT)), floor(CAST(-2147483648 AS INT)), floor(CAST(NULL AS INT));

SELECT floor(CAST(1e20 AS DOUBLE)), floor(-CAST(1e20 AS DOUBLE));

SELECT floor(CAST(1e20 AS FLOAT)), floor(-CAST(1e20 AS FLOAT));

SELECT floor(-CAST(0.0 AS DOUBLE)) AS f64, floor(-CAST(0.0 AS FLOAT)) AS f32;

SELECT floor(-CAST(1e-300 AS DOUBLE));

SELECT floor(CAST(0.5 AS DECIMAL(38,38))), arrow_typeof(floor(CAST(0.5 AS DECIMAL(38,38))));

SELECT floor(CAST(0.49 AS DECIMAL(3,2))), floor(-CAST(0.49 AS DECIMAL(3,2)));
