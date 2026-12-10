--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT factorial(CAST(5 AS INT));

SELECT factorial(a)
FROM VALUES
    (-CAST(1 AS INT)),
    (CAST(0 AS INT)), (CAST(1 AS INT)), (CAST(2 AS INT)), (CAST(3 AS INT)), (CAST(4 AS INT)), (CAST(5 AS INT)), (CAST(6 AS INT)), (CAST(7 AS INT)), (CAST(8 AS INT)), (CAST(9 AS INT)), (CAST(10 AS INT)),
    (CAST(11 AS INT)), (CAST(12 AS INT)), (CAST(13 AS INT)), (CAST(14 AS INT)), (CAST(15 AS INT)), (CAST(16 AS INT)), (CAST(17 AS INT)), (CAST(18 AS INT)), (CAST(19 AS INT)), (CAST(20 AS INT)),
    (CAST(21 AS INT)),
    (NULL) AS t(a);

SELECT factorial(5) AS i64_literal,
       factorial(CAST(5 AS TINYINT)) AS i8,
       factorial(CAST(5 AS SMALLINT)) AS i16,
       factorial(CAST(5 AS BIGINT)) AS i64,
       factorial(NULL) AS null_input;

SELECT factorial(a) FROM VALUES (-CAST(1 AS BIGINT)), (CAST(0 AS BIGINT)), (CAST(20 AS BIGINT)), (CAST(21 AS BIGINT)), (NULL) AS t(a);
