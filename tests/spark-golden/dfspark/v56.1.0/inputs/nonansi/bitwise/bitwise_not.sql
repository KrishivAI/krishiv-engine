--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT bitwise_not(CAST(0 AS int));

SELECT bitwise_not(CAST(1 AS int));

SELECT bitwise_not(CAST(7 AS int));

SELECT bitwise_not(CAST(15 AS int));

SELECT bitwise_not(CAST(255 AS int));

SELECT bitwise_not(CAST(1023 AS int));

SELECT bitwise_not(-CAST(1 AS int));

SELECT bitwise_not(-CAST(2 AS int));

SELECT bitwise_not(-CAST(3 AS int));

SELECT bitwise_not(CAST(0 AS TINYINT));

SELECT bitwise_not(CAST(15 AS TINYINT));

SELECT bitwise_not(CAST(-1 AS TINYINT));

SELECT bitwise_not(CAST(0 AS SMALLINT));

SELECT bitwise_not(CAST(255 AS SMALLINT));

SELECT bitwise_not(CAST(-1 AS SMALLINT));

SELECT bitwise_not(CAST(0 AS INT));

SELECT bitwise_not(CAST(255 AS INT));

SELECT bitwise_not(CAST(-1 AS INT));

SELECT bitwise_not(CAST(0 AS BIGINT));

SELECT bitwise_not(CAST(255 AS BIGINT));

SELECT bitwise_not(CAST(-1 AS BIGINT));

SELECT bitwise_not(CAST(NULL AS INT));

SELECT bitwise_not(CAST(NULL AS TINYINT));

SELECT bitwise_not(CAST(NULL AS BIGINT));

SELECT bitwise_not(CAST(0 AS INT)) as zero_not;

SELECT bitwise_not(CAST(1 AS INT)) as one_not;

SELECT bitwise_not(CAST(2 AS INT)) as two_not;

SELECT bitwise_not(CAST(3 AS INT)) as three_not;

SELECT bitwise_not(CAST(4 AS INT)) as four_not;

SELECT bitwise_not(CAST(5 AS INT)) as five_not;

SELECT bitwise_not(CAST(2147483647 AS INT));

SELECT bitwise_not(CAST(-2147483648 AS INT));

SELECT bitwise_not(CAST(9223372036854775807 AS BIGINT));

SELECT bitwise_not(CAST(-9223372036854775808 AS BIGINT));
