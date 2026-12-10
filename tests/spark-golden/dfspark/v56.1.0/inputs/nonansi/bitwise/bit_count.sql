--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT bit_count(CAST(0 AS int));

SELECT bit_count(CAST(1 AS int));

SELECT bit_count(CAST(7 AS int));

SELECT bit_count(CAST(15 AS int));

SELECT bit_count(CAST(255 AS int));

SELECT bit_count(CAST(1023 AS int));

SELECT bit_count(-CAST(1 AS int));

SELECT bit_count(-CAST(2 AS int));

SELECT bit_count(-CAST(3 AS int));

SELECT bit_count(CAST(0 AS TINYINT));

SELECT bit_count(CAST(15 AS TINYINT));

SELECT bit_count(CAST(-1 AS TINYINT));

SELECT bit_count(CAST(0 AS SMALLINT));

SELECT bit_count(CAST(255 AS SMALLINT));

SELECT bit_count(CAST(-1 AS SMALLINT));

SELECT bit_count(CAST(0 AS BIGINT));

SELECT bit_count(CAST(255 AS BIGINT));

SELECT bit_count(CAST(-1 AS BIGINT));

SELECT bit_count(CAST(NULL AS INT));

SELECT bit_count(CAST(NULL AS TINYINT));

SELECT bit_count(CAST(0 AS INT)) as zero_count;

SELECT bit_count(CAST(1 AS INT)) as one_count;

SELECT bit_count(CAST(2 AS INT)) as two_count;

SELECT bit_count(CAST(3 AS INT)) as three_count;

SELECT bit_count(CAST(4 AS INT)) as four_count;

SELECT bit_count(CAST(5 AS INT)) as five_count;

SELECT bit_count(CAST(2147483647 AS INT));

SELECT bit_count(CAST(-2147483648 AS INT));

SELECT bit_count(CAST(9223372036854775807 AS BIGINT));

SELECT bit_count(CAST(-9223372036854775808 AS BIGINT));

SELECT bit_count(true);

SELECT bit_count(false);

SELECT bit_count(cast(null as boolean));
