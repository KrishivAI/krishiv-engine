--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT bitmap_bucket_number(CAST(1 AS TINYINT));

SELECT bitmap_bucket_number(CAST(127 AS TINYINT));

SELECT bitmap_bucket_number(CAST(-1 AS TINYINT));

SELECT bitmap_bucket_number(CAST(-64 AS TINYINT));

SELECT bitmap_bucket_number(CAST(-65 AS TINYINT));

SELECT bitmap_bucket_number(CAST(1 AS SMALLINT));

SELECT bitmap_bucket_number(CAST(257 AS SMALLINT));

SELECT bitmap_bucket_number(CAST(32767 AS SMALLINT));

SELECT bitmap_bucket_number(CAST(-1 AS SMALLINT));

SELECT bitmap_bucket_number(CAST(-256 AS SMALLINT));

SELECT bitmap_bucket_number(CAST(1 AS INT));

SELECT bitmap_bucket_number(CAST(65537 AS INT));

SELECT bitmap_bucket_number(CAST(2147483647 AS INT));

SELECT bitmap_bucket_number(CAST(-1 AS INT));

SELECT bitmap_bucket_number(CAST(-65536 AS INT));

SELECT bitmap_bucket_number(CAST(1 AS BIGINT));

SELECT bitmap_bucket_number(CAST(4294967297 AS BIGINT));

SELECT bitmap_bucket_number(CAST(9223372036854775807 AS BIGINT));

SELECT bitmap_bucket_number(CAST(-1 AS BIGINT));

SELECT bitmap_bucket_number(CAST(-4294967296 AS BIGINT));

SELECT bitmap_bucket_number(CAST(-9223372036854775808 AS BIGINT));
