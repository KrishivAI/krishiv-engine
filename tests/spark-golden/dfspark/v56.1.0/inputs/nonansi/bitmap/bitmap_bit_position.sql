--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT bitmap_bit_position(CAST(1 AS TINYINT));

SELECT bitmap_bit_position(CAST(3 AS TINYINT));

SELECT bitmap_bit_position(CAST(7 AS TINYINT));

SELECT bitmap_bit_position(CAST(15 AS TINYINT));

SELECT bitmap_bit_position(CAST(-1 AS TINYINT));

SELECT bitmap_bit_position(CAST(256 AS SMALLINT));

SELECT bitmap_bit_position(CAST(1024 AS SMALLINT));

SELECT bitmap_bit_position(CAST(-32768 AS SMALLINT));

SELECT bitmap_bit_position(CAST(16384 AS SMALLINT));

SELECT bitmap_bit_position(CAST(-1 AS SMALLINT));

SELECT bitmap_bit_position(CAST(65536 AS INT));

SELECT bitmap_bit_position(CAST(1048576 AS INT));

SELECT bitmap_bit_position(CAST(-2147483648 AS INT));

SELECT bitmap_bit_position(CAST(1073741824 AS INT));

SELECT bitmap_bit_position(CAST(-1 AS INT));

SELECT bitmap_bit_position(CAST(4294967296 AS BIGINT));

SELECT bitmap_bit_position(CAST(-1 AS BIGINT));

SELECT bitmap_bit_position(CAST(-9223372036854775808 AS BIGINT));

SELECT bitmap_bit_position(CAST(9223372036854775807 AS BIGINT));
