--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT make_valid_utf8(CAST('Spark' AS string));

SELECT make_valid_utf8(CAST('' AS string));

SELECT make_valid_utf8(CAST(NULL AS string));

SELECT make_valid_utf8(CAST(x'C3A9' AS BINARY));

SELECT make_valid_utf8(CAST(x'F0908C80' AS BINARY));

SELECT make_valid_utf8(CAST(x'ED9FBF' AS BINARY));

SELECT make_valid_utf8(CAST(x'FF' AS BINARY));

SELECT make_valid_utf8(CAST(x'C0AF' AS BINARY));

SELECT make_valid_utf8(CAST(x'F4808080' AS BINARY));

SELECT make_valid_utf8(CAST(x'EDA0BDEDB2A9' AS BINARY));

SELECT make_valid_utf8(CAST(x'F0' AS BINARY));

SELECT make_valid_utf8(CAST(x'E0' AS BINARY));

SELECT make_valid_utf8(CAST(x'F0808080' AS BINARY));

SELECT make_valid_utf8(CAST(x'61' AS BINARY));

SELECT make_valid_utf8(CAST(x'61C262' AS BINARY));
