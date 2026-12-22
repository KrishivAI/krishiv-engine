--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

CREATE TEMPORARY VIEW test_is_valid_utf8 AS SELECT CAST(value AS STRING) AS value FROM (VALUES
  (CAST('Hello, world!' AS STRING)),
  (CAST('Spark' AS STRING)),
  (CAST('DataFusion' AS STRING)),
  (CAST('ASCII only 123 !@#' AS STRING)),
  (CAST(NULL AS STRING))) AS __slt_values(value);

SELECT is_valid_utf8(value) FROM test_is_valid_utf8;

SELECT is_valid_utf8(CAST(NULL AS string));

SELECT is_valid_utf8(CAST('Hello, world!' AS string));

SELECT is_valid_utf8(CAST('😀🎉✨' AS string));

SELECT is_valid_utf8(CAST('' AS string));

SELECT is_valid_utf8(CAST('ASCII only 123 !@#' AS string));

SELECT is_valid_utf8(CAST(x'C2A9' AS BINARY));

SELECT is_valid_utf8(CAST(x'C2AE' AS BINARY));

SELECT is_valid_utf8(CAST(x'E282AC' AS BINARY));

SELECT is_valid_utf8(CAST(x'E284A2' AS BINARY));

SELECT is_valid_utf8(CAST(x'F09F9880' AS BINARY));

SELECT is_valid_utf8(CAST(x'F09F8E89' AS BINARY));

SELECT is_valid_utf8(CAST(x'80' AS BINARY));

SELECT is_valid_utf8(CAST(x'BF' AS BINARY));

SELECT is_valid_utf8(CAST(x'808080' AS BINARY));

SELECT is_valid_utf8(CAST(x'C2' AS BINARY));

SELECT is_valid_utf8(CAST(x'E2' AS BINARY));

SELECT is_valid_utf8(CAST(x'F0' AS BINARY));

SELECT is_valid_utf8(CAST(x'E282' AS BINARY));

SELECT is_valid_utf8(CAST(x'C081' AS BINARY));

SELECT is_valid_utf8(CAST(x'E08080' AS BINARY));

SELECT is_valid_utf8(CAST(x'F0808080' AS BINARY));

SELECT is_valid_utf8(CAST(x'FE' AS BINARY));

SELECT is_valid_utf8(CAST(x'FF' AS BINARY));

SELECT is_valid_utf8(CAST(x'61C262' AS BINARY));

SELECT is_valid_utf8(CAST(x'41BF42' AS BINARY));

SELECT is_valid_utf8(CAST(x'ED9FBF' AS BINARY));

SELECT is_valid_utf8(CAST(x'EDA080' AS BINARY));

SELECT is_valid_utf8(CAST(x'EDBFBF' AS BINARY));

SELECT is_valid_utf8(CAST(x'F48FBFBF' AS BINARY));

SELECT is_valid_utf8(CAST(x'F4908080' AS BINARY));

SELECT is_valid_utf8(CAST(x'6162C2A963' AS BINARY));

SELECT is_valid_utf8(CAST(x'6162806364' AS BINARY));

SELECT is_valid_utf8(CAST(x'610062' AS BINARY));

SELECT is_valid_utf8(CAST(x'' AS BINARY));
