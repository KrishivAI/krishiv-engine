--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT encode(CAST('Spark SQL' AS string), CAST('utf-8' AS string));

SELECT encode(CAST('Hello' AS string), CAST('us-ascii' AS string));

SELECT encode(CAST('naïve' AS string), CAST('iso-8859-1' AS string));

SELECT encode(CAST('AB' AS string), CAST('utf-16be' AS string));

SELECT encode(CAST('AB' AS string), CAST('utf-16le' AS string));

SELECT encode(CAST('Spark SQL' AS string), CAST('utf-16' AS string));

SELECT encode(CAST('A' AS string), CAST('utf-32be' AS string));

SELECT encode(CAST('AB' AS string), CAST('utf-32le' AS string));

SELECT encode(CAST('A' AS string), CAST('utf-32' AS string));

SELECT encode(CAST('hello' AS string), CAST('Utf-8' AS string));

SELECT encode(CAST('é' AS string), CAST('us-ascii' AS string));

SELECT encode(CAST('Ā' AS string), CAST('iso-8859-1' AS string));

SELECT encode(CAST('😀' AS string), CAST('utf-8' AS string));

SELECT encode(CAST('😀' AS string), CAST('utf-16be' AS string));

SELECT encode(CAST('😀' AS string), CAST('utf-16le' AS string));

SELECT encode(CAST('😀' AS string), CAST('utf-16' AS string));

SELECT octet_length(encode(CAST('' AS string), CAST('utf-16' AS string)));

SELECT octet_length(encode(s, 'utf-16')), octet_length(encode(s, 'utf-16le')) FROM (VALUES (''), ('a')) t(s);

SELECT encode(CAST('a' AS string), CAST('utf-16' AS string));

SELECT encode(CAST('😀' AS string), CAST('utf-32be' AS string));

SELECT encode(CAST('😀' AS string), CAST('utf-32le' AS string));

SELECT encode(CAST('😀' AS string), CAST('utf-32' AS string));

SELECT encode(CAST(s AS STRING), CAST('utf-8' AS string)) FROM (VALUES (CAST('foo' AS string)), (CAST('bar' AS string))) AS t(s);

SELECT encode(CAST('Hello' AS BINARY), CAST('utf-8' AS string));

SELECT encode(CAST('Hello' AS BINARY), CAST('utf-8' AS string));

SELECT encode(CAST('Hello' AS BINARY), CAST('utf-8' AS string));

SELECT encode(X'FEFF00610073', CAST('utf-8' AS string));

SELECT encode(X'ff', CAST('us-ascii' AS string));

SELECT encode(CAST(NULL AS string), CAST('utf-8' AS string));

SELECT encode(CAST(NULL AS string), CAST('bogus' AS string));

SELECT encode(a, CAST('bogus' AS string)) FROM VALUES (CAST(NULL AS STRING)) t(a);

SELECT encode(a, CAST('bogus' AS string)) FROM (SELECT CAST('test' AS string) AS a WHERE false);

SELECT encode(CAST('' AS string), CAST('bogus' AS string));

SELECT encode(CAST('hello' AS string), CAST('bogus' AS string));

SELECT encode(s, CAST('utf-8' AS string)) FROM (VALUES (CAST('hello' AS string)), (CAST(NULL AS string)), (CAST('world' AS string))) AS t(s);

SELECT encode(CAST('hello' AS string), CAST(NULL AS string));

SELECT encode(a, b) FROM VALUES (X'0a', 'US-ASCII'), (X'deadbeef', NULL) AS t(a, b);

SELECT encode(a, b) FROM VALUES (X'0a', 'US-ASCII'), (X'deadbeef', 'UTF-16be') AS t(a, b);

SELECT encode(CAST('hello' AS string), CAST('EBCDIC' AS string));

SELECT encode();
