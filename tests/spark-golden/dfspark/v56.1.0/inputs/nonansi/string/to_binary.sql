--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT to_binary(CAST('abc' AS string), CAST('utf-8' AS string));

SELECT to_binary(CAST('abc' AS string), CAST('UTF8' AS string));

SELECT to_binary(CAST('abc' AS string), CAST('utf8' AS string));

SELECT to_binary(CAST('é' AS string), CAST('utf-8' AS string));

SELECT to_binary(CAST('537061726b' AS string));

SELECT to_binary(CAST('537061726b' AS string), CAST('hex' AS string));

SELECT to_binary(CAST('f' AS string), CAST('hex' AS string));

SELECT to_binary(CAST('U3Bhcms=' AS string), CAST('base64' AS string));

SELECT to_binary(CAST('U3Bh cms=' AS string), CAST('base64' AS string));

SELECT to_binary(CAST('U3Bhcms' AS string), CAST('base64' AS string));

SELECT CAST(to_binary(CAST('' AS string), CAST('hex' AS string)) AS STRING);

SELECT CAST(to_binary(CAST('' AS string), CAST('utf-8' AS string)) AS STRING);

SELECT CAST(to_binary(CAST('' AS string), CAST('base64' AS string)) AS STRING);

SELECT to_binary(CAST(NULL AS string), CAST('hex' AS string));

SELECT to_binary(CAST('abc' AS string), CAST(NULL AS string));

SELECT to_binary(a, CAST('utf-8' AS string)) FROM (VALUES (CAST('abc' AS string)), (NULL), ('déf')) AS t(a);

SELECT to_binary(CAST('zz' AS string), CAST('hex' AS string));

SELECT to_binary(CAST('a!' AS string), CAST('base64' AS string));

SELECT to_binary(CAST('abc' AS string), CAST('invalidFormat' AS string));

SELECT to_binary(a, CAST('hex' AS string)) FROM (VALUES (CAST('4142' AS string)), ('zz')) AS t(a);
