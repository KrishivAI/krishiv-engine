--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT try_to_binary(CAST('abc' AS string), CAST('utf-8' AS string));

SELECT try_to_binary(CAST('a!' AS string), CAST('base64' AS string));

SELECT try_to_binary(CAST('abc' AS string), CAST('invalidFormat' AS string));

SELECT try_to_binary(CAST('537061726b' AS string));

SELECT try_to_binary(CAST('U3Bhcms=' AS string), CAST('base64' AS string));

SELECT try_to_binary(CAST('zz' AS string), CAST('hex' AS string));

SELECT try_to_binary(CAST(NULL AS string), CAST('hex' AS string));

SELECT try_to_binary(a, CAST('hex' AS string)) FROM (VALUES (CAST('4142' AS string)), ('zz')) AS t(a);
