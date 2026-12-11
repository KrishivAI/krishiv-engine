--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT base64(CAST('Spark SQL' AS string));

SELECT base64(CAST('Spark SQ' AS string));

SELECT base64(CAST('Spark S' AS string));

SELECT base64(CAST('Spark SQL' AS BINARY));

SELECT base64(CAST(NULL AS string));

SELECT base64(CAST(NULL AS BINARY));

SELECT base64(col1)
FROM VALUES
(CAST('Spark SQL' AS BINARY)),
(CAST('Spark SQ' AS BINARY)),
(CAST('Spark S' AS BINARY)),
(CAST(NULL AS BINARY));

SELECT base64(CAST(12 AS integer));

SELECT CAST(unbase64(CAST('U3BhcmsgU1FM' AS string)) AS STRING);

SELECT CAST(unbase64(CAST('U3BhcmsgU1E=' AS string)) AS STRING);

SELECT CAST(unbase64(CAST('U3BhcmsgUw==' AS string)) AS STRING);

SELECT CAST(unbase64(CAST('U3BhcmsgU1FM' AS BINARY)) AS STRING);

SELECT unbase64(CAST(NULL AS string));

SELECT unbase64(CAST(NULL AS BINARY));

SELECT CAST(unbase64(col1) AS STRING)
FROM VALUES
(CAST('U3BhcmsgU1FM' AS string)),
(CAST('U3BhcmsgU1E=' AS string)),
(CAST('U3BhcmsgUw==' AS string)),
(CAST(NULL AS string));

SELECT hex(unbase64(CAST('123' AS string)));

SELECT hex(unbase64(CAST('123' AS BINARY)));

SELECT hex(unbase64(col1))
FROM VALUES
(CAST('12' AS string)),
(CAST('YQ' AS string)),
(CAST('YW Jj' AS string)),
(CAST('YWJj!!' AS string)),
(CAST('YWJj ZGVm' AS string)),
(CAST('!!!!' AS string)),
(CAST('' AS string)),
(CAST(NULL AS string));

SELECT arrow_typeof(unbase64(col1)), unbase64(col1)
FROM VALUES
(CAST(X'59513D3D' AS BINARY)),
(CAST(NULL AS BINARY));

SELECT unbase64(CAST('Y' AS string));

SELECT unbase64(CAST('YWJjZ' AS BINARY));

SELECT unbase64(CAST('YQ=' AS string));

SELECT unbase64(CAST('YQ==YQ==' AS string));

SELECT unbase64(CAST(12 AS integer));

SELECT CAST(unbase64(CAST('U3BhcmsgU1FM' AS STRING)) AS STRING);

SELECT CAST(unbase64(CAST('U3BhcmsgU1FM' AS STRING)) AS STRING);

SELECT CAST(unbase64(CAST('U3BhcmsgU1FM' AS BINARY)) AS STRING);

SELECT CAST(unbase64(CAST('U3BhcmsgU1FM' AS BINARY)) AS STRING);

SELECT arrow_typeof(unbase64(CAST('YQ==' AS STRING))), arrow_typeof(unbase64(CAST('YQ==' AS STRING))), arrow_typeof(unbase64(CAST('YQ==' AS BINARY))), arrow_typeof(unbase64(CAST('YQ==' AS BINARY)));

SELECT unbase64(CAST(NULL AS STRING));

SELECT unbase64(CAST(NULL AS STRING));

SELECT unbase64(CAST(NULL AS BINARY));

SELECT unbase64(CAST(NULL AS BINARY));

SELECT CAST(unbase64(col1) AS STRING)
FROM VALUES
(CAST('U3BhcmsgU1FM' AS STRING)),
(CAST('U3BhcmsgU1E=' AS STRING)),
(CAST(NULL AS STRING));

SELECT CAST(unbase64(col1) AS STRING)
FROM VALUES
(CAST('U3BhcmsgU1FM' AS STRING)),
(CAST('U3BhcmsgU1E=' AS STRING)),
(CAST(NULL AS STRING));

SELECT CAST(unbase64(col1) AS STRING)
FROM VALUES
(CAST('U3BhcmsgU1FM' AS BINARY)),
(CAST('U3BhcmsgU1E=' AS BINARY)),
(CAST(NULL AS BINARY));

SELECT CAST(unbase64(col1) AS STRING)
FROM VALUES
(CAST('U3BhcmsgU1FM' AS BINARY)),
(CAST('U3BhcmsgU1E=' AS BINARY)),
(CAST(NULL AS BINARY));

SELECT unbase64(CAST('YQ= =' AS string));

SELECT unbase64(CAST('YQ= =' AS BINARY));

SELECT hex(unbase64(CAST('YQ ==' AS string)));

SELECT hex(unbase64(CAST('YQ-_' AS string)));

SELECT hex(unbase64(CAST('YQ-_' AS BINARY)));

SELECT hex(unbase64(CAST('YQ-_' AS STRING)));

SELECT hex(unbase64(CAST('YQ-_' AS STRING)));

SELECT hex(unbase64(CAST('YQ-_' AS BINARY)));

SELECT hex(unbase64(CAST('YQ+/' AS string)));

SELECT hex(unbase64(X'59574A6A0D0A5A47566D'));

SELECT hex(unbase64(CAST('YQ==  ' AS string)));

SELECT hex(unbase64(CAST('YQ===' AS string)));

SELECT hex(unbase64(CAST('YQ==!!' AS string)));

SELECT unbase64(CAST('YQ== YQ' AS string));

SELECT hex(unbase64(CAST('YéQ' AS string)));

SELECT hex(unbase64(X'59C3A951'));

SELECT hex(unbase64(X'59E951'));
