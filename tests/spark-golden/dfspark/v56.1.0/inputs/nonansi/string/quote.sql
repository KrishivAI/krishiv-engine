--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT quote(CAST(127 AS TINYINT));

SELECT quote(CAST(-128 AS TINYINT));

SELECT quote(CAST(32767 AS SMALLINT));

SELECT quote(CAST(-32768 AS SMALLINT));

SELECT quote(CAST(2147483647 AS INT));

SELECT quote(CAST(-2147483648 AS INT));

SELECT quote(CAST(9223372036854775807 AS BIGINT));

SELECT quote(CAST(-9223372036854775808 AS BIGINT));

SELECT quote(CAST(3.14 AS FLOAT));

SELECT quote(CAST(2.718281828459045 AS DOUBLE));

SELECT quote('special chars: !@#$%^&*()');

SELECT quote('unicode: 你好, 世界');

SELECT quote('emoji: 😀🎉❤️🚀');

SELECT quote(CAST('2024-01-15' AS DATE));

SELECT quote(CAST('2024-01-15T12:30:45' AS TIMESTAMP));

SELECT quote('a''b');

SELECT quote('it''s a ''test''');

SELECT quote('''');

SELECT quote(NULL);

SELECT quote('');

SELECT quote(CAST('it''s' AS STRING));

SELECT quote(CAST('' AS STRING));

SELECT quote(CAST('it''s' AS STRING));

SELECT quote(CAST('' AS STRING));

SELECT quote(c) FROM VALUES ('a'), ('it''s'), (NULL), (''), ('x''''y') AS t(c);

SELECT quote(CAST(c AS STRING)) FROM VALUES ('a'), ('it''s'), (NULL) AS t(c);

SELECT quote(CAST(c AS STRING))
FROM VALUES ('a'), ('it''s'), (NULL), ('a value that is longer than twelve bytes and has an '' embedded quote') AS t(c);
