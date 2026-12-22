--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT unhex('537061726B2053514C');

SELECT CAST(unhex('537061726B2053514C') AS STRING);

SELECT unhex('616263');

SELECT CAST(unhex('616263') AS STRING);

SELECT unhex(a) FROM VALUES ('1A2B3'), ('1'), ('ABC'), ('123') AS t(a);

SELECT unhex(NULL);

SELECT unhex('GGHH');

SELECT CAST(unhex('') AS STRING);

SELECT unhex(a) FROM VALUES ('4a4B4c'), ('F'), ('A'), ('AbCdEf'), ('123abc'), ('41 42'), ('00'), ('FF') AS t(a);

CREATE TEMPORARY VIEW t_large_utf8 AS VALUES (CAST('414243' AS STRING)), (NULL);

SELECT unhex(col1) FROM t_large_utf8;

CREATE TEMPORARY VIEW t_utf8view AS VALUES (CAST('414243' AS STRING)), (NULL);

SELECT unhex(col1) FROM t_utf8view;
