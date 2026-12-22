--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT url_decode('https%3A%2F%2Fspark.apache.org');

SELECT url_decode(CAST('https%3A%2F%2Fspark.apache.org' AS STRING));

SELECT url_decode(CAST('https%3A%2F%2Fspark.apache.org' AS STRING));

SELECT url_decode('%E4%BD%A0%E5%A5%BD');

SELECT url_decode('');

SELECT url_decode(CAST(NULL AS string));

SELECT url_decode(url_encode('Spark SQL ~!@#$%^&*()'));

SELECT url_decode('Spark+SQL%21');

SELECT url_decode(CAST('https%3%2F%2Fspark.apache.org' AS string));

SELECT hex(url_decode(CAST('%FF' AS string)));

SELECT hex(url_decode(col1)) FROM VALUES ('a%FFb%C3%28'), ('a%C3%A9'), (NULL);

SELECT hex(url_decode(CAST('%ED%A0%80' AS string)));

SELECT hex(url_decode(CAST('%ED%A0%80a' AS string)));

SELECT hex(url_decode(CAST('%ED%A0' AS string)));

SELECT hex(url_decode(CAST('%ED%A0%80%ED%B0%80' AS string)));
