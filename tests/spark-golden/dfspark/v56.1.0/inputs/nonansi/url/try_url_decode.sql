--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT try_url_decode('https%3A%2F%2Fspark.apache.org');

SELECT try_url_decode(CAST('https%3A%2F%2Fspark.apache.org' AS STRING));

SELECT try_url_decode(CAST('https%3A%2F%2Fspark.apache.org' AS STRING));

SELECT try_url_decode('%E4%BD%A0%E5%A5%BD');

SELECT try_url_decode('');

SELECT try_url_decode(CAST(NULL AS string));

SELECT try_url_decode(url_encode('Spark SQL ~!@#$%^&*()'));

SELECT try_url_decode('Spark+SQL%21');

SELECT try_url_decode(CAST('https%3%2F%2Fspark.apache.org' AS string));

SELECT hex(try_url_decode(CAST('%FF' AS string)));

SELECT hex(try_url_decode(CAST('%ED%A0%80' AS string)));
