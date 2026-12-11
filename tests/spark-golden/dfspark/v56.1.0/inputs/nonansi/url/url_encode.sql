--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT url_encode('https://spark.apache.org');

SELECT url_encode(CAST('https://spark.apache.org' AS STRING));

SELECT url_encode(CAST('https://spark.apache.org' AS STRING));

SELECT url_encode('aZ09.-*_ ~/');
