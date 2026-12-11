--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT width_bucket(-0.9, 5.2, 0.5, 2);

SELECT width_bucket(-2.1, 1.3, 3.4, 3);

SELECT width_bucket(5.3, 0.2, 10.6, 5);

SELECT width_bucket(8.1, 0.0, 5.7, 4);

SELECT width_bucket(INTERVAL '0' DAY, INTERVAL '0' DAY, INTERVAL '10' DAY, 10);

SELECT width_bucket(INTERVAL '0' YEAR, INTERVAL '0' YEAR, INTERVAL '10' YEAR, 10);

SELECT width_bucket(INTERVAL '1' DAY, INTERVAL '0' DAY, INTERVAL '10' DAY, 10);

SELECT width_bucket(INTERVAL '1' YEAR, INTERVAL '0' YEAR, INTERVAL '10' YEAR, 10);

SELECT width_bucket(0.0, 10.0, 0.0, 5);

SELECT width_bucket(10.0, 0.0, 10.0, 5);

SELECT width_bucket(10.0, 0.0, 0.0, 5);

SELECT width_bucket(10.0, 0.0, 0.0, 5);

SELECT width_bucket(5.0, 0.0, 10.0, 0);

SELECT width_bucket(CAST('NaN' AS DOUBLE),5.0, 0.0, 5);

SELECT width_bucket(5.0, CAST('NaN' AS DOUBLE), 0.0, 5);

SELECT width_bucket(5.0, 0.0, CAST('NaN' AS DOUBLE), 5);

SELECT width_bucket(INTERVAL '1' YEAR, INTERVAL '5' YEAR, INTERVAL '5' YEAR, 10);
