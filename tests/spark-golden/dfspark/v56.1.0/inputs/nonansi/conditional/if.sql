--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT if(true, 'yes', 'no');

SELECT if(false, 'yes', 'no');

SELECT if(1 < 2, 'a', 'b');

SELECT if(1 > 2, 'a', 'b');

SELECT if(true, 10, 20);

SELECT if(false, 10, 20);

SELECT if(true, 100, 200);

SELECT if(true, 1.5, 2.5);

SELECT if(false, 1.5, 2.5);

SELECT if(true, 'hello', 'world');

SELECT if(false, 'hello', 'world');

SELECT if(NULL, 'yes', 'no');

SELECT if(NOT NULL, 'yes', 'no');

SELECT if(true, NULL, 'no');

SELECT if(false, 'yes', NULL);

SELECT if(true, NULL, NULL);

SELECT if(true, 10, 20.5);

SELECT if(false, 10, 20.5);

SELECT if(true, 10.5, 20);

SELECT if(false, 10.5, 20);

SELECT if(1, 10.5, 20);

SELECT if('x', 10.5, 20);

SELECT v, IF(v < 0, 10/0, 1) FROM (VALUES (1), (2)) t(v);

SELECT IF(true, 1 / 1, 1 / 0);
