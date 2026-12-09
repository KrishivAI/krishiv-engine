--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT getbit(11, 0);

SELECT getbit(11, 2);

SELECT getbit(11, 3);

SELECT getbit(255, 7);

SELECT getbit(255, 8);

SELECT getbit(0, 0);

SELECT getbit(11, -1);

SELECT getbit(11, 64);

SELECT getbit(NULL, 0);

SELECT getbit(11, NULL);
