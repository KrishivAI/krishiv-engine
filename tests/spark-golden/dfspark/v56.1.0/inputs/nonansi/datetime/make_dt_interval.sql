--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT make_dt_interval(CAST(1 AS int), CAST(12 AS int), CAST(30 AS int), CAST(1.001001 AS decimal(7,6)));

SELECT make_dt_interval(CAST(100 AS int), NULL, CAST(3 AS int));

SELECT make_dt_interval(CAST(2 AS int));

SELECT (make_dt_interval(null, 0, 0, 0));

SELECT (make_dt_interval(0, null, 0, 0));

SELECT (make_dt_interval(0, 0, null, 0));

SELECT (make_dt_interval(0, 0, 0, null));

SELECT (make_dt_interval()) AS make_dt_interval;

SELECT (make_dt_interval(1)) AS make_dt_interval;

SELECT (make_dt_interval(1, 1)) AS make_dt_interval;

SELECT (make_dt_interval(1, 1, 1)) AS make_dt_interval;

SELECT (make_dt_interval(1, 1, 1, 1)) AS make_dt_interval;

SELECT (make_dt_interval(0, 0, 0, 0));

SELECT (make_dt_interval(-1, 24, 0, 0)) df;

SELECT (make_dt_interval(1, -24, 0, 0)) dt;

SELECT (make_dt_interval(0, 0, 0, 0.1));

SELECT MAKE_DT_INTERVAL(day) AS interval_val
FROM VALUES (1, 12, 30, 1.001001) AS t(day, hour, min, sec);

SELECT MAKE_DT_INTERVAL(day, hour) AS interval_val
FROM VALUES (1, 12, 30, 1.001001) AS t(day, hour, min, sec);

SELECT MAKE_DT_INTERVAL(day, hour, min) AS interval_val
FROM VALUES (1, 12, 30, 1.001001) AS t(day, hour, min, sec);

SELECT MAKE_DT_INTERVAL(day, hour, min, sec) AS interval_val
FROM VALUES (1, 12, 30, 1.001001) AS t(day, hour, min, sec);

SELECT MAKE_DT_INTERVAL(1, 12, 30, 1.001001);

SELECT MAKE_DT_INTERVAL(1, 12, 30, 1.001001);

SELECT make_dt_interval(1491308, 0, 0, 0);

SELECT make_dt_interval(1491309, 0, 0, 0);

SELECT make_dt_interval(1500000, 0, 0, 0);

SELECT make_dt_interval(-1500000, 0, 0, 0);

SELECT make_dt_interval(106751991, 0, 0, 0);

SELECT make_dt_interval(106751992, 0, 0, 0);

SELECT make_dt_interval(-106751991, 0, 0, 0);

SELECT make_dt_interval(-106751992, 0, 0, 0);

SELECT make_dt_interval(106751992, -24, 0, 0);

SELECT make_dt_interval(106751991, 5, -60, 0);

SELECT make_dt_interval(106751991, 4, 0, 54.775807);

SELECT make_dt_interval(-106751991, -4, 0, -54.775808);

SELECT make_dt_interval(106751991, 4, 0, 54.775808);

SELECT make_dt_interval(-106751991, -4, 0, -54.775809);
