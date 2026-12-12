--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT last_day(CAST('2009-01-12' AS DATE));

SELECT last_day(CAST('2015-02-28' AS DATE));

SELECT last_day(CAST('2015-03-27' AS DATE));

SELECT last_day(CAST('2015-04-26' AS DATE));

SELECT last_day(CAST('2015-05-25' AS DATE));

SELECT last_day(CAST('2015-06-24' AS DATE));

SELECT last_day(CAST('2015-07-23' AS DATE));

SELECT last_day(CAST('2015-08-01' AS DATE));

SELECT last_day(CAST('2015-09-02' AS DATE));

SELECT last_day(CAST('2015-10-03' AS DATE));

SELECT last_day(CAST('2015-11-04' AS DATE));

SELECT last_day(CAST('2015-12-05' AS DATE));

SELECT last_day(CAST('2016-01-06' AS DATE));

SELECT last_day(CAST('2016-02-07' AS DATE));

SELECT last_day(CAST(null AS DATE));

select last_day('foo');

select last_day(123);

select last_day();

select last_day(last_day(CAST('2016-02-07' AS string), 'foo'));

select last_day(last_day(CAST('2016-02-31' AS string)));

SELECT last_day('2016-02-07');
