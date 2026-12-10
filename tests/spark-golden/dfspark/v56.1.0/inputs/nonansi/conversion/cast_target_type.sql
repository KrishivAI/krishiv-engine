--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT arrow_typeof(CAST(NULL AS tinyint)), arrow_typeof(CAST(NULL AS SMALLINT)),
       arrow_typeof(CAST(NULL AS Int)), arrow_typeof(CAST(NULL AS long));

SELECT arrow_typeof(CAST(NULL AS float)), arrow_typeof(CAST(NULL AS double)),
       arrow_typeof(CAST(NULL AS boolean));

SELECT arrow_typeof(CAST(NULL AS string)), arrow_typeof(CAST(NULL AS varchar(3)));

SELECT CAST(NULL AS char);

SELECT arrow_typeof(CAST(NULL AS decimal)), arrow_typeof(CAST(NULL AS decimal(38, 2)));

SELECT arrow_typeof(CAST(NULL AS timestamp)), arrow_typeof(CAST(NULL AS timestamp_ntz));

SET spark.sql.session.timeZone=America/Los_Angeles;

SELECT arrow_typeof(CAST(NULL AS timestamp));

SET spark.sql.session.timeZone=UTC;

SELECT arrow_typeof(CAST(NULL AS array<int>)),
       arrow_typeof(CAST(NULL AS map<string, bigint>)),
       arrow_typeof(CAST(NULL AS struct<a: int, b string not null>));

SELECT CAST(42 AS string), CAST(true AS int), CAST(3 AS double);

SELECT CAST(1 AS integer2);

SELECT CAST(1 AS array<int);

SELECT CAST(1 AS variant);

SELECT CAST('1' AS int);

SELECT CAST(date_from_unix_date(1) AS binary);

SELECT CAST(2147483648 AS int);
