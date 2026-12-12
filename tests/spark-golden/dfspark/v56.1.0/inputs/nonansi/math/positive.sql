--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT positive(CAST(1 AS int)), arrow_typeof(positive(CAST(1 AS int)));

SELECT positive(CAST(-128 AS tinyint)), positive(CAST(-32768 AS smallint)), positive(CAST(-2147483648 AS int)), positive(CAST('-9223372036854775808' AS BIGINT));

SELECT arrow_typeof(positive(CAST(1 AS tinyint))) AS a, arrow_typeof(positive(CAST(1 AS smallint))) AS b, arrow_typeof(positive(CAST(1 AS int))) AS c, arrow_typeof(positive(CAST(1 AS bigint))) AS d;

SELECT positive(CAST(1.5 AS float)), positive(CAST('NaN' AS DOUBLE)), positive(CAST('Infinity' AS DOUBLE)), positive(CAST('-Infinity' AS DOUBLE));

SELECT arrow_typeof(positive(CAST(1.5 AS float)));

SELECT pow(positive(CAST('-0.0' AS DOUBLE)), -1.0);

SELECT positive(CAST(-1.11 AS DECIMAL(3, 2))), arrow_typeof(positive(CAST(-1.11 AS DECIMAL(3, 2))));

SELECT positive('-1.11'), arrow_typeof(positive('-1.11'));

SELECT positive('abc');

SELECT positive(make_dt_interval(CAST(1 AS int), CAST(2 AS int))) = make_dt_interval(CAST(1 AS int), CAST(2 AS int)), arrow_typeof(positive(make_dt_interval(CAST(1 AS int), CAST(2 AS int))));

SELECT positive(NULL);

SELECT positive(CAST(NULL AS int)), arrow_typeof(positive(CAST(NULL AS int)));

SELECT positive(col1)
FROM VALUES
(CAST(1 AS int)),
(CAST(-2 AS int)),
(CAST(NULL AS int));

SELECT positive(col1), positive(CAST(col1 AS STRING)), positive(CAST(col1 AS STRING))
FROM VALUES ('-1.5'), ('abc'), (NULL);

SELECT positive(CAST('-1.5' AS STRING)), arrow_typeof(positive(CAST('-1.5' AS STRING))),
  positive(CAST(CAST(-2 AS BIGINT) AS BIGINT)), arrow_typeof(positive(CAST(CAST(-2 AS BIGINT) AS BIGINT)));

SELECT positive(CAST('1999-01-01' AS date));

SELECT positive(CAST('1999-01-01 00:00:00' AS timestamp));

SELECT positive(true);

SELECT positive(X'01');

SET spark.sql.ansi.enabled=true;

SELECT positive('-1.11');

SELECT positive('abc');

SELECT positive(CAST(col1 AS STRING)) FROM VALUES ('-1.5'), ('abc');

SET spark.sql.ansi.enabled=false;
