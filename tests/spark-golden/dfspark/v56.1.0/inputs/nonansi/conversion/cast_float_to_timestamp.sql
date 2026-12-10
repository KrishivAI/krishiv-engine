--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT CAST(0.0 AS timestamp);

SELECT CAST(1.0 AS timestamp);

SELECT CAST(-1.0 AS timestamp);

SELECT CAST(1.5 AS timestamp);

SELECT CAST(-1.5 AS timestamp);

SELECT CAST(1.123456 AS timestamp);

SELECT CAST(1704067200.0 AS timestamp);

SELECT CAST(1704067200.123456 AS timestamp);

SELECT CAST(CAST(0.0 AS FLOAT) AS timestamp);

SELECT CAST(CAST(1.5 AS FLOAT) AS timestamp);

SELECT CAST(CAST(-1.5 AS FLOAT) AS timestamp);

SELECT CAST(CAST(NULL AS FLOAT) AS timestamp);

SELECT CAST(CAST(NULL AS DOUBLE) AS timestamp);

SELECT CAST(CAST('NaN' AS DOUBLE) AS timestamp);

SELECT CAST(CAST('Infinity' AS DOUBLE) AS timestamp);

SELECT CAST(CAST('-Infinity' AS DOUBLE) AS timestamp);

SELECT CAST(-86400.0 AS timestamp);

SELECT CAST(-86400.5 AS timestamp);

SET spark.sql.session.timeZone=America/Los_Angeles;

SELECT CAST(0.0 AS timestamp);

SELECT CAST(1704067200.0 AS timestamp);

SET spark.sql.session.timeZone=UTC;

CREATE TEMPORARY VIEW float_test AS SELECT
    CAST(col1 AS FLOAT) as f32_col,
    col2 as f64_col
FROM (VALUES
    (NULL, NULL),
    (0.0, 0.0),
    (1.5, 1.5),
    (-1.5, -1.5),
    (1704067200.0, 1704067200.123456)
);

SELECT CAST(f32_col AS timestamp), CAST(f64_col AS timestamp) FROM float_test;

CREATE TEMPORARY VIEW float_special AS SELECT
    col1 as f64_col
FROM (VALUES
    (1.0),
    (CAST('NaN' AS DOUBLE)),
    (CAST('Infinity' AS DOUBLE)),
    (CAST('-Infinity' AS DOUBLE)),
    (2.0)
);

SELECT CAST(f64_col AS timestamp) FROM float_special;

DROP VIEW float_test;

DROP VIEW float_special;

SELECT CAST(CAST(1e19 AS timestamp) AS bigint),
       CAST(CAST(-1e19 AS timestamp) AS bigint);

SET spark.sql.ansi.enabled=true;

SELECT CAST(CAST('NaN' AS DOUBLE) AS timestamp);

SELECT CAST(CAST('Infinity' AS DOUBLE) AS timestamp);

SELECT CAST(1e19 AS timestamp);

SELECT CAST(1.5 AS timestamp);

SET spark.sql.ansi.enabled=false;

SET spark.sql.session.timeZone=UTC;
