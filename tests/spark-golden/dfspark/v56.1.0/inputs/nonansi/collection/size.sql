--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT size(make_array(1, 2, 3));

SELECT size(make_array(make_array(1, 2), make_array(3, 4, 5)));

SELECT size(CAST(make_array(1, 2, 3) AS ARRAY<INT>));

SELECT size(CAST(make_array(1, 2, 3, 4, 5) AS ARRAY<BIGINT>));

SELECT size(CAST(make_array(1, 2, 3) AS ARRAY<INT>));

SELECT size(CAST(make_array(1, 2, 3, 4) AS ARRAY<INT>));

SELECT size(map(make_array('a', 'b', 'c'), make_array(1, 2, 3)));

SELECT size(map(make_array('a'), make_array(1)));

SELECT size(CAST(make_array() AS ARRAY<INT>));

SELECT size(make_array(1, NULL, 3));

SELECT size(CAST(NULL AS ARRAY<INT>));

SELECT size(map(CAST(make_array() AS ARRAY<STRING>), CAST(make_array() AS ARRAY<INT>)));

SELECT size(make_array('hello', 'world'));

SELECT size(make_array(true, false, true));

SELECT size(make_array(1.5, 2.5, 3.5, 4.5));

SELECT size(col1) FROM VALUES ([1]), ([1,2]), ([]), (NULL);

SELECT size(col1) FROM VALUES (map(['a'], [1])), (map(['a','b'], [1,2])), (NULL);
