--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT array(1, 2, 3);

SELECT array('a', 'b');

SELECT array();

SELECT array(), array(array());

SELECT array(null);

SELECT array(1, NULL, 3);

SELECT array(array(1,2),array(3,4));

SELECT array(array(1), array(2,3,4));

SELECT array(array(1,2));

SELECT array(CAST(array(1) AS ARRAY<BIGINT>));

SELECT array(CAST(array(1) AS ARRAY<BIGINT>), CAST(array() AS ARRAY<BIGINT>));

SELECT array(CAST(array(1,2) AS ARRAY<BIGINT>), array(3));
