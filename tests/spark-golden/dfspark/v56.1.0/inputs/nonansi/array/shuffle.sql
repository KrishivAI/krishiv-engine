--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT shuffle([1, 2, 3, 4, 5, NULL], 1);

SELECT shuffle(['a', 'b', 'c', 'd', 'e', 'f'], 1);

SELECT shuffle([]);

SELECT shuffle([42]);

SELECT shuffle(NULL);

SELECT shuffle(CAST(NULL AS ARRAY<INT>)), shuffle(CAST(NULL AS ARRAY<INT>));

SELECT shuffle(CAST([1, 2, NULL, 3, 4, 5] AS ARRAY<BIGINT>), 1);

CREATE TEMPORARY VIEW test_shuffle_list_types AS VALUES
  ([1, 2, 3, 4]),
  ([5, 6, 7, 8, 9]),
  ([10]),
  (NULL),
  ([]);

SELECT shuffle(col1, 1) FROM test_shuffle_list_types;

CREATE TEMPORARY VIEW test_shuffle_fixed_size AS VALUES
  (CAST([1, 2, 3] AS ARRAY<BIGINT>)),
  (CAST([4, 5, 6] AS ARRAY<BIGINT>)),
  (CAST([NULL, 8, 9] AS ARRAY<BIGINT>)),
  (NULL);

SELECT shuffle(col1, 1) FROM test_shuffle_fixed_size;

SELECT shuffle([CAST('2001-09-28T01:00:00' AS timestamp), CAST('2001-08-28T01:00:00' AS timestamp), CAST('2001-07-28T01:00:00' AS timestamp), CAST('2001-06-28T01:00:00' AS timestamp), CAST('2001-05-28T01:00:00' AS timestamp)], 1);

SELECT shuffle(shuffle([1, 20, NULL, 3, 100, NULL, 98, 99], 1), 1);

SELECT shuffle([' ', NULL, 'abc'], 1);

SELECT shuffle([1, 2, 3, 4], CAST('2' AS INT));

SELECT shuffle(['ab'], NULL);

SELECT shuffle(shuffle([3, 3], NULL), NULL);

DROP VIEW test_shuffle_list_types;

DROP VIEW test_shuffle_fixed_size;
