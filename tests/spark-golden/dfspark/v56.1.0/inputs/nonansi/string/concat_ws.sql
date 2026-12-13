--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT concat_ws(',', 'a', 'b', 'c');

SELECT concat_ws(' ', 'Spark', 'SQL');

SELECT concat_ws('/', 'foo', NULL, 'bar');

SELECT concat_ws(',', 'a');

SELECT concat_ws(',');

SELECT concat_ws(NULL, 'a', 'b', 'c');

SELECT concat_ws(',', CAST(NULL AS STRING), CAST(NULL AS STRING));

SELECT concat_ws(',', array('a', 'b', 'c'));

SELECT concat_ws(',', array('a', NULL, 'c'));

SELECT concat_ws(',', array('a', 'b'), array('c', 'd'));

SELECT concat_ws(',', 'x', array('a', 'b'), 'y');

SELECT concat_ws(',', 'x', CAST(NULL AS ARRAY<STRING>), 'y');

SELECT concat_ws(sep) AS result FROM VALUES (','), ('-') AS t(sep);

SELECT concat_ws(sep) AS result FROM VALUES (CAST(NULL AS STRING)), (',') AS t(sep);

SELECT concat_ws('-', a, b) AS result FROM VALUES ('hello', 'world'), ('foo', 'bar') AS t(a, b);

SELECT concat_ws(',', a, b) AS result FROM VALUES ('a', 'b'), ('c', CAST(NULL AS STRING)), (CAST(NULL AS STRING), 'd') AS t(a, b);

SELECT concat_ws(',', 'a', 'b') AS result FROM VALUES (1), (2), (3) AS t(x);

SELECT concat_ws('', 'a', 'b', 'c');

SELECT concat_ws(',', '', 'a', '', 'b');

SELECT concat_ws(' - ', 'a', 'b', 'c');

SELECT concat_ws(CAST(',' AS STRING), 'a', 'b'), arrow_typeof(concat_ws(CAST(',' AS STRING), 'a', 'b'));

SELECT concat_ws(CAST(',' AS STRING), 'a', 'b'), arrow_typeof(concat_ws(CAST(',' AS STRING), 'a', 'b'));

SELECT concat_ws(',', array());

SELECT concat_ws(',', array('a', 'b'), 'c', array('d', 'e'));

SELECT concat_ws(',', a, b, c) AS result FROM VALUES
  ('a', 'b', 'c'),
  (CAST(NULL AS STRING), 'b', 'c'),
  ('a', CAST(NULL AS STRING), CAST(NULL AS STRING)),
  (CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING))
  AS t(a, b, c);

SELECT concat_ws(sep, a, b) AS result FROM VALUES
  (',', 'a', 'b'),
  (CAST(NULL AS STRING), 'a', 'b'),
  ('|', 'x', 'y')
  AS t(sep, a, b);

SELECT concat_ws();

SELECT concat_ws(1, 'a', 'b');

SELECT concat_ws(123);

SELECT concat_ws(',', 1, 2, 3);

SELECT concat_ws(',', 1.5, 2.5);

SELECT concat_ws(',', true, false);

SELECT concat_ws(',', CAST(1 AS BIGINT), 'a');

SELECT concat_ws(',', DATE '2024-01-01', 'x');

SELECT concat_ws('é', 'a', 'b');

SELECT concat_ws('|', concat_ws(',', 'a', 'b'), concat_ws(',', 'c', 'd'));

SELECT concat_ws(',', array(CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(NULL AS STRING)));

SELECT concat_ws(',', array(''), array(''));

SELECT concat_ws(',', array('a', 'b'), 'c', CAST(NULL AS STRING), array('d'), '', 'e');

SELECT concat_ws('-', 'a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j');

SELECT concat_ws(',', array('a', 'b', 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j'));

SELECT concat_ws('', '', '', '');

SELECT concat_ws('', CAST(NULL AS STRING), CAST(NULL AS STRING));

SELECT length(concat_ws(',', repeat('x', 1000), repeat('y', 1000)));

SELECT concat_ws(',', CAST(make_array('a', 'b', 'c') AS ARRAY<STRING>));

SELECT concat_ws(',', CAST(make_array('a', 'b') AS ARRAY<STRING>));

SELECT concat_ws(',', CAST(make_array('a', 'b') AS ARRAY<STRING>));

SELECT concat_ws(',', X'4869');

SELECT concat_ws(NULL, v) AS result FROM VALUES ('a'), ('b'), ('c') AS t(v) ORDER BY v;

SELECT concat_ws(',', array(1, 2, 3));

SELECT concat_ws('-', array(1.5, 2.5, 3.5));

SELECT concat_ws(',', array(true, false, true));

SELECT concat_ws(',', 'x', array(1, 2), 'y');

SELECT concat_ws(',', named_struct('a', 1));
