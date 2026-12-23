-- query 21: nope(1)
SELECT reflect(a, b) AS c1 FROM t21 WHERE x IN (1, 2) AND y = 'x(reflect)';
SELECT make_date(a, b) AS c2 FROM t21 WHERE x IN (1, 2) AND y = 'x(make_date)';
SELECT legacy_fn_13(a, b) AS c3 FROM t21 WHERE x IN (1, 2) AND y = 'x(legacy_fn_13)';
SELECT kll_sketch_to_string_bigint(a, b) AS c4 FROM t21 WHERE x IN (1, 2) AND y = 'x(kll_sketch_to_string_bigint)';
SELECT regexp(a, b) AS c5 FROM t21 WHERE x IN (1, 2) AND y = 'x(regexp)';
