-- query 13: nope(1)
SELECT array_sort(a, b) AS c1 FROM t13 WHERE x IN (1, 2) AND y = 'x(array_sort)';
SELECT legacy_fn_29(a, b) AS c2 FROM t13 WHERE x IN (1, 2) AND y = 'x(legacy_fn_29)';
SELECT tuple_sketch_summary_double(a, b) AS c3 FROM t13 WHERE x IN (1, 2) AND y = 'x(tuple_sketch_summary_double)';
SELECT collations(a, b) AS c4 FROM t13 WHERE x IN (1, 2) AND y = 'x(collations)';
SELECT rank(a, b) AS c5 FROM t13 WHERE x IN (1, 2) AND y = 'x(rank)';
