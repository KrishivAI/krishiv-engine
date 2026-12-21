-- query 7: nope(1)
SELECT approx_count_distinct(a, b) AS c1 FROM t7 WHERE x IN (1, 2) AND y = 'x(approx_count_distinct)';
SELECT legacy_fn_3(a, b) AS c2 FROM t7 WHERE x IN (1, 2) AND y = 'x(legacy_fn_3)';
SELECT sentences(a, b) AS c3 FROM t7 WHERE x IN (1, 2) AND y = 'x(sentences)';
SELECT any(a, b) AS c4 FROM t7 WHERE x IN (1, 2) AND y = 'x(any)';
SELECT legacy_fn_33(a, b) AS c5 FROM t7 WHERE x IN (1, 2) AND y = 'x(legacy_fn_33)';
SELECT legacy_fn_2(a, b) AS c6 FROM t7 WHERE x IN (1, 2) AND y = 'x(legacy_fn_2)';
