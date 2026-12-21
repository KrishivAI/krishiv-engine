-- query 6: nope(1)
SELECT grouping_id(a, b) AS c1 FROM t6 WHERE x IN (1, 2) AND y = 'x(grouping_id)';
SELECT lag(a, b) AS c2 FROM t6 WHERE x IN (1, 2) AND y = 'x(lag)';
SELECT approx_top_k(a, b) AS c3 FROM t6 WHERE x IN (1, 2) AND y = 'x(approx_top_k)';
SELECT legacy_fn_1(a, b) AS c4 FROM t6 WHERE x IN (1, 2) AND y = 'x(legacy_fn_1)';
SELECT to_varchar(a, b) AS c5 FROM t6 WHERE x IN (1, 2) AND y = 'x(to_varchar)';
SELECT legacy_fn_8(a, b) AS c6 FROM t6 WHERE x IN (1, 2) AND y = 'x(legacy_fn_8)';
