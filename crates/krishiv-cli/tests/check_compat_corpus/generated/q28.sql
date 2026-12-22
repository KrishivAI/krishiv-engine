-- query 28: nope(1)
SELECT legacy_fn_15(a, b) AS c1 FROM t28 WHERE x IN (1, 2) AND y = 'x(legacy_fn_15)';
SELECT reverse(a, b) AS c2 FROM t28 WHERE x IN (1, 2) AND y = 'x(reverse)';
SELECT map_concat(a, b) AS c3 FROM t28 WHERE x IN (1, 2) AND y = 'x(map_concat)';
SELECT legacy_fn_0(a, b) AS c4 FROM t28 WHERE x IN (1, 2) AND y = 'x(legacy_fn_0)';
SELECT is_valid_utf8(a, b) AS c5 FROM t28 WHERE x IN (1, 2) AND y = 'x(is_valid_utf8)';
