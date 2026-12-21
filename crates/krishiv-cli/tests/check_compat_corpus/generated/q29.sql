-- query 29: nope(1)
SELECT approx_top_k_estimate(a, b) AS c1 FROM t29 WHERE x IN (1, 2) AND y = 'x(approx_top_k_estimate)';
SELECT map_from_arrays(a, b) AS c2 FROM t29 WHERE x IN (1, 2) AND y = 'x(map_from_arrays)';
SELECT legacy_fn_0(a, b) AS c3 FROM t29 WHERE x IN (1, 2) AND y = 'x(legacy_fn_0)';
SELECT isnotnull(a, b) AS c4 FROM t29 WHERE x IN (1, 2) AND y = 'x(isnotnull)';
