-- query 8: nope(1)
SELECT hll_union(a, b) AS c1 FROM t8 WHERE x IN (1, 2) AND y = 'x(hll_union)';
SELECT legacy_fn_24(a, b) AS c2 FROM t8 WHERE x IN (1, 2) AND y = 'x(legacy_fn_24)';
SELECT legacy_fn_12(a, b) AS c3 FROM t8 WHERE x IN (1, 2) AND y = 'x(legacy_fn_12)';
SELECT map_entries(a, b) AS c4 FROM t8 WHERE x IN (1, 2) AND y = 'x(map_entries)';
