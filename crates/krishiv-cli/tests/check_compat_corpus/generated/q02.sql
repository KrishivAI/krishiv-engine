-- query 2: nope(1)
SELECT legacy_fn_34(a, b) AS c1 FROM t2 WHERE x IN (1, 2) AND y = 'x(legacy_fn_34)';
SELECT kll_sketch_get_rank_bigint(a, b) AS c2 FROM t2 WHERE x IN (1, 2) AND y = 'x(kll_sketch_get_rank_bigint)';
SELECT ilike(a, b) AS c3 FROM t2 WHERE x IN (1, 2) AND y = 'x(ilike)';
SELECT to_csv(a, b) AS c4 FROM t2 WHERE x IN (1, 2) AND y = 'x(to_csv)';
SELECT reflect(a, b) AS c5 FROM t2 WHERE x IN (1, 2) AND y = 'x(reflect)';
