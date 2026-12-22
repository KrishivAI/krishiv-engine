-- query 29: nope(1)
SELECT decimal(a, b) AS c1 FROM t29 WHERE x IN (1, 2) AND y = 'x(decimal)';
SELECT array_intersect(a, b) AS c2 FROM t29 WHERE x IN (1, 2) AND y = 'x(array_intersect)';
SELECT try_url_decode(a, b) AS c3 FROM t29 WHERE x IN (1, 2) AND y = 'x(try_url_decode)';
SELECT is_valid_variant(a, b) AS c4 FROM t29 WHERE x IN (1, 2) AND y = 'x(is_valid_variant)';
SELECT legacy_fn_7(a, b) AS c5 FROM t29 WHERE x IN (1, 2) AND y = 'x(legacy_fn_7)';
