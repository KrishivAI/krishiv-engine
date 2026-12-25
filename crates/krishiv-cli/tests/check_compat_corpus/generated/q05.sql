-- query 5: nope(1)
SELECT get_json_object(a, b) AS c1 FROM t5 WHERE x IN (1, 2) AND y = 'x(get_json_object)';
SELECT kll_sketch_to_string_bigint(a, b) AS c2 FROM t5 WHERE x IN (1, 2) AND y = 'x(kll_sketch_to_string_bigint)';
SELECT collations(a, b) AS c3 FROM t5 WHERE x IN (1, 2) AND y = 'x(collations)';
SELECT legacy_fn_1(a, b) AS c4 FROM t5 WHERE x IN (1, 2) AND y = 'x(legacy_fn_1)';
SELECT to_timestamp_ltz(a, b) AS c5 FROM t5 WHERE x IN (1, 2) AND y = 'x(to_timestamp_ltz)';
SELECT legacy_fn_8(a, b) AS c6 FROM t5 WHERE x IN (1, 2) AND y = 'x(legacy_fn_8)';
