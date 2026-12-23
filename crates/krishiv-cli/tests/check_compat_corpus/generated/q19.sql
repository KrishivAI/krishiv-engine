-- query 19: nope(1)
SELECT legacy_fn_7(a, b) AS c1 FROM t19 WHERE x IN (1, 2) AND y = 'x(legacy_fn_7)';
SELECT schema_of_variant_agg(a, b) AS c2 FROM t19 WHERE x IN (1, 2) AND y = 'x(schema_of_variant_agg)';
SELECT input_file_block_start(a, b) AS c3 FROM t19 WHERE x IN (1, 2) AND y = 'x(input_file_block_start)';
SELECT try_reflect(a, b) AS c4 FROM t19 WHERE x IN (1, 2) AND y = 'x(try_reflect)';
SELECT last_value(a, b) AS c5 FROM t19 WHERE x IN (1, 2) AND y = 'x(last_value)';
