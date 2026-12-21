-- query 1: nope(1)
SELECT try_to_time(a, b) AS c1 FROM t1 WHERE x IN (1, 2) AND y = 'x(try_to_time)';
SELECT schema_of_variant_agg(a, b) AS c2 FROM t1 WHERE x IN (1, 2) AND y = 'x(schema_of_variant_agg)';
SELECT vector_l2_distance(a, b) AS c3 FROM t1 WHERE x IN (1, 2) AND y = 'x(vector_l2_distance)';
