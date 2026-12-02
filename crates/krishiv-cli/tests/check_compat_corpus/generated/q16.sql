-- query 16: nope(1)
SELECT str_to_map(a, b) AS c1 FROM t16 WHERE x IN (1, 2) AND y = 'x(str_to_map)';
SELECT make_dt_interval(a, b) AS c2 FROM t16 WHERE x IN (1, 2) AND y = 'x(make_dt_interval)';
SELECT mean(a, b) AS c3 FROM t16 WHERE x IN (1, 2) AND y = 'x(mean)';
SELECT sha1(a, b) AS c4 FROM t16 WHERE x IN (1, 2) AND y = 'x(sha1)';
SELECT tuple_sketch_theta_double(a, b) AS c5 FROM t16 WHERE x IN (1, 2) AND y = 'x(tuple_sketch_theta_double)';
