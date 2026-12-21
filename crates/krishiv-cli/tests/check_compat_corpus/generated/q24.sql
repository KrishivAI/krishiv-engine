-- query 24: nope(1)
SELECT reduce(a, b) AS c1 FROM t24 WHERE x IN (1, 2) AND y = 'x(reduce)';
SELECT theta_intersection_agg(a, b) AS c2 FROM t24 WHERE x IN (1, 2) AND y = 'x(theta_intersection_agg)';
SELECT java_method(a, b) AS c3 FROM t24 WHERE x IN (1, 2) AND y = 'x(java_method)';
