-- query 24: nope(1)
SELECT schema_of_variant_agg(a, b) AS c1 FROM t24 WHERE x IN (1, 2) AND y = 'x(schema_of_variant_agg)';
SELECT curdate(a, b) AS c2 FROM t24 WHERE x IN (1, 2) AND y = 'x(curdate)';
SELECT approx_top_k_accumulate(a, b) AS c3 FROM t24 WHERE x IN (1, 2) AND y = 'x(approx_top_k_accumulate)';
SELECT reduce(a, b) AS c4 FROM t24 WHERE x IN (1, 2) AND y = 'x(reduce)';
SELECT theta_intersection_agg(a, b) AS c5 FROM t24 WHERE x IN (1, 2) AND y = 'x(theta_intersection_agg)';
SELECT sentences(a, b) AS c6 FROM t24 WHERE x IN (1, 2) AND y = 'x(sentences)';
