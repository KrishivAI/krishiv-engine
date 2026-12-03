-- query 18: nope(1)
SELECT bigint(a, b) AS c1 FROM t18 WHERE x IN (1, 2) AND y = 'x(bigint)';
SELECT stddev(a, b) AS c2 FROM t18 WHERE x IN (1, 2) AND y = 'x(stddev)';
SELECT sentences(a, b) AS c3 FROM t18 WHERE x IN (1, 2) AND y = 'x(sentences)';
SELECT schema_of_variant_agg(a, b) AS c4 FROM t18 WHERE x IN (1, 2) AND y = 'x(schema_of_variant_agg)';
