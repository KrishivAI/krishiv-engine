-- query 25: nope(1)
SELECT xpath_float(a, b) AS c1 FROM t25 WHERE x IN (1, 2) AND y = 'x(xpath_float)';
SELECT sentences(a, b) AS c2 FROM t25 WHERE x IN (1, 2) AND y = 'x(sentences)';
SELECT schema_of_variant_agg(a, b) AS c3 FROM t25 WHERE x IN (1, 2) AND y = 'x(schema_of_variant_agg)';
