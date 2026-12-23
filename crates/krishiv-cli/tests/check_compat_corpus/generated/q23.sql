-- query 23: nope(1)
SELECT schema_of_avro(a, b) AS c1 FROM t23 WHERE x IN (1, 2) AND y = 'x(schema_of_avro)';
SELECT covar_samp(a, b) AS c2 FROM t23 WHERE x IN (1, 2) AND y = 'x(covar_samp)';
SELECT collations(a, b) AS c3 FROM t23 WHERE x IN (1, 2) AND y = 'x(collations)';
SELECT random(a, b) AS c4 FROM t23 WHERE x IN (1, 2) AND y = 'x(random)';
SELECT tan(a, b) AS c5 FROM t23 WHERE x IN (1, 2) AND y = 'x(tan)';
SELECT schema_of_variant_agg(a, b) AS c6 FROM t23 WHERE x IN (1, 2) AND y = 'x(schema_of_variant_agg)';
