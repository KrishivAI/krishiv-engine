-- query 17: nope(1)
SELECT nvl2(a, b) AS c1 FROM t17 WHERE x IN (1, 2) AND y = 'x(nvl2)';
SELECT legacy_fn_23(a, b) AS c2 FROM t17 WHERE x IN (1, 2) AND y = 'x(legacy_fn_23)';
SELECT schema_of_variant_agg(a, b) AS c3 FROM t17 WHERE x IN (1, 2) AND y = 'x(schema_of_variant_agg)';
SELECT schema_of_avro(a, b) AS c4 FROM t17 WHERE x IN (1, 2) AND y = 'x(schema_of_avro)';
