-- query 3: nope(1)
SELECT xpath_boolean(a, b) AS c1 FROM t3 WHERE x IN (1, 2) AND y = 'x(xpath_boolean)';
SELECT log(a, b) AS c2 FROM t3 WHERE x IN (1, 2) AND y = 'x(log)';
SELECT legacy_fn_30(a, b) AS c3 FROM t3 WHERE x IN (1, 2) AND y = 'x(legacy_fn_30)';
SELECT schema_of_variant_agg(a, b) AS c4 FROM t3 WHERE x IN (1, 2) AND y = 'x(schema_of_variant_agg)';
