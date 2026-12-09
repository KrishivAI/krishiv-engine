--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT find_in_set(CAST('ab' AS string), CAST('abc,b,ab,c,def' AS string));

SELECT find_in_set(CAST('abc' AS string), CAST('abc,b,ab,c,def' AS string));

SELECT find_in_set(CAST('def' AS string), CAST('abc,b,ab,c,def' AS string));

SELECT find_in_set(CAST('xyz' AS string), CAST('abc,b,ab,c,def' AS string));

SELECT find_in_set(CAST('a' AS string), CAST('abc,b,ab,c,def' AS string));

SELECT find_in_set(CAST('abcd' AS string), CAST('abc,b,ab,c,def' AS string));

SELECT find_in_set(CAST('Ab' AS string), CAST('abc,b,ab,c,def' AS string));

SELECT find_in_set(CAST('d,ef' AS string), CAST('abc,b,ab,c,def' AS string));

SELECT find_in_set(CAST('ab,' AS string), CAST('abc,b,ab,c,def' AS string));

SELECT find_in_set(CAST(',' AS string), CAST('a,,b' AS string));

SELECT find_in_set(CAST('' AS string), CAST('' AS string));

SELECT find_in_set(CAST('a' AS string), CAST('' AS string));

SELECT find_in_set(CAST('' AS string), CAST(',' AS string));

SELECT find_in_set(CAST('' AS string), CAST('a,,b' AS string));

SELECT find_in_set(CAST('' AS string), CAST(',abc,b,ab,c,def' AS string));

SELECT find_in_set(CAST('' AS string), CAST('abc,b,ab,c,def,' AS string));

SELECT find_in_set(CAST('' AS string), CAST('abc,b,ab,c,def' AS string));

SELECT find_in_set(CAST('' AS string), CAST('abc' AS string));

SELECT find_in_set(CAST('ab' AS string), CAST(',,,ab,abc,b,ab,c,def' AS string));

SELECT find_in_set(CAST('ab' AS string), CAST('ab,abc,b,ab,c,def' AS string));

SELECT find_in_set(CAST('b' AS string), CAST('a, b' AS string));

SELECT find_in_set(CAST(' b' AS string), CAST('a, b' AS string));

SELECT find_in_set(CAST('大' AS string), CAST('test,大千,世,界X,大,千,世界' AS string));

SELECT find_in_set(CAST('界x' AS string), CAST('test,大千,世,界X,大,千,世界' AS string));

SELECT find_in_set(CAST('𝔸' AS string), CAST('a,𐐅,𝔸' AS string));

SELECT find_in_set(CAST('🔥' AS string), CAST('a,Д,🔥' AS string));

SELECT find_in_set(CAST(NULL AS string), CAST('abc,b,ab,c,def' AS string));

SELECT find_in_set(CAST('ab' AS string), CAST(NULL AS string));

SELECT find_in_set(CAST(NULL AS string), CAST(NULL AS string));

SELECT find_in_set(a, CAST('abc,b,ab,c,def' AS string)) FROM (VALUES (CAST('abc' AS string)), (CAST('def' AS string)), (CAST('zzz' AS string)), (CAST('' AS string)), (CAST('d,ef' AS string)), (CAST(NULL AS string))) AS t(a);

SELECT find_in_set(CAST('ab' AS string), a) FROM (VALUES (CAST('abc,b,ab,c,def' AS string)), (CAST('ab' AS string)), (CAST('' AS string)), (CAST(',ab' AS string)), (CAST(NULL AS string))) AS t(a);

SELECT find_in_set(a, b) FROM (VALUES (CAST('ab' AS string), CAST('abc,b,ab,c,def' AS string)), (CAST('' AS string), CAST('a,,b' AS string)), (CAST('c' AS string), CAST('a,b' AS string)), (CAST('a,b' AS string), CAST('a,b' AS string)), (CAST(NULL AS string), CAST('a,b' AS string)), (CAST('a' AS string), CAST(NULL AS string))) AS t(a, b);

SELECT find_in_set(a, CAST('a0,a1,a2,a3,a4,a5,a6,a7,a8,a9,a10,a11,a12,a13,a14,a15,a16,a17,a5,' AS string)) FROM (VALUES (CAST('a0' AS string)), (CAST('a17' AS string)), (CAST('a5' AS string)), (CAST('' AS string)), (CAST('zz' AS string)), (CAST(NULL AS string))) AS t(a);

SELECT find_in_set(CAST('ab' AS STRING), CAST('abc,b,ab,c,def' AS STRING));

SELECT find_in_set(CAST(a AS STRING), CAST('abc,b,ab,c,def' AS STRING)) FROM (VALUES (CAST('ab' AS string)), (CAST('' AS string)), (CAST(NULL AS string))) AS t(a);

SELECT find_in_set(CAST('ab' AS STRING), CAST('abc,b,ab,c,def' AS STRING));

SELECT find_in_set(CAST(a AS STRING), CAST('abc,b,ab,c,def' AS STRING)) FROM (VALUES (CAST('ab' AS string)), (CAST('' AS string)), (CAST(NULL AS string))) AS t(a);

SELECT find_in_set(CAST(2 AS INT), '1,2,3'), find_in_set('2', CAST(2 AS INT));

SELECT find_in_set(a, 'false,true')
FROM (VALUES (true), (false), (CAST(NULL AS BOOLEAN))) AS t(a);

SELECT find_in_set(X'62', 'a,b');

SELECT find_in_set(DATE '2020-01-01', 'x,2020-01-01');

SELECT find_in_set(TIMESTAMP '2020-01-01 00:00:00', 'x,2020-01-01 00:00:00');

SELECT find_in_set(CAST(1e20 AS DOUBLE), '1.0E20,100000000000000000000');

SELECT find_in_set(X'FF', 'a,b');

SELECT find_in_set(NULL, 'a'), find_in_set('a', NULL), find_in_set(NULL, NULL);

SELECT find_in_set(CAST(a AS STRING), CAST(b AS STRING))
FROM (VALUES ('b', 'a,b'), ('界', 'a,界'), (CAST(NULL AS STRING), 'a,b')) AS t(a, b);

SELECT find_in_set(CAST(a AS STRING), b)
FROM (VALUES ('b', 'a,b'), ('a', 'a,a'), (CAST(NULL AS STRING), 'a,b')) AS t(a, b);

SELECT arrow_typeof(find_in_set(CAST('b' AS STRING), 'a,b'));

SELECT arrow_typeof(find_in_set(CAST(a AS STRING), b))
FROM (VALUES ('b', 'a,b'), (CAST(NULL AS STRING), 'a,b')) AS t(a, b);

SELECT find_in_set('B' COLLATE UTF8_LCASE, 'a,b');
