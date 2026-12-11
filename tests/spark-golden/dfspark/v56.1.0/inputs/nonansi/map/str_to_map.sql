--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT str_to_map('a:1,b:2,c:3');

SELECT str_to_map('a: ,b:2');

SELECT str_to_map('a=1,b=2,c=3', ',', '=');

SELECT str_to_map('', ',', '=');

SELECT str_to_map('a:1_b:2_c:3', '_', ':');

SELECT str_to_map('a');

SELECT str_to_map('a=1&b=2&c=3', '&', '=');

Duplicate map key
SELECT str_to_map('a:1,b:2,a:3');

Duplicate map key 'a'
SELECT str_to_map('a:1,a:2,a:3');

Duplicate map key 'a'
SELECT str_to_map('a,b:2,a:3');

Duplicate map key 'a'
SELECT str_to_map(col) FROM (VALUES ('a:1,b:2'), ('a:3,a:4')) AS t(col);

SELECT str_to_map(NULL, ',', ':');

SELECT str_to_map('a:1,b:2,c:3', ',', ':');

SELECT str_to_map('a,b:2', ',', ':');

SELECT str_to_map(col) FROM (VALUES ('a:1,b:2'), ('x:9'), (NULL)) AS t(col);

SELECT str_to_map(col, ',', '=') FROM (VALUES ('a=1,b=2'), ('x=9'), (NULL)) AS t(col);

SELECT str_to_map(col1, col2, col3) FROM (VALUES ('a=1,b=2', ',', '='), ('x#9', ',', '#'), (NULL, ',', '=')) AS t(col1, col2, col3);

SELECT str_to_map('a:1,b:2,a:3');

SELECT str_to_map('a:1,a:2,a:3');

SELECT str_to_map('a:1,b:2,a');

SELECT str_to_map(col) FROM (VALUES ('a:1,b:2'), ('a:3,a:4')) AS t(col);
