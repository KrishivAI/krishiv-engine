--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT bitmap_count(X'1010');

SELECT bitmap_count(X'FFFF');

SELECT bitmap_count(X'0');

SELECT bitmap_count(a) FROM (VALUES (X'0AB0'), (X'0AB0CD'), (NULL)) AS t(a);

SELECT bitmap_count(CAST(a AS BINARY)) FROM (VALUES (X'0AB0'), (X'0AB0CD'), (NULL)) AS t(a);

SELECT bitmap_count(CAST(a AS BINARY)) FROM (VALUES (X'0AB0'), (X'0AB0CD'), (NULL)) AS t(a);

SELECT bitmap_count(CAST(a AS BINARY)) FROM (VALUES (X'1010'), (X'0AB0'), (X'FFFF'), (NULL)) AS t(a);

SELECT bitmap_count(CAST(a AS BINARY)) FROM (VALUES (X'1010'), (X'0AB0'), (X'FFFF'), (NULL)) AS t(a);

SELECT bitmap_count(CAST(a AS BINARY)) FROM (VALUES (X'1010'), (X'0AB0'), (X'FFFF'), (NULL)) AS t(a);

SELECT bitmap_count(CAST(a AS BINARY)) FROM (VALUES (X'1010'), (X'0AB0'), (X'FFFF'), (NULL)) AS t(a);

SELECT bitmap_count(CAST(a AS BINARY)) FROM (VALUES (X'1010'), (X'0AB0'), (X'FFFF'), (NULL)) AS t(a);
