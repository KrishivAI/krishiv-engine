--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT parse_url(CAST('http://spark.apache.org/path?query=1' AS string), CAST('HOST' AS string));

SELECT parse_url(CAST('http://spark.apache.org/path?query=1' AS string), CAST('QUERY' AS string));

SELECT parse_url(CAST('http://spark.apache.org/path?query=1' AS string), CAST('QUERY' AS string), CAST('query' AS string));

SELECT parse_url(CAST('http://userinfo@spark.apache.org/path?query=1#Ref' AS string), CAST('HOST' AS string));

SELECT parse_url(CAST('http://userinfo@spark.apache.org/path?query=1#Ref' AS string), CAST('PATH' AS string));

SELECT parse_url(CAST('http://userinfo@spark.apache.org/path?query=1#Ref' AS string), CAST('QUERY' AS string));

SELECT parse_url(CAST('http://userinfo@spark.apache.org/path?query=1#Ref' AS string), CAST('REF' AS string));

SELECT parse_url(CAST('http://userinfo@spark.apache.org/path?query=1#Ref' AS string), CAST('PROTOCOL' AS string));

SELECT parse_url(CAST('http://userinfo@spark.apache.org/path?query=1#Ref' AS string), CAST('FILE' AS string));

SELECT parse_url(CAST('http://userinfo@spark.apache.org/path?query=1#Ref' AS string), CAST('AUTHORITY' AS string));

SELECT parse_url(CAST('http://userinfo@spark.apache.org/path?query=1#Ref' AS string), CAST('USERINFO' AS string));

SELECT parse_url('https://example.com/a?x=1', 'QUERY', 'x');

SELECT parse_url('https://example.com/a?x=1', 'query', 'x');

SELECT parse_url('www.example.com/path?x=1', 'HOST');

SELECT parse_url('www.example.com/path?x=1', 'host');

SELECT parse_url('https://example.com/?a=1', 'QUERY', 'b');

SELECT parse_url('https://example.com/?a=1', 'query', 'b');

SELECT parse_url('https://example.com/path#frag', 'REF');

SELECT parse_url('https://example.com/path#frag', 'ref');

SELECT parse_url('ftp://user:pwd@ftp.example.com:21/files', 'USERINFO');

SELECT parse_url('ftp://user:pwd@ftp.example.com:21/files', 'userinfo');

SELECT parse_url('http://[2001:db8::2]:8080/index.html?ok=1', 'HOST');

SELECT parse_url('http://[2001:db8::2]:8080/index.html?ok=1', 'host');

SELECT parse_url('notaurl', 'HOST');

SELECT parse_url('notaurl', 'host');

SELECT parse_url('notaurl', 'PATH');

SELECT parse_url('notaurl', 'FILE');

SELECT parse_url('notaurl', 'PROTOCOL');

SELECT parse_url('notaurl', 'QUERY');

SELECT parse_url('notaurl?key=value', 'PATH');

SELECT parse_url('notaurl?key=value', 'FILE');

SELECT parse_url('notaurl?key=value', 'QUERY');

SELECT parse_url('notaurl?key=value', 'QUERY', 'key');

SELECT parse_url('notaurl?key=value', 'HOST');

SELECT parse_url('notaurl#reference', 'REF');

SELECT parse_url('notaurl#reference', 'PATH');

SELECT parse_url('notaurl#reference', 'FILE');

SELECT parse_url('notaurl?a=1&b=2#frag', 'PATH');

SELECT parse_url('notaurl?a=1&b=2#frag', 'QUERY');

SELECT parse_url('notaurl?a=1&b=2#frag', 'QUERY', 'b');

SELECT parse_url('notaurl?a=1&b=2#frag', 'REF');

SELECT parse_url('notaurl?a=1&b=2#frag', 'FILE');

SELECT parse_url('https://example.com', 'PATH');

SELECT parse_url('https://example.com/', 'PATH');

SELECT parse_url('https://ex.com/dir%20/pa%20th.HTML', 'PATH');

SELECT parse_url('', 'PATH');

SELECT parse_url('http://example.com', 'FILE');

SELECT parse_url('http://example.com/', 'FILE');

SELECT parse_url('http://example.com?foo=bar', 'FILE');

SELECT parse_url('http://example.com#fragment', 'FILE');

SELECT parse_url('http://example.com/?foo=bar', 'FILE');

SELECT parse_url('http://ex.com/?', 'FILE');

SELECT parse_url('http://ex.com?', 'FILE');

SELECT parse_url('https://use%20r:pas%20s@example.com/dir%20/pa%20th.HTML?query=x%20y&q2=2#Ref%20two', 'QUERY');

SELECT parse_url('https://use%20r:pas%20s@example.com/dir%20/pa%20th.HTML?query=x%20y&q2=2#Ref%20two', 'QUERY', 'query');

SELECT parse_url('http://ex.com?key=', 'QUERY', 'key');

SELECT parse_url('http://ex.com?keyonly', 'QUERY', 'keyonly');

SELECT parse_url('http://ex.com?a=1&a=2', 'QUERY', 'a');

SELECT parse_url('http://ex.com?a%20b=1', 'QUERY', 'a b');

SELECT parse_url('https://example.com', 'path');

SELECT parse_url('https://example.com/a/b?x=1&y=2#frag', 'PROTOCOL');

SELECT parse_url('https://example.com/a/b?x=1&y=2#frag', 'protocol');

SELECT parse_url('https://ex.com/?Tag=ok', 'QUERY', 'tag');

SELECT parse_url('https://ex.com/?Tag=ok', 'query', 'tag');

SELECT parse_url();

SELECT parse_url('inva lid://spark.apache.org/path?query=1', 'QUERY');

SELECT parse_url('http://[::1/path', 'HOST');

SELECT parse_url('http://spark.apache.org:99999/path', 'HOST');

SELECT parse_url(col1, 'HOST')
FROM VALUES
('http://spark.apache.org/path?query=1'),
('inva lid://spark.apache.org/path?query=1'),
(NULL);

SET spark.sql.ansi.enabled=true;

SELECT parse_url('inva lid://spark.apache.org/path?query=1', 'QUERY');

SELECT parse_url('http://[::1/path', 'HOST');

SELECT parse_url('http://spark.apache.org:99999/path', 'HOST');

SELECT try_parse_url('inva lid://spark.apache.org/path?query=1', 'QUERY');

SET spark.sql.ansi.enabled=false;

SELECT parse_url(NULL, 'HOST');

SELECT parse_url('https://example.com/path?query=1', NULL);

SELECT parse_url(NULL, NULL);

SELECT parse_url(NULL, 'QUERY', 'key');

SELECT parse_url('https://example.com/path?query=1', NULL, 'key');

SELECT parse_url('https://example.com/path?query=1', 'QUERY', NULL);

SELECT parse_url(NULL, NULL, NULL);
