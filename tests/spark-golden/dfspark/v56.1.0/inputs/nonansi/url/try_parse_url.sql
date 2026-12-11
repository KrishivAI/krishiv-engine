--SET spark.sql.mapKeyDedupPolicy=EXCEPTION,spark.sql.timeType.enabled=true,spark.sql.session.timeZone=UTC

SELECT try_parse_url('https://example.com/a?x=1', 'QUERY', 'x');

SELECT try_parse_url('https://example.com/a?x=1', 'query', 'x');

SELECT try_parse_url('www.example.com/path?x=1', 'HOST');

SELECT try_parse_url('www.example.com/path?x=1', 'host');

SELECT try_parse_url('https://example.com/?a=1', 'QUERY', 'b');

SELECT try_parse_url('https://example.com/?a=1', 'query', 'b');

SELECT try_parse_url('https://example.com/path#frag', 'REF');

SELECT try_parse_url('https://example.com/path#frag', 'ref');

SELECT try_parse_url('ftp://user:pwd@ftp.example.com:21/files', 'USERINFO');

SELECT try_parse_url('ftp://user:pwd@ftp.example.com:21/files', 'userinfo');

SELECT try_parse_url('http://[2001:db8::2]:8080/index.html?ok=1', 'HOST');

SELECT try_parse_url('http://[2001:db8::2]:8080/index.html?ok=1', 'host');

SELECT try_parse_url('notaurl', 'HOST');

SELECT try_parse_url('notaurl', 'host');

SELECT try_parse_url('notaurl', 'PATH');

SELECT try_parse_url('notaurl', 'FILE');

SELECT try_parse_url('notaurl', 'PROTOCOL');

SELECT try_parse_url('notaurl', 'QUERY');

SELECT try_parse_url('notaurl?key=value', 'PATH');

SELECT try_parse_url('notaurl?key=value', 'FILE');

SELECT try_parse_url('notaurl?key=value', 'QUERY');

SELECT try_parse_url('notaurl?key=value', 'QUERY', 'key');

SELECT try_parse_url('notaurl?key=value', 'HOST');

SELECT try_parse_url('notaurl#reference', 'REF');

SELECT try_parse_url('notaurl#reference', 'PATH');

SELECT try_parse_url('notaurl#reference', 'FILE');

SELECT try_parse_url('notaurl?a=1&b=2#frag', 'PATH');

SELECT try_parse_url('notaurl?a=1&b=2#frag', 'QUERY');

SELECT try_parse_url('notaurl?a=1&b=2#frag', 'QUERY', 'b');

SELECT try_parse_url('notaurl?a=1&b=2#frag', 'REF');

SELECT try_parse_url('notaurl?a=1&b=2#frag', 'FILE');

SELECT try_parse_url('https://example.com', 'PATH');

SELECT try_parse_url('https://example.com/', 'PATH');

SELECT try_parse_url('https://ex.com/dir%20/pa%20th.HTML', 'PATH');

SELECT try_parse_url('', 'PATH');

SELECT try_parse_url('http://example.com', 'FILE');

SELECT try_parse_url('http://example.com/', 'FILE');

SELECT try_parse_url('http://example.com?foo=bar', 'FILE');

SELECT try_parse_url('http://example.com#fragment', 'FILE');

SELECT try_parse_url('http://example.com/?foo=bar', 'FILE');

SELECT try_parse_url('http://ex.com/?', 'FILE');

SELECT try_parse_url('http://ex.com?', 'FILE');

SELECT try_parse_url('https://use%20r:pas%20s@example.com/dir%20/pa%20th.HTML?query=x%20y&q2=2#Ref%20two', 'QUERY');

SELECT try_parse_url('https://use%20r:pas%20s@example.com/dir%20/pa%20th.HTML?query=x%20y&q2=2#Ref%20two', 'QUERY', 'query');

SELECT try_parse_url('http://ex.com?key=', 'QUERY', 'key');

SELECT try_parse_url('http://ex.com?keyonly', 'QUERY', 'keyonly');

SELECT try_parse_url('http://ex.com?a=1&a=2', 'QUERY', 'a');

SELECT try_parse_url('http://ex.com?a%20b=1', 'QUERY', 'a b');

SELECT try_parse_url('https://example.com', 'path');

SELECT try_parse_url('https://example.com/a/b?x=1&y=2#frag', 'PROTOCOL');

SELECT try_parse_url('https://example.com/a/b?x=1&y=2#frag', 'protocol');

SELECT try_parse_url('https://ex.com/?Tag=ok', 'QUERY', 'tag');

SELECT try_parse_url('https://ex.com/?Tag=ok', 'query', 'tag');

SELECT try_parse_url('inva lid://spark.apache.org/path?query=1', 'QUERY');

SELECT try_parse_url(NULL, 'HOST');

SELECT try_parse_url('https://example.com/path?query=1', NULL);

SELECT try_parse_url(NULL, NULL);

SELECT try_parse_url(NULL, 'QUERY', 'key');

SELECT try_parse_url('https://example.com/path?query=1', NULL, 'key');

SELECT try_parse_url('https://example.com/path?query=1', 'QUERY', NULL);

SELECT try_parse_url(NULL, NULL, NULL);
