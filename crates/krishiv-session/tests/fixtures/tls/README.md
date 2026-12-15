# TLS test fixtures (P3-T002 PR-14c)

Test-only certificates and keys, made with the `openssl` CLI (not a dependency) on 2026-11-12;
never use them anywhere else. EC P-256, valid until 2126 except `expired.pem`.

- `ca.pem`: the test CA (`CN=krishiv test CA`), signs everything below. Its key is not kept.
- `server.pem`/`.key`/`.der`, `server2.*`: `CN=localhost` / `CN=localhost-2`, SAN `DNS:localhost`, `IP:127.0.0.1`, serverAuth.
- `client.*`: `O=krishiv, CN=etl-job`, SAN `URI:spiffe://krishiv.test/etl`, `DNS:etl.krishiv.test`, clientAuth.
- `client2.*`: two CNs (`a`, `b`), two URIs and two DNS names: refused by every `principalFrom` rule.
- `nosan.*`: `CN=reporting`, no subjectAltName.
- `expired.*`: SAN URI `spiffe://krishiv.test/old`, valid 2020-01-01 to 2020-01-02.

Program certificates (MCP-E3, `krishiv.auth.program.clientCa`), made 2026-12-14, valid 2020 to 2126:

- `program-ca.pem`: a second CA that signs programs only. No CA or intermediate key is kept.
- `program-int.pem`: an intermediate it signed, which signs the two leaves below.
- `program.*`: a program's leaf with the names of `client.*` (an ordinary operator), so a server that takes it for
  an ordinary certificate lets it in and the test fails.
- `program-expired.*`: the same, valid 2020-01-01 to 2020-01-02.
- `program-ca-reissued.pem` (same name and key), `program-ca-renamed.pem` (same key), `program-ca-same-name.pem`
  (same name): each is refused as `krishiv.auth.clientCa` next to `program-ca.pem`.

Key files are mode 0600 in the tests (git does not keep modes; the tests copy them).
