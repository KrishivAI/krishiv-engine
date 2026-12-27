# TLS test fixtures (P3-T002 PR-14c)

Test-only certificates and keys, made with the `openssl` CLI (not a dependency) on 2026-11-12;
never use them anywhere else. EC P-256, valid until 2126 except `expired.pem`.

- `ca.pem`: the test CA (`CN=krishiv test CA`), signs everything below but `client_ca2.*` and `program.*`. Its key is not kept.
- `server.pem`/`.key`/`.der`, `server2.*`: `CN=localhost` / `CN=localhost-2`, SAN `DNS:localhost`, `IP:127.0.0.1`, serverAuth.
- `client.*`: `O=krishiv, CN=etl-job`, SAN `URI:spiffe://krishiv.test/etl`, `DNS:etl.krishiv.test`, clientAuth.
- `client2.*`: two CNs (`a`, `b`), two URIs and two DNS names: refused by every `principalFrom` rule.
- `nosan.*`: `CN=reporting`, no subjectAltName.
- `expired.*`: SAN URI `spiffe://krishiv.test/old`, valid 2020-01-01 to 2020-01-02.
- `ca2.pem`: a second test CA (`CN=krishiv test CA 2`), signs only `client_ca2.*`; its key is not kept. Made 2026-12-22.
- `client_ca2.*`: the same names as `client.*`, signed by `ca2.pem` (for the CA rotation tests).
- `ca3.pem`: a third test CA (`CN=krishiv test CA 3`), signs only `program.*`; its key is not kept. Made 2026-12-22.
- `program.*` (`.der` made from the `.pem` on 2026-12-23): `O=krishiv, CN=platform-mcp`, one SAN `URI:spiffe://acme-install/krishiv-dataplane/platform-mcp`,
  clientAuth: a platform program's certificate (MCP-E3).

Key files are mode 0600 in the tests (git does not keep modes; the tests copy them).
