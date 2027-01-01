# The Krishiv Data Engine image

`docker/Dockerfile` builds `krishiv` with the server, Spark Connect, Arrow Flight SQL, the web console, Delta
and Iceberg tables, structured streaming with Kafka, and the cloud object stores
(`--features server,connect,flight-sql,cloud,ui,delta,iceberg,catalog-iceberg-rest,catalog-unity,mcp,telemetry-logs,streaming,kafka`) on
`gcr.io/distroless/cc-debian12`: glibc and CA certificates, with no shell and no package manager.
It runs as uid/gid 10001 (never root), exposes two ports and has a `HEALTHCHECK` (`krishiv health`, which asks `/healthz`).

| Port | Serves |
|---|---|
| 15002 | Spark Connect and Arrow Flight SQL (one listener) |
| 8080 | admin: `/healthz`, `/readyz`, `/metrics`, the web console |

`ENTRYPOINT ["/usr/local/bin/krishiv", "container-entrypoint"]`, `CMD ["server"]`: the entrypoint (part of the
binary) runs `krishiv server --host 0.0.0.0`
with authentication and TLS supplied (the server refuses a non-loopback bind without both, ADR 0046). Any other
`krishiv` command passes through (`docker run --rm krishiv sql -e "SELECT 1"`).

Build (context: the repository root; amd64 and arm64 are built natively, one image each):

```text
docker buildx build -f docker/Dockerfile -t krishiv .
docker buildx build --platform linux/amd64,linux/arm64 -f docker/Dockerfile -t krishiv .   # multi-arch manifest
```

For a shell inside the container (troubleshooting), build the debug variant, which adds busybox:

```text
docker buildx build -f docker/Dockerfile -t krishiv:debug \
  --build-arg RUNTIME_BASE=base-debug .
docker run --rm -it --entrypoint /busybox/sh krishiv:debug
```

Every published tag also exists as a `-debug` tag (`ghcr.io/krishivai/krishiv:<version>-debug`, `:latest-debug`):
the same image on that base.

Release binaries for Linux are stripped. The line tables of `krishiv-linux-aarch64` are a separate release asset,
`krishiv-linux-aarch64.debug`: put it beside the binary (gdb, lldb and perf find it through the binary's debuglink),
or use `perf report --symfs`/`addr2line -e krishiv-linux-aarch64.debug <address>`. The x86-64 binaries
(`krishiv-linux-x86_64`, `krishiv-compat-linux-x86_64`) have no `.debug` asset yet.

## Licenses

Krishiv's `LICENSE` and `NOTICE`, and `THIRD-PARTY-NOTICES.txt` (every third-party crate linked into the binary,
with the license and notice texts its package carries), are in `/usr/share/doc/krishiv/` in the image.

## Running the server

One command, one variable:

```text
docker run -d --name krishiv -p 15002:15002 -p 8080:8080 -e KRISHIV_AUTH_TOKEN=change-me-to-32-or-more-characters-of-your-own krishiv
docker cp krishiv:/var/lib/krishiv/tls/cert.pem .      # the self-signed certificate it generated
```

Clients connect with `sc://localhost:15002/;use_ssl=true;token=change-me-to-32-or-more-characters-of-your-own` (PySpark: set
`GRPC_DEFAULT_SSL_ROOTS_FILE_PATH=cert.pem` to trust the certificate). The console is `https://localhost:8080/`.

| Setting | Default |
|---|---|
| token | `KRISHIV_AUTH_TOKEN` (at least 32 characters: the server refuses a shorter token at start), else the file `KRISHIV_AUTH_TOKEN_FILE` (default `/run/secrets/krishiv_token`, a Docker or compose secret; copied to a private file, so any mode works as long as uid 10001 can read it, e.g. compose `uid: "10001"`, `mode: 0400`; a set but unreadable file is an error), else a random token generated on first start and printed in the container log. It is one admin principal, `docker`, whose token expires on `KRISHIV_AUTH_TOKEN_EXPIRES` (YYYY-MM-DD, default one year from start). Local files may be read and written only under `/data` (a volume; `KRISHIV_ALLOWED_ROOTS` sets a comma-separated list of other existing directories), because a server with authentication allows no local path otherwise. |
| certificate | `KRISHIV_TLS_CERT` and `KRISHIV_TLS_KEY` (default `/etc/krishiv/tls/cert.pem` and `key.pem`), else a self-signed certificate (`localhost`, `127.0.0.1`, the container's host name) generated on first start in `KRISHIV_TLS_DIR` (default `/var/lib/krishiv/tls`; its path is printed). Mount that directory to keep the certificate. |

The key must not be readable by group or others (a token file is copied, so its mode does not matter). To configure authentication yourself (several
tokens, OIDC, client certificates) pass your own `--conf krishiv.auth.*` or `krishiv.server.tls.*` settings after
`server` (also `--conf=...` and `spark.connect.authenticate.*`): the entrypoint adds nothing but `--host 0.0.0.0` (pass your own `--host` to override).
With `KRISHIV_KEEP_SECURITY=true` it still adds its token and certificate, before your settings. `KRISHIV_SETTINGS_FILE` names a file with more settings, one `KEY=VALUE` a line (`#` starts a comment line); a setting on the command line wins over the file's. With `KRISHIV_SETTINGS_ALLOWED` set, even to nothing, the file may set authentication, TLS and the shutdown time only as that variable lists, one `NAME`, `NAME=VALUE` or `PREFIX.*` a line, and never a token. `KRISHIV_TLS_NAMES` adds comma-separated names to the generated certificate. The health check probes port 8080, so keep the admin port. `.github/scripts/docker-smoke.sh` runs the one-variable start with PySpark 4.x
on both architectures in CI.

For a throwaway loopback-only run, publish no port and use `docker exec`, or run `--network host` with
`server --host 127.0.0.1`.
