---
description: "Securing a single-node Krishiv server: admin token roles, what the admin endpoints allow, path and object-store confinement, and credential rules."
---

# Securing a single-node server

This page covers a single-node `krishiv server`: one process that serves Spark Connect clients, the metrics
endpoint and the web console. It describes what the server checks today.

## Admin endpoints and token roles

The server's admin listener serves `/metrics`, the web console and its API. Those routes check a bearer token
against static tokens you configure:

```text
krishiv.auth.tokens.<name>.secret     the token value
krishiv.auth.tokens.<name>.principal  the user name the token acts as
krishiv.auth.tokens.<name>.role       viewer, operator or admin
```

Each role may do this:

| Route | viewer | operator | admin |
|---|---|---|---|
| `/metrics` (Prometheus scrape) | yes | yes | yes |
| Console pages that show queries | no | yes | yes |
| Cancel a query from the console | no | yes | yes |
| The console's Environment page (the server's settings, secrets hidden) | no | no | yes |

Some routes stay open without a token: `/healthz` and `/readyz`.

Failures are reported as follows:

- A missing or wrong token gets `401` with a `WWW-Authenticate: Bearer` header. The token is never echoed back.
- A token that is allowed to reach the route but lacks the role gets `403`. The server records one audit entry with
  the principal, role, route and the action.
- After repeated failures, the client is throttled and gets `503`. The threshold is `krishiv.auth.failureThrottle.maxFailures`.

If you configure no tokens, the server prints a random start-up token, as before, and accepts only that token.

## Which OIDC access tokens are accepted

With `krishiv.auth.oidc.issuer` set, the server also accepts access tokens (JWTs) from that OIDC provider.
[Deployment](index.md) shows how to configure the provider and map its groups to roles. A token is accepted only if
all of these hold:

- **Signature:** a key from the issuer's key set signed it, with an algorithm listed in
  `krishiv.auth.oidc.algorithms`. The default is `RS256` only; the list may hold `RS256`, `RS384`, `RS512`, `ES256`
  and `ES384`. The key's type, and its own `alg` if it has one, must fit that algorithm. Unsigned tokens and HMAC
  algorithms are never accepted, and a key inside the token itself is ignored.
- **Issuer:** `iss` equals `krishiv.auth.oidc.issuer` exactly.
- **Audience:** `aud` holds `krishiv.auth.oidc.audience`, or `krishiv:cmp:<id>` where `<id>` is the server's
  `krishiv.compute.id`.
- **Time:** `exp` is present and has not passed. `nbf` and `iat`, if present, are not in the future.
  `krishiv.auth.oidc.clockSkew` (default 1 minute, at most 5) allows for clocks that differ.
- **Lifetime:** the time from `iat` to `exp` is at most `krishiv.auth.oidc.maxLifetime` (default and maximum 24 hours).
  Without `iat`, the time left until `exp` counts.
- **Form:** the token is at most 16 KiB. Its header type, if present, is `JWT` or `at+jwt` (in any letter case, with or
  without `application/` in front), it has no `crit` header, and no JSON member appears twice.
- **User name:** the claim `krishiv.auth.oidc.principalClaim` (default `sub`) is present, not empty, at most 256 bytes
  long, and has no control characters or invisible format characters.
- **Groups:** the claim `krishiv.auth.oidc.roleClaim` (default `groups`), if present, is a string or a list of at most
  256 strings.

## Revoke a credential

An administrator can refuse a credential before it expires, through the [admin API](../reference/admin-api.md):

```text
POST /api/admin/v1/revocations
{"principals": ["ana"], "endLiveWork": true}
```

- `principals` refuses every token issued to the principal up to now, and the principal's static token and client
  certificate. It also refuses acting for that principal. A token issued later works again, where "later" allows for
  clock differences: the token must be issued more than the allowed clock difference plus one second after the
  revocation (about a minute with the defaults), so a new sign-in right after it is still refused. The allowed
  difference is the larger of the ones set for OpenID Connect (`krishiv.auth.oidc.clockSkew`) and for assertions. A
  static token and a certificate carry no issue time, so they stay refused until the entry ends (`until`) or is
  lifted.
- `tokenIds` refuses single tokens by their `jti`. The server does not check whether one is your own.
- `endLiveWork` also ends the open sessions of the principals and cancels their queries. Without it, sessions that are
  already open go on.

The caller gets the usual answer for a wrong credential; the audit log has the reason `revoked`. `GET /revocations`
lists the entries and `POST /revocations:lift` removes them. You cannot revoke your own principal.

Set `krishiv.auth.revocation.file` to keep the list across restarts. Without it, a restart accepts the credentials
again. Keep the file in a directory that only the server's account can write to: the server does not check the
directory. If `krishiv.mcp.revocation.file` is also set, both must name the same file. **A leaked static token must be
removed from the server's configuration before you lift its entry.**

Each server has its own list. If you run several, send the call to each one.

## Path confinement

A server without authentication lets clients read and write any path the server process can reach. Once you configure
authentication, no path is open until you name it: add the directories and prefixes clients may use.

| Setting | What it allows |
|---|---|
| `krishiv.io.local.allowedRoots` | Local paths under the listed absolute directories, for every role, admin included. |
| `krishiv.io.objectStore.allowedPrefixes` | Object-store locations under the listed prefixes, for example `s3://bucket/prefix` or `abfss://container@account.dfs.core.windows.net/prefix`. |

Rules that apply:

- Anything outside these lists is refused for every role. Inside them, the token's role decides.
- Object-store prefixes match whole path segments. `s3://` and `s3a://` are the same store. An Azure prefix must name
  its account host, so a path that takes its account from the client's settings never matches.
- Glob characters, `%`, `?`, `#`, embedded credentials, and `.` or `..` segments are refused when the server starts.
- With `allowedRoots` set, a symbolic link that points outside every listed root is refused.
- `http://` and `https://` locations are refused until you list them in `allowedPrefixes`. Listing one is the way
  to enable it. Even then, a read that infers its schema is refused, as in Spark.

These settings are read at start-up.

**Do not list a bucket whose tables a catalog guards.** Inside a listed prefix only the role decides: `operator` and `admin` may read
every file there, also the files of a table that the catalog would refuse them. If a declared catalog holds the table rights, leave its
bucket out of `allowedPrefixes` and let the catalog hand out credentials. See
[Let the catalog decide who may read](../connectors/iceberg-rest-catalog.md#let-the-catalog-decide-who-may-read).

## Credentials and store options

In server mode, the server's own ambient cloud credentials (for example an instance role) reach only the prefixes
in `allowedPrefixes`. Listing a prefix is the only opt-in.

Store options set by a client are split into two groups:

- **Inline credentials** (access keys, secrets, session tokens, SAS tokens, the Hugging Face token) may be
  passed by any client that can read the data.
- **Everything else** (endpoints, regions, accounts, proxies, key files) needs the admin role on the cluster. This
  check runs on reads, writes, `CREATE TABLE ... OPTIONS`, `SET` and `spark.conf.set`, before the value is used or stored.

To keep a credential out of queries altogether, declare a [secret scope](../guides/secret-scopes.md) and let clients name its values.

S3 regions are validated, so a region cannot point the client at another host.

Embedded use, where the Python or Rust code runs in your own process, is not affected by these rules.

## The Spark Connect server

It is part of 0.3 (see [Deployment](index.md)). The authentication and TLS settings on this page and in the deployment guide apply to it.

## What is not in this release

- **OpenID Connect (OIDC) access tokens, up to 0.3.2.** Those builds refuse the `krishiv.auth.oidc.*` settings at
  start-up: use static tokens there. Later builds accept them (see [Deployment](index.md)).
