---
description: "Serve the read-only MCP tools of krishiv server over HTTP: the token your identity provider must issue, the built-in token issuer, limits, revocation and what a call may do."
---

# Serve MCP tools over HTTP

`krishiv server` can serve the read-only tools of [`krishiv mcp`](mcp.md) over HTTP, at `/mcp` on its admin listener
(port 8080 by default). An agent then queries the tables of the server under its own principal, with that principal's
grants. It is off until you turn it on.

`stream_status` lists the streaming queries of the server that the token's principal started; an administrator also sees
only its own. `mv_status` answers empty until the server serves materialized view status.

Every request needs a signed bearer token that is valid for 15 minutes at most. The static tokens and client
certificates of the other surfaces are not accepted at `/mcp`.

A client certificate sent beside the token must name the token's principal. When `krishiv.auth.program.trustedRoles` or
`krishiv.auth.program.confirmedRoles` is set, `/mcp` accepts only the certificates of trusted roles: it refuses
confirmed programs and every certificate that is on neither list.

The release binaries do not include it yet. Build the CLI with the feature `mcp-http`; it adds `/mcp` and the
`krishiv auth` commands used below:

```text
cargo build --release -p krishiv-cli --features mcp-http
```

## What a token must hold

Check this first if you use your own identity provider, because many providers issue longer-lived tokens by default:

| Claim | Rule |
|---|---|
| `aud` | Exactly the value of `krishiv.mcp.audience` |
| `iat`, `exp` | Both required, and at most 15 minutes apart |
| `jti` | Required, so that one token can be revoked |
| `iss` | The address of an issuer the server accepts, whose key signed the token |

A token that breaks any rule gets a `401` that does not say which rule. The reason is in the server's log.

## Turn it on

Three settings are always needed: the switch, the audience and the file that keeps revocations across restarts.

```text
krishiv.mcp.http.enabled      true
krishiv.mcp.audience          krishiv:engine:<name>:mcp
krishiv.mcp.revocation.file   /var/lib/krishiv/mcp-revoked.json
```

Keep the revocation file in a directory that belongs to the account the server runs as and that no other account can
write to. The server checks the file's own permissions, not its directory's: someone who can write to the directory can
replace the file and so undo a revocation.

Choose an audience that nothing else uses. The server refuses to start if it equals `krishiv.auth.oidc.audience`.

It also needs an issuer: your OIDC provider, the server's own, or both. With `krishiv.auth.oidc.issuer` set, tokens
from that provider that follow the rules above are accepted, and nothing more is needed.

`/mcp` follows the listener it is on: plain HTTP on loopback only, TLS on any other address. Any other address also
needs one of the server's usual sign-in methods; the MCP issuer does not count as one for the other surfaces.

## Use the built-in issuer

Without an identity provider, the server can sign tokens itself. Write a key, once:

```text
krishiv auth mcp-key init --file /etc/krishiv/mcp-key.pem
```

The command never overwrites a file, and the server refuses a key that its group or others can read. Then add:

```text
krishiv.mcp.issuer.enabled   true
krishiv.mcp.issuer.url       https://engine.example.com/
krishiv.mcp.issuer.keyFile   /etc/krishiv/mcp-key.pem
```

An admin mints a token for an agent. The command reads the admin's own token from `KRISHIV_ADMIN_TOKEN` or
`--admin-token-file`, and prints only the new token on standard output:

```text
krishiv auth mcp-token --principal ana --role operator --ttl 15m
```

The role is `viewer` unless you name another. A viewer can browse catalogs and tables but cannot select from them, so
an agent that queries needs `operator`. These tokens work at `/mcp` only.

When the admin listener asks for client certificates, give the admin's own with `--cert-file` and `--key-file`, always
both. `mcp-revoke` takes them too.

`/.well-known/jwks.json` serves the public keys of the issuer.

## Connect a client

Give the client the address and the token as a bearer header. Many clients read a configuration like this one:

```json
{
  "mcpServers": {
    "krishiv": {
      "type": "http",
      "url": "https://engine.example.com:8080/mcp",
      "headers": { "Authorization": "Bearer <token>" }
    }
  }
}
```

The server keeps no session and answers each request on its own. It is not for web pages: a request with an `Origin`
header is refused. In this version an agent cannot sign in through the browser, so someone has to give the client a new
token when the old one expires.

## Revoke access

```text
krishiv auth mcp-revoke --principal ana
krishiv auth mcp-revoke --jti <jti>
```

The first refuses every token of the principal issued up to now, whichever issuer signed it. The second refuses one
token; `mcp-token` prints its `jti` on standard error. A revoked `jti` is refused from every issuer. Both work from the
next request on. A call that is already running is not stopped: it ends normally, at the latest 30 seconds after the
time limit of a call (`krishiv.mcp.limits.timeout`).

The server has one list for all its endpoints. `--principal` therefore also refuses the principal's static token, client
certificate and older OpenID Connect tokens on Spark Connect, Flight SQL and the HTTP endpoints. See
[Revoke a credential](../deploy/single-node-server-security.md#revoke-a-credential).

**An `mcp-revoke --principal` entry ends by itself**, after the longest time a token can live plus twice the allowance
for clock differences. From then on the principal's static token and client certificate work again. If one of those
leaked, use `POST /api/admin/v1/revocations` without `until`, which holds until you lift it, and remove the static
token or the certificate from the server's configuration.

The commands do not stop you from revoking the `jti` of the token you are using yourself. The file's format is named
`krishiv-mcp-revocations`, also when `krishiv.auth.revocation.file` names it.

After `--principal`, a new token for the same principal works only once the allowance for clock differences has passed.
Until then `mcp-token` refuses to mint one, with `KRISHIV_ADMIN_PRECONDITION_FAILED` and the time to wait.

The server keeps a revoked `jti` for the longest time a token can live, plus twice the allowance for clock differences.
The built-in issuer never dates a token ahead. If your identity provider dates one ahead by more than the allowance, no
revocation made before the token's `iat` is sure to cover it: a `jti` entry can end before the token does, and a
`--principal` entry covers only tokens issued up to then. Run `--principal` once that `iat` has passed, or stop the
account at the provider.

If the command fails because the file could not be written, the revocation is active but a restart may lose it. Fix
the file and run the command again.

## Replace the key

To rotate a key, set `krishiv.mcp.issuer.previousKeyFile` to the old key and `krishiv.mcp.issuer.keyFile` to a new one,
then restart. Tokens signed with the old key stay valid until they expire; remove the old key after that.

**If a key leaked, do not rotate it.** The previous key is still trusted, so a leaked one would keep working. Set a new
key, leave `krishiv.mcp.issuer.previousKeyFile` unset and restart. All tokens of the built-in issuer stop working at
once.

## What a call may do

- **Read, and nothing else.** The statement must be a single read. It runs in a new session for the token's principal
  that allows no write, whatever the principal's grants are. The one exception is the [write tool](#let-callers-write),
  which is off unless you turn it on.
- **Built-in functions only.** A statement that calls a user-defined function, directly or through a view, is refused.
  So is one that reads a table of a Python data source. None of that code runs.
- **Tables, not paths.** A read of a file by its path (``SELECT * FROM csv.`/data/a.csv` ``) is refused, also under
  `krishiv.io.local.allowedRoots`.
- **Resources follow the tools.** [Listing the resources](mcp.md#resources) and reading one run as `list_tables` and
  `describe_table`, with the same checks and limits. A resource holds columns and no rows.
- **No environment variables.** `${env:NAME}` in a statement stays as written.
- **Connections are read, not made.** `list_connections` and `test_connection` cover the catalogs the administrator
  declared, as far as the caller may see them. No tool creates a connection, and SDK connectors are not listed yet.

## Let callers write

The endpoint has one write tool, `run_write`, and leaves it out unless you name it:

```toml
"krishiv.mcp.http.writeTools" = "run_write"
```

It runs one `INSERT INTO`, or one `CREATE TABLE ... AS SELECT` that makes a new table, and nothing else: no `MERGE`,
`UPDATE`, `DELETE` or `DROP`, no `INSERT OVERWRITE` or `REPLACE WHERE`, no `CREATE OR REPLACE TABLE`, and no table with
a `LOCATION`. A write takes two calls:

1. With `sql` alone, the tool writes nothing. It answers with the plan of the query whose rows would be
   written, with the estimated rows and bytes, and a `confirm_token`. Whether the caller may write to the table is
   checked in step 2, when the statement runs.
2. With the same `sql` and that `confirm_token`, it runs the statement.

A token works once, for five minutes, for that statement and that caller. The server keeps it in memory: after a
restart, or behind a load balancer when another server answers, the caller asks for the plan again. The two calls let a
person read the plan first, but the server cannot tell whether one did: a client can confirm on its own. Leave the
client's own approval for this tool on; the tool list marks it as one that changes data.

- **Who may write.** The statement runs as the token's principal, under the same access policy as on Spark Connect.
  Where the server's roles decide access to data, only a token with the role `admin` gets the tool, and other callers
  do not see it. Where a catalog's grants decide, every caller sees it and the grants are checked when the statement runs.
- **Where tables are stored.** As on Spark Connect, the folder or bucket of the tables must be under
  `krishiv.io.local.allowedRoots` or `krishiv.io.objectStore.allowedPrefixes`, for administrators too. Otherwise the
  write is refused with `KRISHIV_INSUFFICIENT_PERMISSIONS` on a path.
- **The other rules hold.** Built-in functions only, tables and no paths, no environment variables, and the same
  limits. `run_query` still only reads.
- **A write over the time limit** may or may not have been committed. The answer says so; read the table before you try
  again.

## Limits

They count per principal, over all its tokens:

| Setting | Default | Past the limit |
|---|---|---|
| `krishiv.mcp.limits.maxRows` | 10,000 | The result is cut and marked as truncated |
| `krishiv.mcp.limits.maxBytes` | 16 MiB | The result is cut and marked as truncated; see below for very wide rows |
| `krishiv.mcp.limits.maxCost` | none | `KRISHIV_MCP_COST_LIMIT`, before the query runs |
| `krishiv.mcp.limits.timeout` | 60 seconds | The query is cancelled |
| `krishiv.mcp.limits.concurrent` | 4 | `429` |
| `krishiv.mcp.limits.perMinute` | 120 | `429` with `Retry-After` |
| `krishiv.mcp.limits.perToken` | none | `429` with `Retry-After` (calls per minute of one token) |

The server holds at most 64 MiB of rows for one answer, or `maxBytes` when that is more. A statement whose rows pass
that is cancelled with `KRISHIV_MCP_RESULT_TOO_WIDE`: select fewer or narrower columns.

Every accepted request counts as a call, listing the tools included. When the server drains, it waits for the calls that
are running.

`krishiv.mcp.limits.maxCost` is a number of bytes: the most data a query may read, by the optimizer's estimate. A table
without statistics gives no estimate, so a query on it runs; the time and result limits still hold. `allow_heavy` does
not lift this limit.

## Audit records

The server logs one record to `krishiv::audit` for each tool call, refused ones included, and for each token minted or
revoked. A record holds no token and none of the literal values in the statement. A request over a rate limit is
recorded with the tool `-`, because its body is not read; so is a call that names no tool, with the outcome
`unknown_tool`. A statement that a limit stopped before it ran has the outcome `not_run`, and so has a `run_write` call
that wrote nothing: a plan, or a token that did not match. A mint or revoke that the
caller may not do leaves a record as well. Listing the resources is recorded as `list_tables`, reading one as
`describe_table`, and a resource URI that cannot name a table as a call that names no tool.
