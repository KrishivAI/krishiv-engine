---
description: "Keep credentials out of queries: declare secret scopes on a server and name their values with secret('scope', 'key')."
---

# Secret scopes

**Anyone who may use a scope is trusted with its values.** A query names a secret with `secret('<scope>', '<key>')` and
never contains its value, and the engine keeps the value out of its own output. It does not restrict where the value is
sent: a caller with `USAGE` on a scope can give its secrets to any endpoint the server lets them reach. Grant `USAGE`
as you would hand out the credential itself.

A program that embeds the engine and registers a connector reads it with `option_secret`, which takes the option, the
scope and the key:

```rust
let orders = session
    .read()
    .format("my_connector")
    .option("user", "reader")
    .option_secret("password", "warehouse", "password")
    .load(["orders"]);
```

`option_secret` is a Krishiv extension. `EXPLAIN`, the query log and the query history show
`secret('warehouse', 'password')`, or only the option's name, and never the value.

**SQL cannot do this in 0.4:** no SQL statement reads a registered connector, so `WITH (...)` and `OPTIONS (...)` have
nothing to give a secret to. A temporary view made from the DataFrame above can be queried from SQL.

The Python `DataFrameReader` has the same `option_secret`, but a connector is registered from Rust, and the sources that
a Python program can read (files, tables and Python data sources) refuse a reference.

## Where a reference works

| Place | `secret(...)` |
|---|---|
| `.option_secret("option", "scope", "key")` of a DataFrame reader, for a registered connector | Yes |
| The same, for a file format, `jdbc`, a table or a Python data source | Refused with `KRISHIV_UNSUPPORTED_FEATURE` |
| `FROM t WITH ('option' = secret('scope', 'key'))` | No: SQL cannot read a connector in 0.4, and a file format refuses a secret |
| `WITH (...)` of the table an `INSERT`, `UPDATE`, `DELETE` or `MERGE` writes | Syntax error |
| `OPTIONS (...)` of `CREATE TABLE`, `CREATE TEMPORARY VIEW` and `CACHE TABLE` | Refused with `KRISHIV_UNSUPPORTED_FEATURE`: these options are stored as text |
| Credentials of an object store (`fs.s3a.*` and the like) | Refused. Use the server's settings or a [declared catalog](../concepts/known-differences.md#declared-catalogs-krishivcatalogname-sparksqlcatalogname) |
| `.option("password", "...")` of a DataFrame reader or writer | No: the text is passed on as it is |
| `SELECT secret('scope', 'key')` | Refused: it is not a string function |

## Declare a scope

An administrator declares scopes in the server's settings. They are read once at startup: `SET`, `RESET` and session
settings under `krishiv.secrets.` are refused with `CANNOT_MODIFY_STATIC_CONFIG`.

```properties
krishiv.secrets.warehouse.provider    kubernetes
krishiv.secrets.warehouse.path        /var/run/secrets/warehouse
krishiv.secrets.warehouse.tenants     payments,risk

krishiv.secrets.partners.provider     env
krishiv.secrets.partners.prefix       PARTNER_SECRET_
```

| Setting of a scope | Meaning |
|---|---|
| `provider` | `env`, `file`, `kubernetes`, or the name of a provider your build registers. Required. |
| `prefix` | `env` only, required: the key `TOKEN` is the variable `<prefix>TOKEN`. |
| `path` | `file` and `kubernetes` only, required: an absolute directory with one file per key. |
| `tenants` | The tenants whose principals see the scope, separated by commas. Without it, every tenant does. |
| `minRole` | `admin` (the default) or `operator`: the lowest role that may use the scope. Only with the `roles` access provider. |

A scope name has letters, digits, `_` and `-`. An unknown setting stops the server at startup, because it may be a
misspelled restriction.

## Providers

| Provider | Key | Largest value | Checks |
|---|---|---|---|
| `env` | `A-Z`, `0-9`, `_` | 16 KiB | the variable is UTF-8 |
| `file` | letters, digits, `_`, `.`, `-`, not starting with `.` | 64 KiB | no access for group or others (`0600`, `0400`); no link leaves the directory |
| `kubernetes` | as `file` | 64 KiB | the directory is a mounted Secret volume; no access for others and no group write; no link leaves the directory |

Kubernetes mounts a Secret with mode `0644` unless you say otherwise, and the `kubernetes` provider refuses that. Set
`defaultMode: 0440` on the volume.

`file` and `kubernetes` need a Unix system.

A program that embeds the engine can register its own provider with `EngineRuntimeBuilder::secret_provider`.

## Who may use a scope

Every use needs `USAGE` on the scope, whoever wrote the query:

| Access provider | `USAGE` on a scope |
|---|---|
| `roles` | `admin`; also `operator` when the scope sets `minRole = operator` |
| `external`, `roles+external` | your policy service (with `roles+external`, an administrator only); `minRole` is refused |
| grants, in a [library session](../deploy/access-control.md#grants-in-a-library-session) | `GRANT USAGE ON SECRET SCOPE warehouse TO ...` |

A server with secret scopes does not start without authentication.

The engine asks again while a query runs, so taking `USAGE` away, or removing the secret, also stops a running query at
its next refresh: a connector's read or write checks this at each batch, before it opens a partition or a writer, and before
it commits.

In every session, `${env:..}` and `${system:..}` of a variable under an `env` scope's prefix stay as written: only
`secret()`, which asks for `USAGE`, reads it.

## Rotation

A running query keeps a value for `krishiv.secrets.refreshInterval` (5 minutes; 10 seconds to 1 hour) and then reads it
again, so a changed file or an updated Kubernetes Secret is picked up without a restart. When a provider cannot answer,
the query keeps the last value for up to `krishiv.secrets.maxStaleIntervals` more intervals (3; `0` to `100`) and then
fails. A secret that was removed, or a `USAGE` that was taken away, is not kept.

A connector is opened with the value, so a new value reaches it the next time a query opens it.

The environment of a process does not change, so a value of the `env` provider needs a restart.

## What is refused at startup

- Two scopes that would read the same values: `env` prefixes where one starts with the other (on Windows in any
  case), one directory twice, or one directory inside another.
- A scope that would give out a secret of the server itself, such as a variable named by `env:` or a file named by
  `file:` in another setting, or the TLS certificate or key.
- A `file` or `kubernetes` scope whose directory lies in a directory of `krishiv.io.local.allowedRoots`, or holds one
  (links resolved): a statement could read the files by path, without `USAGE`.
- An `env` scope together with `krishiv.server.sql.substituteEnvironment = true`: a statement could read the variables
  as plain text.

## Errors

| Error class | Meaning |
|---|---|
| `KRISHIV_SECRET_NOT_FOUND` | No such scope or key, or the scope belongs to another tenant. The text is the same for all three. |
| `KRISHIV_INSUFFICIENT_PERMISSIONS` | No `USAGE` on the scope. |
| `KRISHIV_SECRET_UNAVAILABLE` | The provider could not answer: a wrong file mode, a missing directory, a value that is too large. The reason and the path are in the server log only (target `krishiv::secrets`). |

## Related

- [Access control](../deploy/access-control.md)
- [Securing a single-node server](../deploy/single-node-server-security.md)
