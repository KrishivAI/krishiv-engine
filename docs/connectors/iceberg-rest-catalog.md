---
description: "Declare an Iceberg REST catalog: every setting, authentication modes, delegation and limits."
---

# Iceberg REST catalog

**Source: yes. Sink: appends, whole-table overwrites, `DELETE` and `UPDATE`, with `option.write = true` (see [Iceberg](iceberg.md)).** **Artifacts:** the Docker image; the Python wheel from 0.3.1 (on the session builder); in a
server built with the `catalog-iceberg-rest` feature. The 0.3.2 release binary has it.

A catalog is declared by settings: startup settings in server mode, the session builder in an embedded session, and the config of
`krishiv.start_local` for a local Connect server. The same keys under
Spark's `spark.sql.catalog.<name>` prefix are accepted. Declaring never connects: a catalog that is down does not stop the server.

<!-- no-run: needs LAKE_TOKEN set and a running Iceberg REST catalog -->
```python
from krishiv.sql import SparkSession

spark = (
    SparkSession.builder
    .config("krishiv.catalog.lake.type", "iceberg-rest")
    .config("krishiv.catalog.lake.uri", "https://catalog.example.com/api/catalog")
    .config("krishiv.catalog.lake.warehouse", "analytics")
    .config("krishiv.catalog.lake.storage", "allowed-prefixes")
    .config("krishiv.catalog.lake.auth", "token")
    .config("krishiv.catalog.lake.token", "env:LAKE_TOKEN")
    .config("krishiv.catalog.default", "lake")
    .create()
)
spark.sql("SELECT * FROM lake.sales.orders LIMIT 10").show()
```

This example is one person's embedded session: one catalog token, and files read with the session's own storage key. On a server that
several people use, declare the catalog as in [Let the catalog decide who may read](#let-the-catalog-decide-who-may-read).

| Key (`krishiv.catalog.<name>.`) | Default | Meaning |
|---|---|---|
| `type` | required | `iceberg-rest`; `sql` is [Iceberg's SQL catalog on a SQLite file](../guides/lakehouse-tables.md#share-a-sqlite-catalog-with-pyiceberg) (`hive`, `unity`, `glue`, `memory` are recognised; see [Hive](hive-metastore.md), [Unity](unity-catalog.md), [Glue](aws-glue.md)) |
| `uri`, `warehouse` | required, none | the endpoint and the warehouse |
| `auth` | `none` | `none`, `token`, `client-credentials` or `delegated` |
| `token`, `clientSecret` | none | a secret by reference: `env:NAME` or `file:/path`, never the value |
| `clientId`, `tokenEndpoint`, `scope`, `audience` | none | `client-credentials` needs `clientId`, `clientSecret`, `tokenEndpoint` |
| `delegation` | `exchange` | with `auth = delegated`: `exchange` (RFC 8693, needs `tokenEndpoint` and `audience`) or `forward` (the caller's own token; needs `audience`) |
| `actorToken` | `client-credentials` | for `exchange`: `client-credentials` sends a token of the server's own client (`clientId`, `clientSecret`) as the actor; `none` sends no actor token. With `none`, `clientId` and `clientSecret` are optional, and when set the server logs in as that client on the exchange request itself, which [Keycloak needs](#exchange-tokens-with-keycloak) |
| `storage` | `vended` | `vended`: reads use the credentials the catalog hands out; a table the catalog gives no vended credential for, and a file outside the vended prefixes, are refused |
| `tenants` | every tenant | the tenants that may use the catalog |
| `allowInsecure` | `false` | allows an `http://` uri; server mode only |
| `allowConfigKeys` | none | catalog-supplied config keys that may be applied. The declaration accepts it, but no key is applied yet: a vended `s3.endpoint` is never used, so set the store's endpoint in the session (`fs.s3a.endpoint`); without it, vended keys for a store that is not AWS are refused |
| `option.prefix` | none | the REST path prefix (`v1/<prefix>/...`): plain segments separated by `/`. A `prefix` in the server's `/v1/config` `overrides` wins over it; it wins over one in `defaults` |
| `option.write` | `false` | `true` lets `INSERT`, the DataFrame appends and the [DDL below](#schemas-and-tables) change the catalog; `false` keeps it read-only |
| `option.signingName` | | turns on AWS SigV4 signing of catalog requests for this service name; needs `option.region`, `option.accessKeyId` and `option.secretAccessKey` (optional `option.sessionToken`; secrets are `env:NAME` or `file:/path`), cannot be combined with another auth setting, and is required for Amazon S3 Tables |

`krishiv.catalog.default` names the catalog used for unqualified names. `krishiv.catalog.requestTimeout`, `maxMetadataBytes` and `maxColumns`
bound one request, one piece of metadata and one schema. With `auth = delegated` every request carries the calling user's identity, so the
catalog decides what that user may see. `delegation` and `vended` are reserved names, not catalogs.

## Exchange tokens with Keycloak

Keycloak exchanges a token only for a client that logs in on the same request, and takes no actor token:

```text
krishiv.catalog.lake.auth          = delegated
krishiv.catalog.lake.delegation    = exchange
krishiv.catalog.lake.actorToken    = none
krishiv.catalog.lake.tokenEndpoint = https://keycloak.example.com/realms/lake/protocol/openid-connect/token
krishiv.catalog.lake.audience      = lakekeeper
krishiv.catalog.lake.clientId      = krishiv
krishiv.catalog.lake.clientSecret  = env:KRISHIV_CLIENT_SECRET
```

In Keycloak, turn on "Standard token exchange" for the client `krishiv`, and make sure that the users' tokens name
`krishiv` in their audience and that the client may ask for the catalog's audience.

## Let the catalog decide who may read

On a shared server, the catalog's own rights (Lakekeeper with OpenFGA, for example) hold for each user of Spark Connect, Flight SQL and the SQL
statement API when all four of these are true:

1. Clients log in with OIDC, so every request carries the user's own token.
2. The catalog has `auth = delegated`. The catalog then sees the user, not the server.
3. The catalog has `storage = vended`, the default. Files are read with the short-lived credentials the catalog hands out for that table.
4. The catalog's bucket is **not** in `krishiv.io.objectStore.allowedPrefixes`. Tables are then read by name only.

```text
krishiv.catalog.lake.type = iceberg-rest
krishiv.catalog.lake.uri = https://catalog.example.com/catalog
krishiv.catalog.lake.warehouse = analytics
krishiv.catalog.lake.auth = delegated
krishiv.catalog.lake.delegation = forward
krishiv.catalog.lake.audience = lakekeeper
krishiv.catalog.lake.storage = vended
```

A user without the right to a table is then refused, and so is a read of the table's files by path. The catalog chooses the error: when it
answers 404, as Lakekeeper does for a table the user may not see, the user gets `TABLE_OR_VIEW_NOT_FOUND`, as for a table that does not
exist. When it answers 403, the user gets `KRISHIV_CATALOG_FAILURE` with that status, which tells them that the catalog refused the request.

A client that logs in with a static service token or a client certificate has no user token to pass on. A delegated catalog then refuses
with `KRISHIV_CATALOG_DELEGATION_UNAVAILABLE`.

**When the catalog's rights do not hold for each user.** In these setups Krishiv's roles decide, not the catalog's table rights:

| Setup | What decides |
|---|---|
| The catalog's bucket is in `allowedPrefixes` and the server has a storage key or an instance role for it | Every `operator` and `admin` may read the files under that prefix by path, whatever the catalog says |
| `storage = allowed-prefixes` | The same: this mode needs the listed bucket and the server's key. Use it when everyone on the server may read the whole bucket |
| `auth = token` or `auth = client-credentials` | The catalog sees one client for everybody, so every `operator` and `admin` has that client's rights |
| No login on the server | There are no users to tell apart. A delegated catalog refuses, but listed paths are open to everyone |
| An embedded session | The process holds the keys, so its user has the rights of those keys |

**After a right is taken away.** The server keeps a table's metadata for 30 seconds for each user and the claims of their token, so a
user who has just read the table can read it for up to 30 seconds more. Storage credentials that were already handed out stay valid until they expire; the catalog sets
that time.

A permanent view made in Krishiv over such a table is not under the catalog's rights; see
[Views over a table you may not read](../deploy/access-control.md#views-over-a-table-you-may-not-read).

## Schemas and tables

With `option.write = true`: `CREATE SCHEMA`, `ALTER SCHEMA` (`SET PROPERTIES`, `SET LOCATION`, `COMMENT ON SCHEMA`),
`DROP SCHEMA`, `CREATE TABLE`, `DROP TABLE` and `TRUNCATE TABLE` (no `PARTITION`). `CREATE TABLE` takes columns, `COMMENT`, `TBLPROPERTIES`, `LOCATION`,
`PARTITIONED BY` column names and `IF NOT EXISTS`; partition transforms, column comments and column defaults are refused.
`DROP SCHEMA` drops only an empty schema, with or without `CASCADE`. A DDL request the server may have received is not
sent again: after an error, check the catalog before running the statement again.

## Row filters and column masks

A catalog may answer `loadTable` with `read-restrictions` (Iceberg REST specification, 1.12.0): the rows the caller may read and the
columns it reads masked. Krishiv applies both to every read of the table, in any statement: the filter first, on the stored values,
then the masks. All actions of the specification are applied: `replace-with-null`, `mask-to-fixed-value`, `mask-alphanum`,
`show-first-4`, `show-last-4`, `truncate-to-year`, `truncate-to-month`, `sha-256-global` and `sha-256-query-local`. A `uuid` column reads
as a string and a `fixed(n)` column as binary, masked or not.

- A restriction Krishiv does not know, or that does not fit the table's schema, refuses the read
  (`KRISHIV_CATALOG_TABLE_UNSUPPORTED`). So does a filter or a mask on a nested field.
- A row filter is true or false for every row, never NULL. Where the Iceberg specification and Iceberg's Java library order values
  differently (NULL, NaN, `-0.0` against `0.0`), a row shows only when both show it.
- `INSERT INTO` a restricted table works when its query reads no restricted table. `INSERT OVERWRITE`, `UPDATE`, `DELETE`, `MERGE`,
  `ALTER TABLE`, a procedure and a materialized view refresh into it are refused, and so are its metadata tables (`t.files`, `t.snapshots`).
- `EXPLAIN` shows a `SecurityBarrier` in place of the scan, never the filter or the masks. `count(*)`, `min` and `max` read the rows; they are
  not answered from the table's metadata.
- `sha-256-query-local` digests with random bytes drawn for each query. Such a query is never answered from a cache, and `CACHE TABLE` does not keep it.
- The catalog is always asked for the reader, also in a view. A `SQL SECURITY DEFINER` view over a table that the
  catalog restricts for its reader is refused; any other view applies the reader's restrictions.
- To get restrictions per user, the catalog must know the user: use `auth = delegated`, or `option.actAsUser = true`. Otherwise every session
  reads with the restrictions of the server's identity. With `auth = delegated`, each token of a user (each scope, when tokens are
  exchanged) gets the catalog's own answer; one is never used for another.
- A changed restriction takes effect within 30 seconds, or at once after `REFRESH TABLE`; for a `DataFrame` the program keeps and runs
  again, within a minute. A query that already runs ends with the restrictions it began with.
- Restrictions hold for what Krishiv returns. Someone who holds the storage credentials of the server, or who may run code in it, can still read the files.

**Limits.** Every location a catalog returns is checked against the allowed prefixes before anything is read; a table outside them fails with
`KRISHIV_CATALOG_LOCATION_REFUSED`.
