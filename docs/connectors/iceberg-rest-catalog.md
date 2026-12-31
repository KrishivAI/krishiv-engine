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
| `allowConfigKeys` | none | catalog-supplied config keys that may be applied. The declaration accepts it, but no key is applied yet: a vended `s3.endpoint` is ignored, so set the store's endpoint in the session (`fs.s3a.endpoint`) |
| `option.prefix` | none | the REST path prefix (`v1/<prefix>/...`): plain segments separated by `/`. A `prefix` in the server's `/v1/config` `overrides` wins over it; it wins over one in `defaults` |
| `option.write` | `false` | `true` lets `INSERT`, the DataFrame appends and the [DDL below](#schemas-and-tables) change the catalog; `false` keeps it read-only |
| `option.signingName` | | turns on AWS SigV4 signing of catalog requests for this service name; needs `option.region`, `option.accessKeyId` and `option.secretAccessKey` (optional `option.sessionToken`; secrets are `env:NAME` or `file:/path`), cannot be combined with another auth setting, and is required for Amazon S3 Tables |

`krishiv.catalog.default` names the catalog used for unqualified names. `krishiv.catalog.requestTimeout`, `maxMetadataBytes` and `maxColumns`
bound one request, one piece of metadata and one schema. With `auth = delegated` every request carries the calling user's identity, so the
catalog decides what that user may see. `delegation` and `vended` are reserved names, not catalogs.

### Exchange tokens with Keycloak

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

## Schemas and tables

With `option.write = true`: `CREATE SCHEMA`, `ALTER SCHEMA` (`SET PROPERTIES`, `SET LOCATION`, `COMMENT ON SCHEMA`),
`DROP SCHEMA`, `CREATE TABLE`, `DROP TABLE` and `TRUNCATE TABLE` (no `PARTITION`). `CREATE TABLE` takes columns, `COMMENT`, `TBLPROPERTIES`, `LOCATION`,
`PARTITIONED BY` column names and `IF NOT EXISTS`; partition transforms, column comments and column defaults are refused.
`DROP SCHEMA` drops only an empty schema, with or without `CASCADE`. A DDL request the server may have received is not
sent again: after an error, check the catalog before running the statement again.

**Limits.** Every location a catalog returns is checked against the allowed prefixes before anything is read; a table outside them fails with
`KRISHIV_CATALOG_LOCATION_REFUSED`.
