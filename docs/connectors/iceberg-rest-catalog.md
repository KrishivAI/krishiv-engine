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
| `actorToken` | `client-credentials` | for `exchange`: how the server authenticates as the actor |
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
- `INSERT INTO` a restricted table works when its query reads no restricted table. `INSERT OVERWRITE`, `UPDATE`, `DELETE`, `MERGE`,
  `ALTER TABLE`, a procedure and a materialized view refresh into it are refused, and so are its metadata tables (`t.files`, `t.snapshots`).
- `EXPLAIN` shows a `SecurityBarrier` in place of the scan, never the filter or the masks. `count(*)`, `min` and `max` read the rows; they are
  not answered from the table's metadata.
- `sha-256-query-local` digests with random bytes drawn for each query. Such a query is never answered from a cache, and `CACHE TABLE` does not keep it.
- The catalog is always asked for the reader, also in a view. A `SQL SECURITY DEFINER` view over a table that the
  catalog restricts for its reader is refused; any other view applies the reader's restrictions.
- To get restrictions per user, the catalog must know the user: use `auth = delegated`, or `option.actAsUser = true`. Otherwise every session
  reads with the restrictions of the server's identity.
- A changed restriction takes effect within 30 seconds, or at once after `REFRESH TABLE`; for a `DataFrame` the program keeps and runs
  again, within a minute. A query that already runs ends with the restrictions it began with.
- Restrictions hold for what Krishiv returns. Someone who holds the storage credentials of the server, or who may run code in it, can still read the files.

**Limits.** Every location a catalog returns is checked against the allowed prefixes before anything is read; a table outside them fails with
`KRISHIV_CATALOG_LOCATION_REFUSED`.
