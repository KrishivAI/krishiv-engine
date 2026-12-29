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
| `type` | required | `iceberg-rest`; `sql` is [Iceberg's SQL catalog on a SQLite file](../guides/lakehouse-tables.md#share-a-sqlite-catalog-with-pyiceberg), `hadoop` [a Spark Hadoop catalog warehouse](../guides/lakehouse-tables.md#read-a-spark-hadoop-catalog-warehouse) (`hive`, `unity` and `glue` are other catalog types; see [Hive](hive-metastore.md), [Unity](unity-catalog.md), [Glue](aws-glue.md)) |
| `uri`, `warehouse` | required, none | the endpoint and the warehouse |
| `auth` | `none` | `none`, `token`, `client-credentials` or `delegated` |
| `token`, `clientSecret` | none | a secret by reference: `env:NAME` or `file:/path`, never the value |
| `clientId`, `tokenEndpoint`, `scope`, `audience` | none | `client-credentials` needs `clientId`, `clientSecret`, `tokenEndpoint` |
| `delegation` | `exchange` | with `auth = delegated`: `exchange` (RFC 8693, needs `tokenEndpoint` and `audience`) or `forward` (the caller's own token; needs `audience`) |
| `actorToken` | `client-credentials` | for `exchange`: how the server authenticates as the actor |
| `storage` | `vended` | `vended`: reads use the credentials the catalog hands out; a table the catalog gives no vended credential for, and a file outside the vended prefixes, are refused |
| `tenants` | every tenant | the tenants that may use the catalog |
| `allowInsecure` | `false` | allows an `http://` uri; server mode only |
| `allowConfigKeys` | none | a comma-separated list of the store settings the catalog may choose: `s3.endpoint`, `s3.path-style-access`, `client.region`. See [Store settings from the catalog](#store-settings-from-the-catalog) |
| `option.prefix` | none | the REST path prefix (`v1/<prefix>/...`): plain segments separated by `/`. A `prefix` in the server's `/v1/config` `overrides` wins over it; it wins over one in `defaults` |
| `option.write` | `false` | `true` lets `INSERT`, the DataFrame appends and the [DDL below](#schemas-and-tables) change the catalog; `false` keeps it read-only |
| `option.signingName` | | turns on AWS SigV4 signing of catalog requests for this service name; needs `option.region`, `option.accessKeyId` and `option.secretAccessKey` (optional `option.sessionToken`; secrets are `env:NAME` or `file:/path`), cannot be combined with another auth setting, and is required for Amazon S3 Tables |

`krishiv.catalog.default` names the catalog used for unqualified names. `krishiv.catalog.requestTimeout`, `maxMetadataBytes` and `maxColumns`
bound one request, one piece of metadata and one schema. With `auth = delegated` every request carries the calling user's identity, so the
catalog decides what that user may see. `delegation` and `vended` are reserved names, not catalogs.

### Store settings from the catalog

A catalog in front of MinIO or another S3-compatible store tells its clients where that store is. Krishiv ignores this unless you list the
keys you accept:

```python
.config("krishiv.catalog.lake.allowConfigKeys", "s3.endpoint,s3.path-style-access,client.region")
```

| Key | Same as the session setting |
|---|---|
| `s3.endpoint` | `fs.s3a.endpoint` |
| `s3.path-style-access` | `fs.s3a.path.style.access` |
| `client.region` | `fs.s3a.endpoint.region` |

- It needs `type = iceberg-rest` and `storage = vended`: only the credentials the catalog itself handed out are used at its endpoint, never the
  session's. Any other type or storage, an empty list and any other key fail at startup.
- The settings apply to that catalog's tables only. The nearest one wins: the credential covering the file, the table's `config`, the
  `overrides` of the catalog's `/v1/config`, the session's `fs.s3a.*`, and last the `defaults` of `/v1/config`.
- The endpoint passes the same egress rule as one you set yourself (`krishiv.io.egress.*`).
- With an `http://` endpoint, table data and signed requests travel unencrypted. List `s3.endpoint` only for a catalog you trust to choose the store.

## Schemas and tables

With `option.write = true`: `CREATE SCHEMA`, `ALTER SCHEMA` (`SET PROPERTIES`, `SET LOCATION`, `COMMENT ON SCHEMA`),
`DROP SCHEMA`, `CREATE TABLE`, `DROP TABLE` and `TRUNCATE TABLE` (no `PARTITION`). `CREATE TABLE` takes columns, `COMMENT`, `TBLPROPERTIES`, `LOCATION`,
`PARTITIONED BY` column names and `IF NOT EXISTS`; partition transforms, column comments and column defaults are refused.
`DROP SCHEMA` drops only an empty schema, with or without `CASCADE`. A DDL request the server may have received is not
sent again: after an error, check the catalog before running the statement again.

**Limits.** Every location a catalog returns is checked against the allowed prefixes before anything is read; a table outside them fails with
`KRISHIV_CATALOG_LOCATION_REFUSED`.

## Tested catalogs

| Catalog | How Krishiv reaches it | What tests it | Status |
|---|---|---|---|
| Apache Polaris | `type = iceberg-rest` | `tests/iceberg-interop/test_polaris.py` (read, append) | tested |
| Lakekeeper | `type = iceberg-rest` | `tests/iceberg-interop/test_lakekeeper.py` (read, append, vended credentials) | tested; remote signing is refused |
| Nessie | `type = iceberg-rest` | `tests/iceberg-interop/test_nessie.py` (read, append) | test added; no recorded run with Krishiv yet |
| Unity Catalog | [`type = unity`](unity-catalog.md) | `tests/scripts/unity_catalog_fixture.sh` (nightly, open-source Unity Catalog 0.7.0: list, load, its Iceberg REST endpoint) | read only; that server version cannot create native Iceberg tables |
| Amazon S3 Tables, AWS Glue REST endpoint | none | none | not supported: these endpoints need SigV4 request signing. For Glue tables, use [`type = glue`](aws-glue.md) |
