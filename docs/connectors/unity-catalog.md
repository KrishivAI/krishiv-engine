---
description: "Unity Catalog: declare a Unity server as a catalog; which artifacts serve it."
---

# Unity Catalog

**Source: yes, in the wheels, the release binaries and the image. Sink: `INSERT INTO` external Delta tables, with `krishiv.catalog.<name>.option.write = true` (default `false`, read-only). Iceberg tables are read-only here; write them through the server's Iceberg REST endpoint, declared as an [`iceberg-rest` catalog](iceberg-rest-catalog.md).** `krishiv.catalog.<name>.type = unity`
(or Spark's `io.unitycatalog.spark.UCSingleCatalog` class under `spark.sql.catalog.<name>`) declares a Unity Catalog server; the declaration needs a `uri`, `<name>` must be the catalog's name on that server (`warehouse` is ignored, as Spark's connector does), and
the common keys are in [Iceberg REST catalog](iceberg-rest-catalog.md#iceberg-rest-catalog). Every request goes through the egress policy over `rustls`.

**Where it is built.** The Python wheels, the CLI release binaries and the container image enable `catalog-unity` (the `unity` feature of the `krishiv` facade, part
of `full`). `cargo install krishiv-cli` and the npm addon do not; see [Packaging](../reference/packaging.md#unity-catalog). A build without it refuses to start on
a declaration of this type and names the type.

**What to do instead, without it.** Read the table's storage location directly with the [object store](object-stores.md) settings, or export it to Delta or Parquet.

## Lance tables

Unity Catalog has no Lance format, so lance-spark registers a Lance table as a `TEXT` table with the property `table_type=lance`. Krishiv
goes by the property (in any case) and reads the Lance dataset at the table's `storage_location`, with the dataset's columns. It is read only,
needs a build with the Lance reader, and uses the session's own object-store settings: a table that would need credentials from Unity
Catalog is refused by name.

## Tables on S3-compatible storage

Since 0.8.0 a Unity Catalog server can keep its tables on MinIO, RustFS or another S3-compatible store and vend short-lived keys for it
(`krishiv.catalog.<name>.storage = vended`). The server also names the store's endpoint, as it reaches the store itself; inside a compose network that
is often a name this machine cannot resolve. Krishiv never connects to an endpoint a catalog names, so set the one this machine reaches:

```text
fs.s3a.endpoint = http://localhost:9100
```

Without it, a read or write of such a table is refused before any request: the keys belong to that store and would otherwise go to AWS.

## Known limits of DDL

- `CREATE TABLE ... USING delta` is refused in a declared Unity catalog: registering the table would write no `_delta_log`,
  so the table could not be read or written afterwards. `USING parquet` and `USING csv` with a `LOCATION` register an
  external table; `NOT NULL` is dropped for them, as Spark does for file sources.
- `DROP TABLE` checks that the table is `EXTERNAL` and then deletes it by name. Unity Catalog 0.7.0 has no conditional
  delete, so a table dropped and recreated as managed between the two calls would be deleted with its data.
