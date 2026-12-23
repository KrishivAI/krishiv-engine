---
description: "Unity Catalog: declare a Unity server as a catalog; which artifacts serve it."
---

# Unity Catalog

**Source: yes, in the wheels, the release binaries and the image. Sink: not yet. The write path for external tables sits behind `krishiv.catalog.<name>.option.write = true` (default `false`, read-only), but the session does not route `INSERT` to declared tables, so no SQL statement reaches it.** `krishiv.catalog.<name>.type = unity`
(or Spark's `io.unitycatalog.spark.UCSingleCatalog` class under `spark.sql.catalog.<name>`) declares a Unity Catalog server; the declaration needs a `uri`, and
the common keys are in [Iceberg REST catalog](iceberg-rest-catalog.md#iceberg-rest-catalog). Every request goes through the egress policy over `rustls`.

**Where it is built.** The Python wheels, the CLI release binaries and the container image enable `catalog-unity` (the `unity` feature of the `krishiv` facade, part
of `full`). `cargo install krishiv-cli` and the npm addon do not; see [Packaging](../reference/packaging.md#unity-catalog). A build without it refuses to start on
a declaration of this type and names the type.

**What to do instead, without it.** Read the table's storage location directly with the [object store](object-stores.md) settings, or export it to Delta or Parquet.

**Lance tables.** A table registered with the property `table_type=lance` is refused, naming the table and the format. Its registered
`data_source_format` (`TEXT`, by the Lance convention) does not describe its files.

## Known limits of DDL

- `CREATE TABLE ... USING delta` is refused in a declared Unity catalog: registering the table would write no `_delta_log`,
  so the table could not be read or written afterwards. `USING parquet` and `USING csv` with a `LOCATION` register an
  external table; `NOT NULL` is dropped for them, as Spark does for file sources.
- `DROP TABLE` checks that the table is `EXTERNAL` and then deletes it by name. Unity Catalog 0.7.0 has no conditional
  delete, so a table dropped and recreated as managed between the two calls would be deleted with its data.
