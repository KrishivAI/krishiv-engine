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

## Managed Delta tables

A managed Delta table can be read. Unity Catalog decides which commits of such a table count, and the newest ones may not be in
`_delta_log` yet, so Krishiv asks the server for them each time a query opens the table. If the server cannot answer, or
the server and the log together do not hold every commit up to the latest version, the query fails: it never returns an
older state of the table. Reading a managed table by its path is refused, and so is writing to one.

## Known limits of DDL

- `CREATE TABLE ... USING delta` is refused in a declared Unity catalog: registering the table would write no `_delta_log`,
  so the table could not be read or written afterwards. `USING parquet` and `USING csv` with a `LOCATION` register an
  external table; `NOT NULL` is dropped for them, as Spark does for file sources.
- `DROP TABLE` takes only an `EXTERNAL` table and never touches its files. Unity Catalog 0.7.0 deletes by name only, so
  the drop first renames the table to `__krishiv_drop_<random>`, checks that it moved the table it was asked for, and
  deletes that name. If the table was replaced in the meantime, it gets its name back and the drop fails. If the drop is
  interrupted, or the server gives no clear answer to a rename, the table can be left registered under the private name
  (the error gives it); drop it or rename it back. A table for which the server gives no id is not dropped. On a server
  that has no rename call, the delete goes by the table's own name: a table dropped and recreated as managed just before
  it would be deleted with its data. The log warns about this once per catalog.
