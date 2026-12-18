---
description: "Unity Catalog: what the client in the source tree does and why no 0.3 artifact serves it."
---

# Unity Catalog

**Source: no artifact serves it in 0.3. Sink: no.** The crate `krishiv-catalogs` has a read-only Unity Catalog REST client (the `unity` feature, over
`rustls`, every request on the egress policy). No release artifact enables it and the session registry does not build it: `krishiv.catalog.<name>.type = unity`
is recognised (as is Spark's `io.unitycatalog.spark.UCSingleCatalog` class under `spark.sql.catalog.<name>`) and a server or session given one refuses to start
naming the type. The declaration needs a `uri`; the common keys are in [Iceberg REST catalog](iceberg-rest-catalog.md#iceberg-rest-catalog).

**What to do instead.** Read the table's storage location directly with the [object store](object-stores.md) settings, or export it to Delta or Parquet.

## Known limits of DDL

- `CREATE TABLE ... USING delta` is refused in a declared Unity catalog: registering the table would write no `_delta_log`,
  so the table could not be read or written afterwards. `USING parquet` and `USING csv` with a `LOCATION` register an
  external table; `NOT NULL` is dropped for them, as Spark does for file sources.
- `DROP TABLE` checks that the table is `EXTERNAL` and then deletes it by name. Unity Catalog 0.7.0 has no conditional
  delete, so a table dropped and recreated as managed between the two calls would be deleted with its data.
