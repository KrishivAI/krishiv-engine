---
description: "Unity Catalog: declare a Unity server as a catalog; which artifacts serve it."
---

# Unity Catalog

**Source: yes, in the wheels, the release binaries and the image. Sink: external tables only, in the source tree.** `krishiv.catalog.<name>.type = unity`
(or Spark's `io.unitycatalog.spark.UCSingleCatalog` class under `spark.sql.catalog.<name>`) declares a Unity Catalog server; the declaration needs a `uri`, and
the common keys are in [Iceberg REST catalog](iceberg-rest-catalog.md#iceberg-rest-catalog). Every request goes through the egress policy over `rustls`.

**Where it is built.** The Python wheels, the CLI release binaries and the container image enable `catalog-unity` (the `unity` feature of the `krishiv` facade, part
of `full`). `cargo install krishiv-cli` and the npm addon do not; see [Packaging](../reference/packaging.md#unity-catalog). A build without it refuses to start on
a declaration of this type and names the type.

**What to do instead, without it.** Read the table's storage location directly with the [object store](object-stores.md) settings, or export it to Delta or Parquet.
