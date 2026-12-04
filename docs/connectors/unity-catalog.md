---
description: "Unity Catalog: what the client in the source tree does and why no 0.3 artifact serves it."
---

# Unity Catalog

**Source: no artifact serves it in 0.3. Sink: no.** The crate `krishiv-catalogs` has a read-only Unity Catalog REST client (the `unity` feature, over
`rustls`, every request on the egress policy). No release artifact enables it and the session registry does not build it: `krishiv.catalog.<name>.type = unity`
is recognised (as is Apache Spark's `io.unitycatalog.spark.UCSingleCatalog` class under `spark.sql.catalog.<name>`) and a server or session given one refuses to start
naming the type. The declaration needs a `uri`; the common keys are in [Iceberg REST catalog](iceberg-rest-catalog.md#iceberg-rest-catalog).

**What to do instead.** Read the table's storage location directly with the [object store](object-stores.md) settings, or export it to Delta or Parquet.
