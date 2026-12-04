---
description: "The Hive metastore catalog: what the client in the source tree does and why no 0.3 artifact serves it."
---

# Hive metastore

**Source: no artifact serves it in 0.3. Sink: no.** The crate `krishiv-catalogs` has a read-only Hive metastore client (the `hive` feature: a Thrift
binary client with a deadline and byte budget per call, no SASL and no framed transport; a table Apache Spark wrote takes its schema from
`spark.sql.sources.schema`, any other from the metastore's columns). No release artifact enables the feature and the session registry does not build
it: `krishiv.catalog.<name>.type = hive` is a recognised value, and a server or session that is given one refuses to start naming the type.

The declaration keys that exist for it are `uri` (required) and `option.requestTimeout`; the common keys are in [Iceberg REST catalog](iceberg-rest-catalog.md#iceberg-rest-catalog).

**What to do instead.** For an ordinary Parquet table, read its files directly (`spark.read.parquet("s3://warehouse/db/table/")`, see [Reading and writing files](../io/index.md)); read a Delta table with `spark.read.format("delta")`, because a plain Parquet read ignores the transaction log and can return obsolete rows,
or serve the tables through an [Iceberg REST catalog](iceberg-rest-catalog.md).
