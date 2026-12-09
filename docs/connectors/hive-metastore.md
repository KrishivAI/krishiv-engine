---
description: "The Hive metastore catalog: what it reads, how to declare it, and why no 0.3 artifact serves it."
---

# Hive metastore

**Source: no artifact serves it in 0.3. Sink: no.** The crate `krishiv-catalogs` has a read-only Hive metastore client (the `hive` feature: a Thrift
binary client with a deadline and byte budget per call, no SASL and no framed transport; a table Spark wrote takes its schema from
`spark.sql.sources.schema`, any other from the metastore's columns). A `krishiv server` built from source with the `catalog-hive` feature serves
declared `hive` catalogs; no release artifact enables it yet, and a server or session without it refuses to start naming the type.

```text
krishiv.catalog.hms.type                = hive
krishiv.catalog.hms.uri                 = thrift://metastore.example.com:9083   (the port is required)
krishiv.catalog.hms.option.requestTimeout = 30s                                 (default: krishiv.catalog.requestTimeout)
```

`auth` must be `none` (there is no SASL or Kerberos), and `option.write = true` is refused at startup: writes come later. The other common keys are
in [Iceberg REST catalog](iceberg-rest-catalog.md#iceberg-rest-catalog).

What a query reads, by what the metastore says of the table:

| Table | Read |
|---|---|
| `table_type=ICEBERG` | through the Iceberg connector from its `metadata_location`, at the current snapshot; refused when the metadata's current schema differs from the metastore's columns by name or type |
| Spark `delta` table | through the Delta connector at the table's `path` |
| Parquet (Spark `parquet`, or the Hive Parquet input format) | unpartitioned only |
| CSV, partitioned Parquet, ORC, views, anything else | refused, naming the table |

One answer per table is kept for 30 seconds; `REFRESH TABLE` drops it. Time travel is refused. Writes and DDL are refused with
`UNSUPPORTED_FEATURE.CATALOG_OPERATION`.

**What to do instead** where a table is refused: for an ordinary Parquet table, read its files directly (`spark.read.parquet("s3://warehouse/db/table/")`,
see [Reading and writing files](../io/index.md)); read a Delta table with `spark.read.format("delta")`, because a plain Parquet read ignores the
transaction log and can return obsolete rows, or serve the tables through an [Iceberg REST catalog](iceberg-rest-catalog.md).
