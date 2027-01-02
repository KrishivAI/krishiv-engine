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
krishiv.catalog.hms.uri                 = thrift://metastore.example.com:9083   (one metastore; the port is required)
krishiv.catalog.hms.option.requestTimeout = 30s                                 (default: krishiv.catalog.requestTimeout)
```

`uri` names one metastore: Spark's comma-separated `hive.metastore.uris` form (`thrift://a:9083,thrift://b:9083`) is refused at startup; declare
one of them. `auth` must be `none` (there is no SASL or Kerberos).
The connection to the metastore is not encrypted and neither side is authenticated, so use it only on a network where
every host that can reach or intercept the traffic is trusted. `option.write = true` makes Iceberg tables writable: an append, an overwrite or a delete commits by moving the table's `metadata_location` in the metastore (a conditional update, so a concurrent commit is a conflict, never overwritten). Delta and Parquet tables stay read-only, and DDL (create, drop, alter) is refused. The other common keys are
in [Iceberg REST catalog](iceberg-rest-catalog.md#iceberg-rest-catalog).

What a query reads, by what the metastore says of the table:

| Table | Read |
|---|---|
| `table_type=ICEBERG` | through the Iceberg connector from its `metadata_location`, at the current snapshot; the columns are the metadata file's current schema (names as written, Iceberg types), as Spark reads them, not the metastore's lower-cased copy |
| Spark `delta` table | through the Delta connector at the table's `path`; the columns come from the transaction log (Spark registers a Delta table without them) |
| Parquet (Spark `parquet`, or the Hive Parquet input format) | unpartitioned only |
| `table_type=lance` (any case) | from the Lance dataset at the table's location, with the dataset's columns, in a build with the Lance reader; refused by name in one without it. Read only: `INSERT` and the other row changes are refused |
| CSV, partitioned Parquet, ORC, views, anything else | refused, naming the table |

An Iceberg table's metadata file and a Delta table's log are read when a query loads the table; a catalog lookup outside a query shows the
metastore's columns. One metastore answer per table is kept for 30 seconds; `REFRESH TABLE` drops it. Time travel is refused. Without `option.write = true` writes, and always DDL, are refused with
`UNSUPPORTED_FEATURE.CATALOG_OPERATION`.

**What to do instead** where a table is refused: for an ordinary Parquet table, read its files directly (`spark.read.parquet("s3://warehouse/db/table/")`,
see [Reading and writing files](../io/index.md)); read a Delta table with `spark.read.format("delta")`, because a plain Parquet read ignores the
transaction log and can return obsolete rows, or serve the tables through an [Iceberg REST catalog](iceberg-rest-catalog.md).
