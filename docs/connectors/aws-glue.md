---
description: "The AWS Glue Data Catalog: what it reads, how to declare it, and why no 0.3 artifact serves it."
---

# AWS Glue

**Source: no artifact serves it in 0.3. Sink: no.** The crate `krishiv-catalogs` has a read-only AWS Glue Data Catalog client (the `glue` feature:
the Glue JSON API signed with Signature Version 4, no AWS SDK). A `krishiv server` built from source with the `catalog-glue` feature serves declared
`glue` catalogs; no release artifact enables it yet, and a server or session without it refuses to start naming the type.

```text
krishiv.catalog.lake.type                    = glue
krishiv.catalog.lake.option.region           = eu-west-1                 (required)
krishiv.catalog.lake.option.accessKeyId      = AKIA...                   (or env:NAME | file:/path)
krishiv.catalog.lake.option.secretAccessKey  = env:GLUE_SECRET           (env:NAME | file:/path)
krishiv.catalog.lake.option.sessionToken     = file:/run/glue-token      (temporary credentials)
krishiv.catalog.lake.option.catalogId        = 123456789012              (default: the keys' account)
krishiv.catalog.lake.option.endpoint         = https://vpce-....glue.eu-west-1.vpce.amazonaws.com
```

There is no default AWS credential chain: a declaration without `accessKeyId` and `secretAccessKey` refuses startup. `auth` must be `none`. `option.write = true` makes Iceberg tables writable: an append, an overwrite or a delete commits by moving the table's `metadata_location` in the Glue table (a conditional update, so a concurrent commit is a conflict, never overwritten). Delta and Parquet tables stay read-only, and DDL (create, drop, alter) is refused. An `http://` endpoint sends the signed requests and the session token in clear:
`krishiv server` refuses it at startup unless the catalog sets `allowInsecure = true`.

Tables read as on the [Hive metastore](hive-metastore.md): Iceberg (`table_type=ICEBERG`) from its `metadata_location` with the metadata file's
columns (the columns Glue keeps of earlier schemas, `iceberg.field.current = false`, are not the table's), Delta with its log's columns, unpartitioned
Parquet, and a table marked `table_type=lance` from the Lance dataset at its location (read only, in a build with the Lance reader); CSV, partitioned Parquet, views, a table whose schema Spark keeps in its table properties and anything else are refused, naming the table.
