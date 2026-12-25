---
description: "Apache Paimon tables: reading and writing them by path, declaring a warehouse folder as a catalog, and what is refused."
---

# Apache Paimon

Paimon support is in no release package yet. Build it from source: the Cargo feature `paimon` reads and writes tables by path, and
`cargo install krishiv-cli --features catalog-paimon` also serves a declared `paimon` catalog. A build without the feature does not know
the format (`DATA_SOURCE_NOT_FOUND`), and a server or session without the catalog refuses to start naming the type.

## Read a table

```python
spark.read.format("paimon").load("s3://bucket/lake/sales.db/orders")
```

Each query reads one snapshot of the table, chosen when the query is planned.

| Option | Meaning |
|---|---|
| `scan.snapshot-id`, `scan.tag-name`, `scan.version`, `scan.timestamp`, `scan.timestamp-millis`, `scan.watermark` | Read an older snapshot. Only one of them may be set |
| `branch` | Read a branch of the table |
| `incremental-between` | `start,end`: the changes between two snapshots or tags, without the start |
| `incremental-between-timestamp` | The same between two times in milliseconds |
| `incremental-between-scan-mode` | `auto`, `delta`, `changelog` or `diff` |
| `incremental-between-tag-to-snapshot` | `true`: read the two tags as the snapshots they name |

As in Spark, an incremental read returns the rows as their files hold them: a key changed twice appears twice, and a deleted key appears as an
ordinary row. Between two tags the read is a `diff`, unless the tags are read as snapshots. An incremental read together with a time travel option is refused.

A table's own metadata may name files outside its folder. A server reads them only below `krishiv.io.local.allowedRoots` or
`krishiv.io.objectStore.allowedPrefixes`.

## Write to a table

```python
df.write.format("paimon").mode("append").save("s3://bucket/lake/sales.db/orders")
```

The table must exist. `append` adds rows, and `overwrite` replaces the whole table. Columns are matched by position, as in Spark. A commit that
loses against another writer in a way that cannot be repeated safely fails with `KRISHIV_CONCURRENT_COMMIT`.

After a write to a primary-key table, Krishiv compacts the buckets it wrote when Paimon's rules ask for it, unless the table has `write-only` set. The
compaction is a second snapshot. Readers of tables with the `first-row` merge engine or with deletion vectors see the new rows only from that second
snapshot on (Spark compacts before it commits). If the compaction of such a table fails, the write fails with an error that says the rows are committed.
A write with an idempotency key can then be repeated: it adds no rows and finishes the compaction.

Structured Streaming does not read or write Paimon tables yet.

Refused by name: a write to a branch, `write.merge-schema`, and a write to a table with `write-only` whose readers skip new rows until a compaction.

## Declare a warehouse

```text
krishiv.catalog.lake.type           = paimon
krishiv.catalog.lake.uri            = s3://bucket/lake
krishiv.catalog.lake.option.write   = true       (default false: read-only)
```

`uri` is the warehouse folder: a local path, `file:`, or an object store address. It holds one `<database>.db` folder per database and one folder
per table in it. A server opens it only below `krishiv.io.local.allowedRoots` or `krishiv.io.objectStore.allowedPrefixes`.
`warehouse`, `storage = vended` and `auth` are refused. Database and table names are used exactly as written.

| Statement | Warehouse |
|---|---|
| `SHOW SCHEMAS`, `SHOW TABLES`, `SELECT` | yes |
| `CREATE SCHEMA`, `DROP SCHEMA` | with `option.write`; `COMMENT`, `LOCATION` and properties are refused |
| `CREATE TABLE … USING paimon` | with `option.write`; `LOCATION` is refused. `TBLPROPERTIES` are Paimon's table options, `primary-key` included |
| `DROP TABLE` | with `option.write`: **deletes the table's data** |
| `VERSION AS OF`, `TIMESTAMP AS OF` | refused; read the table by path with an option above |

An object store has no empty folders, so Krishiv marks a database it creates with a small file, `.krishiv-database`. An empty database that another
engine made on a local disk is not listed until it holds a table.
