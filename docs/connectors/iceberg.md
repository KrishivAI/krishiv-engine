---
description: "Read Apache Iceberg tables through a declared REST catalog: what is supported, limits and which artifact has it."
---

# Apache Iceberg tables

**Source: yes. Sink: no.** Batch only. **Artifacts:** the Docker image, the `krishiv` release binary, and the Python wheel from 0.3.1 (the 0.3.0 wheel does not have it).

An Iceberg table is read through a [declared REST catalog](iceberg-rest-catalog.md): there is no `read.format("iceberg").load(path)` on a
metadata file. Point a declared catalog at an Iceberg REST catalog you run, then:

<!-- no-run: needs a configured Iceberg REST catalog named lake -->
```python
spark.sql("SELECT region, sum(amount) FROM lake.sales.orders GROUP BY region").show()
```

| Feature | Support |
|---|---|
| Read, including partitioned tables | yes |
| Position deletes, deletion vectors, equality deletes | read |
| Schema evolution by field id, name mapping for files without ids | yes |
| `INSERT INTO`, `INSERT OVERWRITE` (whole table), `insertInto`, `writeTo(...).append()`, append-mode `saveAsTable` | yes, on a catalog declared with `option.write = true`; without it every table is read-only and a write is refused with `UNSUPPORTED_FEATURE.TABLE_OPERATION` (the log names the option) |
| `INSERT ... PARTITION`, dynamic partition overwrite, `REPLACE WHERE`, `writeTo(...).overwritePartitions()` and `.overwrite(condition)` | yes, with `option.write = true`; see [Overwriting part of an Iceberg table](../guides/lakehouse-tables.md#overwriting-part-of-an-iceberg-table) |
| `INSERT`, `UPDATE`, `DELETE` and `writeTo(...).append()` on a branch | yes, with `option.write = true`; see [Writing to a branch](../guides/lakehouse-tables.md#writing-to-a-branch-of-an-iceberg-table) |
| A multi-table insert | no: refused with `KRISHIV_UNSUPPORTED_FEATURE` |
| `CREATE TABLE ... USING iceberg`, `REPLACE`, a writer's create or replace | no: refused with `KRISHIV_UNSUPPORTED_FEATURE` |
| `DELETE`, `UPDATE` | yes, with `option.write = true`: copy-on-write, or merge-on-read where the table's `write.delete.mode` or `write.update.mode` says so; a `DELETE` whose condition selects whole data files removes them without rewriting; read-only: `UNSUPPORTED_FEATURE.TABLE_OPERATION` |
| `MERGE INTO` | yes, with `option.write = true`: copy-on-write, and an append when it has only `WHEN NOT MATCHED` clauses; duplicate source rows are treated as Spark treats them (`MERGE_CARDINALITY_VIOLATION`). A table with `write.merge.mode = merge-on-read` and a format version 3 table: refused with `KRISHIV_UNSUPPORTED_FEATURE`, a `MERGE` with only `WHEN NOT MATCHED` clauses too, until `MERGE` writes deletion vectors and row lineage |
| `USE lake.ns` | yes: bare names then resolve in that namespace |
| Time travel, branches and tags (read) | yes: `VERSION AS OF`, `TIMESTAMP AS OF`, `versionAsOf`, `timestampAsOf`, the `branch` read option and names such as `t.branch_b`; see [Reading an older version of an Iceberg table](../guides/lakehouse-tables.md#reading-an-older-version-of-an-iceberg-table) |
| Metadata tables (`t.files`, `t.snapshots`, ...) | no: refused by name |
| Streaming | no |

**Auth and options.** All of it is on the catalog declaration: see [Iceberg REST catalog](iceberg-rest-catalog.md). Storage credentials
come from the [object store](object-stores.md) settings (`storage = allowed-prefixes`), or are the ones the catalog
returns (`storage = vended`).

**Concurrent changes.** Under `serializable` isolation (Iceberg's default) a `DELETE` or `UPDATE` fails with a commit
conflict when another writer added rows during the statement that its condition may select; files whose statistics rule
the condition out do not conflict. Under `serializable` and `snapshot` isolation, a copy-on-write statement also fails
when another writer deleted rows from a file it rewrites, including rows its condition does not select. If the table's schema changed during the statement, every added file conflicts. A
merge-on-read statement also fails when the table was upgraded from format version 2 to 3 meanwhile; an upgrade in
the moment between that check and the commit is not seen. Run a failed statement again.

**Limits.** For what the table above refuses, use Spark, or write Delta or Parquet from Krishiv.
