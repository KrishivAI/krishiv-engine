---
description: "Read and write Delta Lake tables: what is supported, DML, limits, and which artifact has it."
---

# Delta Lake

**Source: yes. Sink: yes.** Batch only. **Artifacts:** the Python wheel, the Docker image and the `krishiv` release binary (a build
without the `delta` feature refuses a Delta table with `DATA_SOURCE_NOT_FOUND`).

<!-- no-run: needs object-store credentials for s3://bucket -->
```python
spark.sql("CREATE TABLE trips (id BIGINT, region STRING, amount DOUBLE) USING delta LOCATION 's3://bucket/trips'")
spark.sql("INSERT INTO trips VALUES (1, 'east', 10.0)")
spark.sql("SELECT region, sum(amount) FROM delta.`s3://bucket/trips` GROUP BY region").show()
df.write.format("delta").mode("append").save("s3://bucket/trips")
```

| Operation | Support |
|---|---|
| Read, including partitioned tables | yes |
| `INSERT`, CTAS, `df.write.format("delta").save`, `saveAsTable`, `insertInto`, `writeTo` | yes |
| `DELETE`, `UPDATE`, `MERGE INTO` | yes, copy-on-write; see [Delta DML](../guides/delta-dml.md) |
| `OPTIMIZE [FULL] [WHERE ...] [ZORDER BY ...]`, `REORG TABLE ... APPLY (PURGE)` | yes; see [Compact small files](../guides/delta-dml.md#compact-small-files) |
| Liquid clustering: `CLUSTER BY` in `CREATE TABLE`, `ALTER TABLE ... CLUSTER BY` | yes; `writeTo(...).clusterBy(...)` is refused, as Delta Lake refuses it; see [Liquid clustering](../guides/delta-dml.md#liquid-clustering) |
| `COMMENT ON TABLE`, `ALTER TABLE ... SET` or `UNSET TBLPROPERTIES ('comment')`, `ALTER COLUMN ... COMMENT`, `ADD COLUMNS` (top level or a nested field such as `s.z`, with `FIRST` / `AFTER`), `ALTER COLUMN ... DROP NOT NULL` | yes; one metadata-only commit each, as Delta Lake writes it. `ADD COLUMNS` is refused on a column-mapped table, and a `NOT NULL` column, or one holding a `NOT NULL` field, cannot be added (`DELTA_OPERATION_NOT_ALLOWED`), nor can a name with a space or one of `,;{}()=` (`DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES`). `SET NOT NULL` on a nullable column is refused as Delta Lake 4.4 refuses it (`Cannot change nullable column to non-nullable`). Every other `ALTER` but `CLUSTER BY` is refused |
| Deletion vectors | read; written on tables with `delta.enableDeletionVectors = true` (other tables rewrite the rows' files) |
| `VARIANT` columns (`variantType`), shredded files (`variantShredding`, `variantShredding-preview`) | read, shredded or not, whatever `delta.enableVariantShredding` says; not written yet |
| Change data feed | read: `readChangeFeed` (`readChangeData`) with `startingVersion`/`startingTimestamp`/`endingVersion`/`endingTimestamp`, and `table_changes(name, start[, end])` / `table_changes_by_path(path, start[, end])`; see [Known differences](../concepts/known-differences.md#delta-change-data-feed-reads); not written by Krishiv's own DML |
| Time travel (`versionAsOf`, `timestampAsOf`) | refused with `KRISHIV_UNSUPPORTED_FEATURE`, never ignored |
| A schema on a read (`.schema(...)`) | refused; the columns come from the log |
| Streaming read or write | no |

**Options.** Per read or write, `.option(key, value)`. `krishiv.write.idempotencyKey` (below) is the only Delta-specific option;
`mode` is one of the [save modes](../io/index.md#save-modes-and-directory-layout). Session settings:
`krishiv.write.commitRetryTimeout` bounds all the attempts of one commit (default in the [configuration reference](../reference/config/index.md)).

**Auth.** Credentials are those of the [object store](object-stores.md) the table lives on.

**Stores.** The store must refuse a second create of one commit file; Krishiv checks that before the first commit to a bucket
([which stores work](object-stores.md#stores-krishiv-can-commit-to)).

**Limits.** A table that uses a protocol feature Krishiv cannot read is refused with `DELTA_UNSUPPORTED_FEATURES_FOR_READ`. A write is
single-writer in 0.3: one task writes every file and makes the commit; writers commit with optimistic concurrency and retry after losing a race.

## Change the schema on a write

A write whose schema differs from the table's is refused with `DELTA_METADATA_MISMATCH` unless you ask for the change.

- **Add columns and nested fields:** `.option("mergeSchema", "true")`, the session setting
  `spark.databricks.delta.schema.autoMerge.enabled`, `INSERT WITH SCHEMA EVOLUTION` or `MERGE WITH SCHEMA EVOLUTION`.
  A change of an existing column's type to a wider one is refused by name.
- **Replace the schema:** `.option("overwriteSchema", "true")` on an overwrite `save` to a path. It is refused in
  `saveAsTable`, with `replaceWhere` or a dynamic partition overwrite, and on some table features.

[Known differences](../concepts/known-differences.md) lists the refused cases.

## Make a retried write safe

<!-- no-run: continues the DataFrame of block 1 -->
```python
spark.conf.set("krishiv.write.idempotencyKey", "orders-2026-11-23")
df.write.format("delta").mode("append").save("s3://bucket/orders")
spark.conf.unset("krishiv.write.idempotencyKey")
```

A write whose key is already recorded in the table's commits succeeds and writes nothing. The key is scoped to the table, lasts as long as
the commit that holds it, and applies to every write while it stays set. `UPDATE`, `DELETE` and `MERGE` take the session's key too:
a repeated statement changes nothing and reports zero rows.

See also [Iceberg and Delta tables, and catalogs](../guides/lakehouse-tables.md).
