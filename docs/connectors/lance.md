---
description: "Read and write Lance tables: options, time travel, row changes, hidden columns and limits. Source builds only."
---

# Lance

**Source: yes. Sink: yes.** Batch reads and writes, and `readStream`. **Artifacts:** none yet. Build Krishiv from source with the Cargo feature `lance`; a build without
it refuses a Lance table with `DATA_SOURCE_NOT_FOUND`.

<!-- no-run: needs a build with the Cargo feature lance -->
```python
df = spark.sql("SELECT 1 AS id, 'a' AS name")
df.write.format("lance").mode("errorifexists").save("/data/people.lance")
spark.read.format("lance").load("/data/people.lance").show()
spark.sql("SELECT id FROM lance.`/data/people.lance` VERSION AS OF 1").show()
```

| Operation | Support |
|---|---|
| Read by path: `spark.read.format("lance").load(path)`, `` SELECT ... FROM lance.`path` `` | yes |
| Time travel | yes, see [below](#time-travel) |
| `df.write.format("lance").save(path)` | yes, one table version per write |
| SQL `INSERT INTO`, `CREATE TABLE ... AS SELECT` | not supported yet; write with `df.write` |
| `UPDATE`, `DELETE`, `MERGE INTO` | yes, one commit per statement. `MERGE WITH SCHEMA EVOLUTION`: no |
| `ALTER TABLE`: add, rename, move and drop columns, change comments, set and unset properties | yes, for a table declared with `CREATE TABLE t USING lance LOCATION 'path'`. A column's type, a default and the location cannot change (`UNSUPPORTED_FEATURE.TABLE_OPERATION`) |
| `partitionBy` | refused: Lance has no partitions |
| A schema on a read (`.schema(...)`) | refused; the columns come from the table |
| `OPTIMIZE`, `VACUUM` | no |
| `readStream` | yes, with the Cargo feature `streaming` ([below](#streaming-reads)) |
| `writeStream` | no; write each batch with `foreachBatch` |

## Save modes

`errorifexists` and `ignore` create a missing table. `append` and `overwrite` need an existing one and fail with `TABLE_OR_VIEW_NOT_FOUND`
otherwise, as lance-spark does. Both match columns by name. `overwrite` keeps the table's columns and its older versions.

## Options

| Option | On | Meaning |
|---|---|---|
| `version`, `tag`, `branch` | read | what to read; at most one of them. A write refuses them |
| `versionAsOf`, `timestampAsOf` | read | time travel, as the SQL clauses |
| `batch_size` | read | rows per batch read from the files |
| `startingVersion` | `readStream` | the first version whose rows are read, or `latest` for new versions only. Without it the stream starts with all rows of the table |
| `skipChangeCommits` | `readStream` | `true` skips versions that delete, update or overwrite rows. Default `false`: such a version ends the query |
| `krishiv.write.idempotencyKey` | write | a write whose key the table already records writes nothing and succeeds. Two writes with one key that run at the same time are not detected |

The session setting `krishiv.lance.metadataCache.maxBytes` bounds the cache of manifests and file footers
([configuration reference](../reference/config/index.md)).

## Streaming reads

`readStream` with `format("lance")` reads the rows of the table, then those each new version of the main branch appends. The table is
opened at `load`, so it must exist, and its columns stay as they were then. `version`, `tag`, `branch`, `versionAsOf`,
`timestampAsOf` and a user schema are refused. A version that deletes, updates or overwrites rows ends the query with
`UNSUPPORTED_FEATURE.TABLE_OPERATION`, unless `skipChangeCommits` is `true`.

## Time travel

- `VERSION AS OF`: a whole number is a version, quoted or not. Any other text is a tag. Read a branch with the `branch` option.
- `TIMESTAMP AS OF`: the newest version of the main branch committed at or before that time. Write the time as a literal;
  `current_timestamp()` is refused.
- A clause and an option that both name a version fail with `MULTIPLE_TIME_TRAVEL_SPEC`.

## Hidden columns

`_rowid`, `_rowaddr`, `_fragid`, `_row_created_at_version` and `_row_last_updated_at_version` can be read by name. `SELECT *` leaves them
out. The conditions of `UPDATE`, `DELETE` and `MERGE` can use them.

## Types

- Fixed-size vectors are read as arrays and blobs as `BINARY`.
- JSON columns are read as strings, and WKB columns as `GEOMETRY` or `GEOGRAPHY`. A write stores them in the table's own form; text that is
  not JSON fails the write.
- Unsigned integer and `bfloat16` columns are refused by name.
- A new table has no fixed-size vector, JSON or spatial columns yet. Writes into a table that already has them keep the column's type.

**Auth.** Credentials are those of the [object store](object-stores.md) the table lives on. Data files that a table keeps outside its own
folder are read only where the session's path policy allows them.
