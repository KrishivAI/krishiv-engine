---
description: "Read and write Lance tables: options, time travel, row changes, hidden columns and limits. Source builds only."
---

# Lance

**Source: yes. Sink: yes.** Batch only. **Artifacts:** none yet. Build Krishiv from source with the Cargo feature `lance`; a build without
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
| `CREATE TABLE t USING lance LOCATION 'path'` | yes, over an existing Lance table; a new table by `CREATE TABLE`: no |
| `CREATE TEMPORARY VIEW v USING lance OPTIONS (path 'path')` | yes |
| Time travel | yes, see [below](#time-travel) |
| `df.write.format("lance").save(path)` | yes, one table version per write |
| `INSERT INTO`, `INSERT OVERWRITE`, `insertInto`, `writeTo(t).append()` | yes, one table version per statement, on a declared table; by path, write with `df.write` |
| `TRUNCATE`, `CREATE TABLE ... AS SELECT`, `saveAsTable`, `writeTo(t).create()` and `.replace()` | not supported yet |
| `UPDATE`, `DELETE` | yes, one commit per statement, on a declared table and by path (`` UPDATE lance.`path` SET ... ``) |
| `MERGE INTO` | not supported yet |
| `ALTER TABLE`: add, rename, move and drop columns, change comments, set and unset properties | yes, for a table declared with `CREATE TABLE t USING lance LOCATION 'path'`. A column's type, a default and the location cannot change (`UNSUPPORTED_FEATURE.TABLE_OPERATION`) |
| `partitionBy` | refused: Lance has no partitions |
| A schema on a read (`.schema(...)`) | refused; the columns come from the table |
| `OPTIMIZE`, `VACUUM` | no |
| `readStream`, `writeStream` | no |

## Save modes

`errorifexists` and `ignore` create a missing table. `append` and `overwrite` need an existing one and fail with `TABLE_OR_VIEW_NOT_FOUND`
otherwise, as lance-spark does. Both match columns by name. `overwrite` keeps the table's columns and its older versions.

## Options

| Option | On | Meaning |
|---|---|---|
| `version`, `tag`, `branch` | read | what to read; at most one of them. A write refuses them |
| `versionAsOf`, `timestampAsOf` | read | time travel, as the SQL clauses |
| `batch_size` | read | rows per batch read from the files |
| `krishiv.write.idempotencyKey` | write | a write whose key the table already records writes nothing and succeeds. Two writes with one key that run at the same time are not detected |

The session setting `krishiv.lance.metadataCache.maxBytes` bounds the cache of manifests and file footers
([configuration reference](../reference/config/index.md)).

## Time travel

- `VERSION AS OF`: a whole number is a version, quoted or not. Any other text is a tag. Read a branch with the `branch` option.
- `TIMESTAMP AS OF`: the newest version of the main branch committed at or before that time. Write the time as a literal;
  `current_timestamp()` is refused.
- A clause and an option that both name a version fail with `MULTIPLE_TIME_TRAVEL_SPEC`.

## Hidden columns

`_rowid`, `_rowaddr`, `_fragid`, `_row_created_at_version` and `_row_last_updated_at_version` can be read by name. `SELECT *` leaves them
out. `UPDATE` and `DELETE` can use them in conditions and new values. The two version columns are NULL in a table without stable row ids
(write option `enable_stable_row_ids`): Lance keeps no row versions there.

## Types

- Fixed-size vectors are read as arrays and blobs as `BINARY`.
- JSON columns are read as strings, and WKB columns as `GEOMETRY` or `GEOGRAPHY`. A write stores them in the table's own form; text that is
  not JSON fails the write. JSON numbers that are not whole 64-bit ones are stored as 64-bit floats, as every Lance writer does, so digits
  past that precision are lost. `UPDATE` writes a changed row again with all its columns: it fails when a JSON column of such a
  row has a number (stored as a decimal by another program, or set by the statement) that would lose digits this way.
- Unsigned integer and `bfloat16` columns are refused by name.
- A new table has no fixed-size vector, JSON or spatial columns yet. Writes into a table that already has them keep the column's type.

**Auth.** Credentials are those of the [object store](object-stores.md) the table lives on. Data files that a table keeps outside its own
folder are read only where the session's path policy allows them. Open only Lance tables you trust
with your credentials.
