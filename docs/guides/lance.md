---
description: "Read, time travel and write Lance tables by path with the DataFrame reader and writer."
---

# Reading and writing Lance tables

Krishiv reads and writes [Lance](https://lance.org) tables by the path of the table's folder.

Lance support needs a build with the Cargo feature `lance`, which is off by default. No published Krishiv package
includes it. Without the feature, the format `lance` fails with `DATA_SOURCE_NOT_FOUND`.

## Read a table

<!-- no-run: needs a build with the lance feature and a table at /data/vectors -->
```python
df = spark.read.format("lance").load("/data/vectors")
```

In SQL, name the path directly:

<!-- no-run: needs a build with the lance feature and a table at /data/vectors -->
```sql
SELECT id FROM lance.`/data/vectors`;
```

Blob columns read as `BINARY`. Tables with unsigned integer, JSON, bfloat16, geometry or interval columns are refused.

## Read an older version

Every write makes a new version of the table. Read one by number or by tag:

<!-- no-run: needs a build with the lance feature and a table at /data/vectors -->
```sql
SELECT count(*) FROM lance.`/data/vectors` VERSION AS OF 3;
SELECT count(*) FROM lance.`/data/vectors` TIMESTAMP AS OF '2026-12-01 00:00:00';
```

The reader takes the same choices as options: `version`, `tag` or `branch` (at most one), and Spark's `versionAsOf`
and `timestampAsOf`. The option `batch_size` sets the number of rows in a batch. `TIMESTAMP AS OF` takes a literal, so
`current_timestamp()` is refused. Time travel on a view or a common table expression is refused, and two time travel
choices in one read fail with `MULTIPLE_TIME_TRAVEL_SPEC`.

## Write a table

<!-- no-run: needs a build with the lance feature and a writable /data/vectors -->
```python
df.write.format("lance").save("/data/vectors")                 # the folder must hold no table yet
df.write.format("lance").mode("append").save("/data/vectors")
df.write.format("lance").mode("overwrite").save("/data/vectors")
```

Each write makes one version. The save modes behave as they do with `lance-spark` 0.9.0 on Spark 4.2:

| Mode | No table at the path | Table at the path |
|---|---|---|
| `errorifexists` (default) | creates it | fails with `TABLE_OR_VIEW_ALREADY_EXISTS` |
| `ignore` | creates it | does nothing |
| `append` | fails with `TABLE_OR_VIEW_NOT_FOUND` | adds the rows |
| `overwrite` | fails with `TABLE_OR_VIEW_NOT_FOUND` | replaces the rows, keeps the columns and the history |

An append matches columns by name. A column that the data does not have is filled with nulls, and a column that the
table does not have is refused. An overwrite keeps the table's columns, so it refuses data with an extra column or a
type that cannot be cast safely. Columns read back as nullable.

The writer takes the options `max_row_per_file`, `max_bytes_per_file`, `file_format_version` and
`enable_stable_row_ids`. It refuses `branch`, `tag`, `version` and `partitionBy`. A refused write makes no new version.

## Limits

- A table's metadata may name files outside its folder. Krishiv opens them only if the path settings
  `krishiv.io.local.allowedRoots` and `krishiv.io.objectStore.allowedPrefixes`, and your access policy, allow them.
- File metadata is cached up to `krishiv.lance.metadataCache.maxBytes` (64 MiB).
