---
description: "UPDATE, DELETE, MERGE INTO, OPTIMIZE and liquid clustering on Delta tables: how to run them, what they cost, and what is refused."
---

# Changing rows in a Delta table

A Delta table takes `UPDATE`, `DELETE FROM` and `MERGE INTO` from SQL. Each statement is one Delta commit, and Spark
and other Delta readers see the result.

## Run a statement

<!-- no-run: needs a writable /data/trips -->
```sql
CREATE TABLE trips (id BIGINT, region STRING, amount DOUBLE)
  USING delta PARTITIONED BY (region) LOCATION '/data/trips';
INSERT INTO trips VALUES (1, 'east', 10.0), (2, 'west', 20.0), (3, 'east', 30.0);

UPDATE trips SET amount = amount * 2 WHERE region = 'east';   -- num_affected_rows: 2
DELETE FROM trips WHERE region = 'west';                      -- num_affected_rows: 1
SELECT * FROM trips ORDER BY id;
```

```text
id,region,amount
1,east,20.0
3,east,60.0
```

Each statement returns `num_affected_rows`. `UPDATE`, `DELETE` and `MERGE INTO` work on a table named in a catalog and
on one addressed by path, ``UPDATE delta.`/data/trips` SET ...``; a path needs the modify privilege on the path when
[access control](../deploy/access-control.md) is on. `INSERT INTO` does not take the path form in 0.3: insert into a named table,
or append with `df.write.format("delta").mode("append").save(path)`.

## Merge a batch of changes

`MERGE INTO` applies a source (a table, a view or a query) to the target in one commit. It takes `WHEN MATCHED`
(`UPDATE` or `DELETE`), `WHEN NOT MATCHED` (`INSERT`) and `WHEN NOT MATCHED BY SOURCE` clauses:

<!-- no-run: reads the table that block 1 writes -->
```sql
CREATE TEMPORARY VIEW updates AS SELECT * FROM VALUES
  (1, 'east', 99.0), (2, 'west', NULL), (4, 'north', 5.0) AS updates(id, region, amount);

MERGE INTO trips t USING updates s ON t.id = s.id
  WHEN MATCHED AND s.amount IS NULL THEN DELETE
  WHEN MATCHED THEN UPDATE SET t.amount = s.amount
  WHEN NOT MATCHED THEN INSERT (id, region, amount) VALUES (s.id, s.region, s.amount)
  WHEN NOT MATCHED BY SOURCE THEN UPDATE SET t.amount = 0;
```

On the three rows above the statement returns the four counts, and the table holds the rows `(1, east, 99.0)`,
`(3, east, 0.0)` and `(4, north, 5.0)`:

```text
num_affected_rows,num_updated_rows,num_deleted_rows,num_inserted_rows
4,2,1,1
```

A target row that matches more than one source row fails the statement with Delta's cardinality error
(SQLSTATE `21506`), as delta-spark does. A `MERGE` by path needs the modify privilege on the path. A source that is
not a bare scan of a Delta table is copied to a spill file first, so a large source costs disk. The
[known differences](../concepts/known-differences.md) page lists where the recorded commit differs from delta-spark's.

## How it runs

A `DELETE` without a condition, or with one on partition columns only, removes whole files and rewrites nothing. Otherwise
the write is copy-on-write: a data file that holds a changed row is rewritten without that row (or with the new
value), and the commit removes the old file and adds the new one. Files that hold no matching row are left alone, so
filter on a partition column to keep a change small. On a table with
`delta.enableDeletionVectors = true` the changed rows are marked in deletion vectors instead, and only the new row
values are written (an `UPDATE` without a condition, or with one on partition columns only, still rewrites whole
files); `spark.databricks.delta.{delete,update,merge}.deletionVectors.persistent = false` turns that off
for one command.

Writers commit with optimistic concurrency and retry after losing a race; `krishiv.write.commitRetryTimeout` bounds
all the attempts of one commit.

`UPDATE`, `DELETE` and `MERGE` honour `krishiv.write.idempotencyKey`: a statement repeated with the same key changes
nothing and reports zero rows. See [make a retried write safe](lakehouse-tables.md#make-a-retried-write-safe).

## Compact small files

`OPTIMIZE` rewrites the small files of a table into larger ones, partition by partition. The rows stay the same.

<!-- no-run: needs the table above -->
```sql
OPTIMIZE trips;                              -- the whole table
OPTIMIZE trips WHERE region = 'east';        -- some partitions
OPTIMIZE trips ZORDER BY (rider, day);       -- and keep near values in the same files
OPTIMIZE delta.`/data/trips`;                -- a table addressed by path
REORG TABLE trips APPLY (PURGE);             -- drop deleted rows and dropped columns from the files
```

Each statement returns the table's `path` and a `metrics` struct (`numFilesAdded`, `numFilesRemoved`, the sizes, and more).
A table with nothing to compact gets no commit, so a second `OPTIMIZE` changes nothing. The old files stay on storage
for time travel and for queries that are reading them.

The `WHERE` condition may name partition columns only; any other column is `DELTA_NON_PARTITION_COLUMN_REFERENCE`.

An append that commits while `OPTIMIZE` runs does not disturb it. If another statement removes or changes a file being
compacted, `OPTIMIZE` fails with `DELTA_CONCURRENT_DELETE_READ` and that batch changes nothing: run it again.

| Session setting | Default | Meaning |
|---|---|---|
| `spark.databricks.delta.optimize.minFileSize` | 1 GiB, in bytes | files smaller than this are compacted |
| `spark.databricks.delta.optimize.maxFileSize` | 1 GiB, in bytes | the input size gathered into one new file |
| `spark.databricks.delta.optimize.maxDeletedRowsRatio` | `0.05` | a larger file is rewritten too when more than this share of its rows is deleted |
| `spark.databricks.delta.optimize.batchSize` | not set | commit after about this much input (such as `10g`), so that a failure keeps the batches already committed |

`ZORDER BY` places rows with near values of the named columns in the same files, so that a query filtering on any of
them can skip more files. It rewrites every file of the chosen partitions each time it runs, even when nothing changed.
A partition column cannot be named (`DELTA_ZORDERING_ON_PARTITION_COLUMN`), nor can a column without file statistics
(`DELTA_ZORDERING_ON_COLUMN_WITHOUT_STATS`) while `spark.databricks.delta.optimize.zorder.checkStatsCollection.enabled`
is on, the default. It helps only when the data fills several files: one file per `maxFileSize` of input.

Tables with row tracking are refused.

## Liquid clustering

A clustered table names up to four columns to keep near values together. Unlike `ZORDER BY`, the columns belong to the
table, and `OPTIMIZE` clusters only the files that need it.

<!-- no-run: writes a table outside the example's folder -->
```sql
CREATE TABLE rides (rider BIGINT, day DATE, fare DOUBLE) USING delta CLUSTER BY (rider, day);
OPTIMIZE rides;                              -- cluster the new files
ALTER TABLE rides CLUSTER BY (day);          -- other columns, for files clustered from now on
OPTIMIZE rides FULL;                         -- rewrite the older files with them too
ALTER TABLE rides CLUSTER BY NONE;           -- stop clustering
```

`INSERT` does not cluster: the rows are clustered by the next `OPTIMIZE`. `CREATE TABLE ... AS SELECT` and
`CREATE OR REPLACE TABLE` take `CLUSTER BY` too; a replace without it gives a table that is not clustered.

- A table is partitioned or clustered, not both.
- Each column needs file statistics (`DELTA_CLUSTERING_COLUMN_MISSING_STATS`) and a type that has them
  (`DELTA_CLUSTERING_COLUMNS_DATATYPE_NOT_SUPPORTED`). A field of a struct can be named, such as `address.city`.
- `CREATE TABLE` matches the column names case-sensitively, as Delta Lake does.
- `ZORDER BY` and `WHERE` are refused on a clustered table (`DELTA_CLUSTERING_WITH_ZORDER_BY`,
  `DELTA_CLUSTERING_WITH_PARTITION_PREDICATE`), and `FULL` on a table that is not
  (`DELTA_OPTIMIZE_FULL_NOT_SUPPORTED`).

Two more settings, in bytes, start with `spark.databricks.delta.optimize.clustering.mergeStrategy.minCubeSize`:
`.threshold` (100 GiB; a group of files clustered together is left alone once it is this large) and `.targetCubeSize`
(150 GiB; the input gathered into one group).

## What is refused

| You write | What happens |
|---|---|
| `UPDATE`, or a `DELETE` that rewrites rows, on a table with the change data feed on | refused |
| A whole-file `DELETE` (no condition, or partition columns only) on such a table | commits |

## A materialized view over a Delta table that was altered

A materialized view stored in a Delta table keeps the table's schema and four properties (deletion vectors on, change
data feed off, append-only off, and the view's retention). If someone changes either by hand, the next full refresh
**fails** with `KRISHIV_MV_DELTA_TABLE_NEEDS_REPAIR` and writes nothing. The error names the table root, the table id
and the version. Krishiv does not put the schema back itself: a Delta log has no atomic check of the table's identity
together with a commit on a path-only table, so a rewrite of the metadata could land in a table that replaced this one.
Restore the schema and properties with `ALTER TABLE`, or drop the view's table and refresh again. Tables with
coordinated commits, and catalog-managed tables, are refused as the table of a view.

See [Iceberg and Delta tables, and catalogs](lakehouse-tables.md) for the rest of what a Delta table supports.
