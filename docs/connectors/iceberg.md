---
description: "Read Apache Iceberg tables through a declared REST catalog: what is supported, limits and which artifact has it."
---

# Apache Iceberg tables

**Source: yes. Sink: yes, on a catalog declared with `option.write = true`** (appends, whole-table overwrites, `DELETE` and `UPDATE`). Batch only. **Artifacts:** the Docker image, the `krishiv` release binary, and the Python wheel from 0.3.1 (the 0.3.0 wheel does not have it).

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
| Parquet, Avro and ORC data and delete files, also mixed in one table | read and written, as `write.format.default` and `write.delete.format.default` say, with Iceberg's `write.avro.compression-codec` and `write.avro.compression-level` (delete files: `write.delete.avro.*`, each falling back to its `write.avro.*` key) and `write.orc.compression-codec` (`zlib`, `none`, `snappy`, `lz4`, `zstd`; `lzo` and `brotli` are refused with `KRISHIV_UNSUPPORTED_FEATURE`), `write.orc.compression-strategy` and `write.orc.stripe-size-bytes` (delete files: `write.delete.orc.*`). ORC files are written without bloom filters; a timestamp from 1969-12-31 23:59:59.001 up to 1970-01-01 00:00:00 UTC, which ORC cannot store unchanged (ORC-763), is refused. A column default applies to older ORC files too, which Spark's reader refuses. An Avro or ORC file without field ids is read through the table's `schema.name-mapping.default`; without that property it is refused, where Iceberg's Java reader matches the columns by name. `rewrite_position_delete_files` always writes Parquet |
| `GEOMETRY`, `GEOGRAPHY` and `VOID` (Iceberg `geometry`, `geography`, `unknown`) columns of format version 3 tables, also nested | read and written in Parquet, `VOID` also in Avro and ORC; a `GEOMETRY` or `GEOGRAPHY` write to an Avro or ORC table is refused, as Iceberg's Java library does. Parquet and ORC files leave `VOID` values out, so a write that would leave nothing to store is refused, as Spark's fails: in both, an array or map of `VOID`; in Parquet, also a struct with only `VOID` fields and a table with only `VOID` columns; in ORC, also a table whose only columns are such structs. Avro writes them all. A value whose SRID is not the column's is refused. The manifests record the bounding box of each file's values, as the Iceberg format defines it, for engines that skip files by it: for `GEOMETRY` always, for `GEOGRAPHY` when the file's values are all points. Spark 4.1 with Iceberg 1.12.0 records none, so `lower_bounds` and `upper_bounds` in the table's `files` metadata table have entries for these columns that Spark's own files lack. Krishiv itself skips no files by the box; the type must have a fixed SRID, and such a column cannot be a partition or sort column. CRS names are those of Spark 4.2 (`EPSG:4326` is read as `OGC:CRS84`), while Spark 4.1 with Iceberg 1.12.0 knows only `SRID:0`, `EPSG:3857` and `OGC:CRS84` |
| Schema evolution by field id, name mapping for files without ids | yes |
| `INSERT INTO`, `INSERT OVERWRITE` (whole table), `insertInto`, `writeTo(...).append()`, append-mode `saveAsTable` | yes, on a catalog declared with `option.write = true`; without it every table is read-only and a write is refused with `UNSUPPORTED_FEATURE.TABLE_OPERATION` (the log names the option) |
| `INSERT ... PARTITION`, dynamic partition overwrite, `REPLACE WHERE`, `writeTo(...).overwritePartitions()` and `.overwrite(condition)` | yes, with `option.write = true`; see [Overwriting part of an Iceberg table](../guides/lakehouse-tables.md#overwriting-part-of-an-iceberg-table) |
| `INSERT`, `UPDATE`, `DELETE` and `writeTo(...).append()` on a branch | yes, with `option.write = true`; see [Writing to a branch](../guides/lakehouse-tables.md#writing-to-a-branch-of-an-iceberg-table) |
| A multi-table insert | no: refused with `KRISHIV_UNSUPPORTED_FEATURE` |
| `CREATE TABLE` (columns), `DROP TABLE`, schema DDL | yes, with `option.write = true`: see [Schemas and tables](iceberg-rest-catalog.md#schemas-and-tables) |
| `REPLACE TABLE`, a writer's create or replace | no: refused with `KRISHIV_UNSUPPORTED_FEATURE` |
| `DELETE`, `UPDATE` | yes, with `option.write = true`: copy-on-write, or merge-on-read where the table's `write.delete.mode` or `write.update.mode` says so; a `DELETE` whose condition selects whole data files removes them without rewriting; on a format version 3 table every row keeps its row id, and a changed row gets the sequence number of the statement's commit; read-only: `UNSUPPORTED_FEATURE.TABLE_OPERATION` |
| `ALTER TABLE` columns (add, drop, rename, widen a type, comment, move, drop `NOT NULL`; nested fields can be added), `SET` / `UNSET TBLPROPERTIES`, `COMMENT ON TABLE` | yes, with `option.write = true`: only the table's metadata changes, no data file is rewritten; column names match in any case; two writers that set the same property at the same time: the last one wins; errors have Spark 4's classes and texts whatever the Spark version of the session; `format-version` goes up to 3; read-only: `KRISHIV_UNSUPPORTED_FEATURE` |
| `ALTER TABLE` that adds a `NOT NULL` or `VARIANT` column, or a column default; `SET LOCATION` | no: refused |
| `ALTER TABLE ... REPLACE COLUMNS`, `ADD` / `DROP` / `REPLACE PARTITION FIELD`, `WRITE [LOCALLY] ORDERED BY`, `WRITE UNORDERED`, `WRITE DISTRIBUTED BY PARTITION`, `SET` / `DROP IDENTIFIER FIELDS` | yes, with `option.write = true`: only the table's metadata changes; files already written keep their partition spec and their order; on a Glue or Hive catalog, a second time transform of the same column (`hours(ts)` beside `days(ts)`) and dropping an identity partition field of a format version 1 table are refused; read-only: `KRISHIV_UNSUPPORTED_FEATURE` |
| Several columns in one `ALTER COLUMN` (`ALTER COLUMN a TYPE bigint, b COMMENT 'x'`, Spark 4.0 and later) | yes, with `option.write = true`: all of them in one commit, or none; a syntax error with Spark 3.5's grammar |
| `MERGE INTO` | yes, with `option.write = true`: copy-on-write, or merge-on-read (position delete files) where the table's `write.merge.mode` says so, and an append when it has only `WHEN NOT MATCHED` clauses; duplicate source rows are treated as Spark treats them (`MERGE_CARDINALITY_VIOLATION`). On a format version 3 table rows keep their row ids as with `UPDATE`, and inserted rows get new ones |
| `USE lake.ns` | yes: bare names then resolve in that namespace |
| Time travel, branches and tags (read) | yes: `VERSION AS OF`, `TIMESTAMP AS OF`, `versionAsOf`, `timestampAsOf`, the `branch` read option and names such as `t.branch_b`; see [Reading an older version of an Iceberg table](../guides/lakehouse-tables.md#reading-an-older-version-of-an-iceberg-table) |
| Metadata tables (`t.files`, `t.snapshots`, `t.history`, `t.refs`, ...) | yes, read-only: see "Metadata tables and changes" below |
| Row changes between snapshots: `t.changes`, `CALL ... create_changelog_view` | yes, read-only: see "Metadata tables and changes" below |
| Views the catalog stores: read, `SHOW VIEWS`, `DESCRIBE`, `SHOW CREATE TABLE`, `SHOW TBLPROPERTIES` | yes, see "Views" below |
| `DROP VIEW [IF EXISTS]` of a catalog view | yes on a REST or SQL catalog declared with `option.write = true`; refused with `KRISHIV_UNSUPPORTED_FEATURE` otherwise |
| `CREATE [OR REPLACE] VIEW`, `ALTER VIEW ... RENAME TO`, `ALTER VIEW ... SET` / `UNSET TBLPROPERTIES` in an Iceberg catalog | yes on a REST or SQL catalog declared with `option.write = true`; refused with `KRISHIV_UNSUPPORTED_FEATURE` otherwise |
| `ALTER VIEW ... AS`, `ALTER VIEW ... WITH SCHEMA` | no: Spark refuses both on an Iceberg catalog too |
| Time travel on a view | no |
| Streaming | no |

**Safe writes.** A table file the engine writes is created only if no object has its name (`If-None-Match: *`): a manifest, a
manifest list and a statistics file always, a data file when it is small enough to be sent in one request. A data file sent as a
multipart upload, and every file on a store without conditional creation, is written without that condition. A file that
was written but not committed and then could not be deleted is logged as a warning and does not fail the statement.
On a catalog with `storage = vended`, a write outside the prefixes the catalog vended is refused with
`KRISHIV_CATALOG_LOCATION_REFUSED`.

**Auth and options.** All of it is on the catalog declaration: see [Iceberg REST catalog](iceberg-rest-catalog.md). Storage credentials
come from the [object store](object-stores.md) settings (`storage = allowed-prefixes`), or are the ones the catalog
returns (`storage = vended`).

**Views.** A view another engine stored in the catalog is read from its `spark` SQL text, or from its first SQL
text when it has none for Spark; other dialects are not translated. A view with no SQL text fails with "Cannot load SQL
for view". Names inside the text resolve in the view's own default catalog and namespace, not in the
session's current ones, and the session's temporary views and functions are not seen there. You need the right to read the
view and also the tables under it. A temporary view of the same name is read first.

The query's columns are matched to the view's schema by position and cast to its types.
`spark.sql.iceberg.view.schema-binding-mode` (or `krishiv.iceberg.view.schemaBindingMode`) says which casts are allowed:
`BINDING` (the default) allows only a cast that cannot lose data and fails with `CANNOT_UP_CAST_DATATYPE` otherwise;
`COMPENSATION` allows any ANSI cast, so a value that does not fit fails when it is read.

With `option.write = true` a REST or SQL catalog also takes `CREATE VIEW`, `CREATE OR REPLACE VIEW`, `ALTER VIEW` (rename,
set and unset properties) and `DROP VIEW`. The view is stored with its SQL text for the `spark` dialect, and a replace
adds a version and keeps the older ones. Not supported, as in Spark: `ALTER VIEW ... AS` (use `CREATE OR REPLACE VIEW`) and
`ALTER VIEW ... WITH SCHEMA`. `CREATE VIEW ... WITH SCHEMA` is accepted with Spark 4.0 and later and has no effect. Also not supported: `SQL SECURITY DEFINER`, `DEFAULT COLLATION`, setting the reserved properties `provider` and `location`,
renaming a view into another catalog, and a view that reads itself. A view Krishiv cannot store fails with
`KRISHIV_ICEBERG_VIEW_UNSUPPORTED`. When another writer changed the view first, the statement fails with
`KRISHIV_ICEBERG_VIEW_COMMIT_FAILED` and changed nothing. With `KRISHIV_ICEBERG_VIEW_COMMIT_STATE_UNKNOWN` the catalog
did not say whether the change was made: look at the view before running the statement again.

**Metadata tables and changes.** `SELECT * FROM lake.db.t.files` reads one of Iceberg's metadata tables: `history`,
`metadata_log_entries`, `snapshots`, `refs`, `manifests`, `files`, `data_files`, `delete_files`, `entries`, `partitions`,
`position_deletes` and the `all_*` tables. A real table of that name is read first. `VERSION AS OF`, `TIMESTAMP AS OF` and
`t.files.branch_b` read an older one where Iceberg allows it.

`t.changes` gives the rows each snapshot inserted and deleted, with `_change_type`, `_change_ordinal` and
`_commit_snapshot_id`. The options `start-snapshot-id` (exclusive), `end-snapshot-id` (inclusive), `start-timestamp` and
`end-timestamp` choose the range. A row that was only copied to another file is in it twice, as a delete and an insert.
`CALL lake.system.create_changelog_view(table => 'db.t', ...)` makes a temporary view without those pairs; with
`identifier_columns` it also gives update images, and with `net_changes => true` only the net effect. The view keeps its
range, not its rows: a view without an end shows later commits. A snapshot that has delete files is refused, as in
Spark; the option `krishiv.read-delete-files` set to `true` reads it.

- Reading either needs `SELECT` on the table. A table with a row filter or a column mask for you is refused.
- On a server that confines catalog locations, the columns of a metadata table that hold file paths are refused.
- Where Spark 4.1 with Iceberg 1.12 fails and Krishiv answers: a filter on `_change_ordinal`, and an identifier column
  written in another letter case or in back quotes.
- `t.changes` has no `_pos`, `_spec_id` or `_deleted` column.

**Concurrent changes.** Under `serializable` isolation (Iceberg's default) a `DELETE`, `UPDATE` or `MERGE` fails with a commit
conflict when another writer added rows during the statement that its condition may select; files whose statistics rule
the condition out do not conflict. Under `serializable` and `snapshot` isolation, a copy-on-write statement also fails
when another writer deleted rows from a file it rewrites, including rows its condition does not select. If the table's schema changed during the statement, every added file conflicts. A
merge-on-read statement also fails when the table was upgraded from format version 2 to 3 meanwhile; an upgrade in
the moment between that check and the commit is not seen. Run a failed statement again.

**Limits.** For what the table above refuses, use Spark, or write Delta or Parquet from Krishiv.
