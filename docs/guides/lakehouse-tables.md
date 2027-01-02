---
description: "What Krishiv reads and writes in Iceberg and Delta tables, how to declare an Iceberg REST catalog, and idempotent writes."
---

# Iceberg and Delta tables, and catalogs

Krishiv reads Apache Iceberg tables and reads and writes Delta Lake tables without a JVM. This page covers what each format
supports in 0.3, how to declare an external catalog, and how to make a retried write safe.

## Delta tables

A Delta table is addressed by path or by a catalog name:

<!-- no-run: needs object-store credentials for s3://bucket -->
```sql
CREATE TABLE trips (id BIGINT, region STRING, amount DOUBLE) USING delta LOCATION 's3://bucket/trips';
INSERT INTO trips VALUES (1, 'east', 10.0);
SELECT region, sum(amount) FROM delta.`s3://bucket/trips` GROUP BY region;
```

| Operation | Support |
|---|---|
| Read, including partitioned tables | yes |
| `INSERT`, CTAS, `df.write.format("delta").save`, `saveAsTable`, `insertInto`, `writeTo` | yes |
| `DELETE`, `UPDATE` and `MERGE INTO` | yes, copy-on-write (a changed file is rewritten); see [Delta DML](delta-dml.md) |
| `OPTIMIZE [FULL] [WHERE ...] [ZORDER BY ...]`, `REORG TABLE ... APPLY (PURGE)` | yes; see [Compact small files](delta-dml.md#compact-small-files) |
| Liquid clustering: `CLUSTER BY` in `CREATE TABLE`, `ALTER TABLE ... CLUSTER BY` | yes; `writeTo(...).clusterBy(...)` is refused, as Delta Lake refuses it; see [Liquid clustering](delta-dml.md#liquid-clustering) |
| Deletion vectors on write | written on tables with `delta.enableDeletionVectors = true`; other tables rewrite the rows' files |
| Change data feed read | yes: `option("readChangeFeed", "true")` with a start (and an end) as a version or a timestamp, `table_changes` and `table_changes_by_path` in SQL; the rows carry `_change_type`, `_commit_version` and `_commit_timestamp`. Refusals: [Known differences](../concepts/known-differences.md#delta-change-data-feed-reads) |

Delta support is the `delta` cargo feature. Of the release artifacts, the Docker image, the Python wheel and the release `krishiv` binary are built
with it (see [What each artifact
includes](../get-started/install.md#what-each-artifact-includes)). A build without it refuses a Delta table with
`DATA_SOURCE_NOT_FOUND`: write one small table to check yours.

A table that uses a protocol feature Krishiv cannot read is refused with Spark's own error
(`DELTA_UNSUPPORTED_FEATURES_FOR_READ`) instead of being read wrongly. Writers commit with optimistic concurrency and
retry after losing a race; `krishiv.write.commitRetryTimeout` bounds all the attempts of one commit.

A Delta write is single-writer in 0.3: the rows of one statement are gathered to one task, which writes every data
file and makes the commit. The scans and the rest of the query before the write still run in parallel. Writing a
table's files from several workers, with one commit made by the coordinator, comes with distributed mode.

### Reading an older version of a Delta table

Time travel on a Delta table is not supported. A read option that would choose another version (`versionAsOf`,
`timestampAsOf`) is refused with `KRISHIV_UNSUPPORTED_FEATURE`, never ignored, so you never get the latest rows in place
of the old ones. A read without such an option returns the latest version. To keep a version, write it out
(`df.write.format("delta").save(...)` or Parquet) before the next commit, or read the old version with Spark.

### Reading an older version of an Iceberg table

A table of a declared Iceberg catalog can be read at a snapshot, a time, a branch or a tag:

<!-- no-run: needs an Iceberg catalog -->
```sql
SELECT * FROM lake.sales.orders VERSION AS OF 5937117119577207079;   -- a snapshot id
SELECT * FROM lake.sales.orders VERSION AS OF 'audit';               -- a branch or a tag
SELECT * FROM lake.sales.orders TIMESTAMP AS OF '2026-12-01 00:00:00';
SELECT * FROM lake.sales.orders.branch_audit;                        -- also tag_x, snapshot_id_1, at_timestamp_1000
```

<!-- no-run: needs an Iceberg catalog -->
```python
spark.read.option("versionAsOf", "audit").table("lake.sales.orders")
spark.read.option("timestampAsOf", "2026-12-01 00:00:00").table("lake.sales.orders")
spark.read.option("branch", "audit").table("lake.sales.orders")
```

- **Columns.** A branch is read with the table's current columns; a tag, a snapshot id or a time with the columns the
  table had at that snapshot.
- **Names.** `branch_`, `tag_`, `snapshot_id_` and `at_timestamp_` (milliseconds) are lower case, and a real table with
  that name wins. A version that is a number is a snapshot id, even when a branch or a tag has that name.
- **Several versions in one query** are allowed, for example a table joined with its own branch.
- **Iceberg's options** `snapshot-id`, `as-of-timestamp` and `tag` work with the Spark 3.5 and 4.0 profiles. From 4.1 on
  they are refused, as Iceberg does there: use `versionAsOf` or `timestampAsOf`.
  Unlike `versionAsOf`, these options read with the table's current columns.
- **Not found.** A snapshot or branch that does not exist is `KRISHIV_TIME_TRAVEL_NOT_FOUND`.
- **Writes.** See [Writing to a branch](#writing-to-a-branch-of-an-iceberg-table). A tag and a snapshot are read-only.

### A schema on a Delta read

The columns of a Delta table come from its log. `spark.read.schema(..).format("delta").load(path)` is refused with
`KRISHIV_UNSUPPORTED_FEATURE`, although for Parquet, CSV and JSON a schema you give sets the columns. Drop `.schema(..)`;
see [the known difference](../concepts/known-differences.md#a-declared-schema-on-a-delta-read).

## Iceberg tables

An Iceberg table is read through a [declared catalog](#declare-a-catalog) (`SELECT * FROM lake.sales.orders`).
Iceberg is in the Docker image and, from 0.3.1, in the Python wheel (the 0.3.0 wheel does not have it; the release binary does), and 0.3 reads only a table of a
declared REST or `sql` catalog: there is no `read.format("iceberg").load(path)` on a metadata file. To try it, point a
declared catalog at an Iceberg REST catalog you run, or at [a SQLite catalog file PyIceberg
wrote](#share-a-sqlite-catalog-with-pyiceberg). Reads cover position deletes, deletion vectors and equality deletes.

Writing Iceberg tables needs a declared catalog with `krishiv.catalog.<name>.option.write = true`; without it every
table of the catalog is read-only: `INSERT`, `DELETE`, `UPDATE` and `MERGE` are refused with Spark's
`UNSUPPORTED_FEATURE.TABLE_OPERATION` (for an insert, a WARN line in the server log names the option). With it,
`INSERT INTO`, `INSERT OVERWRITE` (the whole table), `DataFrame.writeTo(...).append()`, `insertInto` and append-mode
`saveAsTable` write through the catalog, and `DELETE`, `UPDATE` and `MERGE INTO` rewrite the data files they touch
(copy-on-write), or write position delete files beside new data (merge-on-read) where the table's `write.delete.mode`,
`write.update.mode` or `write.merge.mode` says so. A `MERGE` with only `WHEN NOT MATCHED` clauses appends instead, so it does not conflict with other
appends, and two such statements running at once can both insert the same key, as in Spark. A `DELETE` whose condition selects whole data files (by partition or by column statistics) removes them without
rewriting anything, as Spark does. `USE lake.ns` makes `ns` the current namespace, so bare names resolve there. Not
yet available: a multi-table insert, `REPLACE TABLE`, a writer's create or replace, and `UPDATE` or `MERGE INTO` a table
whose format version is 3 (refused with `KRISHIV_UNSUPPORTED_FEATURE`). Use Spark for those, or write the table as Delta or
Parquet.

On an Iceberg REST catalog, `option.write` also allows `CREATE`, `ALTER` and `DROP SCHEMA`, `CREATE TABLE` and `DROP
TABLE`. `CREATE TABLE` takes columns, `COMMENT`, `TBLPROPERTIES`, `LOCATION`, `PARTITIONED BY` column names and `IF NOT
EXISTS`; partition transforms, column comments and column defaults are refused. `DROP SCHEMA` drops only an empty
schema, with or without `CASCADE`, as Iceberg's Spark catalog does.

### Writing to a branch of an Iceberg table

<!-- no-run: needs an Iceberg catalog -->
```sql
INSERT INTO lake.sales.orders.branch_audit VALUES (9, 'new');
UPDATE lake.sales.orders.branch_audit SET name = 'z' WHERE id = 1;
DELETE FROM lake.sales.orders.branch_audit WHERE id = 1;
```

<!-- no-run: needs an Iceberg catalog -->
```python
df.writeTo("lake.sales.orders").option("branch", "audit").append()
```

- `main` and the other branches do not change. A branch in the name must exist; the `branch` option makes a missing one
  from the head of `main`.
- In a statement on a branch, qualify a column with the branch name (`branch_audit.id`), not with the table's
  (`orders.id`).
- On a table with `write.wap.enabled`, `SET spark.wap.branch=audit` sends `INSERT` to that branch, and reads that name no
  version follow it once it exists. `DELETE` and `UPDATE` without a branch in the name are refused while it is set.
- `MERGE INTO` a branch, [push ingest](push-ingest.md) into a branch, and any write to a tag or a snapshot, is refused
  with `KRISHIV_UNSUPPORTED_FEATURE`.

### Overwriting part of an Iceberg table

What an overwrite replaces is what Spark with Iceberg replaces:

| Write | Replaces |
|---|---|
| `INSERT OVERWRITE t ...` | the whole table; with `spark.sql.sources.partitionOverwriteMode=dynamic`, the partitions the new rows reach |
| `INSERT OVERWRITE t PARTITION (day = '2026-12-01') ...` | the rows with that value; in dynamic mode, the partitions the new rows reach |
| `INSERT INTO t REPLACE WHERE cond ...`, `df.writeTo("t").overwrite(cond)` | the rows that satisfy `cond`, in both modes |
| `df.writeTo("t").overwritePartitions()` | the partitions the new rows reach, in both modes |

A dynamic overwrite of an unpartitioned table replaces the whole table, and one without rows changes nothing.
A static overwrite without rows empties what it names. The columns of a `PARTITION` clause must be identity partition columns of the
table (`NON_PARTITION_COLUMN` otherwise, for example for a `bucket` or `truncate` column), and `IF NOT EXISTS` is refused
as in Spark. A condition must match whole data files: when some rows of a file match and others do not, the write
fails with `KRISHIV_ICEBERG_OVERWRITE_PARTIAL_FILE` and changes nothing. Use `DELETE` and then `INSERT` for such a
condition.

## Declare a catalog

A catalog is declared by settings. In server mode they are startup settings; an embedded session sets them on its
builder. The same keys under Spark's `spark.sql.catalog.<name>` prefix are accepted.

```text
krishiv.catalog.lake.type          = iceberg-rest
krishiv.catalog.lake.uri           = https://catalog.example.com/api/catalog
krishiv.catalog.lake.warehouse     = analytics
krishiv.catalog.lake.storage       = allowed-prefixes
krishiv.catalog.lake.auth          = client-credentials
krishiv.catalog.lake.clientId      = krishiv
krishiv.catalog.lake.clientSecret  = env:LAKE_SECRET
krishiv.catalog.lake.tokenEndpoint = https://idp.example.com/oauth2/token
krishiv.catalog.default            = lake
```

The catalog types Krishiv serves are `iceberg-rest` and `sql` ([an Iceberg SQL catalog on a SQLite
file](#share-a-sqlite-catalog-with-pyiceberg)), in every wheel, release binary and container image (a binary built
with the `catalog-iceberg-rest` feature has both). The other values (`hive`, `unity`, `glue`, `memory`) are recognised
in a declaration but a server refuses to start with one. Catalog storage is `vended` by default for `iceberg-rest`: the catalog hands out a short-lived credential for each table
and Krishiv uses only that credential's keys. Set `storage = allowed-prefixes` to use the session's own credentials
for the prefixes you list instead. A write (`INSERT`, `DELETE`, `UPDATE`, a writer's append) and a
maintenance procedure (`CALL lake.system.rewrite_data_files(...)`) ask the catalog for credentials that write for
the table they change, and only for that table: a statement the caller may not write fails before it reads or writes a file,
and the other tables it reads keep read credentials. A table whose catalog answers with remote signing instead of credentials is read
and written through the catalog's signer under vended storage: `INSERT`, `DELETE`, `UPDATE`, `MERGE`, `ALTER TABLE` and
the maintenance procedures ask the signer for every storage request, one per part of a large file. Two limits apply: the
signer must be on the catalog's own origin, and a table whose `write.data.path` or `write.metadata.path` is outside its
location is refused (`KRISHIV_CATALOG_LOCATION_REFUSED`). The metric `krishiv.iceberg.signer.calls` counts the requests
to signers. `storage = remote-signing` is refused with `KRISHIV_UNSUPPORTED_FEATURE`. The `sql` catalog has no vended credentials
(its file is local), so `storage = vended` on it is refused.

A vended answer's `s3.endpoint` is not used: against an S3-compatible store that is not AWS (MinIO, for example), set
`fs.s3a.endpoint` and `fs.s3a.path.style.access` on the session, or reads go to the AWS endpoint.

| Key | Meaning |
|---|---|
| `type`, `uri`, `warehouse` | the catalog kind, its endpoint and its warehouse |
| `auth` | `none` (default), `token`, `client-credentials` or `delegated` |
| `token`, `clientSecret` | a secret by reference: `env:NAME` or `file:/path`, never the value |
| `delegation` | with `auth = delegated`: `exchange` (RFC 8693 token exchange, default) or `forward` (the caller's own token); needs `audience` |
| `storage` | `vended` (default for `iceberg-rest`: the catalog hands out credentials per table) or `allowed-prefixes` (the session's credentials, for the prefixes you list) |
| `tenants` | the tenants that may use the catalog; absent means every tenant |
| `allowInsecure` | allows an `http://` uri, server mode only |

With `auth = delegated` every request to the catalog carries the calling user's identity, so the catalog decides what
that user may see. For a server several people use, and for the setups in which the catalog's rights do not hold per user, see
[Let the catalog decide who may read](../connectors/iceberg-rest-catalog.md#let-the-catalog-decide-who-may-read). Declaring a catalog never connects: a catalog that is down does not stop the server. The names
`delegation` and `vended` are reserved for engine settings. `krishiv.catalog.requestTimeout`, `maxMetadataBytes` and
`maxColumns` bound one request, one piece of metadata and one schema.

### Share a SQLite catalog with PyIceberg

A catalog of type `sql` is Iceberg's JDBC catalog in one SQLite file, the file PyIceberg's `SqlCatalog` and Spark's
`JdbcCatalog` use. Krishiv, PyIceberg and Spark on one machine share their Iceberg tables through it, with no catalog
server:

```text
krishiv.catalog.lake.type = sqlite
krishiv.catalog.lake.uri  = sqlite:////data/lake/catalog.db
```

The `uri` is the one PyIceberg takes (`sqlite:///` and the path, so an absolute path has four slashes); Java's form
`jdbc:sqlite:/data/lake/catalog.db` is accepted too, and Spark's `spark.sql.catalog.lake.type = jdbc` declares the same
catalog. A PyIceberg catalog opened as `SqlCatalog("lake", uri="sqlite:////data/lake/catalog.db", warehouse=...)` sees
the same namespaces and tables:

<!-- no-run: the sqlite catalog is not in the 0.3.2 wheel; block 3 continues block 2 -->
```python
from krishiv.sql import SparkSession

spark = (
    SparkSession.builder.config("krishiv.catalog.lake.type", "sqlite")
    .config("krishiv.catalog.lake.uri", "sqlite:////data/lake/catalog.db")
    .create()
)
spark.sql("SELECT * FROM lake.db.events").show()
```

- **Rows of one catalog.** The file can hold several catalogs; Krishiv reads the rows whose `catalog_name` is the
  declared name. `option.catalogName` reads another one (the name PyIceberg or Spark gave theirs).
- **The file.** A file without the catalog tables gets them (`iceberg_tables` and `iceberg_namespace_properties`, as
  PyIceberg makes them); a file PyIceberg or Spark made is used as it is, its schema never changed. A server opens
  the file only at an absolute path under `krishiv.io.local.allowedRoots`.
- **Every query reads the file afresh**, so a table PyIceberg or Spark commits is seen by the next query.
- **Reads** cover every table of the file whose metadata file is on the local disk and uncompressed; a table whose
  metadata is on an object store, or is compressed with gzip (`write.metadata.compression-codec = gzip`, files named
  `*.gz.metadata.json`), is refused with `KRISHIV_UNSUPPORTED_FEATURE`. Writes through a `sql`
  catalog are not available yet: write with PyIceberg or Spark. Creating, changing and dropping a view needs
  `option.write = true`.
- **Keep the file on a local disk.** Commits are compare-and-swap on the table's row, which relies on SQLite's file
  locking. Do not put the `.db` file on a network file system (NFS, SMB) or an object store path, where that locking
  does not hold and two writers can both believe they committed.

## Maintenance procedures (`CALL`)

A declared Iceberg REST catalog runs Iceberg's table maintenance procedures with Spark's syntax, in the catalog's
`system` namespace. Arguments are named (`table => 'db.t'`) or positional, and `table` is required. A `CALL` needs
`option.write = true` on the catalog, like any change to a table; without it the call is refused as read-only. It runs
with `storage = allowed-prefixes`, as in the [declaration above](#declare-a-catalog), and with vended credentials (the
default for `iceberg-rest`): the engine then asks the catalog for credentials that write, before it reads a file. On a
table that asks for remote signing, the catalog's signer signs each storage request. `remove_orphan_files` lists the
table's folders, which a signer may refuse: the call then fails with an error that names the signer.

<!-- no-run: needs a configured Iceberg REST catalog named lake -->
```sql
CALL lake.system.expire_snapshots(table => 'sales.orders', older_than => TIMESTAMP '2026-11-01 00:00:00', retain_last => 5);
CALL lake.system.rewrite_data_files(table => 'sales.orders');
CALL lake.system.rewrite_position_delete_files(table => 'sales.orders', options => map('rewrite-all', 'true'));
CALL lake.system.convert_equality_deletes(table => 'sales.orders');
CALL lake.system.rewrite_manifests('sales.orders');
CALL lake.system.remove_orphan_files(table => 'sales.orders', dry_run => true);
CALL lake.system.compute_table_stats(table => 'sales.orders', columns => array('customer_id', 'day'));
```

| Procedure | Arguments | Not yet available (refused with `KRISHIV_UNSUPPORTED_FEATURE`) |
|---|---|---|
| `expire_snapshots` | `older_than`, `retain_last`, `max_concurrent_deletes`, `stream_results`, `snapshot_ids`, `clean_expired_metadata` | none |
| `rewrite_data_files` | `strategy`, `sort_order`, `options`, `where`, `branch` | `branch` |
| `rewrite_position_delete_files` | `options`, `where` | none |
| `convert_equality_deletes` | `options` | none |
| `rewrite_manifests` | `use_caching`, `spec_id`, `sort_by` | none |
| `remove_orphan_files` | `older_than`, `location`, `dry_run`, `max_concurrent_deletes`, `file_list_view`, `equal_schemes`, `equal_authorities`, `prefix_mismatch_mode`, `prefix_listing`, `stream_results` | `file_list_view`, `prefix_listing => true` |
| `rollback_to_snapshot` | `snapshot_id` | none |
| `rollback_to_timestamp` | `timestamp` | none |
| `set_current_snapshot` | `snapshot_id`, `ref` | none |
| `fast_forward` | `branch`, `to` | none |
| `ancestors_of` | `snapshot_id` | none |
| `compute_table_stats` | `snapshot_id`, `columns` | none |
| `register_table` | `metadata_file` (required) | none |
| `cherrypick_snapshot` | `snapshot_id` (required) | none |
| `publish_changes` | `wap_id` (required) | none |
| `add_files` | `source_table`, `partition_filter`, `check_duplicate_files`, `parallelism` | none |

`cherrypick_snapshot` applies one snapshot's changes to the `main` branch, and `publish_changes` does the same for the
snapshot that was staged with that `wap.id`. If the snapshot follows the current one, `main` moves to it. Otherwise its
changes are copied into a new snapshot, which works for an append and for a dynamic partition overwrite; any other
snapshot is refused. A snapshot that was already applied is refused too, so running the call again adds no rows twice.

`add_files` registers the Parquet, ORC or Avro files of a folder (``source_table => '`parquet`.`s3://lake/raw/orders`'``) or
of a table where they are; it copies and deletes nothing. The target and the source then share the files, so do not run
`expire_snapshots` or `remove_orphan_files` on the target while the source is still in use. With an access policy, the
caller also needs `SELECT` on the source: on the folder's path, or on the table. A table with a row filter or a column
mask is refused as a source.

`migrate` replaces a table of the session catalog in place, so in a declared Iceberg catalog it is refused with Spark's
error, `Cannot migrate a table from a non-Iceberg Spark Session Catalog`.

`snapshot`, which makes a new Iceberg table over the files of a session catalog table, checks its arguments and is then
refused with `KRISHIV_UNSUPPORTED_FEATURE`: no catalog can create a table and its files in one commit yet. The call
leaves nothing behind.

`compute_table_stats` reads one snapshot (the current one, unless `snapshot_id` names another) and stores the number of
distinct values of each column in a statistics file, which the optimizer then uses to order joins. Without `columns` it
counts every top-level column that is not a struct, array or map. It returns the path of the file, and no row for a
table without a snapshot.

`rewrite_data_files` replaces every file it compacts in one commit, so a call that fails changes nothing. For a large
table, set `partial-progress.enabled` to `true` in `options`: the call then commits as it goes, in at most
`partial-progress.max-commits` commits (default 10), and keeps what it committed when a later group fails. It fails at
the end when more than `partial-progress.max-failed-commits` commits are missing. `remove-dangling-deletes` set to
`true` also drops delete files that no longer apply to any data file.

To cluster a table on several columns at once, pass `zorder(...)` or `hilbert(...)` (lower case) as `sort_order`, for
example `sort_order => 'zorder(customer_id, day)'`. The rows are sorted along that curve, so a filter on any of the
columns can skip files. A curve cannot be mixed with plain sort columns or with the other curve. Decimal, struct, array
and map columns cannot be used. For `zorder`, the options `var-length-contribution` (bytes taken from a string or
binary column) and `max-output-size` (bytes of the whole key) set the size of the sort key.

`rewrite_position_delete_files` rewrites the position delete files of a table and leaves its data files alone. On a
format version 2 table it packs small delete files together, partition by partition, and drops the positions of data
files that are gone. On a format version 3 table it turns position delete files into deletion vectors, one for each
data file; a table that already has only deletion vectors is left as it is. Without `rewrite-all` it takes only the
files that are far from the target size (`write.delete.target-file-size-bytes`, 64 MiB by default), and only where
there are at least five of them (`min-input-files`) or more than one target file's worth of data. `where` picks delete files by partition. The
`partial-progress` options work as for `rewrite_data_files`, but there is no `partial-progress.max-failed-commits`: a
commit that fails is logged, and the counts in the answer cover only the commits that landed.

On a format version 3 table the call differs from Iceberg's Java library in two ways:

- A data file never ends up with two deletion vectors. Position delete files that apply to one data file are rewritten
  together, even when `max-file-group-size-bytes` would split them.
- If another writer adds a deletion vector to one of those data files while the call runs, the commit is refused with
  `KRISHIV_ICEBERG_COMMIT_CONFLICT`. Run the call again.

`cherrypick_snapshot` applies one snapshot's changes to the `main` branch, and `publish_changes` does the same for the
snapshot that was staged with that `wap.id`. If the snapshot follows the current one, `main` moves to it. Otherwise its
changes are copied into a new snapshot, which works for an append and for a dynamic partition overwrite; any other
snapshot is refused. A snapshot that was already applied is refused too, so running the call again adds no rows twice.

`add_files` registers the Parquet, ORC or Avro files of a folder (``source_table => '`parquet`.`s3://lake/raw/orders`'``) or
of a table where they are; it copies and deletes nothing. The target and the source then share the files, so do not run
`expire_snapshots` or `remove_orphan_files` on the target while the source is still in use. With an access policy, the
caller also needs `SELECT` on the source: on the folder's path, or on the table. A table with a row filter or a column
mask is refused as a source.

`migrate` replaces a table of the session catalog in place, so in a declared Iceberg catalog it is refused with Spark's
error, `Cannot migrate a table from a non-Iceberg Spark Session Catalog`.

`snapshot`, which makes a new Iceberg table over the files of a session catalog table, checks its arguments and is then
refused with `KRISHIV_UNSUPPORTED_FEATURE`: no catalog can create a table and its files in one commit yet. The call
leaves nothing behind.

`register_table` adds a table to the catalog from an existing Iceberg `metadata.json`, and returns its current snapshot and
row and data file counts. No file is copied: the new table uses the files the metadata names, so do not register the same
metadata as two tables that are both written to. The table must not exist yet. Where the server confines paths to allowed
prefixes, every path the metadata reaches must be inside them. With an access policy, the caller needs `MANAGE` on the
cluster, `CREATE` on the namespace and `SELECT` on the path of the metadata file. Grants, row filters and column masks
belong to a table's name: the new name has none of those set on another table over the same files. The call asks the
catalog for no vended credentials: where paths are confined, the engine reads the files with its own storage
credentials, and otherwise it reads none. `metadata_file` must be an absolute path or a URL.

`convert_equality_deletes` turns the equality delete files of a table, which streaming writers such as Flink write, into
deletion vectors. It is a Krishiv extension: Iceberg's Spark procedures have no counterpart. It needs a format version 3
table and refuses a version 2 table. Each data file that loses rows gets one deletion vector, which also takes in the
file's older deletion vector and position deletes. Data files are not rewritten and queries return the same rows. The
answer is one row: the equality delete files converted, the deletion vectors added, the older delete files they replace,
the rows deleted and the commits that failed. A table without equality deletes gets no commit.

With `partial-progress.enabled` the work lands in up to `partial-progress.max-commits` commits, and a commit that fails
is logged and counted while the others go on. Without it, everything lands in one commit or none.
`max-concurrent-file-group-rewrites` limits the deletion vector files written at a time. The size options of
`rewrite_position_delete_files` are accepted and have no effect. Appends and new
equality deletes by other writers do not stop the call. If another writer removes, rewrites or adds a deletion vector to
one of the data files concerned, the commit is refused with `KRISHIV_ICEBERG_COMMIT_CONFLICT`: run the call again. The
commit is a `delete` snapshot, so a Spark streaming read of the table needs `streaming-skip-delete-snapshots` set to
`true` to pass it.

Spark's other procedures (`create_changelog_view` and the rest) are not offered: a `CALL`
to one fails with Spark's `FAILED_TO_LOAD_ROUTINE`, and a catalog that is not declared with `MISSING_CATALOG_ABILITY.PROCEDURES`. A bad argument fails with `KRISHIV_ICEBERG_PROCEDURE_ARGUMENT`, a table that does
not exist with `KRISHIV_ICEBERG_PROCEDURE_TABLE_NOT_FOUND`, and `expire_snapshots` and `remove_orphan_files` on a table whose `gc.enabled` property is false with
`KRISHIV_ICEBERG_PROCEDURE_GC_DISABLED`; see the [error classes](../reference/errors/krishiv.md).

On a table that has a tag named `krishiv_cdc_*`, `expire_snapshots` also keeps the snapshots of `main` down to the oldest
such tag, however old they are: an ingest stream finds the place to resume from in them.

### Compact after writes

A table that gets many small `INSERT`s collects many small files, and every read has to open them. Set
`krishiv.iceberg.autoCompact.enabled` to `true` and Krishiv packs them for you:

```sql
SET krishiv.iceberg.autoCompact.enabled = true;
```

It is off by default. When it is on, a statement that writes a table of a declared catalog looks after its commit at
how many small files this process has added to the table. At 50 (`krishiv.iceberg.autoCompact.minFiles`) the statement
also compacts the partitions the process wrote, to files of 128 MiB (`krishiv.iceberg.autoCompact.targetFileBytes`),
and reads at most 2 GiB for it (`krishiv.iceberg.autoCompact.maxBytesPerRun`).

- That one statement takes longer. If the compaction fails, the statement still succeeds, and the server log has a
  warning.
- The count is kept in memory. Files that other programs wrote, or that were there before a restart, are not counted;
  run `rewrite_data_files` for those.
- Branches and tables with a sort order are left alone, and so are tables you may write but not read, and
  tables you may no longer change.
- A table that somebody else compacts is left alone. The catalog says so in the table's `config` of its `loadTable`
  answer: `krishiv.maintenance.compaction` is `catalog` when the catalog compacts the table, or `off` when nobody
  should. For a catalog that cannot send it, set `krishiv.catalog.<name>.option.maintenance.compaction` to `catalog` or
  `off` (types `iceberg-rest`, `hive` and `glue`). Either wins over `krishiv.iceberg.autoCompact.enabled`; the table's
  own `config` wins over the option. `CALL system.rewrite_data_files` works in every case.
- A compaction does not start while a `DELETE`, `UPDATE` or `MERGE` of the same process runs on the table, and gives
  up when one starts. Only a compaction that is already committing goes on; the statement waits for that commit.
- Partitions that did not fit into `maxBytesPerRun` come first in the next compaction of the table.
- In a table of format version 3 the rows keep their row ids and the version that last changed them.
- Old snapshots keep the small files until you run `expire_snapshots`.

The commit has `krishiv.auto-compact` set to `true` in its snapshot summary. `system.queries` lists the compaction as
`automatic compaction of <table> after query <id>`.

### Compact while a stream writes

A streaming query that appends to an Iceberg table commits new files in every epoch. Set
`krishiv.stream.sink.autoCompact.enabled` before you start the query, and Krishiv packs them while it runs:

```sql
SET krishiv.stream.sink.autoCompact.enabled = true;
```

It is off for a query started with `writeStream`. `krishiv.iceberg.autoCompact.enabled` is for batch writes only and
changes nothing here; the other three settings (`minFiles`, `targetFileBytes`, `maxBytesPerRun`) count for both. All of
them are read when the query starts.

- The compaction runs in the background. Only its commit can hold up a commit of the stream to the same table, for
  5 seconds at most. The process runs one at a time.
- A failed compaction never stops the stream. The query's progress counts what happened since its start, in the sink:
  `compactions`, `compactions_lost` (another writer changed the table first), `compactions_failed` and
  `compacted_bytes`.
- A `DELETE`, `UPDATE` or `MERGE` from another process can fail with a conflict when a compaction replaced the files it
  read. Run it again. In the same process the compaction gives way.
- When the query ends, its compaction is cancelled and the files it had written are removed, whether you stopped the
  query, it failed or it was done. A job that starts a new process for each `AvailableNow` run may therefore never
  compact: let it call `rewrite_data_files`.
- The compaction signs in to the catalog as the request that started the query. When that token has expired, the
  compaction fails and is tried again later, with a longer wait each time.
- A query in `complete` mode is not compacted, and neither is a Delta table. The points above about other owners,
  branches and old snapshots hold here too.

`system.queries` lists such a run as `automatic compaction of <table> for streaming query <id>`.

## Make a retried write safe

A job that retries a statement after a timeout can append the same rows twice. Give the logical write a key and the
retry writes nothing:

<!-- no-run: the sqlite catalog is not in the 0.3.2 wheel; block 3 continues block 2 -->
```python
spark.conf.set("krishiv.write.idempotencyKey", "orders-2026-11-23")
df.write.format("delta").mode("append").save("s3://bucket/orders")
spark.conf.unset("krishiv.write.idempotencyKey")
```

A write whose key is already recorded in the target table's commits succeeds and writes nothing. The key is scoped to
the table, lasts as long as the commit that holds it, and is set per logical write: while it stays set, every later
write to the same table with the same key writes nothing, the same statement or not. `UPDATE`, `DELETE` and `MERGE` take the
session's key too: a repeated statement changes nothing. It reports zero rows, not the counts of the first run, when
the key is found before the statement runs. The server log has an INFO line for a skipped `MERGE`.
