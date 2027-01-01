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
| `GEOMETRY`, `GEOGRAPHY` and `VOID` (Iceberg `geometry`, `geography`, `unknown`) columns of format version 3 tables, also nested | read and written in Parquet, `VOID` also in Avro and ORC; a `GEOMETRY` or `GEOGRAPHY` write to an Avro or ORC table is refused, as Iceberg's Java library does. Parquet and ORC files leave `VOID` values out, so a write that would leave nothing to store is refused, as Spark's fails: in both, an array or map of `VOID`; in Parquet, also a struct with only `VOID` fields and a table with only `VOID` columns; in ORC, also a table whose only columns are such structs. Avro writes them all. A value whose SRID is not the column's is refused. No min/max statistics are written for them, so a filter on such a column skips no files; the type must have a fixed SRID, and such a column cannot be a partition or sort column. CRS names are those of Spark 4.2 (`EPSG:4326` is read as `OGC:CRS84`), while Spark 4.1 with Iceberg 1.12.0 knows only `SRID:0`, `EPSG:3857` and `OGC:CRS84` |
| Schema evolution by field id, name mapping for files without ids | yes |
| `INSERT INTO`, `INSERT OVERWRITE` (whole table), `insertInto`, `writeTo(...).append()`, append-mode `saveAsTable` | yes, on a catalog declared with `option.write = true`; without it every table is read-only and a write is refused with `UNSUPPORTED_FEATURE.TABLE_OPERATION` (the log names the option) |
| `INSERT ... PARTITION`, dynamic partition overwrite, `REPLACE WHERE`, a multi-table insert | no: refused with `KRISHIV_UNSUPPORTED_FEATURE` |
| `CREATE TABLE` (columns), `DROP TABLE`, schema DDL | yes, with `option.write = true`: see [Schemas and tables](iceberg-rest-catalog.md#schemas-and-tables) |
| `REPLACE TABLE`, a writer's create, replace or overwrite | no: refused with `KRISHIV_UNSUPPORTED_FEATURE` |
| `DELETE`, `UPDATE` | yes, with `option.write = true`: copy-on-write, or merge-on-read where the table's `write.delete.mode` or `write.update.mode` says so; a `DELETE` whose condition selects whole data files removes them without rewriting; `UPDATE` of a format version 3 table: refused with `KRISHIV_UNSUPPORTED_FEATURE`, until it writes row lineage; read-only: `UNSUPPORTED_FEATURE.TABLE_OPERATION` |
| `ALTER TABLE` columns (add, drop, rename, widen a type, comment, move, drop `NOT NULL`; nested fields can be added), `SET` / `UNSET TBLPROPERTIES`, `COMMENT ON TABLE` | yes, with `option.write = true`: only the table's metadata changes, no data file is rewritten; column names match in any case; two writers that set the same property at the same time: the last one wins; errors have Spark 4's classes and texts whatever the Spark version of the session; `format-version` goes up to 3; read-only: `KRISHIV_UNSUPPORTED_FEATURE` |
| `ALTER TABLE` that adds a `NOT NULL` or `VARIANT` column, or a column default; `SET LOCATION` | no: refused |
| `ALTER TABLE ... REPLACE COLUMNS`, `ADD` / `DROP` / `REPLACE PARTITION FIELD`, `WRITE [LOCALLY] ORDERED BY`, `WRITE UNORDERED`, `WRITE DISTRIBUTED BY PARTITION`, `SET` / `DROP IDENTIFIER FIELDS` | yes, with `option.write = true`: only the table's metadata changes; files already written keep their partition spec and their order; on a Glue or Hive catalog, a second time transform of the same column (`hours(ts)` beside `days(ts)`) and dropping an identity partition field of a format version 1 table are refused; read-only: `KRISHIV_UNSUPPORTED_FEATURE` |
| Several columns in one `ALTER COLUMN` (`ALTER COLUMN a TYPE bigint, b COMMENT 'x'`, Spark 4.0 and later) | yes, with `option.write = true`: all of them in one commit, or none; a syntax error with Spark 3.5's grammar |
| `MERGE INTO` | yes, with `option.write = true`: copy-on-write, or merge-on-read (position delete files) where the table's `write.merge.mode` says so, and an append when it has only `WHEN NOT MATCHED` clauses; duplicate source rows are treated as Spark treats them (`MERGE_CARDINALITY_VIOLATION`). A format version 3 table: refused with `KRISHIV_UNSUPPORTED_FEATURE`, a `MERGE` with only `WHEN NOT MATCHED` clauses too, until `MERGE` writes row lineage |
| `USE lake.ns` | yes: bare names then resolve in that namespace |
| Time travel (a read option that chooses a snapshot) | refused, never ignored: Spark's `versionAsOf` and `timestampAsOf` with `UNSUPPORTED_FEATURE.TIME_TRAVEL`; Iceberg's `snapshot-id`, `as-of-timestamp`, `branch` and `tag` with `KRISHIV_UNSUPPORTED_FEATURE`, naming the option |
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

**Concurrent changes.** Under `serializable` isolation (Iceberg's default) a `DELETE`, `UPDATE` or `MERGE` fails with a commit
conflict when another writer added rows during the statement that its condition may select; files whose statistics rule
the condition out do not conflict. Under `serializable` and `snapshot` isolation, a copy-on-write statement also fails
when another writer deleted rows from a file it rewrites, including rows its condition does not select. If the table's schema changed during the statement, every added file conflicts. A
merge-on-read statement also fails when the table was upgraded from format version 2 to 3 meanwhile; an upgrade in
the moment between that check and the commit is not seen. Run a failed statement again.

**Limits.** Krishiv does not replace part of an Iceberg table: use Spark for the forms the table above marks as
refused.
