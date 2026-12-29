# Delta 4.4.1 oracle tables

Written by Spark 4.2.0 + delta-spark 4.4.1 with `tests/scripts/gen_delta_fixtures.py` (the docstring has the Docker
command). Never edit these files by hand; regenerate them. Hadoop's `.*.crc` side files are dropped; Delta's own
`_delta_log/*.crc` files are kept.

| Table | Checkpoint | Versions |
|---|---|---|
| `v1-checkpoint` | classic single file at version 3, `stats_parsed` | 0–4 (a DELETE after the checkpoint) |
| `v2-checkpoint` | `delta.checkpointPolicy = v2`: a JSON top-level checkpoint and one Parquet sidecar | 0–4 |
| `multipart-checkpoint` | classic, six parts (`spark.databricks.delta.checkpoint.partSize = 1`) | 0–3 |

Read-path tables (PR-08b; `gen_delta_fixtures.py /out scan`, run with `-e TZ=UTC` and the host's `/etc/passwd` and
`/etc/group` mounted read-only so Hadoop can name the container user):

| Table | Reader features | What it covers |
|---|---|---|
| `deletion-vectors` | `deletionVectors` | one file of 40,000 rows in five row groups of up to 8,332 rows (`parquet.block.size` 100,000; more rows than Krishiv's 8,192-row batch), then two DELETE statements: the first keeps every 100th row and the rows within three of each row-group and batch edge, the second (rewriting the DV) deletes the rows right at those edges (`row_groups`, `edges`, `deleted_at_edges` in `EXPECTED.json`; regenerated alone with `gen_delta_fixtures.py /out review`); delta-spark wrote on-disk DVs only (`dv_storage_types`: `u`), so inline DVs have no oracle table |
| `column-mapping-name`, `column-mapping-id` | none (reader version 2) | mode `name` / `id`, partitioned by `p`; a rename (`a` to `a2`), a nested rename (`s.x` to `s.x2`), a drop (`b`) and a new column of the dropped name |
| `type-widening` | `typeWidening` | `int` to `bigint` and `float` to `double` after a file was written in the old types |
| `partitioned` | none (1, 2) | partition columns `p string`, `n int`, `d date`, `ts timestamp` with NULLs, an empty string (read as NULL), `/`, `=`, `%`, a space and non-ASCII values |
| `timestamp-ntz` | `timestampNtz` | a `timestamp_ntz` data column and partition column |
| `variant` | `variantType` | an unshredded Variant column with a NULL |
| `vacuum-protocol-check` | `vacuumProtocolCheck` | a reader feature with no reader requirement |
| `variant-shredding` | `variantType`, `variantShredding-preview` | no rows (`delta.enableVariantShredding`); written by `scan`'s refused tables before Krishiv read the feature, now opens |
| `variant-shredded` | `variantType`, `variantShredding-preview` | `delta.enableVariantShredding`: a shredded file of 200 objects (`a` int, `b` string, `c.d` decimal(18,1)) plus a string `a` (so `a` keeps no `typed_value`), a missing `b` and another scale of `c.d`; a second file of a scalar and a NULL (shredded as a decimal); `footer_schemas` and `file_of_id` in `EXPECTED.json` (VS4, `gen_delta_fixtures.py /out variant-shredding`) |
| `variant-shredded-ga` | `variantType`, `variantShredding` | the same with the non-preview feature named |
| `variant-shredded-off` | `variantShredding-preview`, `variantType` | the feature without the property: the same rows, unshredded files |

`REFUSED.json` records the refused reader features delta-spark 4.4.1 cannot create, with its error:
`catalogManaged` (`DELTA_UNSUPPORTED_CATALOG_MANAGED_TABLE_CREATION`), coordinated commits (the `in-memory`
coordinator is not registered outside delta-spark's tests) and `geospatial` (`DELTA_GEOSPATIAL_NOT_SUPPORTED`). Those
rows are covered by protocols edited in unit tests (`src/features.rs`), never by a hand-written table.
`VARIANT-SHREDDING.json` records the protocol each `variant-shredded*` table got (or delta-spark's error).
`PROBE-unknown-reader-feature.json` is delta-spark's own refusal of an unknown reader feature (a commit adding
`krishivProbeFeature` to a table's protocol): the class, SQLSTATE and parameters Krishiv's refusal matches. `PROBE-two-unknown-reader-features.json` is the same
with two unknown features: delta-spark names them in the protocol's order, joined by `, `.

Each table's `EXPECTED.json` holds the rows Spark reads back (by `id`) and the `_delta_log` listing. The read-path tables also hold
`typed_rows` (each value with its kind: floats by `repr`, bytes as hex, a Variant as its two byte strings, timestamps
as the driver's naive ISO form in UTC), `schema`, `fields` and the last `protocol`. Consumers:
`crates/krishiv-connectors-delta/src/engine/oracle_tests.rs` (checkpoint read through the assembled engine, with the
pre-checkpoint commits removed so only the checkpoint can supply the state) and
`crates/krishiv-connectors-delta/src/table/oracle_tests.rs` (every read-path table through `DeltaTable`, against
`typed_rows` and against the kernel's own `Scan::execute`).

Session probes (PR-08b part 2; `gen_delta_fixtures.py /out session`, run as the read-path tables are, plus
`--conf spark.sql.warehouse.dir=/tmp/wh` so the managed-table probes have a writable warehouse). `SESSION.json`
records, for one partitioned table, what Spark + delta-spark does with each statement Krishiv's session handles or
refuses, with the table path elided as `<path>`:
- `CREATE TABLE d USING delta LOCATION` without a column list, its `DESCRIBE` rows and its `SELECT` rows;
- a column list that matches but omits `PARTITIONED BY` (`DELTA_CREATE_TABLE_WITH_DIFFERENT_PARTITIONING`), one that
  matches with it (accepted), and two that differ (`DELTA_CREATE_TABLE_SCHEME_MISMATCH`, with its parameters);
- `CREATE` over a missing or empty location, `CREATE` without a location, CTAS, `INSERT` and `ALTER` (all succeed in
  Spark; Krishiv refuses them until PR-37a);
- the unknown-reader-feature refusal through a catalog table (`tableNameOrPath` = `default.refused`) and through a path
  (`file:<path>`, a trailing slash dropped), and a corrupt commit file (`FAILED_READ_FILE.NO_HINT`, KD001, with the
  commit's `file://` URL).

`session-table` is that table as the probes found it (before their writes), for the session's tests. `session-appends`
is a table of three commits (a create and two appends); the session's snapshot-cache tests remove its
last commit and put it back while a query runs.

Write-path oracle (PR-37a part 2; `gen_delta_fixtures.py /out writes`, run as the session probes are):
- `write-stats`: one data file per case (every type delta-spark keeps bounds for, null-count-only types, nested
  columns, NaN and -0.0, and delta-spark's string truncation cases at the 32-character prefix); `EXPECTED.json`
  `commits` holds every commit's adds with their parsed `stats` (its `rows` is empty: NaN is not JSON).
  `delta_stats_match_spark` writes each case's rows again with Krishiv and compares the stats.
- `WRITES.json`: each write mode on a table partitioned by `p` (CTAS, append, overwrite, dynamic partition overwrite,
  `replaceWhere` matching and not, a static partition overwrite, DataFrame overwrite and append, `errorifexists`,
  `ignore`, an insert reading its own table), v1 `saveAsTable` overwrite (same schema, other schema, no
  `partitionBy`), an overwrite of an append-only table, a `CREATE TABLE` at a new location and a CTAS into it; each
  step's error or its commits (commitInfo without times and ids, adds, removes) and rows.
- `WRITE-EDGES.json` (`gen_delta_fixtures.py /out edges`, review of PR-37a part 2): an empty-string partition value
  under a dynamic overwrite, an append and `replaceWhere` (delta-spark stores it as null); a NULL into a `NOT NULL`
  column at the top level, in a nested field and as a NULL struct, through the DataFrame writer and SQL; `''` into
  a `NOT NULL` partition column (`not_null_partition`); the `maxRecordsPerFile` option (a number, `0`, `-1`, and a
  value that is not one; `max_records_table`: through `insertInto` append and overwrite and `saveAsTable` append on
  a catalog table). Each step's error or commits and rows.
- `MAX-RECORDS-CONF.json` (`gen_delta_fixtures.py /out max-records-conf`): the records in each file one statement
  adds (CTAS, `INSERT`, `INSERT OVERWRITE`, `UPDATE`, `DELETE`, `MERGE`) with `spark.sql.files.maxRecordsPerFile` set
  in the session (3, `0`, `-1`), the ids left, and an append whose own `maxRecordsPerFile` overrides the setting.
- `INSERT-PATH.json` (`gen_delta_fixtures.py /out insert-path`, PR-53b): `INSERT INTO delta.`<path>`` on a table
  partitioned by `p` (`VALUES`, `TABLE`, a column list and a partial one, `BY NAME`, a static partition, a trailing
  slash, a `file:` URI, an insert reading itself, an overwrite), the arity refusals by position and with a column
  list, the same arity refusals on a catalog table over the path (`catalog_*`) and under a static partition
  (`static_partition_arity*`: delta-spark's classes, the static column counted), and the refused targets: a missing
  path (`PATH_NOT_FOUND`), an empty and a Parquet directory (`DELTA_TABLE_NOT_FOUND`, no log made), a name
  without a `/` and a relative path (`TABLE_OR_VIEW_NOT_FOUND`). Each step's error or commits and rows; `tests/delta_insert_path.rs`.
- `write-features/<name>` and `FEATURES.json`: one table per row of the writer allow-list (design 4.2), each with one
  row, its protocol and whether Krishiv refuses writing it.

Deletion-vector oracle (PR-37d; `gen_delta_fixtures.py /out dvs`, run as the session probes are):
`dvs/<scenario>/before` are tables with `delta.enableDeletionVectors = true` set up by delta-spark
(`unpartitioned`: three files, the third with a vector; `partitioned` by `p`; `change-data-feed`
with both on), and `dvs/DVS.json` records each `DELETE`/`UPDATE`/`MERGE` step as `DML.json` does,
plus each commit's add and remove deletion vector descriptors (`add_dvs`, `remove_dvs`), its `cdc`
count and, on the change-data-feed table, the change rows Spark derives (`changes`). Consumer:
krishiv-session `tests/delta_dvs.rs`. `dvs/krishiv-written/` holds tables after Krishiv's
statements (`write_dv_readback_tables`) and Spark's `READBACK.json` of them (with `changes` for a
change-data-feed table).
`dvs-no-stats/` (`gen_delta_fixtures.py /out dvs-no-stats`, `NOSTATS.json`) is the same for a table
whose files were written without statistics (`spark.databricks.delta.stats.collect = false`):
delta-spark keeps a file whose every row goes with a vector of all its rows and gives each file a
new vector with statistics computed from the file.
`dvs-shapes/` (`gen_delta_fixtures.py /out dvs-shapes`, `SHAPES.json`) is the same for two more tables. `nested` has
array, map, struct and array-of-struct columns under column mapping mode `name`, one of them renamed. `inline` has a
deletion vector stored in the log itself: delta-spark's commands write only on-disk vectors, so the generator rewrites
that one descriptor as an inline one (`storageType` `i`) before Spark first reads the table; every recorded row and
commit after that is Spark's own.

DML oracle (PR-37b part 2; `gen_delta_fixtures.py /out dml`, run as the session probes are): `dml/<scenario>/before` is a
table set up by delta-spark (`unpartitioned`, `partitioned` by `p`, `column-mapping` (mode `name`, a renamed column),
`deletion-vectors` (100 rows, a DELETE that left a DV), `change-data-feed`, `append-only`), and `dml/DML.json` records
for each `DELETE`/`UPDATE` step, each run on its own copy of `before`: the confs set around it, the command's output
(`num_affected_rows`) or error, the commits it wrote (commitInfo, adds with stats, removes), the rows read back and
`DESCRIBE HISTORY`'s newest row. The `deletion-vectors` steps run with and without delta-spark's
`...deletionVectors.persistent` confs. Consumer: krishiv-session `tests/delta_dml.rs`. `dml/krishiv-written/` holds
tables after Krishiv's statements (`write_dml_readback_tables`, `--ignored`, `KRISHIV_DELTA_READBACK_OUT`) and the
`READBACK.json` Spark recorded reading them (`gen_delta_fixtures.py /out readback /in`).

MERGE oracle (PR-37c; `gen_delta_fixtures.py /out merge`, run as the session probes are): `merge/<scenario>/before` is
the DML oracle's table setup (`unpartitioned`, `partitioned`, `column-mapping`, `deletion-vectors`, `change-data-feed`,
`append-only`), `merge/source-parquet` and `merge/source-delta` the file-backed sources the steps read
(`<src_parquet>`, `<src_delta>`), and `merge/MERGE.json` records for each `MERGE` step, each run on its own copy of
`before`: the confs set around it, the command's output (four counts) or error, the commits it wrote, its `cdc`
action count, the rows read back and `DESCRIBE HISTORY`'s newest row. Consumer: krishiv-session `tests/delta_merge.rs`.
`merge/krishiv-written/` holds tables after Krishiv's `MERGE` statements (`write_merge_readback_tables`, `--ignored`,
`KRISHIV_DELTA_READBACK_OUT`) and the `READBACK.json` Spark recorded reading them (`gen_delta_fixtures.py /out
readback /in`). delta-spark 4.4.1 raises an unresolved name in a `MERGE` as `INTERNAL_ERROR` ("Cannot find main
error class 'DELTA_MERGE_UNRESOLVED_EXPRESSION'"): recorded as it ran.

`CREATE-PATH.json` (`gen_delta_fixtures.py /out create-path`, with `-e TZ=UTC` and the `/etc/passwd`, `/etc/group` mounts): `CREATE TABLE delta.`<path>`` in each form, one path per case: the log each case writes (every action, per-run values dropped) and what `SELECT *` reads back, or the oracle's error; `tables_after` shows that no catalog entry is made.

Write-option oracle (PR-37e; `gen_delta_fixtures.py /out options`, run as the session probes are): `OPTIONS.json`
records, for each Delta write option of `OPTION_CASES` (a DataFrame append or overwrite of two rows into a fresh two-row
table, partitioned by `p` or not), delta-spark's error (`DELTA_ILLEGAL_OPTION`, `DELTA_INVALID_IDEMPOTENT_WRITES_OPTIONS`,
or a classless `NumberFormatException` for `maxRecordsPerFile`) or the commit's operation, parameters and
`userMetadata`; and for `INSERT .. WITH (..)` (which Spark 4.2.0 parses and delta-spark reads as write options) and the
4.3 `DELETE`/`UPDATE .. WITH (..)` (a `PARSE_SYNTAX_ERROR` in Spark 4.2.0) the same. Unknown options are accepted;
`partitionOverwriteMode` is read only for a partitioned table. Consumer: krishiv-session `tests/delta_gaps.rs`.

Change-data-feed oracle (P4-T026; `tests/scripts/gen_delta_cdf_fixtures.py "$OUT" 4.4.1`, a local Spark 4.2.0 with the
delta-spark 4.4.1 and delta-storage jars, no Docker): `cdf/CDF.json` and the five tables it reads (`basic`, `ict` with
in-commit timestamps, `enabled-later` with CDF switched on at version 2 and off at 4, `dv` with deletion vectors,
`partitioned`). Each query is `table_changes` / `table_changes_by_path` or a `readChangeFeed` read; its record is the
schema and rows (ordered by `_commit_version`, `id`, `_change_type`) or the oracle's error. `_commit_timestamp` is
kept only for `ict` (elsewhere it is the commit file's modification time, which a checkout does not keep). As it ran:
a `startingTimestamp` before the first commit reads from version 0 (no error); `table_changes(t)` without a start is
`INTERNAL_ERROR` (delta-spark 4.4.1 names `INCORRECT_NUMBER_OF_ARGUMENTS`, which Spark 4.2.0 lacks); a quoted
version (`'5'`) is read as a timestamp; `startingVersion` wins over `startingTimestamp`. The 3.5 profile (Spark 3.5.9,
delta-spark 3.2.0) is `tests/fixtures/delta-3.2.0/cdf/`.

`VACUUM .. USING INVENTORY` oracle (`tests/scripts/gen_delta_vacuum_inventory_goldens.py`, Spark 4.2.0 with
delta-spark 4.4.1): `VACUUM-INVENTORY.json`, one fresh table per case with a live file, a deleted one, 13 stray files
and a file beside the table. A record is what is gone from the disk, whether the outside file is left, the rows, the
`VACUUM START`/`END` commits and `_last_vacuum_info`, or the error. As it ran: paths match as text (`file:/t/…` only;
`file:///t/…`, `/t/…` and relative paths name nothing) and are never decoded; the schema must match in order, case, type
and nullability, extra columns allowed; a NULL field is an error only in a row that counts; the newest row of a path
wins; a non-empty directory stays; **a path through `..` deletes the file outside the table**; `//` after the table path
and the table path itself abort the job; the keyword `LITE` with an
inventory is a parse error, while the `LITE` setting is ignored.

Layout oracle (D3; `tests/scripts/gen_delta_optimize_goldens.py`, Spark 4.2.0 + delta-spark 4.4.1): `OPTIMIZE.json`
records `OPTIMIZE`, `ZORDER BY`, `REORG TABLE .. APPLY (PURGE)` and `CLUSTER BY` tables. `cases` holds one table each:
per statement its error, or its output, the commits it wrote and the rows of each file it added. `races` holds one
`OPTIMIZE` or `REORG` each with another commit landing between its scan and its own commit. As it ran: a winner that
removed one of the rewritten files (also by a deletion vector, or by another `OPTIMIZE`) fails it with
`DELTA_CONCURRENT_DELETE_READ`; an append, or a delete in another partition, does not, and it commits with its first
`readVersion`; after a metadata change (a table property, a new column) it commits with the winner's version as
`readVersion`, but after a protocol upgrade or a change of clustering columns with its first. `delta.targetFileSize` is an unknown property in
open-source Delta.

Schema-evolution oracle (D4, DF-6; `gen_delta_fixtures.py /out schema-evolution`, run as the DDL oracle is): `SCHEMA-EVOLUTION.json`,
the same case format as `DDL.json`. Column mapping, `RENAME` / `DROP COLUMN`, column positions, `CHANGE` / `REPLACE COLUMNS`,
type widening, `mergeSchema`, `overwriteSchema`, the `autoMerge` conf, `MERGE` and `INSERT WITH SCHEMA EVOLUTION`. A `DF:<mode>:<option>:<select>`
step is a DataFrame write of the select to the table's path.
