# Iceberg tables written by Spark 4.1.0 + Iceberg 1.12.0

Oracle for the read direction of the Iceberg conformance (P3-T028a). `wh/` is the warehouse of a Hadoop catalog that
was mounted at `/wh` in the container, so every path in the metadata is `file:/wh/db/<table>/...`; the test serves
this directory as the root of its file system. `wh/EXPECTED.json` holds the rows Spark read back, the current metadata
file and the snapshot ids per table. Regenerate with `tests/scripts/gen_iceberg_fixtures.py` (the command is in its
docstring), delete the `*.crc` files, and replace this directory's `wh/`.

Tables: `basic`, `partitioned`, `pos_deletes` (position delete files), `dvs` (format version 3 deletion vectors),
`evolved` (add, rename, promote, drop; every snapshot), `nested`. Equality deletes are not written (Spark cannot).

`types.json` (not a table): the Spark schema Iceberg's `SparkSchemaUtil.convert` gives for each Iceberg type, or the
refusal, from the same Spark 4.1.0 + Iceberg 1.12.0 pair. Regenerate with `tests/scripts/gen_iceberg_type_goldens.py`
(command in its docstring; it runs as your user, `--user "$(id -u)"`, so the output directory must be writable by you).

`ref-columns-spark-{3.5.9,4.0.0,4.1.0}.json` (not a table): which qualifiers name the columns of `t.branch_b`, `t.tag_x`
and `t VERSION AS OF 'b'`, with the rows or the error of each statement; the outcomes agree on the three versions.
Regenerate with `tests/scripts/gen_iceberg_ref_column_goldens.py`. The `SELECT`s are replayed by
`crates/krishiv-catalogs/src/declared/branch_write_tests.rs`. Known difference: Krishiv refuses `t.branch_b.id` in the
`WHERE` of a `DELETE` or `UPDATE`, which Spark accepts.

`overwrite-spark-{3.5.9,4.0.0,4.1.0}.json` (not a table): what `INSERT OVERWRITE` with and without `PARTITION`,
`REPLACE WHERE` and the overwrites of the `DataFrame` writers replace, over six partition layouts and both values of
`spark.sql.sources.partitionOverwriteMode` (468 cases). Each case has the rows left, the operation of the last snapshot,
the number of snapshots and the first line of the error, if any; a data file's path in an error is written `<file>`. The
three versions agree on everything but the text of some messages. Regenerate with
`tests/scripts/gen_iceberg_overwrite_goldens.py` (command in its docstring). Replayed by
`crates/krishiv-catalogs/src/declared/overwrite_tests.rs`.

`procedures/` (PR-36e, design `P3-T027-36e-maintenance.md` §7): `expire_snapshots`, `rewrite_manifests` and
`remove_orphan_files` as Spark 4.1.0 + Iceberg 1.12.0 run them. One `<scenario>.json` per scenario: the table state
before the first `CALL`, then per statement the result schema and rows or the error (Java class, message) and the
table state after it. Snapshot ids are written `S1`, `S2`, ... in commit order and the warehouse path as `/wh`.
`before/<scenario>/ns/<table>/` is the table as it stood before the first `CALL` (metadata paths
`file:/wh/ns/<table>/...`), so a Krishiv test runs the same statements over the same files. Git does not keep file
times: an orphan test sets every file of its copy to 4 days old and each `planted` entry to its `age_days`, as the
generator did. Regenerate with `tests/scripts/gen_iceberg_procedure_goldens.py` (command in its docstring), delete
the `*.crc` files, and replace `procedures/`.

`changelog/` (P4-T025): tables and what Spark's `create_changelog_view` gives for every snapshot and ancestor of it
(`changelog/wh/EXPECTED.json`: columns and rows, or the refusal for a range with delete files), checked by
`iceberg_v0/changelog/spark_tests.rs`. Regenerate with `tests/scripts/gen_iceberg_changelog_goldens.py` (command in its
docstring), delete the `*.crc` files, and replace `changelog/wh/`.

`register-table/` (P4, ice-procedures): `register_table`. `register-table-spark-<version>.json` holds, per scenario, the
call's result row or error and the refs and rows of the registered table after it, and under `arguments` the answers to
wrong or unusual arguments. A scenario's snapshot id is random and written `CURRENT`. `metadata/<scenario>.json` is the
metadata file the 4.1.0 run registered; the files it names are not kept. `iceberg_v0/register_golden_tests.rs` replays
the 4.1.0 file. The other two are for comparison: their scenarios are the same, only argument errors and the ids under
`arguments` differ. Regenerate with `tests/scripts/gen_iceberg_register_table_goldens.py` (command in its docstring) and
replace `register-table/`.

`changelog-view-spark-<version>.json` (ADR 0017, for each of Spark 3.5.9, 4.0.0 and 4.1.0): 112 calls of
`create_changelog_view` and `ancestors_of`, and reads of `<table>.changes`, with their schema, rows or error. Snapshot
ids and times are stored as `{s0}`/`{t0}` (the table's first snapshot) and `_commit_snapshot_id` as the snapshot's
index. Regenerate with `tests/scripts/gen_iceberg_changelog_view_goldens.py` (command in its docstring).

`variant/` (VS4): format v3 tables with VARIANT columns, shredded and not (`variant/wh/EXPECTED.json`: Spark's
`to_json` of every row), read by `iceberg_v0/oracle_tests.rs`. Iceberg 1.12 shreds a Spark write only under
`write.parquet.shred-variants` and the session conf, infers the shape from a file's first 100 rows, shreds top-level
columns only, and its vectorized reader refuses the shredded files it writes. Regenerate with
`tests/scripts/gen_iceberg_variant_goldens.py` (command in its docstring), delete the `*.crc` files, and replace
`variant/wh/`.

`file-formats/` (I8): tables whose data and position delete files are Avro and ORC, and two that mix them with Parquet
(`file-formats/wh/EXPECTED.json`: every row as Spark's own `CAST(c AS STRING)`, the files' formats, and the steps Spark
refuses). Two of Spark's own limits show in it: ORC writes `1969-12-31 23:59:59.999999` and reads it back one second
later, and ORC cannot read a column with an `initial-default`. Regenerate with
`tests/scripts/gen_iceberg_file_format_goldens.py` (command in its docstring), delete the `*.crc` files, and replace
`file-formats/wh/`.

`alter-spark-<version>.json` (ALTER TABLE): 137 cases of `ALTER TABLE` and `COMMENT ON TABLE` as Spark 3.5.9, 4.0.0 and
4.1.0 with Iceberg 1.12.0 run them. Per statement: the result or the error (Java class, message, condition, SQLSTATE),
whether it committed, and the table's metadata after it (schemas, partition specs, sort orders, properties). Table state
and commits are the same in the three versions, except `alter.several` (several columns in one `ALTER COLUMN`), which
3.5.9 refuses to parse; 3.5.9 also names some analyzer errors differently. Regenerate with
`tests/scripts/gen_iceberg_alter_goldens.py` (command in its docstring).

`cherrypick/` (P4, ice-procedures): `cherrypick_snapshot` and `publish_changes`. `cherrypick-spark-<version>.json` holds,
per scenario, the refs, snapshots and rows before the first `CALL`, then for each statement its result or error and the
state after it; snapshot ids are written `S1`, `S2`, … `before/<scenario>/` is the table before the first `CALL`, from
the 4.1.0 run. `iceberg_v0/cherrypick_golden_tests.rs` replays the 4.1.0 file. The other two are for comparison: 4.0.0
gives the same results, 3.5.9 other errors for missing, NULL, uncastable and extra arguments. Regenerate with
`tests/scripts/gen_iceberg_cherrypick_goldens.py` (command in its docstring), delete the `*.crc` files, and replace
`cherrypick/`.

`add-files/`: what `CALL cat.system.add_files` answers and does to the table, on Spark 3.5.9, 4.0.0 and 4.1.0 with
Iceberg 1.12.0 (`add-files-spark-<version>.json`): per scenario the table's DDL, each call with its rows or error, and
the table afterwards (snapshot operations and summaries, `schema.*` properties, the `files` table, the data). `$s` in a
call is the source folder; `source/` is the one the 4.1.0 run made. Spark versions write Parquet files of different
sizes, so only the 4.1.0 file sizes match `source/`. `metrics_error` and `data_error` are Iceberg's own failures on a
file whose column has another type than the table's. Regenerate with `tests/scripts/gen_iceberg_add_files_goldens.py`
(command in its docstring) and replace `add-files/source/`.

`snapshot-migrate/`: what `CALL spark_catalog.system.snapshot` and `migrate` answer and do, on Spark 3.5.9, 4.0.0 and
4.1.0 with Iceberg 1.12.0 (`snapshot-migrate-spark-<version>.json`): per scenario its namespace, setup, each call with
its rows or error, the tables left in the namespace, and each table afterwards (provider, type, location, properties,
schema, specs, snapshot summaries, files, data). `$n` is the scenario's namespace, `$s` the `add-files/source/` folder,
`$w` the warehouse. The session catalog is Iceberg's `SparkSessionCatalog` over a Hive metastore, `cat` a Hadoop
catalog. Spark 3.5.9 refuses a call that mixes named and positional arguments. Files that Spark itself writes
(`*_then_write`) have a new name in every run. Regenerate with `tests/scripts/gen_iceberg_snapshot_migrate_goldens.py`.

`rest-ddl.json`: CREATE/DROP TABLE, namespace DDL and TRUNCATE against an Iceberg REST catalog, Spark 4.1.0 (the 4.1 runtime does not load on 4.2.0). Recorded by `tests/scripts/iceberg_rest_ddl_goldens.sh`; `<out>` replaces the run folder.

`w2a_goldens.json` (W2a, design `0.4-W2-iceberg-v3.md` §9 G7, G8, G11, G12): `rewrite_data_files` with
`partial-progress.*`, `max-concurrent-file-group-rewrites` and `remove-dangling-deletes`, `rewrite_position_delete_files`
on v2 and on a v3 table upgraded from v2, and a rewrite commit with and without `use-starting-sequence-number` against a
concurrent equality delete, position delete or deletion vector. Spark 4.1.4 + Iceberg 1.12.0 in a local Hadoop catalog
(no container); per statement the output row or the error, the snapshots it added (summary counts: sizes, ids and app
fields dropped) and the live files. Krishiv tests build the same tables and compare counts and texts, never bytes.
Regenerate with `tests/scripts/gen_iceberg_w2a_goldens.py` (command in its docstring).

`rewrite_curve.json` (W2d, design `0.4-W2-iceberg-v3.md` §9 G6, G13): `rewrite_data_files` with `zorder(..)` and
`hilbert(..)` in `sort_order`: result rows, error texts, and the row order and sort order id of each file written.
Generator: `tests/scripts/gen_iceberg_rewrite_curve_goldens.py`; replayed by krishiv-catalogs'
`declared/rewrite_curve_tests.rs`. In `zorder.options.max-size.{8,9,10}` rows 1, 4, 6, 7 and 8 have equal
truncated keys: their order among themselves is not fixed in Spark, and the test ignores it.

`rest-ddl.json`: CREATE/DROP TABLE, namespace DDL and TRUNCATE against an Iceberg REST catalog, Spark 4.1.0 (the 4.1 runtime does not load on 4.2.0). Recorded by `tests/scripts/iceberg_rest_ddl_goldens.sh`; `<out>` replaces the run folder.

`rest-replace.json`: `REPLACE TABLE`, `CREATE OR REPLACE TABLE` and both `AS SELECT` against an Iceberg REST catalog, Spark 4.1.0: per statement the schema, rows or error, and every request it posted with its body (uuids and the run folder are replaced). Snapshot ids and `created-at` differ from run to run. Recorded by `tests/scripts/iceberg_rest_ddl_goldens.sh <out> gen_iceberg_rest_replace_goldens.py`.

`cherrypick/` (P4, ice-procedures): `cherrypick_snapshot` and `publish_changes`. `cherrypick-spark-<version>.json` holds,
per scenario, the refs, snapshots and rows before the first `CALL`, then for each statement its result or error and the
state after it; snapshot ids are written `S1`, `S2`, … `before/<scenario>/` is the table before the first `CALL`, from
the 4.1.0 run. `iceberg_v0/cherrypick_golden_tests.rs` replays the 4.1.0 file. The other two are for comparison: 4.0.0
gives the same results, 3.5.9 other errors for missing, NULL, uncastable and extra arguments. Regenerate with
`tests/scripts/gen_iceberg_cherrypick_goldens.py` (command in its docstring), delete the `*.crc` files, and replace
`cherrypick/`.

`add-files/`: what `CALL cat.system.add_files` answers and does to the table, on Spark 3.5.9, 4.0.0 and 4.1.0 with
Iceberg 1.12.0 (`add-files-spark-<version>.json`): per scenario the table's DDL, each call with its rows or error, and
the table afterwards (snapshot operations and summaries, `schema.*` properties, the `files` table, the data). `$s` in a
call is the source folder; `source/` is the one the 4.1.0 run made. Spark versions write Parquet files of different
sizes, so only the 4.1.0 file sizes match `source/`. `metrics_error` and `data_error` are Iceberg's own failures on a
file whose column has another type than the table's. Regenerate with `tests/scripts/gen_iceberg_add_files_goldens.py`
(command in its docstring) and replace `add-files/source/`.

`snapshot-migrate/`: what `CALL spark_catalog.system.snapshot` and `migrate` answer and do, on Spark 3.5.9, 4.0.0 and
4.1.0 with Iceberg 1.12.0 (`snapshot-migrate-spark-<version>.json`): per scenario its namespace, setup, each call with
its rows or error, the tables left in the namespace, and each table afterwards (provider, type, location, properties,
schema, specs, snapshot summaries, files, data). `$n` is the scenario's namespace, `$s` the `add-files/source/` folder,
`$w` the warehouse. The session catalog is Iceberg's `SparkSessionCatalog` over a Hive metastore, `cat` a Hadoop
catalog. Spark 3.5.9 refuses a call that mixes named and positional arguments. Files that Spark itself writes
(`*_then_write`) have a new name in every run. Regenerate with `tests/scripts/gen_iceberg_snapshot_migrate_goldens.py`.

`view-spark-<version>.json` (P4 ice-views): what Spark 3.5.9, 4.0.0 and 4.1.0 answer for the statements that create,
read, show, change, rename and drop Iceberg views, and the view metadata after each change (JDBC catalog on SQLite,
schema version 1). Regenerate with `tests/scripts/gen_iceberg_view_goldens.py` (command in its docstring).

`defaults/` (P4-W2 V3-T): format v3 tables whose columns have default values, set through Iceberg's `UpdateSchema`
(Spark 4.1 SQL cannot add one to an Iceberg table). `defaults/wh/EXPECTED.json` has, per table, the Spark schema with
its `EXISTS_DEFAULT` and `CURRENT_DEFAULT` metadata and the rows of a few queries over the view `t`. Regenerate with
`tests/scripts/gen_iceberg_default_goldens.py` (command in its docstring), delete the `*.crc` files, and replace
`defaults/wh/`.

`type_writes.json` (P4-W2 V3-T): what Spark writes into `uuid`, `fixed`, `binary` and `variant` columns of format v3
tables. Per case: the columns, partition and source query; then either the table's rows, and each data file's
directory, Parquet schema, counts and bounds, or the error of a refused value (Java classes and messages, the cause
last). Checked by `iceberg_v0/type_write_tests.rs`. Regenerate with `tests/scripts/gen_iceberg_type_write_goldens.py`
(command in its docstring).

`geo/` (I8): format v3 tables with `geometry`, `geography` and `unknown` columns (`geo/wh/EXPECTED.json`: every
statement with its result or refusal, the rows with each geo value as WKB hex and SRID, the types in the metadata, and
the bounds and counts of the files). Spark writes geo columns to Parquet only (Avro and ORC inserts fail), and writes
no bounds for them. An `unknown` column is missing from Parquet and ORC files and has the type `null` in Avro
files; `ALTER COLUMN u TYPE INT` on it is refused. Regenerate with `tests/scripts/gen_iceberg_geo_goldens.py` (command
in its docstring), delete the `*.crc` files, and replace `geo/wh/`.
