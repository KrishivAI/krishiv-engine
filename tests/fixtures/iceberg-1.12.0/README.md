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
