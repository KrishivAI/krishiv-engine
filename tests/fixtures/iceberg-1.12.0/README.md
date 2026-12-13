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

`w2a_goldens.json` (W2a, design `0.4-W2-iceberg-v3.md` §9 G7, G8, G11, G12): `rewrite_data_files` with
`partial-progress.*`, `max-concurrent-file-group-rewrites` and `remove-dangling-deletes`, `rewrite_position_delete_files`
on v2 and on a v3 table upgraded from v2, and a rewrite commit with and without `use-starting-sequence-number` against a
concurrent equality delete, position delete or deletion vector. Spark 4.1.4 + Iceberg 1.12.0 in a local Hadoop catalog
(no container); per statement the output row or the error, the snapshots it added (summary counts: sizes, ids and app
fields dropped) and the live files. Krishiv tests build the same tables and compare counts and texts, never bytes.
Regenerate with `tests/scripts/gen_iceberg_w2a_goldens.py` (command in its docstring).
