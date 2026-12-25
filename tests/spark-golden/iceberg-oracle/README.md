# Iceberg oracle goldens (0.4 W3, IF-9)

Recorded from real Spark 4.1.0 + `iceberg-spark-runtime-4.1_2.13:1.12.0` (hadoop catalog, `file:` warehouse) by
`tests/scripts/iceberg_oracle_goldens.sh <out-dir>`; the runner pins the layout
(`--master local[4]`, `spark.default.parallelism`, `spark.sql.leafNodeDefaultParallelism` and `spark.sql.shuffle.partitions` = 1,
so one task per write and the same file counts on any host). Not yet re-recorded under Spark 4.2
(needs the 4.2 Iceberg runtime artifact). Run-specific values are masked (`<varies>`, `<uuid>`, `<id>`, `<ts>`,
`<warehouse>`, `<user>` for DESCRIBE's `Owner` row, `<part>-<task>-<uuid>` for data-file names). A Java error PySpark does not convert, and a converted error with no Spark class, is recorded by its
Java class, condition, SQLSTATE and first message line, never as the Py4J wrapper text. Compare `class` and `sqlstate`; treat `message` as a prefix (only its first line is kept,
and a converted Spark error has no SQLSTATE suffix while a Java `getMessage()` does). Binary bounds (`lower_bounds`,
`upper_bounds`) are `0x` + lower-case hex (a path bound is `<varies>`).

- `summaries.json`: snapshot operation and summary per statement (CTAS, INSERT, INSERT OVERWRITE, DELETE, UPDATE,
  MERGE) for v2/v3 x copy-on-write/merge-on-read x partitioned/unpartitioned, plus `v4_create` (Iceberg accepts v4;
  Krishiv must refuse it).
- `metadata-tables.json`: schema, DESCRIBE and rows of every metadata table on one fixture.

`summaries.json` is read by `crates/krishiv-connectors-iceberg/src/iceberg_v0/summary_golden_tests.rs` (CTAS, INSERT, the empty INSERT, DELETE and UPDATE; MERGE and dynamic INSERT OVERWRITE are not driven yet). The other files have no consumer yet.

- `w1a-insert.json` (W1 golden (a), `GEN=gen_iceberg_w1a_goldens.py tests/scripts/iceberg_oracle_goldens.sh <out>`): INSERT / INSERT OVERWRITE
  static and dynamic, column lists and arity errors, `USE cat.ns`, one- and two-part names, `SET CATALOG`, missing catalog/namespace/table
  errors (class, SQLSTATE, message), per statement. Spark 4.1.0 + Iceberg 1.12.0.
- `w1b-rowlevel.json` (golden (b), `GEN=gen_iceberg_w1b_goldens.py`): DELETE / UPDATE / MERGE in both write modes with the
  snapshots each statement added, plus `race_*_delete_vs_disjoint_append` under serializable and snapshot isolation. The
  overlap is a recorded fact (`append_committed_during_delete`): a marker file and a release file order the DELETE's scan
  and the INSERT's commit, and the generator fails if they did not overlap.
- `w1c-dfwriter.json` (golden (c), `GEN=gen_iceberg_w1c_goldens.py`): `writeTo`, `saveAsTable` (every SaveMode), `insertInto`
  and `format("iceberg").save`; `snapshots` is the list of snapshots a write added (empty when it committed nothing).
- `w1d-ddl.json` (golden (d), `GEN=gen_iceberg_w1d_goldens.py`): table and namespace DDL (CREATE, CTAS, RTAS, CREATE OR REPLACE, DROP [PURGE],
  RENAME, namespace create/alter/drop) on two catalogs, `o:` (Hadoop: refuses RENAME, namespace properties and custom locations) and `m:`
  (Iceberg's `InMemoryCatalog`; stands in for a JDBC/REST catalog). A RENAME target resolves relative to the source's catalog (`db.x`, not `m.db.x`).
  `drop_files_survive` (do DROP's data files survive) is recorded for `o` only: InMemoryCatalog keeps files in memory, so `m` has no
  on-disk answer; REST purge semantics need a REST probe. Result lists are sorted, except DESCRIBE, SHOW CREATE TABLE and SHOW
  TBLPROPERTIES, which keep Spark's row order: compare those in order. The one tracked RENAME step records `snapshots: []` (a RENAME commits none) and the target's rows.
  Not recorded: REST `stage-create` and `Idempotency-Key` (fixture request logs, not Spark goldens).
- `w1e-commit-errors.json` (golden (e), `GEN=gen_iceberg_w1e_goldens.py`): the errors of a lost commit race, each overlap established by a blocking UDF (serializable vs snapshot DELETE and UPDATE against a same-partition INSERT / same-row UPDATE, DELETE vs `rewrite_data_files`, DELETE vs `expire_snapshots`), plus `commit_retries_exhausted` (`commit.retry.num-retries=0`, four appenders: the `CommitFailedException` surface; only its shape is recorded, which appender loses is timing). Errors carry no Spark class: the loser is an Iceberg `ValidationException` or `CommitFailedException`; file lists are collapsed to `<files>`.
- `w1f-zero-row.json` (golden (f), `GEN=gen_iceberg_w1f_goldens.py`): what a 0-row write commits, per operation, partitioned and not. Spark commits an empty `append` for INSERT/CTAS (total-records unchanged), a `delete` for INSERT OVERWRITE (static mode clears the table) and for CREATE OR REPLACE / REPLACE ... AS (CTAS commits an empty `append`), and `delete`/`overwrite` snapshots for DELETE/UPDATE/MERGE that match nothing; `DELETE ... WHERE false` and a 0-row write to a branch behave as recorded. The `skipEmptyCommits` ON/AUTO behaviour (NEW-EC) is Krishiv-authored, not in this golden.
- `merge.json` (0.4 SH6, `GEN=gen_iceberg_merge_goldens.py`): when a copy-on-write MERGE raises `MERGE_CARDINALITY_VIOLATION` (any MATCHED
  clause, also one that never fires; not one unconditional DELETE alone, not a MERGE without a MATCHED clause), and the snapshots and rows each case
  leaves. With only NOT MATCHED BY SOURCE clauses Spark writes a target row once per source row it matches (`by_source_only`: id 2 twice). `races`: an
  INSERT of the same key commits while the MERGE scans; the insert-only MERGE appends, the upsert is refused (serializable).
  `clauses` (`copy-on-write`, `merge-on-read`): one MERGE per clause shape after a `DELETE` of id 2, with each snapshot's operation and summary;
  insert-only is an `append`, a merge-on-read delete-only MERGE a `delete`, a MERGE that changes nothing an empty `overwrite`. `merge_on_read`: the
  same `cardinality` cases and the races again in merge-on-read mode, `_mor` under `serializable` (the upsert is refused) and `_mor_snapshot` under
  `snapshot` (it lands, so the key is there twice). Merge-on-read writes a row once per target row, so `by_source_only` and
  `by_source_and_insert` leave other rows than copy-on-write. `file_races`: a merge-on-read upsert against a `DELETE` of
  another row of its file and against `rewrite_data_files`; Spark refuses it under both isolation levels. Recorded on Spark 4.1.0 with Iceberg 1.12.0.
