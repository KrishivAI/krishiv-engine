# krishiv-connectors-delta

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).  
**Real code arrives:** P3.

## Purpose
Delta Lake connector on `delta_kernel` (no default features) with our own Engine implementation.

**Before you change a file, read its full entry in `MAP.md`** (`grep -n '<file name>' crates/krishiv-connectors-delta/MAP.md`):
the entries hold rules and limits that the lines here leave out. Add or change an entry there, and its line here.

## Layout
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- `src/error.rs` kernel errors as Krishiv errors
- `src/engine/schema.rs` kernel `StructType`/`DataType`/`Scalar` to Arrow 60 and back
- `src/engine/data.rs` `KrishivEngineData`: the kernel's `EngineData`/`GetData` over a `RecordBatch`
- `src/engine/mod.rs` `DeltaEngine`, the kernel's `Engine` and `delta_blocking`, the only entry to kernel calls
- `src/engine/storage.rs` `KrishivStorageHandler`
- `src/engine/columnar.rs` `KrishivParquetHandler` over krishiv-io's `ScanStream`/`ParquetFormat`
- `src/engine/eval/` `KrishivEvaluationHandler`, the kernel's evaluator over Arrow compute
- `src/features.rs` Krishiv's reader allow-list on a `ReadProtocol`
- `src/properties.rs` the `delta.` table properties a create takes (delta-spark's known keys), and the ones Krishiv stores itself
- `src/table/mod.rs` `DeltaTable`, the `TableProvider` of one table at one version
- `src/cdf/` the change data feed, read only: `bounds.rs` `ChangeRange` of two `ChangeBound`s and the session zone
- `src/cdf/subscribe.rs` `Subscription`: the feed commit by commit from a resumable position (S19)
- `src/commit/` `commit`: the commit loop over `StagedCommit`; `prepared.rs` `PreparedCommit`, one task's part of a commit
- Push-ingest marks: `StagedCommit::ingest_mark`, a `txn` action (`src/commit/run.rs`)
- `src/commit/own/` commits without a kernel transaction: writer 3-6 tables, and all with `krishiv.experimental.delta.ownCommit`
- Krishiv-owned log actions: `StagedCommit::actions` (`src/commit/actions.rs`, `src/commit/protocol.rs`, `src/commit/column_mapping.rs`)
- `src/write/` the write path: `sink.rs` `DeltaWriteSink` and `NewDeltaTable`; `committer.rs` `DeltaCommitter`, the driver's side of prepare/commit/abort; `checkpoint.rs` `.crc` and checkpoints after a commit; `exact.rs` the exact check of an overwrite's filter on partition values; `outcome.rs` what the commit did, as the sinks' `write.outcome` metrics
- `src/write/evolve.rs` `Evolution`: the columns and nested fields a write adds, as `SchemaOp`s of its commit
- `src/write/dml.rs` `DeltaRowLevel`, the `RowLevelTable` of `DeltaTable::row_level(Delete | Update | Merge)`
- `src/write/merge.rs` what `DeltaRowLevel` commits for a `MERGE`
- `src/write/dv.rs` merge-on-read: `DeltaRowLevel::merge_on_read`
- `src/vacuum/`: `valid.rs` `valid_set`, the paths a `VACUUM` keeps, replayed from the snapshot's `LogSegment::read_actions`; `inventory.rs` `Inventory`, `USING INVENTORY`: the caller's rows in place of the listing; `floor.rs` `HistoryFloor`, the history a run keeps for incremental views
- `src/optimize/` `OPTIMIZE [FULL]` (also of liquid clustered tables) and `REORG .. APPLY (PURGE)`: `plan.rs` the bins (no IO), `files.rs` the files considered, `run.rs` `Optimize` (hands each bin out as a scan and a sink, then commits; the session runs the copies), `metrics.rs` the result row and `operationMetrics`, `curve.rs` the Z-order and Hilbert keys, `columns.rs`, `ranges.rs` and `zorder.rs` `ZORDER BY`: its columns, the bounds from a sample, the rows split by file
- `src/clustering.rs` liquid clustering: the table feature, the `delta.clustering` domain, the checks of a `CLUSTER BY` list
- Replace: `src/commit/replace.rs` and `src/write/replace.rs`
- `src/mv.rs` `DeltaMvTable`, krishiv-exec's `MvTable` on a Delta table
- `src/mv/source.rs` `DeltaMvTable::source_changes`: what a view must do about a source table's new commits
- `src/mv/locate.rs` the files a view's merge can skip by their statistics, and the order it writes its rows in
- `src/mv/compact.rs` `next_compaction`: the one bounded merge of a view's small files that is due after a refresh
- `src/mv/changes.rs` `DeltaChanges`, krishiv-exec's `ChangeSource`: added files, and the change data feed for commits that remove rows, or the files they rewrote (`src/mv/rewrite.rs`) without one (`DeltaTable::change_source`)
- Metadata-only DDL: `src/alter/` (`cluster.rs`: `CLUSTER BY`) and `src/commit/metadata.rs`; column mapping in `src/alter/mapping.rs` (`RENAME COLUMN`, `DROP COLUMN`, mode `name`, `ADD COLUMNS` on a mapped table; oracle `SCHEMA-EVOLUTION.json`)
- Round trip: `src/table/roundtrip_tests.rs`, two `#[ignore]`d steps of `tests/scripts/delta_roundtrip.sh`
- Tests: `src/table/tests.rs`, `src/table/cache_tests.rs`, `src/table/oracle_tests.rs`, `src/engine/eval/tests.rs`
- Fuzz target `fuzz/fuzz_targets/delta_commit_json.rs`

## Built (P3-T021 PR-08a/08b, 37a-37e)
Reads with the reader allow-list; writes (append, truncate, `replaceWhere` on partition columns, dynamic overwrite,
CTAS/new tables) with the writer allow-list, the commit loop and conflict checker, checkpoints; copy-on-write
`DELETE`/`UPDATE`/`MERGE` (37b-37c); merge-on-read with deletion vectors and DV-only `DELETE` on change-data-feed tables
(37d); Delta's write options (37e: `userMetadata` and `mergeSchema` reach the commit through `UserOptions` in
`write/sink.rs`; `DELETE`/`UPDATE`/`MERGE` commits take it from the request's `USER_METADATA_OPTION`, `NewDeltaTable::create_empty` as an argument: the session fills both from `spark.databricks.delta.commitInfo.userMetadata`, `DML-USER-METADATA.json`; the session checks the values as delta-spark does and refuses the ones Krishiv does not implement,
krishiv-session `table_commands/delta_options.rs`); the change-data-feed refusals of design 6.2, one case each
(krishiv-session `tests/delta_dml.rs` `delta_cdf_dml_refused`, `tests/delta_merge.rs` `delta_cdf_merge_refused`); the
oracle-wide no-`INTERNAL_ERROR`, coordinated-commits and kernel-gap tests (krishiv-session `tests/delta_gaps.rs`).
`src/write/tests/options.rs` tests the commit fields.

## Not here yet
- Time travel and `@` (wait for PB-07 `TableVersionSpec`; `DeltaTable::open_with` already takes a pinned version).
- CDF (P4-T026, in progress): the snapshot-diff fallback (`cdf/diff.rs`) and the T025/T026 property test are not written yet;
  `spark.databricks.delta.changeDataFeed.timestampOutOfRange.enabled` is not read (off, delta-spark's default); a
  start/end schema mismatch is the kernel's generic error. Instants in error text are shown in the session zone
  (delta-spark prints `java.sql.Timestamp` in the JVM's default zone).
- The 4.3 `WITH (...)` options on `DELETE`/`UPDATE`/`MERGE` (Spark 4.2.0 does not parse them, `OPTIONS.json`):
  krishiv-sql parses them and the session refuses them, `UNSUPPORTED_FEATURE.TABLE_OPERATION`; `INSERT .. WITH (..)` and DataFrame options are taken. `INSERT INTO delta.`path`` is not
  taken (a catalog table is). Delta's read options on a write (`maxFilesPerTrigger` and the like, which delta-spark
  also checks on a write) are not checked.
- Refused by name (kernel or Krishiv gaps): `overwriteSchema` in `saveAsTable`, with `replaceWhere` or a dynamic overwrite, or on a table with column mapping, change data feed or CHECK constraints (a plain `save` takes it: `NewDeltaTable::overwriting_schema`); a replace of (or into) a table with in-commit timestamps; a replace is not retried after a lost race; write-time type
  widening (a merge that changes the
  table's types: `DeltaTable::type_widening_enabled` tells a widening table, the type rule is krishiv-session
  `delta_options::merge_schema_check`);
  on legacy writer 3-6 tables `REPLACE TABLE` and column changes; row tracking, `variantType` and the other refused
  writer features; change files (`UPDATE`, `MERGE` with removes, copy-on-write `DELETE`, `INSERT OVERWRITE`,
  `replaceWhere`, dynamic overwrite on change-data-feed tables); idempotent writes (`txnAppId`/`txnVersion`),
  `dataChange = false`, `replaceOn`/`replaceUsing`; a `replaceWhere` on data columns; timestamp strings against a
  `TIMESTAMP` partition column (the session zone); coordinated commits and catalog-managed tables.
- Deletion vectors are not run-optimized (larger `sizeInBytes` than delta-spark's; needs `roaring` as a direct
  dependency through the ADR 0028 checklist).
- Delta row-tracking columns: `features::row_tracking_refused` is wired once `MetadataCols` can name them.
- The pushed predicate prunes files only (not row groups: no `ScanRequest::predicate`).
- A catalog table whose log schema changed since it was registered is refused by the session (delta-spark reads
  the snapshot's schema on every query).
- `NOT NULL` columns (the analyzer makes file columns nullable) have no oracle table.
- Writes: `variantType` stays off the writer allow-list (no Variant round trip yet); a `replaceWhere` on data
  columns (delta-spark rewrites the matching files' other rows); a
  `krishiv.delta.*` key for the target file size; a `krishiv.delta.checkpointTimeout`
  key (the checkpoint's budget is a constant 600 s, one per table root at a time); `numDeletedRows` of a
  `replaceWhere`; a file's raw stats rows (up to 64, uncut string bounds per column) are outside the
  driver's reservation; NOT NULL fields inside arrays and maps are checked only by Arrow's own validation. A cancelled write's files (during its batches or `finalize`, up to the commit attempt) are
  deleted in the background; from the commit attempt on they stay (the outcome may be a landed commit).
- DML: deletion vectors are not run-optimized (larger `sizeInBytes` than delta-spark's for
  runs of rows; the kernel's writer); a whole-file `DELETE` is recognised only for conditions
  `filter::partition_predicate` translates; the read set's partition conjuncts likewise (others widen it to the whole
  table).
- A commit that is not a blind append (DELETE, UPDATE, MERGE, overwrite) has no `isBlindAppend` in its commitInfo, where delta-spark writes `false`: delta_kernel 0.30.1 replaces the connector's value and writes the field only when true, so `DESCRIBE HISTORY` in Spark shows NULL (found by PR-53b's round trip, which pins it). Krishiv's own commit path (`src/commit/own/`) writes `false`.
- A landed check after the query is cancelled cannot run on the log pool: a commit already sent then ends as
  `KRISHIV_DELTA_COMMIT_STATE_UNKNOWN`.

## Invariants
- `delta_kernel` with `default-features = false`; never `deltalake`.
- On a `delta_kernel` upgrade, compare `features.rs` `CREATE_FEATURES` and `check_create` with the kernel's
  `ALLOWED_DELTA_FEATURES` and its create's auto-enable steps (`transaction/builder/create_table.rs`): they are a
  hand copy, and a feature the new kernel admits would otherwise pass the create unseen.
- Kernel calls run only through `DeltaEngine::delta_blocking` (the log pool), never on a runtime worker (the writer's per-batch work is Krishiv's own evaluator and encoder, and the pure `BoundWriteContext` accessors; binding a partition goes through the pool); lazy kernel iterators are drained inside that call; puts are never raced against cancellation once started (`block_on_to_completion`); every handler call checks the query's cancellation first and confines its URLs to the table root.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0014, 0028, 0037

## Test
`cargo nextest run -p krishiv-connectors-delta --no-tests=pass` · `cargo clippy -p krishiv-connectors-delta --all-targets -- -D warnings`
