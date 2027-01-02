# krishiv-connectors-iceberg

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).  
**Real code since:** P3-T022a (PR-06): iceberg-rust 0.11's file access over Krishiv's I/O, metadata loading, the
Spark type mapping and the bridged `inspect` tables. Scan planning since P3-T026 (PR-25a). Catalog clients are PR-17
(T022b); the `TableProvider` over append-only tables since PR-25a step 2; position deletes and deletion
vectors since PR-25b; equality deletes since PR-25c; deletes after pruning charged to the query, stats, `EXPLAIN` rows
and the manifest cache since PR-25d; commits T027.

## Purpose
Iceberg table connector. The only crate that depends on `iceberg` (iceberg-rust, Arrow 58).

**Before you change a file, read its full entry in `MAP.md`** (`grep -n '<file name>' crates/krishiv-connectors-iceberg/MAP.md`):
the entries hold rules and limits that the lines here leave out. Add or change an entry there, and its line here.

## Layout
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- `src/lib.rs` the public items
- `src/iceberg_v0/`: `storage.rs` iceberg's `Storage`/`StorageFactory` over `krishiv-io`'s `IoContext`, the process registry of registration names
- `types.rs` Iceberg → Spark types; types the released `iceberg` lacks are named by text only
- `defaults.rs` v3 column defaults: `initial-default` for files without the column, `write-default` for new rows
- `uuid.rs` a `uuid` or `fixed` column's stored bytes from Spark's string or binary, with Java's error texts
- `table.rs` `IcebergTable`
- `view.rs` `IcebergViewMetadata`
- `view_write.rs` `ViewDocument`, a view's next metadata document
- `rest_plan.rs`, `plan/server_plan.rs`, `plan/rest_filter.rs`, `plan/residual.rs`, `plan/single_value.rs`, `iceberg_v0/server_read.rs` a scan planned by its REST catalog, with the query's filter
- `rest_commit.rs` `RestCommitTable`, the production `CommitTable` over a `RestCommitTransport`
- `metastore_commit.rs` `MetastoreCommit`, the `CommitTable` of a metastore catalog's table
- `provider.rs` `IcebergTableProvider`: a pinned snapshot's data files as the file list of `krishiv-exec`'s `FileScan`
- `branch_write_tests.rs` tests of writes to a branch (`IcebergTableProvider::open_branch`, `WriteBranch`)
- `read_format.rs` the format a data or delete file is read with, from its manifest entry; goldens `file_format_tests.rs`
- `lazy.rs` `DeleteState`: the deletes of one built scan, loaded on its first batch
- `metadata_answer.rs` `count`, `min` and `max` from the manifest entries when they are exact
- `metadata_tables.rs` the metadata tables (`t.snapshots`, `t.files`, ...): `MetadataTableKind`, `IcebergTable::metadata_table`, the kinds read from `metadata.json`
- `metadata_files.rs` the metadata tables read from manifests: the `files` family, `entries`, `partitions`, `all_*`; `key_metadata` is always NULL
- `metadata_position_deletes.rs` the `position_deletes` metadata table
- `stats.rs` row count, null counts and min/max from bounds
- `statistics_file.rs` statistics on write: `sketch_columns`, `TaskSketches` per write task, `union_tasks` at finalize
- `plan/theta_value.rs` an Arrow column's values as Theta input
- `manifest_avro.rs` `parse_avro`, the one manifest parser
- `encrypted_file.rs` `read_encrypted`, the decrypted bytes of an AGS1 file (manifest list, manifest, deletion vector), and `EncryptedBlocks`, an Avro data or delete file read by range; encrypted tables are still refused until the table's keys are read
- `manifest_read.rs` the one read of a manifest's bytes: `read_manifest` refuses an encrypted one, `read_listed_manifest` (plans, metadata tables) decrypts one that an encrypted list names
- `table_keys.rs` the keys a write to an encrypted table uses: `FileKeys` (a new key per file), `TableKeys` (manifest list keys, wrapped in the commit that adds the snapshot), `check_writable`, `refuse_encrypted`; tests `table_keys_tests.rs`, `table_keys_refusal_tests.rs`, `table_keys_interop_tests.rs` (Spark reads what we write: `tests/scripts/iceberg_encryption_readback.sh`)
- `encrypted_write.rs` `EncryptedStream`, an AGS1 data file encrypted between encoder and upload
- `manifest_cache.rs` decoded manifests as `Arc<[LiveEntry]>` keyed by path, length and the inherited list fields
- `data_file.rs` a written file's manifest entry
- `append.rs` an append's metadata, as Java's `SnapshotProducer`/`MergeAppend`
- `write_outcome.rs` what a commit did, as the sinks' `write.outcome` metrics
- `rolling.rs` the new manifests' layout as Java's `writeDataManifests`
- `merge.rs` manifest merging as Java's `MergeAppend`
- `merge_schema.rs` `mergeSchema` on an append: the new columns' schema in the append's own commit
- `commit.rs` the append commit loop `commit_append` over the crate-private `CommitTable` and `CommitClock`
- push-ingest marks: the table property `krishiv.ingest.<stream>` (`append.rs`, `commit.rs`, `IcebergTable::ingest_mark`)
- `validate.rs` commit validation as Java's `MergingSnapshotProducer`
- `write_format.rs` `WriteFormat`: Parquet, Avro or ORC for data and position delete files, from the table's properties
- `stored.rs` a Parquet or ORC data file's columns: the table's without the `unknown` ones
- `geo_bounds.rs` the bounding box of each written file's geometry and geography columns, as manifest bounds
- `write.rs` `DataFileWriter`, one task's data files for an append
- `iceberg_v0/dynamic/` the dynamic streaming sink, many tables from one query: routing, evolution, records, commits, task writer
- `lineage.rs` v3 row lineage: `_row_id` and `_last_updated_sequence_number` as the spec's "Row Lineage" rules
- `filter.rs` an `OverwriteFiles`'s removals on every attempt's base, as Java's `ManifestFilterManager`
- `overwrite.rs` INSERT OVERWRITE as Spark's `SparkWrite`
- `row_level.rs` `IcebergRowLevel`, copy-on-write DELETE/UPDATE/MERGE as Spark's `SparkWrite` CoW
- `row_delta.rs` merge-on-read DELETE/UPDATE/MERGE as Spark's `SparkPositionDeltaWrite`
- `mor_sink.rs` the `Sink` of a merge-on-read statement
- `delete_write.rs` the delete files: `dv_puffin`, `dv_file`, `write_position_deletes`, `partition_struct`
- `sink.rs` `IcebergWriteSink`, an append as `krishiv-exec`'s `FileWriteSink`, in one process or several
- `write_message.rs` the versioned bytes in which one process of a write sends its files to the one that commits
- `deletes.rs` reads each position delete file once per scan and each DV by range, into one `RowSelection` per data file
- `eq_deletes.rs` reads each equality delete file once per scan into a key set in Arrow's row format
- `scan.rs` metadata → `TableSnapshot`, manifest list and manifests fetched through the `FileIO` and parsed with iceberg-rust's public parsers
- `tests.rs`, `scan_tests.rs`, `provider_tests.rs`, `table_tests.rs`, `baseline_tests.rs`, `delete_tests.rs`, `encrypted_plan_tests.rs`, `encrypted_scan_tests.rs`
- `conformance_tests.rs` apache/iceberg-verification's reference tables, vendored in `tests/fixtures/iceberg-verification/`: every snapshot's rows equal `expected/scan.json`; gap: a `time` column is refused as Spark does, the rest of that table is read with the column removed
- `plan/transform_conformance_tests.rs` its partition-transform cases; gaps: `time`, nanosecond timestamps, `unknown`
- `snapshot.rs` `VersionSpec`, resolution with Iceberg's error texts, `TableSnapshot`
- `version.rs` `ReadRequest` (selector in the name, `AS OF` clause, Iceberg read options) → `VersionSpec`; `choose_write_branch`
- `entry.rs` manifest-list and manifest entries, `inherit`, `DataFileEntry`/`DeleteFileEntry`, `FileScanTask`, `ScanPlan`, `ManifestFilter`
- `deletes.rs` `DeleteIndex`/`TaskDeletes`, Java's `DeleteFileIndex` rules
- `dv.rs` the `deletion-vector-v1` blob codec on `roaring`
- `bounds.rs` single-value serialisation decoded by stored width
- `metrics.rs` `WriterMetrics`, the `write.metadata.metrics.*` modes
- `transform.rs` partition transforms of literals
- `strict.rs` the overwrite row filter: `Pred`, `RowFilter::rows_must_match`/`rows_might_match` on the residual after the partition
- `prune.rs` `Pruner`, the might-match evaluator over summaries, partition tuples and metrics
- `tests.rs`, `prop_tests.rs`. Type goldens: `tests/fixtures/iceberg-1.12.0/types.json` at the repository root
- `iceberg_v0/stream_source.rs` the Iceberg streaming source, tests in `stream_source_tests.rs`
- `iceberg_v0/changelog.rs`: the files each snapshot of a range added, removed or changed the deletes; `changelog/range.rs`: the options and range of a `t.changes` read

## Write conformance and round trip (PR-53b)
`write_conformance_tests.rs`: two `#[ignore]`d tests run by `tests/scripts/iceberg_write_conformance.sh` (Docker; nightly job
`iceberg-write-conformance`): Krishiv's append sink writes `unpart`/`part`/`v3`/`v3part` into a Hadoop-catalog layout,
Spark 4.1.0 + Iceberg 1.12.0 (`gen_iceberg_write_readback.py`) reads and appends on top, Krishiv compares and reads Spark's
result. `roundtrip_tests.rs`: two `#[ignore]`d steps of `tests/scripts/iceberg_roundtrip.sh` (nightly `iceberg-roundtrip`):
Spark makes `mor2`/`mor3`/`evolved` (position deletes, a DV, a promoted and a renamed column, a spec added), Krishiv
reads them, appends, runs copy-on-write DELETE/UPDATE and, on `mor2`/`mor3`, merge-on-read DELETE (v2 also UPDATE), on `evolved` a copy-on-write MERGE (`cow_tests`' `Dml`, over `sink_tests`' `Catalog::with_metadata` on
Spark's metadata), Spark lists Krishiv's delete files and time travels to Krishiv's snapshots and runs merge-on-read DML on top, Krishiv reads the
result. Pending: a `MERGE` on Spark's `mor2`/`mor3` files. Concurrent writers: `race_k` (two Krishiv writers pinned at one base) and `race_s` (Krishiv pinned before Spark's `DELETE`, committing onto it; `Dml::open_at`), `race_ms`/`race_mn` (a merge-on-read `MERGE` against an append, a `DELETE` of its file and a compaction, `serializable`/`snapshot`), `race_tables`/`check_races`. See
`tests/scripts/iceberg_write_conformance.README.md`.

## Invariants
- Isolated `iceberg` crate (Arrow 58) crossing to Arrow 60 via the C Data Interface; only values iceberg-rust returns
  as Arrow (`inspect` tables) cross, through `krishiv-arrow-bridge`; data batches never do (`design/P3-lakehouse.md`
  §5.2). No `iceberg` or Arrow 58 type in a public signature.
- Every byte iceberg-rust reads or writes goes through `IoContext` (`StorageRegistration`), except the scratch
  `FileIO::new_with_memory` that `rolling.rs` encodes manifest prefixes into (memory only, never a store); `opendal` and
  `iceberg-storage-opendal` are banned in `deny.toml`. `StorageConfig` properties from a catalog are ignored: stores
  come from Krishiv's configuration (LH §5.6).
- A serialised `FileIO` carries only the registration name; an unknown name fails at `build`, never panics.
- iceberg-rust runs on the I/O runtime (`IoScheduler::runtime`), never on a compute worker.
- Pruning keeps every file that may hold a matching row under Spark's semantics: a float column that may hold NaN is
  never pruned by bounds, a string/binary upper bound at the column's truncation length (from the table's metrics
  modes) is a prefix, uuid bounds (written, never read for pruning) and a transform of a literal of another type than
  the source are unused, a bound that does not decode is dropped (never the file), unknown transforms and columns
  keep. Time-travel errors carry Iceberg's `IllegalArgumentException` texts (class `KRISHIV_TIME_TRAVEL_NOT_FOUND`,
  SQLSTATE 42K0E).
- Deletes are never skipped: a missing or unreadable delete file fails the query; deletes that cannot be assigned or
  a corrupt DV fail with Java's texts (class `KRISHIV_ICEBERG_INVALID_DELETES`, SQLSTATE KD001). An equality delete
  whose partition tuple, or its data file's, cannot be read is refused (`KRISHIV_UNSUPPORTED_FEATURE`), never
  offered to every file of the spec (review N4).
- A file no table names is deleted through `storage::delete_or_warn`, never `let _ = io.delete(..)`: a failure is logged.
- Commits (`commit.rs`) are **never retried blind**: a request whose outcome is unknown is probed, and only a resend of
  the same attempt (same snapshot id, base and manifest list) or a rebase after the branch moved off its base follows;
  every attempt of a write carries one snapshot id. A write that ends with any outcome unresolved is
  `KRISHIV_ICEBERG_COMMIT_STATE_UNKNOWN` (40003) and **deletes nothing**; a committed write never deletes a data file.
  A write that fails after any of its requests had an unknown answer also deletes nothing (its error says the files
  were kept): an attempt settled as "not applied" because the branch left its base lands if the branch is rolled
  back to that base (review-1 pass 2 P1; on v2+ the sequence number usually refuses it, on v1 nothing does); nor does
  a commit found as a replay under another id (`clean_committed`). A replay found on the base before any
  request (`drive`) is the exception: nothing of it can be in the table, so it deletes the files it wrote and answers
  with the found metadata.
  A 409 leaves the write unresolved until the own-key search has run on a successful load (a duplicated request lands
  and answers 409). A `commit_append` dropped or cancelled after its first request is an unknown outcome too: the
  caller (`sink.rs`'s finalize, whose guard is disarmed before the loop) must not delete the write's files. Only
  v2 → v3 is rebased; Java reuses manifests across any upgrade (a divergence toward refusal).
- A load that fails with `KRISHIV_UNSUPPORTED_FEATURE` or `KRISHIV_CATALOG_TABLE_UNSUPPORTED` (the catalog took over
  the table's scan planning, or restricts its reads) ends the commit loop: no probe, resend or rebase follows; state unknown (files kept) while a request is unresolved.
- A catalog's refusal with a class (`CommitOutcome::Refused`: a 4xx with `krishiv_error_class`, not a
  `CommitFailedException`; ADR 0075 A point 8) is final: one look for the write's key, no resend and no rebase;
  `KRISHIV_ICEBERG_COMMIT_REFUSED`, or state unknown naming the class (files kept) once any request had an unknown
  answer or when that look fails. `maintenance/refs.rs` looks the same way for a branch made on an empty table.
- An overwrite's removals (`filter.rs`) are re-applied to **every** attempt's base, never reused from an earlier one;
  a rewritten manifest carries only live entries (an older `DELETED` entry copied as `EXISTING` would bring a removed
  file back), and a base manifest is never deleted. A file to remove that is not live in the base is a conflict, never
  skipped. Rewritten manifests are cleaned up as merged ones are.
- An overwrite's row filter removes a file only when every row is proven to match (strict projection or strict
  metrics, `plan::strict`); every unknown keeps the file, which fails the commit for a data file ("some, but not
  all, rows match"), never removes rows the filter keeps. An overwrite filter that does not translate exactly, or
  holds a part the strict side cannot evaluate (`Pred::unsupported`: `LIKE '%a%'`, `x < NaN`, a struct under
  `IS NULL`), is refused; an unknown leaf or a column a rebase's schema lacks may match, never "no row matches".
  **Deliberate divergence from Java** (review 36b2b B2): a missing null count means "may hold nulls" and a missing
  NaN count of a `float`/`double` column "may hold NaN" for `<`, `<=`, `=` and `IN` (Java's `canContainNulls` /
  `canContainNaNs` say no, so Java may delete NaN rows of a file written without NaN counts; Krishiv keeps the file,
  which then fails with the partial-match error).
- A row-level rewrite of a v3 table writes `_row_id` and `_last_updated_sequence_number` for every row it moves; a
  rewrite that does not carry them is refused, never new row ids for untouched rows (design note §8 item 3).
- A compaction (`rewrite_data_files`, `Removals::compaction`) commits as operation `replace`, never `overwrite` (a
  concurrent serializable statement would read its files as added rows). Under `use-starting-sequence-number` (default)
  its files carry the starting snapshot's data sequence number, concurrent equality deletes are no conflict, and that
  number counts in `dropDeleteFilesOlderThan`'s minimum. **Deliberate divergence from Java**, which leaves it out and so
  loses an equality delete followed by an append, both committed during the rewrite: the deleted rows come back
  (golden `true_equality_delete_then_append`; test `an_equality_delete_stays_for_the_compacted_file_after_a_later_append`).
- Manifest merging (`merge.rs`) runs on a write's first attempt only; a merged manifest is derived from that
  attempt's base and never reused by a later attempt. Its merged manifests are cleaned up with the attempt's files
  (deleted when the committed list does not name them or the write fails with every outcome known, kept otherwise);
  a base manifest is never deleted, only left out of the list. Merged `EXISTING` entries carry explicit sequence
  numbers, the adding snapshot's id and (v3) `first_row_id`, so files keep their sequence numbers and row ids.
- `#![forbid(unsafe_code)]`. No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE
  (iceberg-rust's own failures map to `INTERNAL_ERROR` naming its message until PR-17's catalog classes).

## Known limits (PR-25d review)
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- Delete files re-read per built scan: each `build` loads its own `DeleteState`
- Planning memory: decoded manifest entries are not charged to a query reservation while a plan runs
- Manifest probe memory: a probe holds its cloned entries and the encoded bytes, and the search keeps the reaching probe's bytes (`rolling.rs`)
- Row lineage: a lineage scan reading a lineage column refuses `_metadata` columns
- Row-level DML: on a v3 table the session's planner carries the lineage columns `RowLevelCapabilities::row_lineage` names; a rewrite without them is refused
- Merge-on-read memory: `MorTask` charges the `iceberg-mor` consumer 8 bytes per deleted position, the absorbed positions, and each delete file before it is built; an estimate, as `delete_write.rs` builds each file whole in memory
- Row-level DML through merge-on-read: the statement reports a hit count of 0
- Format upgrade v2 → v3 during a write: a merge-on-read statement loads the table before its first attempt and refuses it; an append or copy-on-write commit still checks only on a rebase
- Merge-on-read drops: a `MorTask::finish` dropped midway deletes its delete files and finished data files in the background (`write.rs`)
- Expire cleanup memory: `maintenance/expire.rs` `cleanup` holds the paths every removed snapshot reached
- `remove_orphan_files`: `classify` is the pure decision (`maintenance/orphans.rs`, `paths.rs`)
- `rewrite_manifests`: the current snapshot's manifests of one spec, data and delete manifests apart (`maintenance/rewrite_manifests.rs`, `rewrite_manifests_tests.rs`, `merge.rs`)
- `add_files`: a folder's or a catalog table's files registered in place, never copied or deleted (`maintenance/add_files.rs`, `add_files/name_mapping.rs`, `add_files/metrics.rs`, `add_files_golden_tests.rs`)
- `snapshot`: a new table over a session catalog table's files, staged by `ProcedureTables::stage_table`, which no catalog implements yet (`maintenance/snapshot.rs`, `snapshot_tests.rs`, `snapshot_golden_tests.rs`)
- `migrate`: refused with Spark's non-session-catalog text (`maintenance/mod.rs`)
- `rewrite_position_delete_files`: v2 position deletes packed per partition, v3 ones made deletion vectors, one per data file (`maintenance/rewrite_deletes.rs`, `rewrite_deletes_plan.rs`, `rewrite_deletes_tests.rs`)
- `convert_equality_deletes`: v3 equality deletes made deletion vectors, a Krishiv extension; commits as `delete`, never `replace` (`maintenance/convert_deletes.rs`, `convert_deletes_tests.rs`, `convert_race_tests.rs`)
- `rewrite_data_files` order and `where`: `RowLevelTable::rewrite_order` resolves `strategy` and `sort_order` over the table's order into keys (`maintenance/sort_order.rs`, `maintenance/curve.rs`, `rewrite_files.rs`, `rewrite_scan.rs`)
- `add_files`: a folder's or a catalog table's files registered in place, never copied or deleted (`maintenance/add_files.rs`, `add_files/name_mapping.rs`, `add_files/metrics.rs`, `add_files_golden_tests.rs`)
- `snapshot`: a new table over a session catalog table's files, staged by `ProcedureTables::stage_table`, which no catalog implements yet (`maintenance/snapshot.rs`, `snapshot_tests.rs`, `snapshot_golden_tests.rs`)
- `migrate`: refused with Spark's non-session-catalog text (`maintenance/mod.rs`)
- Expire and concurrent refs: a snapshot removal asserts every ref as planned, `main` included (`maintenance/expire.rs`)
- `compute_table_stats`: argument checks, sketches over the session's scan, the `set-statistics` commit loop (`maintenance/table_stats.rs`, `table_stats_tests.rs`)
- Refs and snapshot procedures: `change_refs` runs branch and tag `CREATE`/`REPLACE`/`DROP`, `fast_forward`
- `ALTER TABLE`: the session sends `TableChange`s as JSON to the internal procedure `__alter_table`; a conflict resolves again, an unknown commit answer is never sent again (`maintenance/alter.rs`)
- `ALTER TABLE` partition fields, write order, identifier fields, `REPLACE COLUMNS`: one partition-field change per statement; on a metastore catalog a v1 identity partition field cannot be dropped, nor can one column have two time transforms (`maintenance/alter/{terms,partition,order}.rs`)
- `register_table`: the catalog registers the table; a confined session places every path the metadata reaches first (`maintenance/register.rs`)
- Cherry-pick: `cherrypick_snapshot` and `publish_changes`, checked again on every rebase (`maintenance/cherrypick.rs`)
- Expire and ingest streams: `main`'s history is kept down to the oldest `krishiv_cdc_*` tag, which never ages out (`maintenance/expire.rs`)
- Expire and gzip metadata: `maintenance/expire.rs` `checked_load` parses the `metadata.json` an answer names as plain JSON
- `statistics()` takes no filter: the row estimate sums every live file, not the files left after pruning
- A deletion vector is read at the length its manifest declares without the `krishiv.catalog.maxMetadataBytes` cap the metadata files get (`deletes.rs`)
- An encrypted deletion vector reads and decrypts its whole Puffin file, once per vector (`deletes.rs`)
- Writes to encrypted tables: Avro files and deletion vectors only, through a table opened with its key service; everything else is refused before it writes (`table_keys.rs`)

## ADRs (in `../krishiv-internal/adr/`)
0014, 0028 (iceberg `skip-tree`, `anyhow` wrapper), 0029 (the bridge crate)

## Test
`cargo nextest run -p krishiv-connectors-iceberg --no-tests=pass` (`--features cloud` adds the Azurite test: offline
without `KRISHIV_TEST_AZURE_OAUTH_ENDPOINT`, a failure when it is set without the tokens) · `cargo clippy -p krishiv-connectors-iceberg --all-targets -- -D warnings`
- `benches/theta_update.rs` criterion bench of the Theta value path (`plan::bench_estimate`, doc-hidden) per type, 1M values; `cargo bench -p krishiv-connectors-iceberg --bench theta_update`
