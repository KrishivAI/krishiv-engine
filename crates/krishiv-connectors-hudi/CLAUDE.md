# krishiv-connectors-hudi

**Layer:** L5 (may depend only on crates in L5 or lower; `cargo xtask layering`).  
**Real code since:** P4 (design `krishiv-internal/design/0.4-hudi-paimon.md`; ADR 0079).

## Purpose
Apache Hudi tables on our fork of `hudi-core` 0.7.0 (`KrishivAI/hudi-rs`, branch `krishiv/0.7.0`): the library reads the timeline,
the file groups and the log blocks; the engine reads the base files and merges the versions of a row. The library encodes and commits what we write.

Everything is behind the crate's feature `library`. crates.io has upstream's `hudi-core` and not our fork's API, so the crate is
empty there; `krishiv-session/hudi` turns the feature on for builds in this repository.

## Layout
- `src/options.rs` `HudiReadOptions`, `HudiQuery`: Hudi's option names. An unknown `hoodie.` option is refused.
- `src/store.rs` `IoStore`: the library's object store over `IoContext`, confined to the table's folder; read only unless made with `writable`.
- `src/table.rs` `HudiTable`: a table at one instant, its file slices, and the choice per table: `settled_scan` (base files only, the
  engine's `FileScan`), `merge_on_read` (two scans under `KeyedMerge`), or whole slices read by the library.
- `src/scan.rs` `SliceScan`: a slice's log records, oldest first, then its base rows, with the `Hidden` columns `KeyedMerge` needs.
- `src/archive.rs`: whether archived commits fall in an incremental read's window, which is then refused.
- `src/partitions.rs` `told`: the partition columns whose values the partition path gives.
- `src/write_options.rs` `HudiWriteOptions`: Spark's names and defaults (not the library's); an option that would change the table is refused.
- `src/target.rs` `WritableHudiTable` (a table that exists), `NewHudiTable` (one the write makes), `Place::open_or_create`.
- `src/sink.rs` `HudiWrite`: collects the rows, then one task commits them under the lock.
- `src/lock.rs` `TableLock`: `.hoodie/.krishiv_lock/<n>`, one writer at a time; other engines do not know it. `Lease::commit` decides a
  commit by taking the next number, with the commit's files stored beside it; who takes the lock next finishes a decided commit.
- `src/fence.rs` `Fence`: asked before every write and delete of the library: lease, cancel, and both completions as one commit.
- `src/row_level.rs`, `src/address.rs` DELETE, UPDATE and MERGE: a row's address is its record key and partition path.
- `src/error.rs`: the library's errors as ours.
- Tests: `crates/krishiv-session/tests/hudi_tables.rs` and `crates/krishiv-session/tests/hudi_writes.rs` over `tests/fixtures/hudi-1.2.1/`; `src/commit_tests.rs`
  writers that stall, fail or are cancelled in a commit.

## Rules
- A slice merges by record position or by record key, never both: one log block without usable positions means by key.
- The library is always told `hoodie.merge.use.record.positions=true`, Spark's default and not the library's.
- What there is no merge rule for (`LogRows::refusal`, a custom merger) goes through the library and passes `KeyedMerge` as rows with
  keys of their own. Never guess a rule.
- The library's merge cannot spill: its on-disk map is RocksDB, which ADR 0019 bans.
- A filter pushed below the merge reads told partition columns only. Any other could drop the newest version and bring an old one back.
- A NULL ordering value is 0 for `INT` alone (Spark fails for the other types, and so does `KeyedMerge`).
- Everything a commit depends on is checked after the lock is taken, on a table opened anew. A row-level statement fails with
  `KRISHIV_CONCURRENT_COMMIT` when the table has moved since it was planned.
- A MERGE that Spark with Hudi 1.2.1 answers with lost changes is refused, never copied and never "corrected" in silence: DELETE clauses
  (`CardinalityRule::TableCombines`), a changed key or partition (`sink.rs`). The recordings are in `WRITES.json`, cases `*_sql_merge*`.
- A record key can have several rows (`insert` saves make them) and the library changes rows by key. `one_row_per_key` in `sink.rs` counts the
  stored rows of each touched key under the lock and refuses what would lose one: some of a key's rows changed, or an insert-only MERGE into a
  table with an ordering column under a taken key. Recorded in the cases `*_one_of_two` and `*_sql_merge_taken_key`.
- The columns are compared under the lock (`same_columns`) with those the rows were made for: names with their case (`a` and `A` can be
  two columns), types as the engine has them (a short decimal has other bits in the files).
- A table with columns that differ only in case is read by exact names (`differ_in_case`), any other without case. UPDATE and MERGE
  refuse it (`HudiRowLevel::rewriter`): the session matches the columns they set without case.
- A write to a table with a decimal of fewer than 19 digits is refused (`refuse_short_decimals`): the library stores it as INT32 or INT64, and
  Spark with Hudi 1.2.1 then reads the table but cannot write to it. Longer ones were tried both ways. Needs a change in the fork.
- That a MERGE only inserts is said by the statement (`INSERT_ONLY_OPTION`), never concluded from its rows.
- A holder that lost the lock says that its write is done only when the commit's last file is there; it writes the missing ones itself
  (`lost_with`). One that cannot tell who has the lock (`Claim::Unknown`) leaves the commit's file and
  releases nothing. Another writer's name in a number proves nothing unless the number is the newest one (`Claim::Lost`).
- A table with a column named like one of the engine's address columns has no row addresses (`has_address`).
- The cancel is asked for the last time just before the number is taken. A lease passed by while the writer slept reads the number's file to
  learn whether its own commit is the decided one.
- Rows of a table without a record key are found by their stored key (`UpsertOptions::record_keys` of the fork).
- The commit runs as a task of its own (`WriteTasks`): a cancelled query must not stop it half way. The task itself stops for the cancel
  until its commit is decided.
- A commit is never decided by a clock: every file that completes an instant goes through `Lease::commit`. A new kind of completion file
  needs its role in `fence.rs`.
- The library takes all rows of a commit at once, so a write that does not fit the query's memory fails.
- No type of the library in the API other crates use.
- Changing the fork: commit on its branch, push, move `rev` in the root `Cargo.toml`.

## Refused by name
Table version 5 and older, metadata-only bootstrap, schema-on-read renames, base files that are not Parquet, dropped partition columns.
