# Hudi tables and Spark's answers

Read by `crates/krishiv-session/tests/hudi_tables.rs` and `hudi_writes.rs`.

- `rules.zip`: 119 small merge-on-read tables, one per merge rule, ordering type and table version. Versions 8 and 9 were written by
  Spark 4.1.0 with Hudi 1.2.1, version 6 (`v6_*`) by Spark 3.5.9 with Hudi 0.15.0.
- `RULES.json`: per table, the `id, val, ts` rows Spark 4.1.0 with Hudi 1.2.1 reads, or its error.
- `reads.zip`: tables from the test data of [hudi-rs](https://github.com/apache/hudi-rs) 0.7.0 (`crates/test/data`, Apache-2.0, Copyright
  The Apache Software Foundation), repacked without checksum files: every key generator, versions 6, 8 and 9.
- `READS.json`: per table, the rows of every query kind as `DataFrame.toJSON` gives them, or Spark's error. `no_answer` marks a read in which Spark's process died, twice.
  The version 6 tables were read with the times of their commit files restored, as the generator does.
- `changed.zip`, `CHANGED.json`: tables whose column changed its type in a later write, and the rows of each read and filter.
  `tests/scripts/gen_hudi_changed_types.py` writes and records both.
- `partitions.zip`, `PARTITIONS.json`: tables partitioned by two columns, with paths of values, of `name=value`, URL encoded, and with the
  default partition, and the rows of each filter in a snapshot and an incremental read. `tests/scripts/gen_hudi_partitions.py` writes and records both.
- `archived.zip`, `ARCHIVED.json`: a table with archived commits, and the ids Spark reads incrementally from around the end of its archive.
  `tests/scripts/gen_hudi_archived.py` writes and records both.
- `WRITES.json`: per case, the writes made to one table and the rows Spark 4.1.0 with Hudi 1.2.1 reads after each, or its error.

`tests/scripts/gen_hudi_writes.py` records `WRITES.json` and has Spark read the tables Krishiv wrote. `tests/scripts/gen_hudi_reads.py` records `READS.json`'s answers; its header says how to run it.
