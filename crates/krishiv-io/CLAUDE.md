# krishiv-io

**Layer:** L2 (may depend only on crates in L2 or lower; `cargo xtask layering`).  
**Real code since:** P2-T117 (`FileFormat` framework); the Parquet reader is P2-T080a, the writer P2-T082a.

## Purpose
Object store and file format I/O: the `FileFormat` trait (sans-IO `Decoder`/`Encoder`), the `IoScheduler`
(every byte read or written), the file-metadata cache, Spark's split planner, the shared `SchemaMapper`,
typed format options, and the scan/write drivers (`ScanStream`, `FileWriter`) the executor wraps.

## Layout (P2-T117)
`format.rs` FileFormat/FileMetadata/Decoder/Encoder/Capabilities + `AsyncDecoder`/`PushReadAt` bridge ·
`request.rs` ScanRequest, PushdownExpr, RowSelection, ColumnPath, `project_schema`/`project_batch`, `FieldMapping`
(`FieldIdOr(WithoutFieldIds)`: by id, a file with no id read by position, by a name mapping or refused, Iceberg) · `name_mapping.rs` `NameMapping`/`MappedField` (P3-T026 PR-25c): a table format's name mapping applied to a file without ids as Java's `ApplyNameMapping` (mapped ids written onto the file's fields at every depth, list `element`, map `key`/`value`; unmapped fields get none and are not read); the format parses its own text · `constants.rs`
`FileConstants` (typed per-file constant columns keyed by path: Iceberg identity partitions, Delta partition
values) and `scalar_column` · `stats.rs` statistics and
sound `prune` (TriState) · `options.rs` OptionSchema/FormatOptions (unknown-option warning, strict mode,
secrets) · `schema_map.rs` SchemaMapper (case rules, field ids, Delta column mapping, widening, predicate
re-typing) · `split.rs` Spark split planning (goldens: `tests/fixtures/spark-4.2.0/file-splits.json`) ·
`scan.rs` ScanStream · `take.rs` (P2-T063) rows by position for a late fetch: `take`, `TakeRequest`, `TakeStream`, `RowFile` (the versioned row id naming a file); a format offers it through `Capabilities::random_access` · `runtime_filter/bound.rs` (P2-T063) a top-N's bound as a `KeyFilter`, run by the Parquet row filter as its own first pass · `runtime_filter/` (P2-T163): `RuntimeFilter` (snapshots numbered by generation; the
atomic generation is only a "changed?" hint), `ScanFilter` (lowering cached per scan level), `KeyFilter` and
`KeyFilterBuilder` (min/max, value set, Bloom filter), `KeyFilterOptions::side` (`RangeSide`: a one-sided range, the other end opened to the key type's limit at `finish`, a join residual's bound; a float or byte-string `Lower` keeps no range; `side_tests.rs`), `merge.rs` `KeyFilter::merge` (the filter of several producer
partitions: a superset of every input's keys, order-independent; Blooms OR only at the planned size), `normalize_key_bytes` and `widens_to` (the single key
normalization that producers and consumers share), `RuntimeBloom` (Parquet's split-block Bloom filter over hashes; 32-byte-aligned blocks; past 1 MiB (an L2-resident filter gains nothing) `check_batch` computes the block indices once and prefetches the block 32 hashes ahead through `krishiv_kernels::prefetch_read`, string keys too, study 18 §R4),
and a loom model of publication · `write.rs` FileWriter · `commit.rs` `SaveMode` + `DirectoryWrite` (Spark's save modes on a
directory, `_SUCCESS`, the empty-output file; files written under final names, never renamed) · `io/` IoScheduler,
IoContext (reads, uploads, listing), coalescing, metadata cache, the cloud stores (URL parsing, `fs.*` keys, store building and `StorePolicy` live in the `krishiv-store` crate, ADR 0044; `stores.rs` re-exports them and holds `register`/`register_with_options`, which put a store from a `StoreRegistry` on the scheduler, and `query_registry`, whose stores connect through the scheduler's `SharedHttpClients` (`IoScheduler::http_clients`, one HTTP client per set of client options for the runtime's life); `cloud` turns on `krishiv-store/cloud`),
multipart `Upload`, `block_cache.rs` (P2-T083) `CachingStore`: remote stores (`StoreId::is_remote`) registered with `krishiv.io.cache.enabled` serve bounded range reads from aligned blocks (default 1 MiB) in a memory LRU and a disk directory (`<path>/p<pid>-<n>/<hash>.blk`, one directory per cache, locked by a `.lock` file while the cache lives so a directory with a free lock is purged, removed on drop, atomic writes, payload length + XXH64 checked on read, byte cap), keyed by store identity (as displayed), path, the pinned version and block index; misses go in contiguous runs, single flight per block, any cache failure falls back to the store; the scheduler sends the file size in the request extensions (`ObjectSize`) so the cache never asks the store for metadata; `FaultStore` (fault injection + unscheduled-request detection), `local_dirs.rs` `LocalDirsAsMissing` (the local store off Unix: a read of a directory is `NotFound`, as `LocalFileSystem` answers on Unix; on Windows a directory does not open as a file), `local_listing.rs` the local store reads use (`LocalFileSystem` whose listing re-reads when an entry vanished; writes use `beneath.rs`), `pace.rs` prefix pacing
(`StorePolicy`, per-store; single-flight footer reads live in `cache.rs`).
`parquet/` (P2-T080a) `ParquetFormat` over arrow-rs's `ParquetPushDecoder`, no custom decoders: `meta.rs` footer
(one tail read, checked against the file size, engine types, exact-only row-group statistics, calendar markers) ·
`decode.rs` the sans-IO decoder (projection mask, row-group selections, row index, unsigned widening, millisecond
timestamps as microseconds, runtime filters re-read at row-group boundaries) · `write.rs` (P2-T082a) the encoder: `ArrowWriter` over a drained buffer, Spark codec names
and file suffixes, `parquet.block.size`/`page.size`/`enable.dictionary`/`writer.version`, page indexes always,
`outputTimestampType` (INT96 refused), `datetimeRebaseModeInWrite`, `org.apache.spark.version` footer marker · nanosecond timestamps (Spark 4.3, P3-T090; `krishiv-session/tests/nanos_parquet.rs`, fixtures `tests/fixtures/parquet/nanos/`): written `INT64 TIMESTAMP(NANOS)` with the precision in the footer's Spark schema (`intervals.rs` `typed` reads it back, `footer_schema`); `ParquetFormat::infer_schema` refuses a nanosecond column while the hidden option `timestampNanosTypes` (conf `spark.sql.timestampNanosTypes.enabled`) is off: `FEATURE_NOT_ENABLED` when the footer's Spark schema types one, else `PARQUET_TYPE_ILLEGAL` unless `nanosAsLong` (`spark.sql.legacy.parquet.nanosAsLong`) made them `bigint` (`intervals::nanos_as_long`, retyped after decode by `as_intervals`); a user schema skips inference, so a `timestamp` over NANOS is a per-column mismatch and a lower precision floors the values (`schema_map.rs` `Conv::FloorNanos`) · `geo.rs` (P2b row 4) top-level GEOMETRY/GEOGRAPHY columns: BINARY of WKB with the logical type and the CRS string Spark writes, read as the engine's `(srid, wkb)` struct (SRID from the footer's Spark schema, else the CRS; nested ones are refused; the parquet crate's `geospatial` feature is off, so no bounding-box statistics) · `tests.rs`.
`protobuf/` (P3-T087) Spark's `from_protobuf`/`to_protobuf` outside a file: `mod.rs` `DescriptorSet` (Spark's message lookup: first top-level message by short or full name) over `desc.rs` (our own reader of a `FileDescriptorSet`: messages, fields, enums, oneofs, map entries, proto2 defaults; no `prost`, which `xtask/layers.toml` forbids under `krishiv-plan`; editions are refused), `Call` (the constant arguments of a call; a descriptor path is never read here: `krishiv-plan`'s Bind reads it under the access policy with `DescriptorSet::read_file` and passes `DescriptorArg::File`; the Java-class form refused as `CANNOT_LOAD_PROTOBUF_CLASS`) · `options.rs` `ProtoOptions` · `schema.rs` Spark's `SchemaConverters` (type + read plan: Timestamp/Duration/Any/wrappers, empty messages, recursion depth; at most `MAX_NESTING` (100) levels of message structs, deeper is `KRISHIV_UNSUPPORTED_FEATURE`) · `wire.rs` our own wire reader (last scalar wins, message pieces merge, oneof keeps its last member, wrong-wire-type and closed-enum unknowns, required checks, depth 100) · `decode.rs` `Decoder` (rows into `Cell`s then Arrow; proto3 scalars without presence read NULL at their zero) · `encode.rs` `Encoder` (strict Spark type to proto kind pairs, proto3 zeros not written, map entry fields always written, groups) · `json.rs` protobuf-java `JsonFormat` for `convert.any.fields.to.json`. Not supported: proto2 extensions (`spark.sql.function.protobufExtensions.enabled`), `spark.sql.caseSensitive` for `to_protobuf` field matching at bind time, `Struct`/`Value`/`ListValue`/`FieldMask` inside a JSON `Any`. Goldens: `krishiv-session/tests/protobuf_goldens.rs`.
Interop fixtures (pyarrow codecs/pages, INT96, unsigned, DuckDB, Spark 4.2): `tests/fixtures/parquet/`
(`tests/scripts/gen_parquet_fixtures.py`, checked by `krishiv-testkit/tests/parquet_interop.rs`); TPC-H SF1 parity
with pyarrow: `tests/scripts/tpch_parquet_checksums.py` + the ignored `tpch_sf1_reads_as_pyarrow_reads_it`; written
files read back by pyarrow, DuckDB and Spark 4.2: `tests/fixtures/parquet/written/`
(`tests/scripts/check_parquet_written.py` + `parquet_written.scala`, checked by
`krishiv-testkit/tests/parquet_write_interop.rs`); fuzz
target `fuzz/fuzz_targets/parquet_read.rs` (seeds: `tests/scripts/fuzz_seed_parquet.py`).

## Key files
Paths are relative to this crate.
- `src/local_path.rs` `local_object_path`: the object path of a local file with every name kept as written (`Path::parse`); `Path::from`/`from_iter` percent-encode `~`, `%`, `#` and non-ASCII names, which the local stores would read as other files
- `src/format.rs` `FileFormat`, `Decoder`, `Encoder`, `Capabilities`; `src/request.rs` scan request and pushdown types
- `src/stats.rs` statistics and sound pruning (`TriState`); `src/split.rs` Spark split planner
- `src/key_bounds.rs` `key_bounds`: units' integer key ranges (`KeyRanges::place`) when exact statistics prove them disjoint but for shared ends (sort aggregation, design `P3-sortagg-morsel-runs.md` §2)
- `src/scan.rs` `ScanStream`; `src/write.rs` `FileWriter`; `src/commit.rs` save modes and `_SUCCESS`
- `src/io/mod.rs` `IoContext` and `IoScheduler`, the only path to object stores; `src/io/cache.rs` metadata cache; `src/io/latency.rs` (P2-T104) the remote-store read-latency histogram (power-of-two µs buckets) in `IoCounters::read_latency`; `src/io/distinct_samples.rs` (P2-T164 U6) the planner's distinct-value samples of file columns, keyed by the sampled files' `CacheKey`s (versions), the column and the row budget, bounded in entries (`IoScheduler::distinct_samples`); `src/io/key_facts.rs` (design P2b A5 (d)) the planner's key facts of file tables (`KeyFact`: unique, not unique, unknown within a time), keyed by every file's `CacheKey`, the sorted columns and a decoding text (column types, format and read options: the same files decoded otherwise are another key), bounded LRU (`IoScheduler::key_facts`), cleared by the session's `CLEAR CACHE` and `REFRESH TABLE`
- `src/io/inferred.rs` `InferredSchemas`: the schemas formats inferred, per format, parsed options and file keys (store, path, size, version), next to the metadata cache, so a later query over the same file versions does not infer again (CSV/JSON `inferSchema` reads every row); bounded in file keys, oldest first; exec's `FileReads` goes through `infer_schema_cached`
- `src/schema_map.rs` `SchemaMapper`; `src/options.rs` typed format options
- `src/partition/user_value.rs` a partition value read as a user schema's type, as Spark 4.2.0's `PartitioningUtils` converts it (Java parses per type; on vectorized readers only decimals written at the column's scale, since Spark shows unscaled digits there but filters on the value; date shapes other than `yyyy-MM-dd` refused); a field marked `krishiv.partition_value` makes `constant_column` read its values so; unpinned readings are refused
- `src/runtime_filter/mod.rs` runtime filters and their key normalization
- `src/parquet/mod.rs` `ParquetFormat`; `src/parquet/decode.rs` and `write.rs` the reader and writer
- `src/scan_gate.rs` `ScanGate`, admission of the decode working sets of a query's scan streams (ADR 0007)
- `src/parquet/thrift_guard.rs` structural check of a footer before arrow-rs decodes it; `src/parquet/index_guard.rs` (P2-T080b) the same for the page index and stored Bloom filters: declared ranges, decoded structure, Bloom header size, sparse page headers; a failure is `Rejected` (the unit is read without the index), never a scan error; `src/parquet/page_stage.rs` (P2-T080b stage 3) the page index as a row selection: the decoder's first step reads the filter columns' column and offset indexes of the units statistics left undecided (`Step::NeedData`, bytes routed to the stage, never to arrow-rs), per-page `prune`, `krishiv.io.parquet.pageIndex.enabled`; byte-array bounds and `_metadata.row_index` scans do not take part; the same first read also fetches the stored Bloom filters (`src/parquet/bloom_probe.rs`, `krishiv.io.parquet.bloomFilter.enabled`) of equality/IN conjuncts on columns with an exact plain encoding (ints, dates, micros timestamps, int-backed decimals, binary-collation strings; never floats), probed with `RuntimeBloom`, and attaches the offset indexes so arrow-rs fetches only the selected pages (all-or-nothing, see decode.rs `attached`); `src/parquet/dict_probe.rs` (stage 2b, P2-T085) prunes by dictionary in the same first read: for equality/IN conjuncts on Bloom-eligible columns whose chunks are all dictionary (`all_dictionary`, from the encoding stats), `dictionary_range` fetches the dictionary page (at most `MAX_DICTIONARY_BYTES`, 16 MiB; no entry cap), `read_dictionary` decodes it after the header guard and `any_entry_in` compares the entries' plain bytes with the literals (`bloom_probe::plain_values`); a unit with no matching entry is skipped (`units_pruned_dictionary`), `krishiv.io.parquet.dictionaryFilter.enabled`; `passes` (a pass mask per entry through `prune`) is kept for other predicates
- `src/json/` JSON format: `utf8.rs` malformed UTF-8 of a line or whole file without an `encoding` as Jackson decodes it, `decode.rs` tokenizer (value trees with source spans, Jackson's 1000-level depth) and decoder (top-level arrays as rows), `infer.rs` Spark's `JsonInferSchema` (name-sorted structs, arrays, the corrupt column, canonicalization), `convert.rs` scalar token rules, `nested.rs` structs/arrays/maps with partial results, `replay.rs` a record holding a string that fails at its last character replayed through Spark 4.3.0's converters and Jackson's failure steps (kept or lost, which root members are read; goldens `tests/fixtures/spark-4.3.0/json-failed-strings.json` from `tests/scripts/gen_json_failed_strings.py`, checked by `src/json/failed_strings_tests.rs`); Spark 4.2.0 goldens `tests/fixtures/spark-4.2.0/json.json` and `json-nested.json` (`tests/scripts/gen_json_goldens.py`, `gen_json_nested_goldens.py`), checked by `src/json/golden_tests.rs`
- Nanosecond timestamps in JSON/CSV (Spark 4.3 `formatNanos`/`parseNanos`; `krishiv-session/tests/nanos_text.rs`): `csv/convert.rs` `Kind::TimestampNanos(p)`/`TimestampNtzNanos(p)` (precision from the field's tag), `text/datetime.rs` `Datetimes::{parse,format}_*_nanos` (floor to `p`, pattern digits, no fallback after a pattern fails, a past-carrier value `DATETIME_OVERFLOW`); JSON takes only a string
- `src/csv/mod.rs` CSV format; `src/text/codec.rs` the Hadoop codecs of CSV/JSON/text files (gzip, deflate, bzip2, lz4, snappy; zstd read only) and which suffixes name them per Spark line (`krishiv.io.text.compressionSuffixes`, part of the metadata cache key). Compressed files are read whole by the split at byte 0; a stream that breaks returns its complete lines, then the error (the decoders return the rows read before it first; a lenient reader, schema inference under `ignoreCorruptFiles`, ends there instead), as Hadoop's line reader does (`csv/corrupt_tests.rs`, `json/corrupt_tests.rs`); fixtures `tests/fixtures/spark-4.2.0/compressed-text/` (`tests/scripts/gen_compressed_text.py`, `check_compressed_text_written.py`)

## Extension points
- New format: implement `FileFormat` in a module like `src/parquet/`, route all bytes through `IoContext`, and instantiate `krishiv_testkit::file_format_conformance!`.

## Invariants
- Formats never touch `object_store`: all I/O goes through `IoContext` (counters, retries, `if_match`/
  `if_unmodified_since`, cache, budget). `ParquetObjectReader/Writer` are banned (`cargo xtask source-guard`).
- `Decoder::step` / `Encoder::write` are sync, bounded ≈ one batch, never block; every await is drop-safe.
- Pruning keeps a superset of matching rows (exact bounds only; NaN/±0/inexact/collated → Unknown).
- Scan memory is reserved (required bytes with waiting, prefetch with `try_grow`); the pool is empty at the end.
- New formats must pass `krishiv_testkit::file_format_conformance!`.
- Strings are valid UTF-8: invalid bytes in a Parquet `STRING` column are `INVALID_UTF8_STRING`, never passed through.
- The parquet crate's `object_store` feature stays off; Parquet bytes come only from `IoContext`.
- object_store and parquet versions from the workspace (Arrow 60 family). `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.
- Row-level drops (late materialisation, runtime filters at row level) use only what
  `ScanRequest::row_level` allows: with `RowLevel::Prefix` (a filter conjunct above may raise) only that
  never-NULL prefix and no runtime filter, so the filter above sees every row it could raise on. Whole units
  (row groups, pages) are still pruned with the full predicate.
- Runtime filters only drop rows their producer would drop: key values are compared after `normalize_key_bytes`
  (lossless casts to the key type only; any other column type is not filtered); consumers never wait for a filter.

## ADRs (in `../krishiv-internal/adr/`)
0014, 0028, 0007, 0026, 0037, 0038; the P2-T117 design note

## Tests
`cargo nextest run -p krishiv-io --no-tests=pass` · `cargo clippy -p krishiv-io --all-targets -- -D warnings` ·
conformance: `cargo nextest run -p krishiv-testkit --test file_format_mock` · bench: `cargo bench -p krishiv-io` (targets `io`, `coalesce` and `runtime_filter`)

## Vector carrier (P3-T075)
Parquet keeps the vector carrier. `schema_map` `Conv::List` accepts a file column stored as a fixed-size list for a `List` table column (`vectors_as_list_parts`); `(List, FixedSizeList)` resolves. `arrow-select` is a regular dependency for it.
