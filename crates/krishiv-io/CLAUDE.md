# krishiv-io

**Layer:** L2 (may depend only on crates in L2 or lower; `cargo xtask layering`).  
**Real code since:** P2-T117 (`FileFormat` framework); the Parquet reader is P2-T080a, the writer P2-T082a.

## Purpose
Object store and file format I/O: the `FileFormat` trait (sans-IO `Decoder`/`Encoder`), the `IoScheduler`
(every byte read or written), the file-metadata cache, Spark's split planner, the shared `SchemaMapper`,
typed format options, and the scan/write drivers (`ScanStream`, `FileWriter`) the executor wraps.

**Before you change a file, read its full entry in `MAP.md`** (`grep -n '<file name>' crates/krishiv-io/MAP.md`):
the entries hold rules and limits that the lines here leave out. Add or change an entry there, and its line here.

## Layout (P2-T117)
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- `format.rs` FileFormat/FileMetadata/Decoder/Encoder/Capabilities + `AsyncDecoder`/`PushReadAt` bridge
- `request.rs` ScanRequest, PushdownExpr, RowSelection, ColumnPath, `project_schema`/`project_batch`, `FieldMapping`
- `name_mapping.rs` `NameMapping`/`MappedField`
- `constants.rs` `FileConstants` and `scalar_column`
- `stats.rs` statistics and sound `prune`
- `options.rs` OptionSchema/FormatOptions, `onBadRecord`
- `schema_map.rs` SchemaMapper; `schema_map/rescue.rs` rescued data of Parquet and Avro
- `rescued.rs` `RescuedData`, the column that keeps what the table schema could not hold; one `rescue.rs` per format
- `split.rs` Spark split planning
- `scan.rs` ScanStream; `unknown_columns.rs` the opt-in failure at a file column the table schema lacks
- `take.rs` rows by position for a late fetch: `take`, `TakeRequest`, `TakeStream`, `RowFile`
- `runtime_filter/bound.rs` a top-N's bound as a `KeyFilter`, run by the Parquet row filter as its own first pass
- `runtime_filter/`: `RuntimeFilter`, `ScanFilter`, `KeyFilter` and `KeyFilterBuilder`, `KeyFilterOptions::side`, `merge.rs` `KeyFilter::merge`
- `write.rs` FileWriter
- `commit.rs` `SaveMode` + `DirectoryWrite`
- `spark_sink_log.rs` readers of Spark's `_spark_metadata` sink log
- `io/` IoScheduler, IoContext, coalescing, metadata cache, the cloud stores, multipart `Upload`, `block_cache.rs` `CachingStore`
- `decode.rs` the sans-IO decoder
- `write.rs` the encoder: `ArrowWriter` over a drained buffer, Spark codec names and file suffixes
- nanosecond timestamps: written `INT64 TIMESTAMP(NANOS)` with the precision in the footer's Spark schema (`tests/fixtures/parquet/nanos/`, `intervals.rs`, `schema_map.rs`)
- `write/int96.rs` INT96 timestamps: marked 12-byte columns, the footer rewritten to INT96
- `parquet/lzo.rs` reads LZO chunks, which arrow-rs refuses (no LZO write)
- `geo.rs` GEOMETRY/GEOGRAPHY values, top level and nested
- `tests.rs`
- `protobuf/` Spark's `from_protobuf`/`to_protobuf` outside a file
- `options.rs` `ProtoOptions`
- `build.rs` a descriptor set from a Spark struct
- `schema.rs` Spark's `SchemaConverters`
- `wire.rs` our own wire reader
- `decode.rs` `Decoder`
- `encode.rs` `Encoder`
- `json.rs` protobuf-java `JsonFormat` for `convert.any.fields.to.json`

## Key files
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- Paths are relative to this crate
- `src/local_path.rs` `local_object_path`: the object path of a local file with every name kept as written
- `src/format.rs` `FileFormat`, `Decoder`, `Encoder`, `Capabilities`
- `src/stats.rs` statistics and sound pruning; `src/split.rs` Spark split planner
- `src/key_bounds.rs` `key_bounds`: units' integer key ranges when exact statistics prove them disjoint but for shared ends
- `src/scan.rs` `ScanStream`; `src/write.rs` `FileWriter`
- `src/io/mod.rs` `IoContext` and `IoScheduler`, the only path to object stores; `src/io/listing.rs` listings, counted in the query's memory; `src/io/held.rs` `Held<T>`, a value with its reservation
- `src/io/cached_secrets.rs` `CachedSecrets`, the secrets one query resolved, and `SecretRefresh`, when it asks again
- `src/io/retry.rs` the retry policy of one store request
- `src/io/location.rs` `LocationBytes`, a query's bytes per store with its cloud and region
- `src/io/inferred.rs` `InferredSchemas`: the schemas formats inferred, per format, parsed options and file keys, next to the metadata cache
- `src/io/confined.rs` reads and writes confined to `krishiv.io.local.allowedRoots`: what is opened is what was checked
- `src/io/refusal.rs` what a path outside the allowed roots becomes: the query fails with the denial an access policy gives (42501)
- `src/schema_map.rs` `SchemaMapper`; `src/options.rs` typed format options
- `src/partition/user_value.rs` a partition value read as a user schema's type, as Spark 4.2.0's `PartitioningUtils` converts it
- `src/runtime_filter/mod.rs` runtime filters and their key normalization
- `src/row_match.rs` a pushed predicate evaluated on a batch (`RowMatcher`, a superset of the rows), used by the Parquet row filter and by readers of other formats
- `src/parquet/mod.rs` `ParquetFormat`; `src/parquet/decode.rs` and `write.rs` the reader and writer
- `src/scan_gate.rs` `ScanGate`, admission of the decode working sets of a query's scan streams; `ScanShare`, the same for a scan that decodes with a table format's own reader
- `src/parquet/thrift_guard.rs` structural check of a footer before arrow-rs decodes it
- `src/parquet/code_stage.rs` runtime filters on dictionary codes: a row selection per row group from the key's codes (off by default)
- `src/json/` JSON format: `utf8.rs` malformed UTF-8 of a line or whole file without an `encoding` as Jackson decodes it
- Nanosecond timestamps in JSON/CSV: `csv/convert.rs` `Kind::TimestampNanos(p)`/`TimestampNtzNanos(p)`
- `src/table_files.rs` `IcebergFiles`: the Parquet, Avro and ORC files of one Iceberg table as one `FileFormat`
- `src/avro/iceberg_write.rs` `iceberg_avro_encoder`: an Avro file as Java's Iceberg writes it
- `src/avro/iceberg.rs` field ids, maps with any key, uuids and zoneless timestamps of Avro files Iceberg wrote
- `src/orc/` ORC read, forked from orc-rust 0.9.0; `write/` the ORC writer (`iceberg.rs` `iceberg_orc_encoder`: an ORC file as Java's Iceberg writes it)
- `src/excel/` the Excel reader and `.xlsx` writer, a Krishiv extension with Databricks Runtime 17.1's option names
- `src/mcap/` MCAP read and write of message rows, a Krishiv extension
- `src/csv/mod.rs` CSV format (`header.rs`: columns by header name, unknown columns); `src/text/codec.rs` the Hadoop codecs of CSV/JSON/text files and which suffixes name them per Spark line
- `src/xml_format/` the Spark `xml` data source
- `src/libsvm/` the Spark `libsvm` data source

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

## binaryFile (I4a)
`binary_file/` Spark's `binaryFile` source, read only: one row per file, never split, metadata from the listing (a scan without `content` opens nothing). Goldens: `tests/fixtures/spark-{4.2.1,4.3.0}/binary-file.json`, replayed by `krishiv-session/tests/binary_file_goldens.rs` (`GAPS` lists what is not matched yet).

## image (I4a)
`image_source/` Spark's `image` source, read only, over the `image` crate (PNG/JPEG/GIF/BMP/TIFF) and our own WBMP reader: a file that does not decode within the limits (`krishiv.io.image.maxPixels`) is an invalid row, never an error; the decode's peak (`pixels::peak_bytes`: the decoder's reported size, twice for TIFF, plus the 8-bit output, and the coefficient planes of a JPEG that buffers them (progressive, several scans, or a first scan with fewer components than the frame: `jpeg_buffers_coefficients`)) is reserved on the query's pool before it starts (`holds_batches`, an empty `NeedData`; `memory_tests.rs`); a held stream that does not fit gives its file back and waits holding nothing (`scan.rs`, `Decoder::give_back`): while another held stream is still working (`STUCK_WAIT`, 5 min at most), and for `HELD_WAIT` (5 s) once every one has handed its batch over, then the read fails with the memory error. `spliced.rs` hands the decoders a PNG without ancillary chunks (`tRNS` apart) and a GIF's first frame on a screen of its size (Spark's size; no metadata is allocated unreserved). Goldens: `tests/fixtures/spark-{4.2.1,4.3.0}/image-source.json`, replayed by `krishiv-session/tests/image_source_goldens.rs`.
