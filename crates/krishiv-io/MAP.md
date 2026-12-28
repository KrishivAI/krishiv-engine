avro/datum.rs (381 lines): Avro datums outside a container file: the binary encoding of one value
  struct DatumDecoder - Decodes a column of Avro datums (see the module documentation).
  fn new - A decoder of datums written with `writer_json`, read as `reader_json`
  fn with_nullable_fields - The same decoder with every nested field nullable, the form `from_avro`'s analyzed type has (a strict decode otherwise keeps
  fn data_type - The Arrow type of the decoded column.
  fn decode - Decodes `data` (NULL stays NULL) into one array of [`Self::data_type`].
  struct DatumEncoder - Encodes a column as Avro datums (see the module documentation).
  fn infer - An encoder for a column of `field`'s type with the schema `to_avro`
  fn with_schema - An encoder writing `schema_json`.
  fn schema_json - The schema's JSON text.
  fn encode - The datum of each row of `array`; a NULL row is `None` (`to_avro` of
avro/decode.rs (1990 lines): The Avro decoder: container blocks into Arrow batches, batch by batch.
avro/encode.rs (801 lines): The Avro writer: Arrow batches into one container file, framed
avro/intervals.rs (363 lines): ANSI intervals in Avro, as Spark stores them (design P2-T001b §3): a
avro/mod.rs (490 lines): Spark's Avro format: container-file reader/writer with Spark's options
  mod datum
  struct AvroFormat - Spark's Avro format (see the module docs).
avro/options.rs (246 lines): The options of the Avro format (Spark's names and defaults) and the
avro/schema.rs (795 lines): The Avro ↔ Arrow schema mapping, following Spark's `SchemaConverters`.
avro/tests/part1.rs (1270 lines): Tests, part of this module's test suite (split by size; the helpers are in the parent).
avro/tests/part2.rs (1291 lines): Tests, part of this module's test suite (split by size; the helpers are in the parent).
avro/tests/part3.rs (1209 lines): Tests, part of this module's test suite (split by size; the helpers are in the parent).
avro/tests.rs (506 lines): The Avro format's tests: the documented type mapping, round trips,
binary_file/decode.rs (159 lines): The `binaryFile` decoder: at most one row, in a batch of its own (so a
binary_file/filter.rs (74 lines): Which files a pushed predicate drops before they are opened, as Spark's
binary_file/mod.rs (267 lines): Spark's `binaryFile` data source: [`BinaryFileFormat`], one row per file with
binary_file/tests.rs (460 lines): Unit tests of the `binaryFile` format: what a decoder asks to read.
calendar_switch.rs (27 lines): Where Spark's two calendars agree: dates from 1582-10-15 and timestamps
  fn reads_as_stored - Whether a value reads as it is stored whatever calendar its file is in and whatever the read mode:
commit/tests/dead_writers.rs (430 lines): PY-054 and PY-075: a killed write's leftovers and a write that cannot start.
commit/tests/escaped.rs (67 lines): A logged append into a Spark-escaped partition directory (`p=a%3Ab`) that another append
commit/tests/hidden_files.rs (96 lines): What a static overwrite does with the hidden files of the old output.
commit/tests/logged_writes.rs (461 lines): Logged writes that fail, race or replay: a killed writer, overwrites that sweep unlogged and
commit/tests/pressure.rs (240 lines): A file writer short of memory ends its file and goes on in a new one (SQL-33 at 6 MB): plain,
commit/tests.rs (1832 lines): Save modes and the directory commit, on an in-memory store and on the local file system.
commit/writers.rs (153 lines): Which writers of a directory are still alive (PY-054).
commit.rs (995 lines): Writes to a plain directory (P2-T082a): Spark's save modes and the commit
  const SUCCESS_MARKER - Name of the marker a committed write leaves (Hadoop's committers).
  enum SaveMode - Spark's `SaveMode` for a path.
  fn parse - The mode named `mode` (ASCII case-insensitive, as Spark).
  struct DirectoryWrite - One write to a directory, from [`Self::begin`] to [`Self::commit`].
  async fn begin - Starts a write of `dir` in `store` with `mode`; `job_uuid` names its
  async fn logged - This write through the commit log of the directory (design §2.3):
  fn with_idempotency_key - Records the caller's idempotency key (`krishiv.write.idempotencyKey`) in the commit: a
  fn note_attempt - Records that a task attempt ran: the commit lists for orphans only
  fn partitioned - This write with a partitioned layout: an empty result writes no data
  fn replacing_under - This write, begun as a dynamic overwrite, replacing everything under `relative` (an
  fn write_options - The writer options of task `task` (no `maxRecordsPerFile`, no
  async fn commit - Commits the write of `files` (all of them, from every committed
  async fn commit_with_attempts - [`Self::commit`], sweeping orphans only when `max_attempt > 0`: with
commit_log/tests/keyed.rs (249 lines): Idempotency keys in the commit log (E34).
commit_log/tests/prune.rs (645 lines): Pruning the log after a checkpoint (QA3-4): the listing stays bounded however many commits a
commit_log/tests.rs (536 lines): The commit log over an in-memory store.
commit_log.rs (908 lines): The commit log of a plain directory (P2-T082b unit 3, design §2.3/§2.4).
  const LOG_DIR - The log's directory name under the data root.
  const CHECKPOINT_EVERY - A checkpoint is written every this many versions.
  struct AddedFile - A data file a commit adds.
  enum CommitMode - How a commit changes the directory.
  struct LogEntry - One commit.
  enum Keyed - How [`CommitLog::commit_keyed`] ended.
  struct Snapshot - The files visible at a log version.
  struct CommitLog - The log of the data root `root` in `store`.
  fn new - The log under `root`; `display` names the root in errors.
  async fn supports_put_if_absent - Whether the store of this root creates objects only if absent: two
  async fn exists - Whether the root has a log (an entry or a checkpoint under `_krishiv_log/`).
  async fn snapshot - The files visible at the newest version.
  async fn snapshot_if_exists - The snapshot at the newest version, or `None` when the root has no log:
  async fn snapshot_at - The files visible at exactly `version`, not at a later one: what a catalog entry that pins the version it
  async fn commit - Commits `entry` on top of the log version `base` (the version the
  async fn commit_keyed - [`Self::commit`] for an entry that may carry an idempotency key: when the log already has a
  async fn key_version - The log version of the commit that carries `key`, if any.
  async fn initialize - Creates version 0 with `entry` and nothing else: `true` if this call created it, `false` if another
constants.rs (260 lines): Per-file constant columns: typed values a table format keeps in its own
  struct FileConstants - The constant columns' values of each file, in the order of the scan's
  fn new - No file.
  fn insert - Sets the values of the file at `path` in `store` (one per constant
  fn get - The values of the file at `path` in `store`.
  fn len - How many files have values.
  fn is_empty - Whether no file has values.
  fn scalar_column - A column of `rows` copies of `value` of `field`'s type (all null for
csv/charset_tests.rs (200 lines): CSV files in UTF-16 and UTF-32 (S4-R-3), as Spark 4.3.0 reads them
csv/convert.rs (465 lines): Values of a record as typed columns: Spark's `UnivocityParser` value
csv/corrupt_tests.rs (267 lines): A gzip CSV file cut in half (RS-26 follow-up): Spark 4.2.0 keeps the lines
csv/decode.rs (665 lines): The CSV decoder: lines (or a whole file) into batches, with Spark's
csv/encode.rs (296 lines): The CSV encoder: batches into text, with Spark's quoting rules.
csv/infer.rs (806 lines): Schema inference (Spark's `CSVInferSchema`), with `samplingRatio`
  fn ddl_of_string - The DDL of a CSV literal (Spark's `schema_of_csv`): the literal parsed
csv/memory_tests.rs (436 lines): A CSV line is reserved from the query's pool with its text and tokens
csv/mod.rs (164 lines): Spark's CSV format: [`CsvFormat`], a line-oriented tokenizer and decoder
  struct CsvFormat - Spark's CSV format (see the module docs).
  fn option_schema - The CSV reader's options, for callers that parse literals (see
csv/options.rs (382 lines): The options of the CSV format (Spark's names and defaults) and the
csv/sampling.rs (90 lines): Spark's row sampling (`Dataset.sample(false, ratio, 1)`), reproduced so
csv/spark_text_tests.rs (176 lines): `mode`, `encoding`, multi-line record ends (acceptance S4-R-5) and Unicode digits in numbers
csv/tests.rs (1861 lines): The CSV format against records Spark 4.2 tokenized, read and wrote
csv/time_tests.rs (316 lines): `TIME` columns in the CSV reader and writer against Spark 4.3.0
csv/tokenizer.rs (4 lines): The CSV tokenizer, shared with `krishiv-kernels` (used by `from_csv`).
error.rs (409 lines): Errors of the I/O layer. Every error is a [`KrishivError`]:
  type Result - Result alias for this crate.
  type FormatResult - Result of a [`FileFormat`](crate::FileFormat) or decoder call.
  enum FormatError - An error a format reports without knowing the file's printable path: the
  fn into_error - The classified error for the file printed as `path` (already
  fn check_declared_schema - `refuse_calendar_intervals` by provider name, for a declared schema: a
excel/address.rs (234 lines): `dataAddress`: a sheet, a cell range, or a range of a sheet, in Excel's
excel/convert.rs (248 lines): A cell value as a value of the column's type.
excel/decode.rs (458 lines): [`ExcelDecoder`]: reads a whole workbook, then the cells of its sheet as
excel/infer.rs (367 lines): The frame of a read (which rows and columns are data), its column names
excel/markup.rs (322 lines): [`Markup`]: what a part's XML can make its reader hold, measured as the
excel/mod.rs (261 lines): The Excel format: `spark.read.format("excel")` reads `.xlsx`, `.xlsm`
  struct ExcelFormat - The Excel format (see the module docs).
excel/options.rs (216 lines): The options of the Excel format and the parsed [`ExcelOptions`] the
excel/tests/bounds.rs (637 lines): The reader's limits: memory on the engine's scan path, archives the zip
excel/tests/build.rs (294 lines): Builds `.xlsx` packages and `.xls` files for the Excel reader's tests,
excel/tests.rs (929 lines): The Excel format's tests: workbooks written by xlwt (`.xls`) and openpyxl
excel/workbook.rs (551 lines): Reading one sheet of a workbook held in memory into [`Grid`]: the
excel/xls_cost.rs (388 lines): What opening an `.xls` workbook takes: a pass over its records before
excel/zip_guard.rs (504 lines): A check of an `.xlsx` / `.xlsm` package (a zip archive) before calamine
format.rs (779 lines): The [`FileFormat`] trait and its sans-IO [`Decoder`] / [`Encoder`].
  trait FileFormat - One file format (Parquet, CSV, Vortex, ...), implemented once.
  struct MetadataNeeds - What [`FileFormat::read_metadata`] must load beyond the footer. A cached
  fn new - What to load besides the footer.
  fn covers - Whether metadata loaded with `self` serves a request for `other`.
  fn union - Both sets.
  trait FileMetadata - A file's decoded metadata, cached by the framework. Formats downcast
  enum Splittable - Whether files of a format can be read in byte ranges.
  struct Capabilities
  enum Granularity - What a read of one row by position costs at least.
  fn new - Capabilities with `splittable` and nothing else; set the other
  fn is_splittable - Whether the file at `path` can be split.
  struct ScanUnit - One unit of a file a decoder reads (a row group, a stripe, a chunk).
  struct UnitPlan - The units a decoder reads, after stage-1 pruning.
  enum Step - What a decoder needs or produced.
  struct ScanUnitMetrics - Counters of one decoder (`EXPLAIN ANALYZE`).
  trait Decoder - A sans-IO decoding state machine (see the module docs).
  struct WrittenFile - What an encoder produced for one file.
  fn new - The file's last bytes and its statistics.
  trait Encoder - A sans-IO encoder for one file: batches in, bytes out. The framework
  trait ReadAt - Random-access reads for libraries with an async interface. The only
  struct PushReadAt - A [`ReadAt`] fed by pushes: a read of bytes not pushed yet stays pending
  fn new - A reader of a file of `size` bytes.
  struct AsyncDecoder - A [`Decoder`] over an async batch stream whose only awaits are reads of a
  fn new - Drives `stream`, whose reads go to `reader`.
held_reads.rs (309 lines): [`HeldReads`]: byte ranges a planning read fetched, kept for the scan
  struct HeldReads - Byte ranges of listed files, held for a later read (see the module docs).
  fn new - An empty store holding at most `cap` bytes, charged to `reservation`.
  fn bytes - The bytes held.
  fn clear - Drops every held range and returns its bytes to the pool; nothing is
io/anchored_dir.rs (113 lines): [`AnchoredDir`]: a local directory opened once, without following a link, and then named through
  struct AnchoredDir - A directory held open by descriptor. See the module docs.
  fn open - Opens `dir` (absolute, links already resolved) one component at a time from `/` with
  fn path - The directory as a path that follows this descriptor, valid while `self` lives.
io/beneath/tests.rs (950 lines): `BeneathStore` against a real directory tree: nothing is created, written
io/beneath/tree/tests.rs (248 lines): `list_tree`, `remove_empty_dir` and `remove_file` against a real tree:
io/beneath/tree.rs (159 lines): The tree listing and the counted removals a local Delta `VACUUM` needs
  enum TreeEntryKind - What a [`TreeEntry`] is.
  struct TreeEntry - One entry of [`BeneathStore::list_tree`].
  fn is_dir - Whether the entry is a directory.
  fn last_modified - Its modification time.
  async fn list_tree - Every file and directory below `prefix` (not `prefix` itself), in no
  async fn remove_empty_dir - Removes the directory `location` if it is empty: `Ok(true)` when it
  async fn remove_file - Removes the file (or link) `location`: `Ok(true)` when it was
io/beneath.rs (938 lines): [`BeneathStore`]: a local object store whose every operation is relative
  struct BeneathViolation - The source of a `PermissionDenied`: a name tried to leave the anchor (a
  enum AnchorError - Why the anchor could not be opened.
  struct BeneathStore - A local store anchored at one directory. See the module docs.
  fn anchor - Opens the anchor for a write to `target` (an absolute path whose
  fn anchor_components - As [`Self::anchor`], with the component walk forced (tests).
io/block_cache.rs (1077 lines): The local block cache for remote object-store reads (P2-T083).
  struct BlockCacheConfig - Settings of the block cache (`krishiv.io.cache.*`).
  struct CacheStats - What the cache did, process-wide.
  struct BlockCache - The cache itself: one per scheduler, shared by every store it wraps.
  fn new - A cache over `cfg`, with an empty disk part.
  fn stats - What the cache has done so far.
  fn disk_used - Bytes on disk now.
  fn attach_pool - Accounts the memory tier in its own child of `pool` (limited to the tier's size): a block
  fn memory_used - Bytes held in memory now.
  struct ObjectSize - Request extension: the size of the object a read names, which the scheduler knows from the
  struct CachingStore - A store whose bounded range reads go through a [`BlockCache`].
  fn new - `inner` behind `cache`; `identity` names the store in keys (never with credentials).
  fn with_scope - As [`Self::new`], reading with the credentials of `scope`: blocks are shared only between
io/block_cache_tests.rs (1090 lines): The block cache (P2-T083): re-scans, overwrites, caps, single flight, disk faults and keys, over
io/cache.rs (452 lines): The file-metadata cache: decoded footers, byte-bounded LRU.
  struct CacheKey - A metadata cache key.
  fn new - The key of `file` read by `format`, with the fingerprint of the
  struct CacheStats - What a [`MetadataCache`] holds and has done, as `system.caches` shows it.
  struct MetadataCache - The process-wide file-metadata cache (see the module docs).
  fn new - A cache of at most `limit` bytes (by [`FileMetadata::heap_size`]);
  fn stats - The cache's size and history now.
  fn loads_in_flight - Keys with a read in flight (tests).
  fn get - The entry for `key` if it was loaded with at least `needs`, and the
  fn insert - Caches `meta` under `key`, evicting least recently used entries to
  fn invalidate_path - Drops every entry of `path` in `store` (`REFRESH`).
  fn clear - Drops every entry (`CLEAR CACHE`).
  fn attach_pool - Accounts the cache's memory in its own child of `pool` (limited to
  fn len - Number of entries.
  fn is_empty - Whether the cache is empty.
  fn bytes - Bytes held.
io/coalesce.rs (228 lines): Range coalescing: few large requests instead of many small ones.
  struct Waste - How many bytes outside its ranges a coalesced request may read: at most
  const LOCAL - Local files: merging saves little (the kernel reads ahead), so
  const REMOTE - Object stores and HTTP: a request costs latency (and money), so
  fn allows - Whether a request of `span` bytes with `inside` bytes in its ranges
  struct Coalesced - Coalesced requests (see [`coalesce_with`]).
  fn span_bytes - Bytes the requests read: what to reserve while they are in flight.
  fn coalesce - [`coalesce_with`] for local files ([`Waste::LOCAL`]), returning the
  fn coalesce_with - Requests covering `ranges`: ranges closer than `gap` bytes (or
io/conditional/tests.rs (86 lines): The exclusive-create check over an in-memory store that honours, ignores or lacks the condition.
io/conditional.rs (89 lines): The check that a store refuses a second create of one object, before anything is committed to
  async fn require_exclusive_create - Checks that `store` refuses a second create of one object, which is all that keeps two
io/confined.rs (739 lines): Reads and writes confined to `krishiv.io.local.allowedRoots` (ADR 0046 §3a): a path is resolved,
io/confined_tests.rs (676 lines): The confined reads and writes: what is opened is what was checked.
io/directories.rs (115 lines): What a directory is on each kind of store: whether a path is one, its listing, and the marker
  async fn list_directory - [`Self::list`] of a directory, `None` when there is no such directory. On an object store
  async fn is_directory - Whether `path` is a directory. On an object store that is whether anything lies under it,
io/distinct_samples.rs (194 lines): The distinct-value samples of file columns (P2-T164 unit U6): what the
  struct DistinctSample - What one sample counted.
  struct SampleKey - The key of a sample: the files it read, in order, the column, the row
  fn new - The key of a sample of `column` over `files` within `budget` rows, of
  struct DistinctSamples - The samples taken in a process (one per I/O scheduler).
  const CAPACITY - Entries kept before the cache starts over.
  fn new - An empty cache of at most `capacity` entries.
  fn get - The sample stored under `key`.
  fn insert - Stores `sample` under `key`; a full cache starts over first.
  fn len - The number of samples held.
  fn is_empty - Whether no sample is held.
io/fault.rs (425 lines): A fault-injecting store wrapper (tests and deterministic simulation):
  struct ScheduledRequest - Marker the scheduler puts in the extensions of every request it issues.
  struct TransientError - A store failure that is worth retrying (throttling, unavailability). Store
  struct FaultStats - Counters of a [`FaultStore`].
  struct GetRecord - One GET a [`FaultStore`] received ([`FaultStore::take_get_log`]).
  struct FaultStore - Wraps a store with injected faults and request accounting.
  fn new - Wraps `inner`.
  fn fail_next_gets - The next `n` GETs fail transiently, with `retry_after`.
  fn ignore_create - Whether a conditional create overwrites instead, as on a store that ignores
  fn fail_next_puts - The next `n` PUTs or parts fail transiently.
  fn fail_next_lists - The next `n` listings fail transiently after their first object.
  fn fail_next_deletes - The next `n` deletes fail transiently.
  fn set_latency - Every GET and upload part waits `latency` first (Tokio time).
  fn set_list_latency - Every listing waits `latency` before its first object (Tokio time).
  fn stats - Counters so far.
  fn take_get_threads - The names of the threads that issued each GET so far, in order
  fn take_get_log - Every GET (and HEAD) so far, in order, and forgets them.
  fn set_directory_marker - The object `path` stands for a directory (`dir/` in a bucket): listings name it, and
  fn set_empty_directory - `path` is an empty directory of a store with real directories (Azure Data Lake Storage
io/inferred.rs (184 lines): The schemas formats inferred from files, kept next to the file-metadata
  struct InferKey - What an inference read: the format, its options and the files.
  fn new - The key of inferring `files` as `format` with `options`.
  struct InferredSchemas - The schemas inferred in a process (one cache per I/O scheduler).
  const MAX_FILES - File keys held at most; the oldest schemas are dropped first.
  fn new - An empty cache holding at most `max_files` file keys.
  fn get - The schema stored under `key`.
  fn insert - Stores `schema` under `key`, dropping the oldest schemas until it
  fn len - The number of schemas held.
  fn is_empty - Whether no schema is held.
  async fn infer_schema_cached - `format`'s schema of `files` with `options`, inferred once per file
io/key_facts.rs (277 lines): Key facts of file tables (design P2b A5 (d), unit 2): whether a set of a
  enum KeyFact - What a count of a table's key columns found.
  struct KeyFactKey - The key of a fact: every file of the table, in order, the column names,
  fn new - The key of a count of `columns` over `files` (all the table's files),
  struct KeyFacts - The key facts counted in a process (one per I/O scheduler).
  const CAPACITY - Entries kept before the least recently used is dropped.
  fn new - An empty cache of at most `capacity` entries.
  fn get - The fact stored under `key` (a use: it becomes the most recent).
  fn insert - Stores `fact` under `key`; a full cache drops its least recently used
  fn len - The number of facts held.
  fn is_empty - Whether no fact is held.
  fn clear - Forgets every fact.
io/latency.rs (115 lines): Store request latency, as a histogram of power-of-two microsecond buckets.
  const LATENCY_BUCKETS - Buckets: bucket `i` counts requests that took less than `2^i` µs (and at
  struct LatencyHistogram - Read request latencies (a fixed histogram: recording is one relaxed
  fn record - Counts one request that took `d`.
  fn counts - The count of every bucket, in order.
  fn quantile_us - The upper bound, in microseconds, of the bucket that holds quantile
io/local_dirs.rs (266 lines): A local file system on which a read of a directory is "not found" on every
  struct LocalDirsAsMissing - `LocalFileSystem`, but a read of a directory is `NotFound` on every platform.
  fn new - Wraps `inner`.
io/local_listing.rs (1451 lines): The local store reads use: `LocalFileSystem`, with a listing that does not
  struct SettledLocalFileSystem - `LocalFileSystem` rooted at `/`, but for [`ObjectStore::list`] and for a file whose name ends in
  fn new - A store over the whole file system.
  fn confined - A store whose reads, listings, writes and deletes stay in `roots` (canonical directories, as
io/location.rs (169 lines): Bytes read and written per storage location (design P3-EN-B §2b): what one query moved
  const MAX_LOCATIONS - The most named entries [`LocationBytes::fold`] keeps; further stores share one entry.
  struct LocationBytes - The bytes one query moved to or from one storage location.
  fn keep_larger - Raises `into` to `seen`, place by place: each entry keeps the larger count, and a place
  fn raise_to - Raises the folded `end` figures to `seen`, so no count in the last record is below a
  fn since - What `now` holds beyond `base` (an earlier snapshot of the same counters), without the
  fn fold - At most [`MAX_LOCATIONS`] named entries, in the order the stores were first used; the
  fn bytes_by_location - The bytes this context moved per storage location, unfolded, in first-use order.
io/location_tests.rs (173 lines): (no module doc)
io/mod.rs (1933 lines): The I/O layer: [`IoScheduler`] (process-wide) and [`IoContext`] (per
  mod anchored_dir
  mod beneath
  mod block_cache
  mod cache
  mod distinct_samples
  mod fault
  mod inferred
  mod key_facts
  mod latency
  mod local_dirs
  mod local_listing
  mod pins
  mod staging
  mod stores
  mod upload
  const MAX_TAIL_BYTES - Largest footer read a format may ask for in one tail read.
  enum VersionToken - The version of a file seen at listing; every read checks it.
  struct FileRef - A file as listed: identity, size and version.
  fn from_meta - The file `meta` lists in `store`, versioned by its ETag when it has
  fn display_path - The path for messages: `<store>/<path>`, credentials redacted; a local
  struct ByteRange - A byte range of a file `[start, end)`: a split, or a unit's extent.
  fn new - `[start, end)`.
  fn whole - The whole file.
  fn len - Length in bytes.
  fn is_empty - Whether the range is empty.
  fn owns - Whether this split owns the unit spanning `unit`: the unit's midpoint
  trait SecretResolver - Resolves `secret('scope', 'key')` references (the `SecretProvider` of
  struct IoConfig - I/O settings (cluster scope).
  fn waste - The coalescing waste bound for reads from `store`.
  fn from_config - The settings in `c` (defaults for unset keys).
  struct IoCounters - Request and byte counters (per query, and process-wide totals).
  fn get - The value of one counter.
  struct IoScheduler - The process-wide I/O scheduler (see the module docs).
  fn new - A scheduler whose requests run on the caller's task.
  fn with_runtime - A scheduler whose requests run on `runtime` (the I/O runtime).
  fn with_runtime_and_http_clients - A scheduler whose requests run on `runtime` and whose stores connect through
  fn runtime - The I/O runtime requests run on ([`Self::with_runtime`]), if any:
  fn http_clients - The HTTP clients stores registered on this scheduler share (see
  fn register_store - Registers (or replaces) the store `id`, unpaced (local files,
  fn register_store_with - Registers (or replaces) the store `id` with a pacing `policy`
  fn register_whole_listing_store - Registers (or replaces) the unpaced store `id`, whose listing answers
  fn register_store_scoped - Registers (or replaces) the store `id` whose credentials belong to `scope`: its blocks in
  fn register_store_placed - As [`Self::register_store_scoped`], for a store whose region or endpoint is configured:
  fn unregister_store - Removes the store `id` (a write's private registration, once the
  fn context - A context for one query, with its own counters and no secret
  fn attach_memory - Accounts the metadata cache in a child of `pool` (see
  fn block_cache_stats - What the block cache has done (`None` when it is off).
  fn cache - The metadata cache.
  fn distinct_samples - The distinct-value samples of file columns, next to the metadata
  fn key_facts - The key facts counted of file tables, next to the distinct-value
  fn inferred_schemas - The schemas formats inferred from files, next to the metadata cache.
  fn totals - Process-wide counters.
  fn config - The settings.
  struct PinnedStore - A registered store held by its user (see [`IoContext::pin`]).
  enum PutIfAbsent - The outcome of [`IoContext::put_if_absent`].
  struct IoContext - A query's handle on the scheduler (cheap to clone).
  struct Held - Bytes read for file metadata, with the memory they hold reserved from
  struct Tail - A speculative footer read: the offset of its first byte and the bytes.
  fn with_secrets - This context resolving secret references with `secrets` (each
  fn with_principal - This context acting for `principal`, the one secret references are
  fn principal - Who the query runs for.
  fn with_memory - This context reserving the bytes of metadata reads ([`Self::get_tail`],
  fn without_memory - This context reserving metadata reads from no pool, apart from its clones.
  fn bind_query_memory - Charges the metadata reads of this context and every clone sharing its binding
  fn hold_until_query_end - Hands `held`, the ranges a planning read kept for the query's scan, to the next query
  fn clear_held_unless_bound - Guards the ranges handed over on this context ([`Self::hold_until_query_end`]) while no
  fn charging - A clone of this context whose reads from storage charge `budget` (one running query
  fn memory_pool - The pool this context reserves metadata reads from now, when it has one
  fn runtime_memory - The runtime's memory root, when the scheduler was given one
  async fn get_ranges_held - [`Self::get_ranges`] for metadata (footers, page indexes, bloom
  fn counters - The query's counters.
  fn secrets - The secret resolver.
  fn config - The scheduler's settings.
  fn scheduler - The scheduler.
  async fn get_ranges - The bytes of each of `ranges` of `file` (absolute offsets), fetched
  fn request_bytes - The bytes [`Self::get_ranges`] reads for `ranges` of `file`,
  fn fetch - Like [`Self::get_ranges`], but owned: runs on the I/O runtime when
  fn fetch_timed - Like [`Self::fetch`], and also how long the read itself took: the
  async fn get_tail - The last `len` bytes of `file` (at most [`MAX_TAIL_BYTES`], at least
  async fn read_metadata - `file`'s metadata as read by `format`, from the cache when an entry
  fn cached_metadata - `file`'s metadata as read by `format` if the cache holds an entry
  fn prefetch_metadata - [`Self::read_metadata`] as an owned future that runs on the I/O
  fn reader - A [`ReadAt`] over `file` through this context (for formats whose
  fn upload - Starts an upload of `path` in `store`.
  fn pin - The registered store `id`, held: later requests through the
  fn upload_pinned - [`Self::upload`] through a pinned store.
  async fn put_object - Writes `bytes` as the whole object `path` in `store` (a marker file,
  async fn put_if_absent - Creates the object `path` only if there is none (`If-None-Match: *`
  async fn get_object - The whole object `path` of `store`, or `None` if there is none.
  async fn list - Every object under the directory `prefix` of `store`, at any depth. The markers an object
  async fn list_from - Every object under the directory `prefix` of `store`, at any depth,
  async fn head - The object `path` of `store`, if there is one (a directory is not
  async fn delete - Deletes `path` in `store` (a staged file of an aborted write, the
  async fn delete_pinned - [`Self::delete`] through a pinned store.
  struct IoReadAt - A [`ReadAt`] through an [`IoContext`].
io/pace.rs (169 lines): Prefix-aware request pacing (ADR 0014 item 11).
io/pins.rs (277 lines): [`MetadataPins`]: the footers a table was opened with, kept for its scan.
  struct MetadataPins - Metadata kept alive for a scan (see the module docs).
  fn pinned_metadata_bytes - Bytes of metadata pinned for scans now, of every query ([`MetadataPins`]).
  fn metadata_pins - An empty set of pins on this context's metadata cache.
  fn pin - Keeps `meta` if the budget and the memory root allow it; whether it did.
  fn len - Entries pinned.
  fn is_empty - Whether nothing is pinned.
  fn bytes - Bytes pinned (by [`FileMetadata::heap_size`]).
io/query_memory.rs (186 lines): The pool an [`IoContext`](super::IoContext) reserves metadata reads from: a base consumer
  struct QueryIoMemory - The running query's consumer of metadata reads ([`IoContext::bind_query_memory`]): the
  struct HeldUntilBound - Clears the ranges planning held ([`IoContext::hold_until_query_end`]) when a run ends before
  fn bound - The stores have their next owner (the bound query, or the run the plan was made for):
io/read_budget.rs (150 lines): A running query's budget of bytes read from storage (`krishiv.query.maxScanBytes`):
  type OnExceeded - What a budget calls, once, when a charge takes it past its limit: the total read then.
  struct ReadBudget - The bytes one query may read from storage, and the bytes it has read since the budget was
  fn new - A budget of `limit` bytes that calls `on_exceeded` once a charge takes the total past it
  fn charge - Adds `bytes` read; past the limit for the first time, calls the handler with the total.
  fn limit - The limit in bytes.
  fn used - The bytes charged so far.
  fn is_exceeded - Whether a charge has taken the total past the limit.
io/refusal.rs (55 lines): What a path outside the allowed roots becomes: the local store of a server refuses it, and the
io/retry.rs (116 lines): Retry policy of one store request: which failures are transient, what the error says, the
io/small_file.rs (58 lines): A small file read whole within a size cap (a protobuf descriptor set).
  enum SmallFile - What [`IoContext::small_file`] found.
  async fn small_file - The content of the file at `path` when it is a regular file of at most `max` bytes.
io/staging.rs (142 lines): The upload-staging files of the local stores (PY-054).
  type StagingDoomed - What decides that a staging file goes: its name (`<base>#<digits>`, the whole name) and its
  trait StagingSweep - A local store that deletes the staging files it hides from listings. Blocking.
  fn register_staging_sweeper - Registers the sweeper of the store `id` (removed with the store, by
  async fn sweep_staging - Deletes the staging files below `dir` in the store `store` that `doomed` selects. Returns
io/stores.rs (86 lines): Cloud object stores: S3, GCS, Azure and the read-only web stores.
  fn register - Parses `text`, builds its store with `registry` and registers it on `sched` under its store
  fn register_with_options - As [`register`], with per-read `fs.*` data-source options overriding the registry's settings
  fn query_registry - A per-query registry over `config`, whose stores share `sched`'s HTTP clients (one per set
io/tests.rs (1538 lines): Scheduler, cache and upload tests over an in-memory store with faults.
io/upload.rs (348 lines): Uploads of encoded files: one PUT for small files, a multipart upload
  const MIN_PART_BYTES - Smallest part object stores accept (except the last).
  struct Upload - One file being uploaded (see the module docs). Write bytes in file order,
  fn part_size - Part size for the next part: the configured size (at least 5 MiB),
  fn buffered - Bytes accepted and not yet handed to the store.
  fn in_flight_bytes - Bytes of parts sent and not yet acknowledged by the store: still held
  fn held_bytes - Bytes this upload holds in memory: buffered plus in flight.
  fn written - Bytes written so far.
  fn is_full - Whether the upload window is full (a sink reports `Blocked`).
  async fn write - Appends `bytes`; sends full parts, waiting while the window is full.
  async fn wait_idle - Waits until every part sent so far is acknowledged (their memory is
  async fn wait_capacity - Waits until the window has room.
  async fn finish - Sends the rest and makes the object visible: one PUT if no part was
  async fn abort - Abandons the upload: nothing becomes visible.
json/charset_tests.rs (1321 lines): JSON files in UTF-16 (S4-R-3), as Spark 4.3.0 reads them (probe
json/convert.rs (471 lines): Scalar values of JSON records as typed columns: Spark's `JacksonParser`
json/corrupt_tests.rs (169 lines): A gzip JSON Lines file cut in half: the scan returns the complete lines
json/count.rs (47 lines): Which lines of a JSON file are records, and how many rows the lines before a split count.
json/count_tests.rs (160 lines): A JSON read of no columns (`count()`): records are parsed and no value is
json/decode.rs (1950 lines): The JSON tokenizer and decoder: records (one per line, or spanning lines
json/encode.rs (480 lines): The JSON encoder: batches into JSON-lines text, with Spark's value
json/failed_strings_tests.rs (354 lines): Records holding strings that fail at their last character at any depth,
json/golden_tests.rs (340 lines): The JSON reader against real Spark 4.2.0 runs: nested types
json/infer.rs (786 lines): Schema inference (Spark's `JsonInferSchema`), with `samplingRatio`
json/infer_tests.rs (552 lines): FAILFAST inference over records that are not objects: the type it names
json/memory_tests.rs (284 lines): What the JSON decoder holds is reserved from the query's pool before it is
json/mod.rs (172 lines): Spark's JSON format: [`JsonFormat`], a tokenizer and decoder with Spark's
  struct JsonFormat - Spark's JSON format for flat records (see the module docs).
json/moved.rs (244 lines): A record whose map caught `timeParserPolicy=EXCEPTION`'s upgrade error
json/nested.rs (504 lines): Values of JSON records as typed columns of any shape: structs from
json/options.rs (328 lines): The options of the JSON format (Spark's names and defaults) and the
json/profile_tests.rs (453 lines): JSON reads under the switches of older profiles, as Spark 3.5.7, 4.0.0
json/replay.rs (419 lines): A record holding a string that cannot be decoded, replayed through
json/spark_text_tests.rs (165 lines): `mode`, `encoding`, comment lines and lone surrogates of JSON reads (acceptance S4-R-5). Expected
json/split_tests.rs (252 lines): JSON-lines reads cut into splits: every split reads each line once, and
json/tests.rs (1867 lines): The JSON format against JSON-lines records: the tokenizer, parse modes,
json/time_tests.rs (201 lines): `TIME` columns in the JSON reader and writer against Spark 4.3.0
json/tree_size.rs (375 lines): The most bytes the value tree parsed from a record's text retains, from a
json/utf8.rs (103 lines): The bytes of a line or a `multiLine` file read without an `encoding`, when
json/write_tests.rs (166 lines): The JSON writer against Spark's `JacksonGenerator`: nested values and map keys.
key_bounds.rs (260 lines): Disjoint key ranges of a scan's units, proven from their statistics.
  enum KeyBoundsRefusal - Why [`key_bounds`] proves nothing (shown by EXPLAIN ANALYZE).
  enum KeyPlace - Where a key lies among a scan's unit ranges.
  struct KeyRanges - Unit key ranges in order, disjoint but for shared endpoints.
  fn place - Where `key` lies. One binary search: callers ask once per run.
  fn ranges - The ranges, ascending.
  fn key_bounds - `units`' ranges of `column`, when they are disjoint but for shared
lib.rs (154 lines): Object store and file format I/O (layer L2, ADR 0014, P2-T117).
  mod avro
  mod calendar_switch
  mod commit_log
  mod csv
  mod excel
  mod io
  mod json
  mod parquet
  mod protobuf
  mod key_bounds
  mod partition
  mod runtime_filter
  mod split
  mod text
  mod text_format
  mod xml
  mod xml_format
local_path.rs (63 lines): Object paths of local files, with each file name kept as it is.
  fn local_object_path - The object path of the local file whose names, from the root, are `parts`.
name_mapping.rs (265 lines): Name mappings: field ids for a file written without them, by the names of
  struct MappedField - One mapped field: the names a file may use for it, its id (none: the
  struct NameMapping - The fields of one level of a mapping, by name.
  fn new - The mapping of the top-level `fields`.
  fn fields - The mapped top-level fields.
  fn apply - `schema` (a file's) with the mapped ids on its fields at every depth;
options.rs (811 lines): Typed data source options (ADR 0038 values, Spark names).
  const FILE_SOURCE_OPTIONS - Options every file source accepts, handled by the framework (listing,
  enum OptionKind - The type of an option value.
  const fn is_bool - Whether the value is a boolean (any of the three readings).
  enum OptionDefault - The default of an option.
  struct OptionSpec - One option of a format.
  struct OptionSchema - The options of one format.
  enum OptionWarning - A non-fatal problem found while parsing options.
  struct FormatOptions - The parsed options of one scan or write: typed, defaults applied.
  fn spec - The spec of `name` (case-insensitive).
  fn parse - Parses `user` options against this schema, with `session` for conf
  fn without_session_confs - `user` without the options named as their own session conf
  fn with_conf_fallbacks - `user` with the value `session` gives each conf fallback the user
  fn defaults - The options of `schema` with every default applied (no user options,
  fn ignore_corrupt_files - The per-read `ignoreCorruptFiles` option, when given.
  fn ignore_missing_files - The per-read `ignoreMissingFiles` option, when given.
  fn with_write_seed - These options for the write of one file, seeded with `seed`: text
  fn write_seed - The seed of the file being written, if the write has one (see
  fn schema - The schema these options were parsed with.
  fn bool - A boolean option (`None` when unset or of another type).
  fn int - An integer option.
  fn str - A string or enum option.
  fn has_secret - Whether the secret option `name` is set.
  async fn resolve_secret - The plaintext of the secret option `name`, resolving a
  async fn metadata_fingerprint - The fingerprint of every option that changes how metadata decodes
  fn metadata_fingerprint_now - [`Self::metadata_fingerprint`] without a resolver, or `None` when a
  fn ignored - Options given but not known to the format (shown by `EXPLAIN`),
orc/array_decoder/budget.rs (241 lines): Krishiv: the bytes a stripe's decoders allocate, counted before they allocate them.
orc/array_decoder/decimal.rs (249 lines): Decimal column decoder: unbounded varint values rescaled to the column's precision and scale.
orc/array_decoder/list.rs (118 lines): List column decoder: lengths from the parent stream, child values decoded as one flat array.
orc/array_decoder/map.rs (132 lines): Map column decoder: lengths, then the key and value children as one entries struct.
orc/array_decoder/mod.rs (1135 lines): Column decoders from ORC streams to Arrow arrays, one per ORC type, built from the stripe's
orc/array_decoder/string.rs (427 lines): String and binary column decoders for the direct and dictionary encodings.
orc/array_decoder/struct_decoder.rs (107 lines): Struct column decoder: present stream plus one child decoder per field.
orc/array_decoder/timestamp.rs (299 lines): Timestamp column decoders: seconds and nanoseconds streams to Arrow timestamps, writer zone or
orc/array_decoder/union.rs (191 lines): Union column decoder: tag stream plus one child decoder per variant, as an Arrow sparse union.
orc/bloom_filter.rs (353 lines): ORC Bloom filter decoding and evaluation.
orc/column.rs (145 lines): A column of a stripe: its type, encoding and the footer it is read with.
orc/compression.rs (562 lines): Related code for handling compression and decompression of ORC files.
orc/encoding/boolean.rs (333 lines): Boolean RLE: bits packed into bytes over the byte run-length encoding.
orc/encoding/byte.rs (536 lines): Byte run-length encoding (runs and literals of up to 128 bytes).
orc/encoding/decimal.rs (144 lines): Unbounded zigzag varints for the decimal data stream (values up to 128 bits).
orc/encoding/float.rs (354 lines): Float and double streams: little-endian IEEE 754 values, no run-length encoding.
orc/encoding/integer/mod.rs (338 lines): Run length encoding & decoding for integers
orc/encoding/integer/rle_v1.rs (575 lines): Handling decoding of Integer Run Length Encoded V1 data in ORC files
orc/encoding/integer/rle_v2/delta.rs (410 lines): Integer RLE v2 DELTA sub-encoding: a base, a delta base and bit-packed deltas.
orc/encoding/integer/rle_v2/direct.rs (171 lines): Integer RLE v2 DIRECT sub-encoding: bit-packed values of a fixed width.
orc/encoding/integer/rle_v2/mod.rs (975 lines): Integer run-length encoding version 2 and its four sub-encodings.
orc/encoding/integer/rle_v2/patched_base.rs (520 lines): Integer RLE v2 PATCHED_BASE sub-encoding: base-relative values plus a patch list for outliers;
orc/encoding/integer/rle_v2/short_repeat.rs (150 lines): Integer RLE v2 SHORT_REPEAT sub-encoding: one value repeated 3 to 10 times.
orc/encoding/integer/util.rs (986 lines): Shared integer helpers: varints, zigzag, bit-width tables and bit unpacking.
orc/encoding/mod.rs (202 lines): Encoding/decoding logic for writing/reading primitive values from ORC types.
orc/encoding/rle.rs (113 lines): The run-length decoder framework the byte and integer encodings share.
orc/encoding/timestamp.rs (430 lines): Timestamp streams: seconds since the ORC epoch (2015-01-01) and scaled nanoseconds.
orc/encoding/util.rs (43 lines): Byte reading helpers over `Read` that turn a short read into an ORC error.
orc/error.rs (416 lines): The ORC reader's internal error, and selectors with the call shapes the forked code was written
orc/format.rs (984 lines): ORC as a [`FileFormat`]: the ported reader driven sans-IO. Every byte comes through the
orc/format_tests.rs (554 lines): The ORC format's tests: metadata, the engine-type schema, scans through `ScanStream`, splits
orc/lzo.rs (237 lines): LZO1X block decompression for ORC's `LZO` codec (the format `lzo1x_decompress_safe` reads, as
orc/memory.rs (28 lines): Memory estimate trait for the encoders (kept for the test-only encoders).
orc/mod.rs (31 lines): ORC reader, forked from orc-rust 0.9.0 (see NOTICE). Read-only: Krishiv writes ORC with its own writer (0.5).
orc/predicate.rs (226 lines): Predicate types for row group filtering
orc/projection.rs (86 lines): Projection mask: which columns of the ORC type tree are read.
orc/proto/mod.rs (1003 lines): ORC's metadata messages (`orc_proto.proto`) and their decoders, without prost (see
orc/proto/wire.rs (655 lines): A protobuf wire reader for ORC's metadata messages (postscript, footer, stripe footers, row
orc/reader/metadata.rs (550 lines): Parse ORC file tail metadata structures from file.
orc/reader/mod.rs (97 lines): `ChunkReader`, the byte-range source the reader reads files through, and file metadata reading.
orc/row_group_filter.rs (1777 lines): Row group filtering based on predicate evaluation
orc/row_index.rs (379 lines): Row index structures for ORC files
orc/row_selection.rs (734 lines): Row selection for ORC files
orc/schema.rs (863 lines): ORC type tree from the file footer, checked for shape, and its mapping to Arrow types.
orc/spark_tests.rs (339 lines): The ORC reader against Spark 4.2.0's own files and reads (`tests/fixtures/orc/spark-4.2.0/`,
orc/statistics.rs (190 lines): Column statistics from the file, stripe and row-index entries.
orc/stripe.rs (337 lines): A stripe: its metadata, footer, streams and the writer time zone its timestamps use.
parquet/bloom_probe.rs (268 lines): Stage 2a of `design/P2-T080b-parquet-indexes.md`: what a stored Bloom
parquet/calendar.rs (642 lines): Spark's calendar rules for Parquet dates and timestamps, as Spark 4.2
parquet/code_stage/tests.rs (362 lines): Runtime filters on dictionary codes through the whole scan: the rows
parquet/code_stage.rs (707 lines): Runtime filters on the dictionary codes of a column chunk.
parquet/collation.rs (384 lines): Collated strings in the Parquet footer (ADR 0043, unit 4).
parquet/decode.rs (1692 lines): The Parquet [`Decoder`]: arrow-rs's `ParquetPushDecoder` (sans-IO) behind
parquet/dict_probe/tests.rs (207 lines): The dictionary evaluator: eligibility from the encoding statistics, the
parquet/dict_probe.rs (266 lines): Stage 2b of `design/P2-T080b-parquet-indexes.md`: pushed predicates
parquet/geo.rs (392 lines): `GEOMETRY` and `GEOGRAPHY` columns in Parquet (P2b row 4), as Spark 4.2 reads and writes them
parquet/index_guard/tests.rs (485 lines): The guard of the page index and Bloom filters: real files from arrow-rs
parquet/index_guard.rs (310 lines): The guard of the page index and the stored Bloom filters (P2-T080b,
parquet/intervals.rs (381 lines): ANSI intervals in Parquet, as Spark stores them (design P2-T001b §3): a
parquet/late_tests.rs (674 lines): Late materialisation (`row_filter.rs`) through the whole scan: which rows
parquet/meta.rs (1014 lines): Reading, checking and describing a Parquet footer.
  struct ParquetMetadata - A Parquet file's metadata as the framework caches it.
parquet/mod.rs (663 lines): The Parquet reader (P2-T080a): [`ParquetFormat`] over arrow-rs's
  struct ParquetFormat - The Parquet format (see the module docs).
  fn encoder_with - An encoder of `schema` with `o`, its arrow-rs writer properties
  fn describe - Describes a footer already decoded (a writer's, for its statistics).
parquet/name_mapping_tests.rs (157 lines): Nested columns of Parquet files without field ids, read by a name mapping (as
parquet/nanos_tests.rs (118 lines): Nanosecond timestamps read from Parquet (Spark 4.3, P3-T090) at the format level.
parquet/page_size_tests.rs (190 lines): The page guard's size checks (`thrift_guard::check_pages`) through the
parquet/page_stage/dict_tests.rs (241 lines): Stage 2b through the whole scan (T085): a row group whose all-dictionary
parquet/page_stage/take_tests.rs (312 lines): W2a (`research/formats/2026-12-lance-vs-tuned-parquet.md` §W2): a scan
parquet/page_stage/tests.rs (598 lines): The page stage through the whole scan (design section 7): a sorted
parquet/page_stage.rs (901 lines): Stage 3 of `design/P2-T080b-parquet-indexes.md`: the page index as a
parquet/row_filter/tests.rs (1024 lines): Unit tests for the Parquet row filter and late materialization.
parquet/row_filter.rs (994 lines): Late materialisation (P2-T087): the scan's pushed predicate evaluated on
parquet/store_reads_tests.rs (979 lines): What a Parquet scan asks the store for: each byte of a column chunk once,
parquet/tests.rs (1968 lines): Parquet reader tests over files written by arrow-rs (and by its
parquet/thrift_guard.rs (1236 lines): A structural check of a Parquet footer before arrow-rs decodes it.
parquet/variant.rs (1042 lines): `VARIANT` columns in Parquet (design P2-T001c section 2.3, Parquet
parquet/variant_check/tests.rs (610 lines): Tests of the `VARIANT` annotation read check against Spark 4.2.0's
parquet/variant_check.rs (390 lines): The read check of `VARIANT`-annotated groups (Spark 4.1 and later,
parquet/variant_read.rs (630 lines): Variant path reads (design 0.4-VS1 §4, VS1a): a scan that carries a
parquet/variant_read_tests.rs (1039 lines): Tests of [`super::decode`]: every request field equals `variant_get`
parquet/variant_shred_tests.rs (344 lines): Shredding-schema inference against the schemas Spark 4.1.0, 4.2.0 and
parquet/width_tests.rs (159 lines): A byte-array column's decoded value bytes from the footer (design `0.4-MEM-EST` 4.5): size
parquet/write/shred/tests.rs (164 lines): The sample that picks a file's shredding schema is cut as Spark cuts it.
parquet/write/shred.rs (443 lines): Shredded `VARIANT` columns in a written file, as Spark 4.1 and later
parquet/write/tests.rs (718 lines): Parquet writer tests: files are read back with arrow-rs's own reader, so
parquet/write.rs (665 lines): The Parquet writer (P2-T082a): arrow-rs's `ArrowWriter` over an
  const SPARK_FILE_VERSION - The Spark version whose file conventions the writer follows: Spark's
partition/discover.rs (952 lines): Partition discovery for reads by path (P2-T082b, design §2.5): the
  type Segment - One `name=value` directory: the unescaped name and the raw value
  fn unescape_partition_value - Reverses [`escape_partition_value`](super::escape_partition_value):
  fn parse_segment - The `name=value` form of one directory name, or `None` when it has no
  struct Leaf - One listed file's directories, as Spark 4.2.0's partition discovery sees them: the leaf directory holding
  fn resolve_layout - Which of the listed `files` (in listing order) Spark 4.2.0's `PartitioningUtils.parsePartitions` reads,
  fn partition_columns - The partition columns of a read whose files have the segments `files`
  fn file_values - The values of a file: the last `columns` directory names above `path`.
  fn constant_column - A column of `rows` copies of `value` read as `field`'s type (NULL for
partition/glob.rs (403 lines): Hadoop glob patterns for reads by path (P2-T082b, design §2.5), the syntax
  fn has_glob - Whether `text` holds a glob metacharacter (an escaped one counts: Hadoop
  struct Glob - A glob: its brace alternatives, each a list of path segments.
  fn parse - Parse `pattern`.
  fn literal_prefix - The directories common to every alternative that hold no glob
  fn matches - Whether the path made of `segments` matches an alternative entirely.
partition/tests.rs (264 lines): Tests of Spark's partition path segments: the escape table, the
partition/user_value.rs (385 lines): A partition value read as the type a user schema gives its column
  const PARTITION_VALUE_KEY - Field-metadata key on a partition column whose values read as a user
  const USER_VALUE - [`PARTITION_VALUE_KEY`]: Spark's conversion of a user type.
  const USER_VALUE_EXACT_SCALE - [`PARTITION_VALUE_KEY`]: as [`USER_VALUE`], decimals only when written at
  enum UserPartitionValue - One partition value read as a user type.
  fn user_partition_field - `field` marked to read its partition values as a user type.
  fn user_value_mode - Whether `field` reads its values as a user type, and whether decimals only
  fn user_partition_value - `value` (`None` for the default partition) read as `field`'s type, as
partition.rs (300 lines): Spark's partitioned-write layout (P2-T082b unit 1): how a row's
  const DEFAULT_PARTITION - What NULL and the empty string render as in a partition directory.
  mod discover
  mod glob
  mod user_value
  fn escape_partition_value - Renders `value` as one partition path segment: each escapable
  fn spark_partitioned_file_name - Spark's data file name inside a partition directory:
  fn partition_dir_name - The relative directory of a row's partition values:
  fn partition_texts - The `CAST(v AS STRING)` text of every row of `column` (legacy mode, in
  fn partition_texts_in - [`partition_texts`] in the session zone's rules `zone` (a fixed offset or a region such as
  fn partition_segments - One partition path segment per row of `columns` (in column order):
  fn partition_segment - The directory segment of one partition value: its escaped text, or the
  fn renders_as_string - Whether the cast kernel renders `data_type` as a string (what
  fn check_partition_column - Checks that the partition column of `data_type` can be rendered: a type [`renders_as_string`] accepts, or a
protobuf/decode.rs (614 lines): `from_protobuf`: a column of messages into one Arrow array of the Spark type of the message (see `schema`).
  struct Decoder - Reads messages of one type (see the module documentation).
  fn new - A decoder of `message` of the descriptor set `set`.
  fn spark_type - The Spark type of a decoded message (always nullable at the root).
  fn arrow_type - The Arrow type [`Self::decode`] returns.
  fn decode - Decodes `rows` (NULL stays NULL). A malformed message raises `MALFORMED_PROTOBUF_MESSAGE` under `FAILFAST`, is NULL under
protobuf/desc.rs (812 lines): A `FileDescriptorSet` (`protoc --include_imports --descriptor_set_out`) read into the descriptors the codec needs: messages,
protobuf/encode.rs (892 lines): `to_protobuf`: a struct column as messages (Spark's `ProtobufSerializer`).
  struct Encoder - Writes struct values of one Spark type as messages of one type (see the module documentation).
  fn new - An encoder of values of Spark type `input` (a struct) as `message`.
  fn encode - Writes each row of `array` (a struct array); NULL stays NULL.
  fn spark_type_of - The Spark type of an Arrow struct argument.
protobuf/json.rs (511 lines): protobuf-java's `JsonFormat.printer().omittingInsignificantWhitespace().preservingProtoFieldNames()`, for the `Any` fields that
protobuf/mod.rs (291 lines): Protobuf messages outside a file: Spark's `from_protobuf` and `to_protobuf` (the `spark-protobuf` module, SQL functions since 4.0).
  enum DescriptorArg - Where the descriptor set of a call comes from: its third argument.
  struct Call - The constant arguments of a `from_protobuf` or `to_protobuf` call, with the descriptor set read.
  fn new - The call of `descriptor`. `from_protobuf` takes an empty path or empty bytes as no descriptor; `to_protobuf` (`to`) fails on
  fn message - The message name.
  fn decoder - The reader of the call.
  fn encoder - The writer of the call for values of Spark type `input`.
  struct DescriptorSet - A parsed `FileDescriptorSet`.
  fn parse - Parses the bytes of a `FileDescriptorSet`.
  const MAX_BYTES - The largest descriptor file that is read. A descriptor set is kilobytes; a file past the cap is not one (and is never read
  fn read_file - Reads the descriptor file `path` names, at `local` (a local path; a `file:` URI is accepted). The file
protobuf/options.rs (118 lines): The options of `from_protobuf` (Spark's `ProtobufOptions`): keys are case-insensitive, values parse as Scala's `toBoolean` and
  enum ParseMode - What a malformed message does.
  struct ProtoOptions - The options of `from_protobuf`.
  fn parse - Reads the options; `entries` keys match case-insensitively.
protobuf/schema.rs (338 lines): The Spark type of a protobuf message and the plan that reads a message into it (Spark's `SchemaConverters.toSqlType`).
protobuf/tests.rs (803 lines): The protobuf codec against the golden descriptor sets (`tests/spark-golden/functions/from_to_protobuf/fixtures`); the Spark
protobuf/wire.rs (303 lines): The protobuf wire format as `DynamicMessage.parseFrom` reads it, under Spark's reading of the result.
registry.rs (218 lines): The file-format registry (P2-T182): name-based resolution of
  const SPARK_FILE_SOURCES - Spark 4.2's built-in data sources that read files (`` name.`path` ``
  fn is_spark_file_source - Whether `name` is one of Spark's built-in file sources
  struct FormatRegistry - Name-based resolution of [`FileFormat`] implementations.
  fn new - An empty registry.
  fn with_defaults - The built-in formats (Parquet, CSV, Avro, JSON, text, ORC, which
  fn register - Adds `format` under its [`FileFormat::name`]; names compare
  fn get - The format `name` (case-insensitive).
  fn contains - Whether a format `name` is registered (case-insensitive).
  fn names - The registered names, in order.
request.rs (1257 lines): [`ScanRequest`]: what a scan reads, built once per scan and immutable.
  const ROW_INDEX_COLUMN - Name of the row-index column a decoder appends when
  struct ColumnPath - A column or nested struct field, from the top level down: `["a"]`,
  fn new - A top-level column.
  fn nested - A nested field.
  fn root - The top-level column name (empty for an empty path).
  enum ScalarValue - A literal in a pushed predicate or a statistic. Values use the physical
  enum CmpOp - A comparison operator.
  fn negate - The operator of `NOT (a op b)` for non-null operands.
  enum Collation - The collation of a string comparison. Statistics and dictionaries are
  enum PushdownExpr - A typed predicate tree pushed into a scan. Pruning keeps a **superset**
  struct MembershipFilter - The [`KeyFilter`](crate::KeyFilter) of a [`PushdownExpr::Membership`], identified by
  fn eq - `column = value` with binary collation.
  fn cmp - `column op value` with binary collation.
  fn to_nnf - The expression with negations pushed to the leaves (negation normal
  fn columns - Every column the expression reads.
  fn map_columns - The expression with every column path replaced by `f` of it.
  struct RowSelection - File-relative rows to read: sorted, disjoint, non-empty ranges of row
  fn from_ranges - The selection of `ranges` (any order, may overlap or be empty).
  fn excluding - Every row in `0..rows` except those listed (a deletion vector).
  fn ranges - The selected ranges, sorted and disjoint.
  fn contains - Whether row `row` is selected.
  fn within - Selected rows within `window`, as ranges relative to `window.start`.
  fn row_count - Number of selected rows.
  fn intersect - Rows selected by both.
  enum RowFilterPolicy - Whether a format may evaluate the predicate while decoding (late
  enum RowLevel - What a scan's row-level stages (late materialisation in the format,
  fn predicate - The predicate row stages may evaluate, given the scan's `predicate`.
  const fn runtime_filters - Whether row stages may evaluate runtime filters.
  const fn partition_runtime_filters - Whether a runtime filter on a partition column may prune files and
  struct MetadataCols
  enum FieldMapping - How table columns find their file columns.
  enum WithoutFieldIds - How [`FieldMapping::FieldIdOr`] reads a file that has no field id.
  enum VariantFieldKind - What a [`VariantField`] holds (design 0.4-VS1 §3).
  struct VariantField - One extraction a scan decodes from a variant column: Spark's
  struct VariantRequest - The extractions of one variant column (design 0.4-VS1 §3): the scan
  const VARIANT_PLACEHOLDER_FIELD - The struct field name of a request with no extraction (Spark's
  fn may_raise - Whether extracting this field can raise on some row: a strict cast
  fn may_raise - Whether any extraction of this column can raise
  fn output_type - The Arrow type the scan returns for this column: a struct of the
  struct ScanRequest - What a scan reads. Built once per scan by the planner, immutable.
  fn new - Reads `projection` of `table_schema`, with every other field at its
  fn all - Reads every column of `table_schema`.
  fn output_schema - The schema of the decoded batches: the projection of `table_schema`
  fn project_schema - The schema holding exactly the fields named by `paths`: top-level columns
  fn project_batch - `batch` holding exactly the fields named by `paths`, as
runtime_filter/bloom.rs (439 lines): [`RuntimeBloom`]: the Parquet split-block Bloom filter (SBBF) algorithm
  const BLOCK_BYTES - Bytes of one block.
  fn xxh64 - XXH64 with seed 0, Parquet's Bloom-filter hash.
  struct RuntimeBloom - A split-block Bloom filter over 64-bit hashes (see the module docs).
  fn bytes_for - Bytes that hold `items` distinct hashes at false-positive rate `fpp`
  fn with_bytes - An empty filter of `bytes` bytes, rounded up to whole blocks (at
  fn num_bytes - The filter's size in bytes.
  fn insert_hash - Adds `hash`.
  fn union_with - Adds every hash `other` holds: a bitwise OR. `false`, and nothing
  fn pass_rate - The share of random hashes that pass, measured from the bits set:
  fn check_hash - Whether `hash` may have been added (never `false` for one that was).
  fn check_batch - Checks every hash of `hashes`, packed 64 answers a word: answer
  fn from_bytes - A filter over the Parquet-layout bitset `bytes` (see
  fn expected_fpp - The expected false-positive rate after `items` distinct hashes:
  fn to_bytes - The bitset in the Parquet layout (little-endian words, block by
runtime_filter/bound.rs (182 lines): A Top-N bound (design P2-T163, P2-T063): the key of the last row a top-N
  fn top_n_bound - The filter a top-N publishes once row `row` of `column` (of the key
  fn tighter_than - Whether this bound drops rows `other`, a bound of the same filter,
runtime_filter/codec.rs (461 lines): The stable encoding of a [`KeyFilter`] (design P2-T163 "Versioning",
  const FORMAT_VERSION - The encoding's format version.
  const NORMALIZATION_VERSION - The key normalization version (`normalize_key_bytes`).
  fn encode - The filter's stable encoding: a versioned header (format, row
  fn decode - The filter `bytes` encode (see [`Self::encode`]).
runtime_filter/filter.rs (886 lines): [`KeyFilter`]: what a producer learned about its keys (exact min/max,
  struct KeyFilterOptions - What a producer collects (the cost model's decisions and caps).
  enum RangeSide - Which end of a [`KeyFilter`]'s min/max range a producer keeps.
  struct KeyFilterBuilder - One producer's partial knowledge of its keys (one per build driver);
  fn new - A builder for keys of `key_type`, or `None` when that type has no
  fn add - Adds the keys of `column` (of the key type) in the rows `include`
  fn add_hashed - As [`Self::add`], with the routing hash of every row of `column`
  fn heap_bytes - Heap bytes held (what a producer reserves for this partial).
  fn hash_bytes - Heap bytes of the Bloom filter's hashes alone (what
  fn has_hashes - Whether the Bloom filter's hashes are still collected.
  fn options - The options this builder collects under.
  fn past_bloom_cap - Whether the rows collected exceed `bloom_max_items`. Past it a
  fn rows - Non-null keys added, duplicates included.
  fn keep_hashes_past_cap - Called by an owner that keeps the fixed filter of
  fn is_drained - Whether some hashes went to a filter outside this builder.
  fn drain_hashes - Takes the hashes collected since the last call, for the caller to
  fn drop_hashes - Drops the Bloom filter's hashes and keeps the distinct keys (the
  fn drop_bloom - Keeps only what costs almost nothing (a failed reservation): no
  fn merge - Merges another partial of the same filter.
  fn finish - The filter: its row form picked by the distinct key count (see
  fn finish_with - As [`Self::finish`], for a builder whose hashes were
  struct KeyFilter - What a producer knows about its keys (see the module docs). Immutable
  fn key_type - The key type values are compared in.
  fn is_empty - No non-null key can match: every row whose key is not NULL can be
  fn key_count - Non-null keys the producer stored, duplicates included. For a merged
  fn nulls_pass - A NULL key can match (a null-safe key with a NULL build key).
  fn has_range - Whether the filter has a min/max range.
  fn value_count - Distinct keys held as the statistics `IN` list, if any.
  fn bloom_bytes - The Bloom filter's size in bytes, if the row form is one.
  fn exact_rows - Whether [`Self::evaluate`] keeps exactly the rows whose key is one of
  fn form - The row-level form.
  fn row_cost_ns - Estimated cost of testing one row, in nanoseconds (see the row
  fn heap_bytes - Heap bytes held (what the producer reserves for the published
  fn range_only - The same filter with only its min/max range (a failed reservation
  fn range_scalars - The range as literals of the key type.
  fn value_scalars - The value set as literals of the key type.
  fn evaluate - Whether each row of `column` may match: `false` only for rows the
  fn evaluate_keys - As [`Self::evaluate`], over keys already normalized: one range pass
  fn lower - The filter as a predicate on `column` of type `column_type` (both at
runtime_filter/form_tests.rs (693 lines): Row forms chosen by build size (P2-T163 part 2): every form keeps every
runtime_filter/hash.rs (162 lines): The row hash `h` of one key column: XXH64 with seed 0 of the key's
  enum RowHash - The named, versioned row hash a filter's hashed forms are built with.
  const CURRENT - The hash runtime filters use today.
  fn id - The stable id written to a serialized filter.
  fn from_id - The hash with stable id `id`.
runtime_filter/key.rs (502 lines): Key normalization: the one path by which a join build hashes and
  fn supported_key_type - Whether `t` can be a runtime filter's key type.
  fn widens_to - Whether every value of `from` converts to a distinct, equal value of
  struct NormalizedKeys - The values of a column normalized to a key type, with its nulls: see
  fn normalize_key_bytes - `array` normalized to `key_type` (see the module docs), or `None` when
  fn len - Rows.
  fn is_empty - Whether there are no rows.
  fn is_null - Whether row `i` is NULL.
  fn hashes - The row hash `h` of each row ([`RowHash`](super::RowHash): XXH64 of the
runtime_filter/member.rs (649 lines): The row-level form of a [`KeyFilter`](super::KeyFilter), chosen at
  const SMALL_SET_MAX - Most distinct keys compared without hashing.
  const EXACT_SET_MAX - Default for the most distinct keys an exact hash set holds
  enum FilterForm - The row form a filter holds, for `EXPLAIN` and tests.
runtime_filter/merge/tests.rs (235 lines): `KeyFilter::merge`: a superset of every input's keys, commutative and
runtime_filter/merge.rs (169 lines): [`KeyFilter::merge`]: the filter of a producer of several partitions,
  fn merge - The filter of the union of `self`'s and `other`'s keys (see the
  fn merge_into - [`Self::merge`], taking `self` as the accumulator of a fold over many
runtime_filter/mod.rs (463 lines): Runtime filters (design P2-T163): what a producer — a hash join's build
  struct FilterId - A runtime filter's id, unique within its query (`EXPLAIN` prints it).
  enum DisabledReason - Why a filter applies nothing.
  enum FilterSnapshot - One published state of a filter. Immutable.
  struct Published - A snapshot with the generation it was published as: they travel
  struct FilterStats - Counters of one filter, summed over its consumers (`EXPLAIN ANALYZE`).
  struct FilterCounts - A copy of [`FilterStats`].
  fn add_rows - Rows tested and dropped at the row stage.
  fn add_unit - A unit of `bytes` pruned.
  fn add_split - A split skipped before its file was opened.
  fn counts - The counters so far.
  struct RuntimeFilter - A filter shared by its producer and consumers (see the module docs).
  fn new - A pending filter on the table column `target`, comparing in
  fn id - The id.
  fn target - The table column the filter applies to.
  fn key_type - The type keys are compared in.
  fn stats - The counters.
  fn generation_hint - The latest published generation: a cheap "changed?" probe only.
  fn published - The current snapshot with its generation.
  fn publish - Publishes `snapshot` as the next generation and returns it, unless
  fn tighten - Publishes `keys` as the next generation if it is tighter than the
  fn abandon - Publishes [`FilterSnapshot::Disabled`] if nothing was published yet
  struct ScanFilter - A runtime filter as one scan level sees it: the filter and the column it
  fn new - `filter` at the table level of `table`: `None` when its target is
  fn at - `filter` applied to `column` (a file-level view), with its own cache.
  fn filter - The filter.
  fn column - The column at this level and its type (`None`: missing, all NULL).
  fn current - The current snapshot's knowledge, if it has any.
  fn is_tightening - Whether this is a bound that keeps tightening (a top-N's), not a
  fn generation - The generation [`Self::current`] and [`Self::predicate`] are of.
  fn predicate - The current snapshot as a predicate on this level's column (see the
  fn drops_everything - Whether no row can pass: the producer has no key and NULLs do not
  fn evaluate - Whether each row of `column` (this level's column) may pass; `None`
runtime_filter/side_tests.rs (249 lines): One-sided ranges ([`RangeSide`]): a bound from a join's comparison
runtime_filter/sync.rs (15 lines): Synchronisation primitives of the publication protocol, swapped for
runtime_filter/tests.rs (896 lines): Runtime filter tests: key normalization across types, the builder's
scan.rs (1026 lines): [`ScanStream`]: the framework's read loop for one split of one file —
  struct ScanOptions - Per-scan settings.
  fn skips - Whether these options skip a file that failed with `e`: a corrupt file under
  fn from_config - The settings in session config `c`.
  fn for_read - The settings of one read: session config `c`, with the read's own
  struct ReadStats - What one stream's reads cost, for `EXPLAIN ANALYZE` and the profile.
  fn add - Adds `o` (streams of one scan).
  struct ScanStream - Reads one split of one file (see the module docs).
  async fn open
  async fn next_batch - The next batch in the table schema, or `None` at the end of the split.
  fn with_gate - Shares units' working sets with the query's other streams through
  fn serving_from - The same stream taking the ranges `held` holds of its file from
  fn recording_into - The same stream keeping a copy of every range it fetches in `into`,
  fn with_turn - Waits for a gate share with `turn` (its driver's turn in an ordered
  fn park - Marks this stream's gate share parked while its driver waits for an
  fn overcommitted - Bytes of decode working sets that ended a unit over-committed
  fn gate_wait_ns - Nanoseconds this stream waited for its decode share (another
  fn release_prefetch - Drops prefetched bytes and returns the bytes released.
  fn reserved - Bytes reserved now.
  fn read_stats - What this stream's reads cost so far.
  fn metrics - The decoder's counters.
  fn row_filter_measured - What this stream last measured for its row-level filter
  fn mapper - The mapper of this file (`None` when the file was skipped).
  fn io - Shared, for adapters that need the scheduler.
  fn file - The file being read.
scan_gate/tests.rs (667 lines): The scan gate with Parquet streams: shares, admission, over-commit and
scan_gate.rs (606 lines): [`ScanGate`]: the decode working sets of one query's scan streams
  struct ScanTurn - Whether a stream's driver holds an ordered result's turn (module docs,
  fn new - A turn that is off.
  fn set - Sets the turn; one that comes on wakes the stream waiting with it.
  fn is_on - Whether the turn is on.
  struct ScanGate - See the module docs.
  fn new - A gate whose shares are reserved in `pool` and together stay within
  fn bytes - Bytes of all shares.
  fn active - Streams holding a share.
  fn reserved - Bytes of the shares reserved in the pool.
  fn overcommitted - Bytes of shares held without a reservation so far (taken while the
  fn revoked - Bytes of shares the arbitrator revoked so far, in total.
  fn unreserved - Over-committed bytes held now: in use by decoders, not reserved in
  fn peak_unreserved - The most over-committed bytes held at once so far: the most the
schema_map.rs (1642 lines): The shared [`SchemaMapper`]: schema evolution and case rules, once for
  const FIELD_ID_KEY - Arrow field-metadata key of a field id (Parquet's, as arrow-rs reads it).
  struct SchemaMapper - Maps a table-level request to one file and its batches back (see the
  fn new - Resolves `req` (table level) against `file_schema` of the file
  fn output_schema - The schema of mapped batches: the table-level output, nullable.
  fn file_output_schema - The schema decoders must produce for [`Self::file_request`].
  fn file_request - The file-level request: file names, nested pruning, the predicate
  fn map_predicate - `expr` (table level) in the file's names and types, weakened where it
  fn map_batch - A decoded batch (in [`Self::file_output_schema`]) in the table's
  fn has_field_ids - Whether any field of `fields`, at any depth, has a field id (a file
shown_path.rs (42 lines): Paths as Spark's messages and metadata columns print them.
  fn scan_path - The path as a scan's error prints it, from [`FileRef::display_path`](crate::FileRef::display_path):
  fn uri_path - Quotes a path as `java.net.URI` does: unreserved and path punctuation
split/tests.rs (413 lines): Split planning against partitions Spark 4.2 planned
split.rs (320 lines): Spark's file-split planning, reproduced exactly (the partition count is
  struct SplitConfig - Split-planning settings.
  fn from_config - The settings in `c`; `worker_slots` is the parallelism when neither
  struct SplitFile - One listed file.
  struct FileSplit - A byte range of one file.
  struct FilePartition - The splits one task (distributed) or morsel (embedded) reads, in order.
  fn max_split_bytes - Spark's `maxSplitBytes` for `files`.
  fn plan - Plans the partitions of a scan of `files` (in listing order).
  const MORSELS_PER_DRIVER - Morsels a scan cuts per driver: enough that a driver which finds its
  struct MorselSplit - A piece of a split, as one morsel reads it.
  fn morsel_bytes - The morsel size for `partitions` read by `drivers` drivers:
  fn morsels - The morsels drivers claim for `partitions`: each partition's splits in
  struct KeptUnit - A unit that pruning keeps, as [`pruned_morsels`] weighs it.
  fn pruned_morsels - The morsels for `partitions` once pruning is known, so that drivers
stats.rs (431 lines): Statistics and sound pruning.
  enum Precision - A value that is exact, an estimate or bound that must not be used for
  fn exact - The value if exact.
  fn value - The value, exact or not.
  fn to_inexact - The same value, demoted to an estimate.
  struct ValueBytes - The decoded bytes of a byte-array column's non-null values and how many values they are
  const fn add - Both units' bytes and values.
  fn mean - The mean bytes of a value; `None` without values.
  struct ColumnStatistics - Statistics of one column (a leaf or a top-level column).
  struct FileStatistics - Statistics of a file or of a unit of one. Formats without statistics
  fn new - Statistics of `path` with every value unknown; set the fields on the
  fn with_rows - Statistics with a row count and nothing else known.
  fn unknown - Nothing known.
  fn column - The statistics of `path`, if known.
  enum TriState - A three-valued answer about the rows of a unit.
  fn prune - Whether `expr` holds for all, none or some rows of the unit described by
take.rs (335 lines): Reading rows by position (design P2-T182 §2.1, P2-T063 §3): [`take`] for
  struct TakeRequest - The rows of one file to read.
  fn new - Reads `rows` (in any order, with repeats) of `file`.
  struct TakeStream - The batches of a [`take`], in position order, each ending in
  async fn next_batch - The next batch.
  fn with_gate - The same read, sharing the query's decode budget with its scans.
  fn stream - The scan's reader, once something was to be read.
  async fn take - Opens a read of `req`'s rows. An empty request reads nothing, not even
  struct RowFile - The encoded [`FileRef`] a row id carries: bytes, so it crosses any
  fn encode - `file` as bytes.
  fn decode - The file in `bytes`.
tests/field_ids.rs (81 lines): Field-id mapping of files without ids: Iceberg's positional fallback
tests.rs (1976 lines): Unit tests of the request, statistics, options and schema-mapping types
text/codec.rs (743 lines): Hadoop compression codecs of the line-oriented sources (CSV, JSON, text),
text/codec_tests.rs (432 lines): Tests for the compression codecs of text files: round trips, concatenated members, size limits and corrupt input.
text/datetime.rs (590 lines): Dates and timestamps as text for the text formats: the session time
text/drive.rs (125 lines): Drives one partition of a text format's schema inference: CPU work on the
text/format_codec_tests.rs (324 lines): CSV, JSON and text files in Hadoop codecs, through the `FileFormat`
text/mod.rs (858 lines): What the line-oriented text formats share (CSV, JSON lines, `text`):
  struct TextMetadata - The metadata of a file without a footer: its size.
text/reader.rs (486 lines): Sans-IO readers of text files: lines of a split ([`LineReader`]) and
text/reader_tests.rs (309 lines): Tests for [`LineReader`] over a compressed stream cut at every kind of
text/tests.rs (284 lines): The text formats' shared readers and charsets.
text/time_golden.rs (348 lines): The CSV and JSON readers' `TIME` columns against a real Spark 4.3.0 run
text_format/convert.rs (19 lines): The one `value` column of the `text` format, read and written.
text_format/decode.rs (319 lines): The `text` decoder: lines (or a whole file) into the single `value`
text_format/encode.rs (93 lines): The `text` encoder: one string column into lines.
text_format/infer.rs (33 lines): The `text` schema: always one nullable `value` string column, as in
text_format/mod.rs (130 lines): Spark's `text` format: [`TextFormat`], lines (or a whole file) into one
  struct TextFormat - Spark's `text` format (see the module docs).
text_format/options.rs (84 lines): The options of the `text` format (Spark's names and defaults) and the
text_format/tests.rs (555 lines): The `text` format against lines and whole files: splits, encodings,
write.rs (696 lines): [`FileWriter`]: the framework's write loop for one task — encoder bytes
  fn spark_file_name - Spark's data file name: `part-<task:05>-<job uuid>-c<file:03><suffix>`,
  fn spark_bucketed_file_name - Spark's bucketed data file name:
  fn bucket_id_of_file_name - The bucket id in a data file name (Spark's `BucketingUtils.getBucketId`, regex `.*_(\d+)(?:\..*)?$`): the digits
  fn effective_job_uuid - The job-id segment of a task's file names: `base` for attempt 0 (names
  struct WriteOptions - Settings of one task's writer.
  struct WrittenFileInfo - One file written.
  struct FileWriter - Writes one task's output files (see the module docs).
  fn new - A writer of `schema` in `format`, holding encoder memory in `mem`.
  fn new_bucketed - [`Self::new`] for a write that [`Self::bucketed_by`] `bucket` will make bucketed: the
  fn bucketed_by - Makes the output bucketed: `column` of the input holds each row's bucket id (an `Int32` in `0..n`), the
  fn store - The store this writer writes to, held (see [`IoContext::pin`]).
  fn sharing_file_numbers - This writer numbering its files from `counter`, shared with the other
  fn stopping_on - This writer stopping once `flag` is set: [`FileWriter::write`] then
  async fn write - Writes `batch`, rolling over to new files as needed.
  async fn finish - Ends the last file; returns every file written.
  async fn abort - Abandons the write: the open upload is aborted and the files already
xml/infer.rs (420 lines): Schema inference for XML (`schema_of_xml` and the data source): the inferred type of every element, merged across records.
  fn schema_of_xml_ddl - The DDL `schema_of_xml(xml[, options])` returns (Spark's
  struct InferAcc - The schema the XML data source infers from records, one at a time (so a
  fn new - An accumulator under the options `pairs`.
  fn add - Adds one record; `false` when it is not a document (it adds only the
  fn add_malformed - Notes that a record was not a document (one the file's markup broke).
  fn finish - The DDL of the merged type; with `corrupt` and a malformed record
  fn infer_rows_ddl - The DDL of the schema the XML data source infers from `rows`, the text of
xml/mod.rs (1763 lines): XML documents into structs and back: the record reader, converter, writer and schema inference
  struct XmlEnv - The session settings reading and writing depend on.
  struct XmlReader - A reader of one XML document per row into a struct column.
  fn new - A reader of `fields` under the options `pairs` of `func`.
  fn with_read_fields - Reads the values by `tagged`, the same fields with their Spark type tags (a nanosecond
  fn corrupt_column - The name of the column that receives a malformed record's text.
  fn check_types - Fails for a field type the reader cannot hold.
  fn read - The struct column of the documents in `docs`.
  struct XmlWriter - A writer of a struct column as one XML document per row.
  fn new - A writer under the options `pairs` of `func`.
  fn write - The documents of the rows of `rows` (a NULL row is a NULL document).
  fn indented - Whether the elements are indented (the `indent` option is not empty).
  fn write_at - As [`Self::write`], each row's element starting at nesting `depth`:
xml_format/charset.rs (115 lines): The text of an XML file: its charset (a byte order mark, else the XML
xml_format/decode.rs (280 lines): The XML decoder: the whole file is read, split into records and each
xml_format/encode.rs (148 lines): The XML encoder: a declaration, the root element and each row as one
xml_format/env.rs (51 lines): The session settings the XML reader reads, from the format options.
xml_format/infer.rs (120 lines): The schema of XML files: every record of every file read as
xml_format/mod.rs (132 lines): Spark's `xml` data source: [`XmlFormat`]. Files are read whole (not
  struct XmlFormat - Spark's `xml` format (see the module docs).
xml_format/options.rs (311 lines): The options of the `xml` format (Spark's names) and the name/value pairs
xml_format/records.rs (140 lines): Splits the text of an XML file into its records: the elements named
xml_format/tests.rs (255 lines): Unit tests of the record splitter, the charset and the root tag.
