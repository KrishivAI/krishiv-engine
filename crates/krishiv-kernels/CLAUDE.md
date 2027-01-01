# krishiv-kernels

**Layer:** L2 (may depend only on crates in L2 or lower; `cargo xtask layering`).  
**Real code arrives:** P2; unsafe kernels: Opus.

## Purpose
Vectorised compute kernels (SIMD) with Spark semantics, Spark-observable Murmur3 (seed 42) and internal fast hashing.

**Before you change a file, read its full entry in `MAP.md`** (`grep -n '<file name>' crates/krishiv-kernels/MAP.md`):
the entries hold rules and limits that the lines here leave out. Add or change an entry there, and its line here.

## Layout (kernel specialization framework, P2-T020)
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- `vector`: `vector_inner_product`/`l2_distance`/`cosine_similarity`/`l1,l2,inf` norms over `&[f32]`, bit for bit Spark 4.2.0's `VectorFunctionImplUtils`
- `policy`, `ops`, `dispatch`: overflow policies, operations, and the CPU target choice (its cap is tested in `tests/target_cap.rs`)
- `chunk`: the generic 64-row chunk engine; monomorphs `<L_SCALAR, R_SCALAR>` × policy, chosen once per batch
- `Dispatch`: `KernelCtx` picks the CPU target at run time
- `unsafe_dispatch`, `unsafe_utf8` and `math/unsafe_trig`: the only modules of this crate with `unsafe`
- `version`: the Spark version profile; error classes/messages differ by version
- Kernels: `integer`, `decimal`, `float`, `compare`, `cast` (its text parsers are in `cast/text.rs`)
- `string`: Spark string functions on `Utf8`/`LargeUtf8`
- `hash`: `hash`, `xxhash64`, `md5`/`sha1`/`sha2`/`crc32`, and `java_decimal_hash` (Spark's `Decimal.hashCode`)
- `hash/routing.rs`, `hash/routing/nested.rs`: the engine's routing hash `H_kg` versions 1 and 2, a format (`tests/routing.rs`, `tests/routing_nested.rs`)
- `map`: the map functions over `MapArray`/`ListArray`/`StructArray`
- `datetime`: `date_add`/`date_sub` and `date_diff`, field extraction, `date`/`timestamp` ± interval, and `current_date` from the query-start instant
- `math`: the `double` functions, `round`/`bround`/`ceil`/`floor`, `pmod`, `greatest`/`least`
- `float_sum`: FP SUM/AVG accumulators for weighted inputs, not the batch path
- `binary_style`: `spark.sql.binaryOutputStyle` printing and Spark 4.1+'s `getBinaryParser` read-back
- `string/collation_key.rs`: the collation key of a string and of nested values
- `string/icu_search.rs`: `replace` and `translate` over ICU collations (`icu_search/off.rs` without `collations-icu`)
- `variant/shred_schema.rs`: `ShreddedType` and Spark's shredding-schema inference, two algorithms
- `bm25`: the Okapi BM25 score of a text match over plain numbers, shared by every full-text index
- `pq`, `rank_fusion`: product quantization of float vectors (codes, distance tables); reciprocal rank fusion of ranked lists, for hybrid search
- `reference`: row-at-a-time oracle for property tests, the fuzz target and benches (`tests/props.rs`, `fuzz/`)

## Key files
Paths are relative to this crate.
- `src/lib.rs` module map and crate docs
- `src/chunk.rs` generic 64-row chunk engine; `src/policy.rs` overflow policies (wrap, NULL, raise)
- `src/dispatch.rs` `Target` and `KernelCtx`; `src/unsafe_dispatch.rs`, `src/unsafe_utf8.rs` and `src/math/unsafe_trig.rs` the only `unsafe` modules
- `src/integer.rs`, `src/decimal.rs`, `src/float.rs` arithmetic kernels; `src/compare.rs` comparisons
- `src/cast.rs` Spark CAST on Arrow carriers; `src/string.rs` string kernels
- `src/hash.rs` and `src/hash/murmur3.rs` Murmur3 (seed 42), `src/hash/xxh64.rs` xxhash64, `src/hash/routing.rs` `H_kg`, `src/hash/java_decimal.rs` `Decimal.hashCode`
- `src/map.rs` map functions over nested arrays
- `src/datetime.rs` date and timestamp kernels; `src/math.rs` double functions, `src/math/fdlibm.rs` ports, `src/math/intel_trig/` the x86-64 `sin`/`cos`/`tan` assembly, `src/math/aarch64_trig.rs` the aarch64 `sin`/`cos`
- `src/space_filling.rs` Z-order and Hilbert sort keys over fixed-width byte keys, bit for bit Iceberg 1.12.0's
- `src/reference.rs` row-at-a-time oracle for property tests

## Extension points
- New kernel: a module with a `reference` oracle entry, a property test in `tests/props.rs`, and a bench in `benches/`.
- New CPU-specific path: the `unsafe` clone goes in `src/unsafe_dispatch.rs` only, with a `// SAFETY:` comment.

## Invariants
- Spark float ordering (NaN, -0.0) in every compare/sort/hash kernel, nested types included.
- Murmur3_x86_32 seed 42 implemented in-house; fast hash (foldhash/xxh3) only where not observable.
- Generics inside kernels; every specialisation is tested against `reference` on every available CPU target.
- A NULL row never raises: overflow flags are masked with the validity word; ANSI errors name the first failing row.
- `#![deny(clippy::arithmetic_side_effects)]`: only explicit `wrapping_*`/`overflowing_*`/`checked_*` arithmetic.
- `unsafe` allowed only in `unsafe_*.rs` modules, each block with `// SAFETY:`; Miri on every PR touching this
  crate (`miri-kernels`; `unsafe_utf8` runs again with `-Ctarget-feature=+avx2,+sse4.2`, since Miri sees no
  run-time CPU features), nightly ASan and differential fuzzing (ADR 0029).
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0008, 0009, 0010, 0011, 0029, 0034

## Tests
`cargo nextest run -p krishiv-kernels --no-tests=pass` · `cargo clippy -p krishiv-kernels --all-targets -- -D warnings`
`KRISHIV_REQUIRE_TARGETS=baseline,x86_64v3` makes a skipped CPU target a test failure (set in CI) ·
`cargo +nightly miri test -p krishiv-kernels` · `cargo bench -p krishiv-kernels` ·
`(cd crates/krishiv-kernels/fuzz && cargo +nightly fuzz run differential -- -max_total_time=60)` ·
`(cd crates/krishiv-kernels/fuzz && cargo +nightly fuzz run string_array -- -max_total_time=60)` (`unsafe_utf8` against arrow's `try_new`: whatever it accepts, `try_new` accepts and builds equal)

## Time zones and datetime patterns
`datetime::resolve_zone` resolves fixed offsets without a database and region ids against `jiff-tzdb` 1.0.0 (IANA 2026f, pinned in `Cargo.lock`) through `datetime::bundled_db`, caching each id per thread. Never `TimeZone::get`: `jiff`'s global database prefers the host's tzdata once any crate turns on `tzdb-zoneinfo` (Vortex does). A region *session* zone is still refused by the CLI; only function arguments and pattern zone fields use regions. In the legacy parser `z` and `Z` read what `SimpleDateFormat` does: `+hhmm`, `GMT[+h:mm]`, or the first name of the JVM's zone strings (`vendored/legacy_zones.rs`, included by `datetime_pattern/legacy_zones.rs`, generated from Spark 4.2.0's JVM by `tests/scripts/gen_legacy_zone_strings.py` + `gen_legacy_zone_table.py`; `tests/legacy_parse.rs` checks every name against Spark) that starts the text, ignoring case, trying the session zone's own row first (`TimeZoneRules::region_id`); no region ids. Numeric fields read any BMP decimal digit. `spark.sql.legacy.timeParserPolicy=LEGACY` is `datetime_pattern/legacy.rs` (`LegacyPattern`, reached through `datetime::TimePattern`): the SQL functions use `SimpleDateFormat` (non-lenient parsing that ignores trailing text; offset fields from `TimeZoneRules::legacy_offset_at_utc`, `java.util.TimeZone`: a region's raw offset before 1900, read in 2400 as the smaller of the January and July offsets). Spark's JSON, CSV and XML options use commons-lang `FastDateFormat` instead, the `fast` flag of the same type (`DateTimePattern::new_fast`, `datetime_pattern/legacy/fast.rs`): a lenient `FastDateParser` (a number run followed by a number takes its letter count of digits, any other skips Java whitespace and takes every digit; `2024-02-30` is March 1; `S` runs scale to a fraction of a second by the pattern's whole `S` count; a value past `int` is no match; text names match the longest first, `a`/`G` also in one letter) and `FastDatePrinter` letters (`y`/`Y` padded to four, `Z` `+hhmm`, `ZZ` `Z`/`+hh:mm`, `ZZZ` `+hh:mm`, a negative week year through commons-lang's digit loop). Goldens: `tests/fast_date_format.rs` (kernel level, fallback off) and `krishiv-functions` `scalar/tests/legacy_fast.rs` (end to end, fallback on), both from Spark 4.2.0 runs; the JSON options (`JsonOptions::from_map_with(.., true)`) carry Spark's LEGACY default patterns, `enableDateTimeParsingFallback` (on under LEGACY: the lenient default grammar, then for a JSON date a day count) and a lazily built reader pattern that matches nothing when Spark could not build it. Known approximations: a `DATE` is read as the instant's day in UTC (the JVM default zone is the host's), zone names come from the `SimpleDateFormat` model's JVM zone strings (not `FastDateParser`'s `getDisplayName` extras), and file readers do not use it.

## Split modules (T193)
Files split to stay under 2,000 lines; the parent file keeps the types and the entry points.
- `json/read/rows.rs` (`from_json`'s row loop, `read_json`, and the second reading of a record whose map caught `timeParserPolicy=EXCEPTION`'s upgrade error inside its value, from a JSON text written from `json/cursor.rs`'s walk: Spark 4.3.0's converters over one shared Jackson cursor, also used by krishiv-io's JSON reader).
- `csv/tests.rs`, `map/tests.rs` (the tests of `csv.rs` and `map.rs`).
- `csv/to_csv.rs` (`to_csv`: `ToCsvOptions`, `struct_to_csv`, re-exported from `csv.rs`).
