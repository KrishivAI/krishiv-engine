# krishiv-kernels: full map

Read on demand; not loaded with [`CLAUDE.md`](CLAUDE.md), which has one line per entry. Find an entry by file name.

## Layout (kernel specialization framework, P2-T020)
- `vector` (P3-T076): `vector_inner_product`/`l2_distance`/`cosine_similarity`/`l1,l2,inf` norms over `&[f32]`, bit for bit Spark 4.2.1's `VectorFunctionImplUtils` (blocks of 8 summed left to right, then added to the accumulator, `float`, no FMA, no reassociation). Goldens: `tests/fixtures/spark-4.2.1/vector-goldens.json` (`crates/krishiv-session/tests/vector_goldens.rs`). 4.3.0 accumulates in `double`: a separate kernel set once a 4.3 profile exists.
- `kmeans` (ai-index-1): `train` (k-means++ over the first `16 * k` rows, then rounds of assign and average) and `assign` (nearest
  centroid), for the lists of an IVF-flat AI index. Not Spark-observable, so `squared_l2` sums 16 lanes and is **not** `vector`'s
  order; a score shown to a user comes from `vector`. **The thread count never changes a bit of the result**: a row's list depends on
  that row only, and one thread sums a whole list in row order (`sum_lists`), so never split a list's sum between threads.
  `spherical` wants rows scaled by `normalize`. An empty list takes the farthest row of the largest list. `stop` is asked every 256
  rows and once per seeded centroid. `train_bytes` is what a caller reserves next to the sample. Tests `src/kmeans/tests.rs`,
  `reference::centroid_distances` in `tests/props.rs`; bench `kmeans`.
- `policy` (4 overflow policies as ZSTs), `ops` (`Operand`, `BinaryOp`), `dispatch` (`Target`, `KernelCtx`; `KRISHIV_KERNEL_TARGET`
  caps `Target::best` for the whole process, read once, only ever lowering it: `Target::cap_from_env`, `tests/target_cap.rs`).
- `chunk`: the generic 64-row chunk engine; monomorphs `<L_SCALAR, R_SCALAR>` × policy, chosen once per batch. No
  has-nulls axis (compute-through-nulls makes it ~1.0x); `specialize` is the opt-in `const NULLS` axis for kernels
  whose work changes with NULLs (division, strings).
  A `LaneOp` reports a `Fault` (overflow, divide-by-zero); the policy maps each fault to wrap / NULL / raise.
- `Dispatch` (sealed): `KernelCtx` picks the CPU target at run time (three clones of each loop, plus scalar-operand
  loops); `Baseline` runs the build-baseline loop only, a scalar repeated into an array (one loop per kernel), for
  one-row/constant evaluation such as plan-time folding. Dispatching entry points take `ctx: &impl Dispatch`.
- `unsafe_dispatch` and `unsafe_utf8`: the only `unsafe` (`unsafe_dispatch`: calling `#[target_feature]` clones; `prefetch_read`, the hash tables' software prefetch; `unsafe_utf8::string_array`: a string array from a value buffer checked once with `simdutf8` (the whole buffer UTF-8, every offset a character boundary, offsets within the values, nulls one per value: a superset of arrow-array 60.x `try_new`'s checks) then built with `new_unchecked`; the row decode's string columns, krishiv-exec `rows/layout.rs` `ByteValues`); `xtask source-guard` rejects `unsafe`
  in any other file here and `xtask budgets` counts unsafe sites.
- `version`: the Spark version profile (`KernelCtx::with_spark_version`); error classes/messages differ by version.
- Kernels: `integer` (tinyint..bigint `+ - * %`, bigint `div`, unary `-`/`abs`), `decimal` (`+ - * / % div`, unary; Spark result types
  `result_type` incl. allowPrecisionLoss; exact `+ - *` on 128/64-bit lanes, the rest exact in 128 then 256 bits, HALF_UP),
  `float` (`+ - * / %`, unary), `compare` (`= != < <= > >=` for primitives incl. date/timestamp/decimal with Spark
  float order, strings/binary in byte order (a column against a literal or another column runs on arrow-ord; same order), booleans; `null_safe` builds `<=>` from `=`), `cast` (Spark CAST on Arrow
  carriers: integral/float/decimal, string and number -> boolean (a date or timestamp to boolean is still `KRISHIV_UNSUPPORTED_FEATURE`; Spark's legacy mode gives non-zero / NULL), string -> integral/decimal/float/date, date/timestamp/timestamp_ntz, all -> string;
  `CastMode` Ansi/Legacy/Try; session zone via `TimeZoneRules`, `FixedOffset` only here; parsers in `cast/text.rs`). Dividing lanes keep a per-row flag word so NULL slots with a zero divisor never take
  the slow path (measured: `div` with 10% NULLs 302 -> 262 µs, = the no-NULL time; decimal `/` with 10% NULLs is
  1.08x of the 90%-rows bound, so no kernel takes the `by_nulls` axis: below the 1.2x bar).
- `string` (P2-T023a): Spark string functions on `Utf8`/`LargeUtf8` (and `Binary` where Spark defines them): `upper`/`lower`
  (ASCII fast path; Unicode data keyed by `SparkVersion`: the 56 Unicode 17 additions are unmapped before 4.2; std maps only
  the code points of `string/case_table.rs`, generated from the Spark 4.2 fixture by `tests/scripts/gen_case_table.py`, so a
  toolchain with newer Unicode data does not change the output),
  `char_length`/`byte_length`, `trim` (spaces only by default), `match_str`/`match_binary` (`startswith`/`endswith`/
  `contains`), `replace`, `mask` (classes `Lu`/`Ll`/`Nd` from the generated `string/mask_table.rs`, `tests/scripts/gen_mask_table.py`; a supplementary scalar is two other units, as in Spark), `pad`/`pad_binary`, `substring`/`substring_binary`, `concat`, `like` (`string/like.rs`:
  a column against a literal pattern is validated by `LikePattern::compile` (Spark's escape errors, only for a non-NULL row), rewritten by `to_arrow_pattern` and run on arrow-string; a per-row pattern, or a pattern arrow-string refuses (its regex size limit), runs on the in-house matcher: literal-shaped patterns take string comparisons, the rest a linear backtracking matcher)
  and `split_literal` (`string/split.rs`: delimiters without regex metacharacters; a regex delimiter is
  `KRISHIV_UNSUPPORTED_FEATURE` until the regex engine). Operands are columns or literals (`StrOperand`, `BinOperand`,
  `Operand<Int32Type>`); NULL rows are skipped, so these kernels have no has-nulls axis. Output offsets are checked.
  `string/chars.rs` adds the character-level functions (`ascii`, `chr`, `right`, `repeat`, `space`, `reverse`, `initcap`, `translate`,
  `locate`, `substring_index`, `split_part`, `find_in_set`, `overlay`, `levenshtein`, `soundex`, `luhn_check`, `mask`, `quote`, `elt`,
  `concat_ws`, `bit_length`) and `string/codec.rs` the encodings (`base64`/`unbase64` as Java's MIME codec, `to_binary`, `encode`/`decode`
  for Spark's seven default charsets, the UTF-8 validators of `binary`, `url_encode`/`url_decode`); a kernel needs a column operand, the
  binding repeats an all-literal call over one row.
  Spark 4.3 adds `string/base32.rs` (`to_base32`/`from_base32`: Commons Codec's lenient Base32, never an error on decode),
  `string/similarity.rs` (`jaro_winkler_similarity` over UTF-16 code units, Commons Text's algorithm, prefix bonus 0.1 x at most 4),
  `variant/edit.rs` (`variant_insert`/`variant_set`/`variant_delete`/`variant_array_append`/`variant_strip_nulls`: a path walk that
  writes the edited copy through `VariantWriter`, `VARIANT_PATH_TYPE_MISMATCH` / `VARIANT_DUPLICATE_KEY` as `EditFailure`) and
  `json/table.rs` (the kernels `JSON_TABLE` lowers to: row texts, a column's value or existence in a row text; numbers print as
  Java's `BigDecimal.toString`), and `math/round.rs` `ceil_floor_to_long_checked` (ANSI `ceil`/`floor` of a double raise
  `ARITHMETIC_OVERFLOW` outside `bigint`).
  Known approximations (Spark's defaults apply; the switches are not read): `initcap`/`mask` use the toolchain's Unicode data
  (pinned by `toolchain_unicode_is_pinned`), `encode`/`decode` take the legacy charset/coding switches as `CharsetOptions` (`encode_with`/`decode_with`; the SQL layer does not pass them yet), `base64` always chunks,
  `split_part`/`substring_index` with `Int.MIN` return the algorithm's value where the JVM raises, and `unbase64` of rejected text is
  `KRISHIV_INVALID_BASE64_INPUT`.
- `hash` (P2-T027): `hash` (Murmur3 x86_32, seed 42; the tail bytes are mixed one sign-extended byte at a time, as Spark does), `xxhash64`
  (XXH64, seed 42; `hashInt`/`hashLong` written out), `md5`/`sha1`/`sha2`/`crc32` (`hash/digest.rs`; CRC table in-house, digests from
  RustCrypto). `hash`/`xxhash64` take any number of columns of any type and chain per row (NULL leaves the hash unchanged; arrays hash
  their elements, structs their fields, maps each key then value). A column is resolved to a `Col` plan once, rows only match on the variant. The
  analyzer's MAP rejection (`DATATYPE_MISMATCH.HASH_MAP_TYPE` without `spark.sql.legacy.allowHashOnMapType`) is made by `krishiv-functions` `registry/hashing.rs` at analysis.
  A calendar interval (the `krishiv_types::calendar` struct carrier) hashes microseconds, then months, and skips days, as Spark's
  codegen path does before 4.3; `hash_interpreted`/`xxhash64_interpreted` hash the days between the two (the `hash`/`xxhash64`
  functions under the 4.3 profile, and `approx_count_distinct` on every version). Unsupported types (dictionary, 256-bit decimal, time of day, a raw month-day-nano interval) are `KRISHIV_UNSUPPORTED_FEATURE`.
  `hash/java_decimal.rs`: `java_decimal_hash`, Spark's `Decimal.hashCode` (Scala's `BigDecimal.hashCode`), for the ties of `mode`.
  `hash/routing.rs` (P2-T175) is not a Spark function: the engine's seedless routing hash `H_kg` version 1 (XXH64 seed 0 of
  the normalized little-endian key bytes, folded over several columns from `FOLD_INIT`; carrier-independent: dictionary,
  view, offset and narrow-decimal carriers hash as their values), key groups (top 12 bits) and key-group-range
  partitioning (`partition_of`, `key_group_range`, `radix`); `routable` names the key types it hashes (the
  fragmenter checks them per exchange). Version 2 (`hash/routing/nested.rs`) adds `time`, array, map and struct keys and
  is version 1, bit for bit, on every other key; `key_group_version` says which version a key needs, and a plan names
  version 2 only for such a key. It is a format: `tests/routing.rs` and `tests/routing_nested.rs` pin golden vectors, and
  a change is a new version and a new plan-codec feature, never an edit.
- `map` (P2-T029): the map functions over `MapArray`/`ListArray`/`StructArray` (offsets and child values, never
  boxed): `map`, `map_concat`, `map_contains_key`, `map_keys`, `map_values`, `map_entries`, `map_from_arrays`,
  `map_from_entries` and `str_to_map`. Keys compare with Spark's equality and hash with the observable Murmur3
  (NaN equals NaN, `-0.0` equals `0.0`); a null key is `NULL_MAP_KEY`, a repeat `DUPLICATED_MAP_KEY` under
  `EXCEPTION` and last-wins under `LAST_WIN`.
- `datetime` (P2-T025a): `date_add`/`date_sub` (Java `int` wrap, ANSI or not, as Spark; `try_*`: NULL) and `date_diff` (ANSI: `ARITHMETIC_OVERFLOW` past the `int` range; legacy: wrap; `try_*`: NULL),
  field extraction (`DatePart`: `year`, `month`, `day`, `extract`/`date_part` incl. ISO week and `SECOND` as
  `decimal(8,6)`), `date`/`timestamp` ± interval (`date_add_months` clamps the day; `timestamp_add_day_time` adds whole
  days as calendar days in the zone and keeps the start's offset in a DST overlap, like `ZonedDateTime.plusDays`), and
  `current_date` from the query-start instant. The calendar functions live in `datetime/calendar.rs`: `monthname`/`dayname`,
  `unix_date`, `last_day`, `next_day` (`ILLEGAL_DAY_OF_WEEK` under ANSI, NULL without; the two-letter names and the lack of
  trimming are assumed, unverified against a Spark run), `trunc`/`date_trunc` (`TruncUnit`:
  Spark's unit names and aliases; an hour or a day is assumed to keep the start's offset in a DST overlap, the date levels start the local
  day), `months_between` (31-day months, whole months for equal or last days; the time of day in whole seconds counted from the
  instant the local day starts is matrix-pinned in UTC and assumed across DST), `make_date` (`DATETIME_FIELD_OUT_OF_BOUNDS.WITH_SUGGESTION` (`.WITHOUT_SUGGESTION` from 4.3) with the `java.time` message under
  ANSI, NULL without) and the zone conversions `from_utc_timestamp`/`to_utc_timestamp`/`convert_timezone` (`Zones`: one zone, or
  one per row with `None` for a NULL zone; `DATETIME_OVERFLOW` under ANSI, NULL without, like `next_day`'s bad name and
  `make_date`'s bad field). `last_day`/`next_day` int-wrap at the range ends is assumed, unverified against a Spark run
  (no golden or matrix cell reaches it). Field accessors (`dayofweek`, `weekday`, `hour`, ...) are `extract_date`/
  `extract_timestamp` with a `DatePart` (`extract_timestamp` keeps its pre-existing always-raise convention). Zones come in as `TimeZoneRules`, resolved by the
  caller through `datetime/zone.rs` (`resolve_zone`: fixed offsets without the database, region and short ids against
  `jiff`'s bundled TZDB; unknown ids are `INVALID_TIMEZONE`). The pattern batch functions live in `datetime/format.rs`
  (`format_timestamps`, `parse_timestamps`/`parse_dates`/`parse_ntz` over Arrow arrays, `seconds_to_timestamps` for
  numeric `to_timestamp` input): NULL rows are skipped, parse failures are `CANNOT_PARSE_TIMESTAMP` with `fail_on_error`
  and NULL without (`DATETIME_OVERFLOW` past the microsecond range either way, as Java's `ArithmeticException`
  escapes even `try_to_*`), pattern errors always raise. The cast module also
  parses `string -> TIMESTAMP[_NTZ]` (`cast/timestamp.rs`: the full Spark grammar, region ids resolved against the bundled database; a bare
  time of day is `KRISHIV_UNSUPPORTED_FEATURE` until the query clock reaches the kernels).
- `math` (P2-T026): the `double` functions (`UnaryFn`/`BinaryFn`: `sqrt` .. `signum`, `pow`, `atan2`, `hypot`, `log`; pure-Rust `libm`
  plus the fdlibm ports of `math/fdlibm.rs` for `cbrt`/`log10`/`hypot`/`acosh`/`tanh`/`atan2`, so results do not depend on the CPU or libc;
  `asinh`/`acosh` follow the `SparkVersion`), `round`/`bround`/`ceil`/`floor` (`math/round.rs`: integral with ANSI overflow, `double` through
  the shortest decimal text like `BigDecimal.valueOf`, exact decimals with `round_decimal_type`, `ceil`/`floor` of doubles to `bigint`),
  `pmod` (`math/pmod.rs`: Java `int`/`long` wrap in `(r + n) % n`), `greatest`/`least` (`math/extremum.rs`: NULLs skipped, NaN greatest,
  `-0.0 == 0.0`). The module docs list which functions are bit-identical to Spark's JVM results and the share of inputs where
  `sin`/`cos`/`tan`/`ln`/`log10` differ in the last bit (the JVM's intrinsics are not fdlibm); `tests/math_differential.rs` in
  `krishiv-testkit` holds that bound.
- `float_sum` (P4-T049, ADR 0017 update 2026-10-17 item 1): FP SUM/AVG accumulators for weighted (incremental) inputs, not the batch path. `ExactSum`: fixed-point superaccumulator (36 signed 128-bit limbs of 64 bits, bit 0 = 2^-1074, normalised on read/merge), weighted NaN/+Inf/-Inf counts, any `i64` weight, one round-to-nearest-even read (an exact zero is `+0.0`, as Spark's `0.0 + x`); `CompensatedSum`: Neumaier for insert-only inputs (refuses weight <= 0); `SumStrategy::for_input` picks from the plan, `float_aggregate_class` names the linear (SUM/AVG) and recompute (VAR/STDDEV/moments) aggregates. Oracle in the tests: Shewchuk partials with `math.fsum` rounding.
- `bm25` (`design/lance.md` section 8): the Okapi BM25 score of a text match over plain numbers, for every full-text index
  (Lance, the AI index). `idf` is `ln(1 + (n - df + 0.5) / (df + 0.5))`, never negative. A loop builds one `Bm25Term` per query term and
  calls `score(term_freq, doc_len)` per document; `max_score` bounds it for top-k skipping. No NULLs, no Lance types, not Spark-observable.
- `pq` (AI index, version 2): `ProductQuantizer` over a stored codebook; `train` takes the clustering as a closure, `encode` writes one
  byte per part, `l2_table`/`inner_product_table` give a `DistanceTable` whose `estimate` ranks codes. Estimates choose candidates only.
- `rank_fusion` (AI index, version 2): `reciprocal_rank_fusion` of weighted rankings, ties by item, for hybrid search.
  Contradictory or missing statistics give a finite score, never NaN; `Bm25Params::new` refuses constants out of range.
- `binary_style`: `spark.sql.binaryOutputStyle` printing (`write`/`render`) and Spark 4.1+'s `getBinaryParser` read-back (`parse`: lenient Java decoders, `None` is a miss; source-derived, no Spark run yet).
- `string/collation_key.rs` (ADR 0043): the collation key of a string (`UTF8_LCASE` is Spark's `lowerCaseCodePoints`, checked for every code point
  against `tests/fixtures/spark-4.2.0/collation-lowercase.json`; `_RTRIM` drops trailing `U+0020`) and of nested values; a type that does not
  describe the column is `INTERNAL_ERROR`. Oracle `reference::collation_key_lists`, property `collation_key_matches_reference`, bench `collation_key`.
- `variant/shred_schema.rs`: `ShreddedType` and Spark's shredding-schema inference, two algorithms (4.1/4.2 `Rules::Fold`, 4.3 `Rules::Tree`); goldens from real Spark in `tests/fixtures/parquet/variant-shredding-inference/`, checked by krishiv-io `parquet/variant_shred_tests.rs`.
- `space_filling.rs`: Z-order (interleaved bits) and Hilbert keys of fixed-width byte columns, byte for byte what Iceberg 1.12 computes; used by the Iceberg connector's `maintenance/curve.rs`.
- `reference`: row-at-a-time oracle for property tests (`tests/props.rs`), the fuzz target (`fuzz/`) and benches.
