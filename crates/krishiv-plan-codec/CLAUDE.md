# krishiv-plan-codec

**Layer:** L4 (may depend only on crates in L4 or lower; `cargo xtask layering`).

## Purpose
The `krishiv.plan.v1` codec (ADR 0003, P2-T173): `PhysicalPlan` to protobuf bytes and back, losslessly. It is the
enforcement of design P2-T171 invariant I1 (plans are pure data) and the wire format the coordinator ships to workers.
`krishiv-plan` stays free of `prost` (its `[forbidden]` rule); `krishiv-exec` has no protobuf either.

## Invariants
- `proto/krishiv/plan/v1/plan.proto` is the schema. `src/proto/krishiv.plan.v1.pb.rs` is **generated, never edited**:
  `cargo run --locked --manifest-path tools/plan-protogen/Cargo.toml -- --write` (CI runs `--check`; no `protoc`).
- Compatibility is by named features (ADR 0040, `src/features.rs`): the header lists the features a plan uses
  (derived from the plan alone), and a reader decodes every plan of its epoch whose features it knows. Add fields
  with new numbers only, `reserved` the number and name of anything removed, never reuse an enum value.
- A construct an older reader would misread or reject unhelpfully needs a feature: one **alphabetically sorted**
  registry line, the arms of `feature_of` (no wildcards, so new variants do not compile until classified), a
  `// feature: <id>` comment on each new proto element (`ignorable` for what an older reader may skip;
  `plan-protogen --check` enforces it against `tools/plan-protogen/baseline.txt`), and `tests/golden/<id>/`.
  New features take legacy level `POST_MIGRATION_READER_VERSION` (6).
- Rolling upgrades (`src/mask.rs`): an `Optimization` feature has a planner setting that avoids it (`mask_of`;
  `exchange_filters` is the fragmenter's, `krishiv_scheduler::FragmentOptions`). `masked_config(config, reader)` is
  the planning config for a cluster whose workers read only `reader` (the intersection a scheduler publishes,
  `Scheduler::reader_features`); ratchet test `plans_for_a_reader_without_optimizations_use_none_of_them`.
  `partial_aggregate` is listed for any partial aggregate under a join, two-phase ones included: released readers compare the header with that rule.
- `format_version` is frozen at 5 and `min_reader_version` is kept for readers that predate features; plans
  without an `epoch` are such older plans and decode by their content. `tests/golden/v1`-`v5` are frozen and
  decode-only; `base/` and the feature directories are byte-exact against the encoder forever.
- Function behaviour is not a codec matter: functions travel by name and registry id (registry version).
- Flat tables with child indices, no recursion in the encoder or decoder; the decoder bounds size, counts and depth
  (`Limits`), and every reference must point to an earlier entry.
- A plan carries `secret(scope, key)` references only (ADR 0038): an inline secret or a URL with credentials fails
  to encode, and error messages never name a value. Only an SDK connector's options may hold one:
  `encode_with_secrets` writes a numbered slot (`OptionValue.task_secret`) and returns the values beside the bytes
  (`TaskSecrets`); `encode` keeps the refusal. `TaskSecrets` never prints, is never stored or logged.
- A connector source takes no table version, and a connector's write target no declared schema or snapshot.
- `PhysicalPlan::guarded` (the E14 security barrier's guarded scans) is coordinator-side and never encoded: access
  policies are enforced at analysis on the coordinator, and their row filters and column masks are ordinary plan
  nodes, so a worker needs no policy provider (test `ratchet` `a_barrier_plan_round_trips_without_its_guarded_scans`).
- A new `PhysNode` variant fails to compile in `encode.rs`, `decode.rs`, `features.rs` and
  `tests/roundtrip.rs` (`variant_of`), and the inventory test fails until a case of it exists; a new case gets its
  golden file with `KRISHIV_BLESS_GOLDEN=1` (then rerun the tests). The decoder maps protobuf enums without
  wildcards (`enum_map!`).
- `#![forbid(unsafe_code)]`.

## ADRs (in `../krishiv-internal/adr/`)
0003, 0026, 0038, 0040

## Test
`cargo nextest run -p krishiv-plan-codec --no-tests=pass` · tests: `roundtrip` (inventory, secrets, corrupt input),
`features` (header, reader checks), `golden` (compatibility bytes, simulated older readers, header honesty),
`table_identity` and `connector` (their features, damaged plans, secrets), `ratchet` (TPC-H 22 and TPC-DS 99 planned plans).

## Vector carrier (P3-T075)
Feature `fixed_size_list_carrier` (Semantic, legacy level `POST_MIGRATION_READER_VERSION`): a plan with a vector carrier column lists it, so a reader without the vector guard refuses the plan. `arrow_type_is_nested` excludes it from `nested_types`. Goldens: `tests/golden/fixed_size_list_carrier/`.

Feature `theta_sketch_aggregates` (proto `AggregateFunction` values 55 to 57): a plan with a Theta aggregate needs it, an older reader refuses; golden `tests/golden/theta_sketch_aggregates/`.

Feature `mode_built_values` (proto `AGGREGATE_FUNCTION_MODE_BUILT` with a `ModeValue`): a `mode` whose struct or array is made in the call; an older reader refuses. At most `BuiltValue::MAX_DEPTH` levels, and the value must fit its argument type (`BuiltValue::fits`, in both directions). Code in `src/encode_mode.rs` and `src/decode_aggregate.rs`; golden `tests/golden/nested_types/aggregate_mode_built.bin`.

Feature `table_write_base` (Semantic): a `TableWrite` request's pinned `TableBase` and `ReadContext` (proto `TableBase`, `ReadContext`; design 0.4-commit-protocol §4). An unpinned base (`TableVersion::Absent`, no ids) with no read context encodes as before; golden `tests/golden/table_write_base/`; code in `src/write_base.rs`.

Feature `pinned_schema` (Semantic; `ScanNode.schema_id`, `TableRef.schema_id`; ADR 0037 §4): a table version read under another schema than its own (an Iceberg branch). `Pin::schema_id` is written as it is: the catalog leaves an id out when it is the version's own schema. A resolved time-travel clause (`TimeTravel::Resolved`) is not written, since the pin says what to read; every other clause is refused. Goldens: `tests/golden/pinned_schema/`, `tests/golden/table_write/` (the write). Table reads are encoded in `src/encode_source.rs`.
Feature `table_write_branch` (Semantic; `TableRef.branch`; ADR 0037 §4): the Iceberg branch a table write commits to, from `TimeTravel::Resolved(Canonical::Branch)` on the written table; absent means main. A reader without it would commit to main, so it refuses the plan. A write whose table resolved to a fixed version is refused at encode; an empty name, or a branch on something other than a table, is corrupt. Golden: `tests/golden/table_write/`. In `src/encode_source.rs` (`write_branch`) and `src/decode_scan.rs` (`write_source`).
Feature `table_write_conflict` (Optimization): a row-level write's `conflict_filter` and `conflict_columns` (proto `RowLevelWriteRequest` 10 and 11; design 0.4-iceberg-merge-on-read §4), always both or neither, one alone is refused as corrupt; without them the commit's check takes every row as read. Golden `tests/golden/table_write_conflict/`; code in `src/write_base.rs`.

Feature `table_delete_where` (Semantic): a row-level write marked `DELETE_WHERE_OPTION`, Spark's metadata-only `deleteWhere` (no input rows; an older reader would run the rewriter over nothing and delete nothing); golden `tests/golden/table_delete_where/`.

Feature `ingest_mark` (Semantic): an append with `INGEST_MARK_OPTION`, a push-ingest stream's offset committed with its rows (an older reader would commit the rows without it); golden `tests/golden/table_write/table_write_ingest_mark.bin`.

Feature `stream_exchange` (Semantic; proto `Node` 36 `StreamExchangeNode`, 37 `StreamExchangeSourceNode`, 0.4 S1): a stream plan's exchange and its fragment-leaf source; an older reader refuses the plan. Goldens: `tests/golden/stream_exchange/`.
Feature `ivm_v1` (proto `Node` 38 to 42; 36 and 37 are S1's `stream_exchange`): the five incremental-view stream nodes (change feed, delta join, incremental and recompute aggregates, distinct; design 0.4-M1 §8). Code in `src/encode_stream.rs` and `src/decode_stream.rs`. Change-feed versions are never compared (Iceberg snapshot ids are unordered). A stream aggregate with partial output, unique keys or a sorted-runs key is refused on both sides. Golden `tests/golden/ivm_v1/`.
Feature `stream_source` (Semantic; proto `Node` 51 `StreamSourceNode`; 0.4 DS-2 §2): a streaming read, its `ReadSource` and output columns. Code in `src/encode_stream.rs` and `src/decode_stream.rs`. Golden `tests/golden/stream_source/`.

Feature `table_identity` (Semantic; proto `ScanNode.identity` 12, `TableRef.identity` 5; design 0.4-scan-version): which table a scan reads or a write changes, for a worker without the catalog. Code in `src/identity.rs`; both sides check it (`check`), and a location with credentials, a query string or a fragment never encodes. Tests `tests/table_identity.rs`, golden `tests/golden/table_identity/`.

Features `connector_scan`, `connector_write`, `task_secret` (Semantic; proto `ReadSource.connector` 4, `OptionValue.task_secret` 3): a read or write of an SDK connector as its name (lower case), version (required), options, declared schema and pinned snapshot; a write is a `TableWrite` whose table's source is a connector. Slots count 0, 1, 2 in write order (options in byte order), one per occurrence; the decoder refuses another order, a slot without its value (`MissingSecret`), a value that is no task secret and values left over. Code in `src/source.rs` and `src/secrets.rs`; tests `tests/connector.rs`, goldens `tests/golden/{connector_scan,task_secret,table_write}/` (a write files under its last feature, so `connector_write` has no directory).
Feature `ivm_match_join_v1` (Semantic; proto `Node` 50 `StreamMatchJoinNode`): the outer, semi, anti or existence join of an incremental refresh; an older reader refuses the plan. Same files; other than two inputs, a key list of another length than `null_safe`, or a join type that keeps no match count is refused on both sides (`decode_stream.rs` `match_join_problem`). Golden `tests/golden/ivm_match_join_v1/`.

Feature `ivm_asof_join_v1` (Semantic; proto `Node` 52 `StreamAsOfJoinNode`): the as-of join of an incremental refresh; an older reader refuses the plan. Same files; other than two inputs or key lists of two lengths are refused on both sides (`decode_stream.rs` `as_of_join_problem`). Golden `tests/golden/ivm_asof_join_v1/`.

Feature `ivm_loop_v1` (Semantic; proto `Node` 55 `StreamDeltaLoopNode`): the recursive CTE of an incremental refresh; an older reader refuses the plan. Its term is a node of the plan whose `LoopRefNode`s read the previous level (id 0) or an input by its place. Same files; no anchor, column lists of two lengths or a pushed limit are refused on both sides (`decode_stream.rs` `delta_loop_problem`). Golden `tests/golden/ivm_loop_v1/`.

Feature `stream_dedup_v1` (Semantic; proto `Node` 44 `StreamDedupNode`, P4-T032): `dropDuplicates` and `dropDuplicatesWithinWatermark` of a stream; an older reader refuses the plan. Code in `src/encode_stream.rs` and `src/decode_stream.rs`; golden `tests/golden/stream_dedup_v1/`.
Features `stream_limit_v1` and `stream_topn_v1` (Semantic; proto `Node` 45 `StreamLimitNode` and 46 `StreamTopNNode`, P4-T034): LIMIT and the top N of each partition of a stream; an older reader refuses the plan. Same files; goldens `tests/golden/stream_limit_v1/` and `tests/golden/stream_topn_v1/`.
Feature `stream_watermark_v1` (Semantic; proto `Node` 53 `StreamWatermarkNode`; 0.4 S1): the event time of a stream and the delay of its watermark (`withWatermark`); an older reader refuses the plan, and a negative delay is refused on both sides. Same files; golden `tests/golden/stream_watermark_v1/`.
Feature `stream_aggregate_time_v1` (Semantic; 0.4 S4): the event time among a stream aggregate's grouping keys (`time` of the aggregate message), listed instead of `ivm_v1` when it is set, so an older reader refuses a plan whose groups it would never close. A time that is no grouping key is refused on both sides. Same files; golden `tests/golden/stream_aggregate_time_v1/`.
Feature `lookup_join_v1` (Semantic; proto `Node` 47 `StreamLookupJoinNode`, `LookupCache`, `LookupJoinType`, `LookupOutputMode`; 0.4 S18 part B): a stream plan's lookup join (`StreamLookupJoinPlan`: source name, inner or left outer, ordered or unordered, key columns, capacity, timeout, attempts, retry delay, retry-on-miss, cache, the source's columns). No key column, a capacity of 0 or no attempt is refused on both sides (`decode_stream.rs` `lookup_join_problem`). Golden `tests/golden/lookup_join_v1/`.
Feature `stream_window_v1` (Semantic; proto `Node` 48 `StreamWindowNode`, P4-T034): the window functions of a stream; an older reader refuses the plan. Its functions list their own features as a batch `Window`'s do. Same files; golden `tests/golden/window/stream_window_{changes,append}.bin`.
