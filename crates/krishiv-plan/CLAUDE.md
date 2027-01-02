# krishiv-plan

**Layer:** L3 (may depend only on crates in L3 or lower; `cargo xtask layering`).  
**Real code arrives:** P2 (logical-plan IR v1: P2-T144; analyzer: P2-T071a).

## Purpose
Krishiv's own logical-plan IR (unresolved and resolved relation/expression nodes, origins, structural hash,
pretty-printer) and the analyzer (`analyzer`: catalog / function-registry / access-policy traits, Bind and
Resolve stages; `BuiltinFunctions` is the production `FunctionRegistry` over `krishiv-functions`, also used by
`analyzer::testing::context`); later physical plans. Front ends (SQL AST, Spark Connect
decoder in `krishiv-connect`, native DataFrame APIs) lower into the IR.

**Before you change a file, read its full entry in `MAP.md`** (`grep -n '<file name>' crates/krishiv-plan/MAP.md`):
the entries hold rules and limits that the lines here leave out. Add or change an entry there, and its line here.

## Key files
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- Paths are relative to this crate
- `src/plan.rs` relation nodes; `src/expr.rs` expression nodes (`ColumnRef::metadata`: `Dataset.metadataColumn`, hidden columns only)
- `src/plan/source.rs` `ReadSource`, `Scan` and `StreamScan`; `LogicalPlan::is_streaming`
- `src/event_time.rs` the event time of a plan: `watermark_delay_ms`, `EventTimes`; `src/analyzer/event_time.rs` resolves `PlanNode::EventTimeWatermark`
- `src/analyzer/dedup.rs` a stream's `dropDuplicates`, `dropDuplicatesWithinWatermark` and `distinct()` as `PlanNode::StreamDeduplicate`
- `src/analyzer/streaming.rs` the checks of a streaming query (Spark's `UnsupportedOperationChecker`): `check_streaming`, `check_batch`, `refuse_kept_for_stream`
- `src/plan/compare.rs` `PartialEq` and `Debug` of `LogicalPlan`, linear in distinct nodes; what they keep on the stack per level is bounded by `tests/depth.rs`
- `src/plan/rebuild.rs` `rebuild`: a node with its children or expressions mapped, the same `Arc` when none changed
- `src/plan/asof.rs` `AsOfMatch` / `AsOfDirection`, the match of `PlanNode::AsOfJoin`
- `src/plan/pin.rs` `Canonical`, `Pin`, `TableRead`, `WriteBranchRequest`: what a query pins of a table and asks a catalog for
- `src/plan/generator.rs` `GeneratorKind` / `generator_arg`
- `src/plan/source.rs` `ReadSource`, where a `Scan` reads
- `src/plan/identity.rs` `TableIdentity`, which table a `Scan` reads for a process without its catalog
- `src/nearest_by.rs` `NearestBy` and `nearest_by_join`, the `NEAREST BY` join of SQL, DataFrame and Connect
- `src/local.rs` `LocalRelation`, the carrier of `ReadSource::Local`
- `src/origin.rs` origins; `src/literal.rs` literal values
- `src/encode.rs` canonical encoding and `StructuralHash`
- `src/walk.rs` child mapping and tree rewrites
- `src/analyzer/mod.rs` analyzer entry; `src/analyzer/bind.rs` Bind stage
- `src/analyzer/windows.rs` window binding and extraction into `Window` relations
- `src/analyzer/repartition.rs` `DISTRIBUTE BY`
- `src/analyzer/python_relations.rs` resolves `MapPartitions`, `GroupMap`, `CoGroupMap` built over unresolved inputs
- `src/analyzer/char_varchar.rs` `CHAR(n)` / `VARCHAR(n)`
- `src/analyzer/prefix.rs` the prefix cache: a plan that is the last analysed root plus steps above it starts Resolve from the kept `Rel`
- `src/analyzer/lineage.rs` column lineage of an analyzed plan
- `src/analyzer/views.rs` the view side table: `ViewExpansion`, `locate_views`, `reads_through`
- `src/analyzer/suggest.rs` the edit-distance ranking of `UNRESOLVED_COLUMN` proposals
- `src/analyzer/access.rs` `authorize`, `table_ident` / `namespace_parts`
- `AnalysisContext::definer_texts`: the inlined queries of `SQL SECURITY DEFINER` views authorized for their owner, trusted by node identity only (`analyzer/view_ctes.rs`, `view_ctes.rs`, `src/tests/definer_sources.rs`)
- `src/analyzer/reads.rs` `column_reads`: the columns each table read reads, walked over the final resolved plan per scan appearance
- `src/analyzer/table_change.rs` `CatalogCapabilities`, `TableChange` / `NamespaceChange`, and `apply_changes`
- `src/analyzer/field_transform.rs` `FieldTransform`, `TransformArg`, `WriteOrderField`: the transforms of partition field and write order changes
- `src/analyzer/table_change_json.rs` the JSON form of `TableChange`s for a connector's internal `ALTER TABLE` procedure
- `src/analyzer/catalog_write.rs` `CatalogWrite`, `TableInfo`, `NamespaceInfo`, `CreateMode`
- `src/analyzer/catalog_views.rs` `CatalogViews`, the metric views a catalog keeps
- `src/analyzer/view_catalog.rs` `ViewCatalog`, `ViewDraft`, `StoredView`, `ViewText`: the views a catalog stores itself
- `src/analyzer/contract.rs` the tests every catalog shares
- `src/analyzer/input_file.rs` `input_file_name()` / `input_file_block_start()` / `input_file_block_length()`
- `src/analyzer/metric_view.rs` `PlanNode::MetricViewRead` and Spark's `ResolveMetricView` as `Resolver::aggregate_node`
- `src/analyzer/time_travel.rs` a read's `TimeTravel` at analysis
- `src/analyzer/ops.rs` the operators of Resolve; `read_qualifier`, what qualifies a table read's columns
- `src/analyzer/selected.rs` the tables Bind loaded, by name and selector
- `src/ivm.rs`, `src/ivm/reason.rs` the refresh-level `RefreshReason`, `RefreshReasons`, `OperatorAnnotation`, `Retention`
- `src/ivm/node.rs` `IvmPlan`, ΔQ as its own tree
- `src/fingerprint.rs` `plan_fingerprint` (`plan_fp`) and `key_fingerprint`; a new `ResolutionConf` field must be written into it
- `src/cache/stable.rs` the spelled, versioned tags of types, literals and enums in the normalized encoding (never `Debug` text)
- `src/cache/definition.rs` `DefinitionHasher`, the encoding of the operator hashes in a streaming checkpoint
- `src/analyzer/resolve.rs` Resolve stage (`free_ids.rs`: the first free attribute id; `src/plan/keep.rs`: plan keep-alive handles); `src/analyzer/builtins.rs` `BuiltinFunctions`
- `src/tests/inventory.rs` node inventory checked by the tests

## Extension points
- New IR node: add it to `src/plan.rs` or `src/expr.rs`, give a new node kind the next `encode::plan_tag` number (bump `ENCODING_VERSION` only when an existing tag or layout changes), and update the inventory table, the printers and the mutation sites.
- New analyzer rule: in `src/analyzer/resolve.rs` (or `bind.rs` if it needs metadata), with a golden from the Spark run.

## Invariants
- `Arc` children for relations and expressions; rewrites go through `map_children` / `transform_up` / `transform_down`.
- The canonical encoding (origins excluded, versioned) is the structural equality; each plan node kind has its own tag (`encode::plan_tag`, `plan_tags_are_unique`); `StructuralHash` is its
  XXH3-128 Merkle hash. Bump `ENCODING_VERSION` when the layout changes (`keys_are_stable` pins it).
- Read options are `OptionValue`s (ADR 0038): secrets never print or enter the encoding in plaintext
  (canary tests in `src/tests/secrets.rs`); inline secrets encode as a per-process keyed fingerprint.
- Plans are DAGs: `PartialEq`, `Debug` and `transform_*` stay linear in distinct nodes (`src/dag.rs`;
  30x self-join regression tests in `src/tests/dag.rs`). Never derive them on `LogicalPlan`/`Expr`.
- Every producer checks `MAX_DEPTH` (`check_depth` / `Plan::try_new`); `Drop`, depth checks and expression
  printing never recurse.
- Never depends on `prost`, `protobuf`, `tonic` or `krishiv-connect`, even transitively (`[forbidden]` in
  `xtask/layers.toml`).
- New nodes: in-crate tests match without wildcard arms (`src/tests/`), so add the node to the inventory table,
  the generator, the mutation sites and the printers.
- Pretty-printer output is snapshot-tested with `insta` (`src/tests/snapshots/`).
- Stars under operators (#1196): SQL lowering marks the calls operator syntax builds with Spark's pretty name
  (`FunctionCall::sql_operator`, encoded); `analyzer/exprs/star.rs` `misused_star` runs Spark's bottom-up
  `expandStarExpression` once per expression root (calls take a star argument's columns, `IN` only its list's,
  a marked call, cast, `COLLATE`, field access or lambda over a star is `INVALID_USAGE_OF_STAR_OR_REGEX`; children
  left to right; a star left at the top of a select item names its alias, `unresolvedalias` or `alias`). An unmarked
  call is a function (Connect's `>`): it expands and fails its arity check. Only a select list and a `WHERE` expand
  (`Cx::stars`, `StarUse`): in `ORDER BY`, `GROUP BY` keys, `JOIN ... ON`, `HAVING` and `QUALIFY` a star, a call's
  too but `count(*)` (`star::is_count_star`), names the operator (`Sort`, `Aggregate`, `Join`, `UnresolvedHaving`,
  `UnresolvedQualify`) at the star. Goldens: `krishiv-sql/tests/star_in_operators.rs`.
- Analyzer: Bind (async) loads each table once per selector, pins one version per table and resolved selector
  (`PinKey`, ADR 0037 §4) and calls `AccessPolicy` per
  securable before Resolve sees metadata; every denial or policy error fails closed. Resolve is sync and reads
  only `AnalysisContext` (its config is `ResolutionConf`); resolved plans are deterministic and a fixed point.
  Memo keys are addresses: keep every keyed `Arc` alive for the memo's lifetime. Walks over expressions use a
  visited set (expressions are DAGs too). Self-joins of a shared subtree get a `Shift` instance, never a copy.
- Windows (`analyzer/windows.rs`): a window's function binds as a window call (not an aggregate of the
  operator); frames are resolved at bind time (names show them); select lists extract windows into
  `PlanNode::Window`s (Spark's `ExtractWindowExpressions`); a `HAVING` over an aggregate with windows filters
  below them. Window goldens: `tests/scripts/gen_window_goldens.py` → `tests/fixtures/spark-4.2.0/window-goldens.json`.
- SQL-bodied functions (`analyzer/sqlfn.rs`) are inlined at analysis: the registry answers `FunctionLookup::Sql`, the
  body resolves in its own scope with a `Frame` binding parameters to the cast arguments, and the resolved plan holds
  no call of the function. Open functions are tracked in `Resolver::fn_path` (recursion is `CYCLIC_FUNCTION_REFERENCE`);
  Bind adds the bodies as extra roots so their tables and functions are bound like the query's.
- Analyzer goldens come from a real Spark run: `tests/scripts/gen_analyzer_goldens.py` →
  `tests/fixtures/spark-4.2.0/analyzer-goldens.json`; the constant-folding and ORDER BY-over-aggregate cases are a
  separate fixture (`--section folding --views`, safe on the shared oracle) `analyzer-folding-goldens.json`.
- Constant arguments (`round`'s scale, `date_part`'s field, `LIMIT`): `analyzer/fold.rs` folds what Spark's
  `foldable` allows through the kernels the executor runs (`fold_ops.rs`, on `krishiv_kernels::Baseline`: one loop per
  kernel instead of nine, which keeps the binary small) and raises what folding raises, at the
  argument. A function is folded only if it is deterministic and in the argument-pure families
  (`krishiv_functions::scalar::is_argument_pure`: string, math, arithmetic; datetime/session/hash read session
  state). `first`/`last` match a boolean `Literal` and do not fold (`CallTypes::is_literal`).
- Over an aggregate, `ORDER BY`/`HAVING` expressions are matched to grouping and output expressions by
  `semantic_key` (Spark's `semanticEquals`: commutative operands sorted, `a > b` as `b < a`); a memo keyed by
  address must never see an expression that is dropped (`group_substitute` keys probes with a fresh memo).
- `src/order.rs` `order_insensitive` (an expression gives the same value for every order of its input rows) and `Scan::repeatability` (`Pinned`, `IfUnchanged`, `NotRepeatable`): the inputs to re-running one lost task. Nothing reads them yet.
- Security barrier (E14, design `P3-E14-security-barrier.md`): `PlanNode::SecurityBarrier { input, policy, query_filters }` has its input's rows and attribute ids; `query_filters` is empty from the analyzer and notes the query's conjuncts the optimizer moved into the barrier (not evaluated, left out of `for_each_expr`, `map_expressions` and the definition fingerprint); `PolicyRef` (`barrier.rs`) is the securable, the `PrincipalKey` and the policy version, and two barriers are equal only with equal references and inputs. `leakproof(e, ansi)` (`raises.rs`) is `runs_on_any_row` and every call declared (`Builtin::leakproof`, the registry's `FunctionDef::leakproof`): a declaration is a security decision, separate from the never-raises list. Nothing places a barrier yet (`AllowWith` stays refused until P5-T045).
- `serde_json` is a normal dependency (ADR 0028), used only by `analyzer/table_change_json.rs`; every artifact already links it.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0003, 0005, 0006, 0008, 0011, 0036, 0037, 0038

## Tests
`cargo nextest run -p krishiv-plan --no-tests=pass` · `cargo clippy -p krishiv-plan --all-targets -- -D warnings`

## Split modules (T193)
Files split to stay under 2,000 lines; the parent file keeps the types and the entry points.
- `analyzer/ops/` `aggregate.rs`, `distinct.rs`, `join.rs`, `sortlimit.rs`, `qualify.rs` (`impl Resolver` by topic), `lift.rs` (aggregate lifting); `analyzer/subquery/` `scalar.rs`, `domain.rs`, `domain_types.rs` (`UNSUPPORTED_CORRELATED_REFERENCE_DATA_TYPE`: a map in a correlation domain), `support.rs`; `analyzer/coerce/` `structs.rs`, `tests.rs`; `tests/analyzer/partN.rs`.
