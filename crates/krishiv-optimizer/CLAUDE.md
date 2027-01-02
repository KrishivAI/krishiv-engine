# krishiv-optimizer

**Layer:** L3 (may depend only on crates in L3 or lower; `cargo xtask layering`).  
**Real code arrives:** P2 (batch: rule batches P2-T072a, join ordering P2-T073a), P4 (IVM pass).

## Purpose
Query optimizer: rule- and cost-based rewrites, including the IVM rewrite pass.

**Before you change a file, read its full entry in `MAP.md`** (`grep -n '<file name>' crates/krishiv-optimizer/MAP.md`):
the entries hold rules and limits that the lines here leave out. Add or change an entry there, and its line here.

## Key files
One line per entry; the full entries are in [`MAP.md`](MAP.md), same section.

- Paths are relative to this crate
- `src/lib.rs` rule batches and the `optimize` entry point
- `src/dag.rs` `dag::Rewriter`, the rewrite-once rule for shared subtrees
- `src/constraints.rs` `InferJoinFilters`: `isnotnull` on nullable `=` keys and literal comparisons moved across `=` keys of one type
- `src/empty.rs` empty relations: `PruneObservedEmpty`, and `DropEmptyUnionInputs`
- `src/fold.rs` constant folding; `src/pushdown.rs` predicate pushdown
- `src/project.rs` projection rules; `src/repartition.rs` Spark's `CollapseRepartition`
- `src/cartesian.rs` `check_cartesian_products`: Spark's `CheckCartesianProducts`, run by the session
- `src/restrict.rs` subquery restriction rules
- `src/inline_cte.rs` CTE inlining; `src/share_cte.rs` `ShareCte`
- `src/share_scan.rs` `ShareFilteredScan`: a table or file scan read only by filters, two or more with at least two distinct predicates
- `src/share_literal.rs` `ShareLiteralInstances`
- `src/win_magic.rs` `SubqueryAsWindow`: a decorrelated `min`/`max`/decimal `avg` subquery over the outer block's own relations becomes a `Window`
- `src/dependent_keys.rs` `dependent_group_keys`: group keys that other column keys determine
- `src/eager.rs` `EagerAggregate`: an aggregate's calls run below a join and merge above it, gated on statistics
- `src/rollup_chain.rs` `RollupFromParent`: where that pre-aggregate `P` does not reduce
- `src/group_code.rs` `GroupKeyCode`: an aggregate's dimension group keys travel as one integer code, decoded by a join above the aggregate
- `src/derived_keys.rs` `DerivedKeysAbove`: a group key computed from other bare group keys is computed above the aggregate
- `src/topn_below_project.rs` `TopNBelowProject`: a small top-N over computed columns of a scan sorts by the raw columns, below the projection
- `src/late_payload.rs` `LatePayloadJoin`: a dimension's payload columns join above the semi/anti/outer joins that never read them
- `src/payload_above.rs` `PayloadAboveAggregate`
- `src/join_order.rs` inner-join ordering; `src/join_order/dp.rs` the exact enumerator DPsub over a hypergraph of input masks
- `src/join_order/prune_first.rs` prune first: when the largest input of a tree joins another on a composite key with a column clustered in its files
- `src/semi_order.rs` `SemiAntiOrder`: a stack of `LEFT SEMI`/`LEFT ANTI` joins over one input sorted by estimated survivors
- `src/estimate.rs` the `Estimator`: what each operator leaves known of its columns
- `src/ivm.rs`, `src/ivm/classify.rs`: `ivm::classify(&Plan) -> Classification`, a pure pre-order walk of a resolved plan by the IVM operator rule table
- `src/ivm/rewrite.rs`: `ivm::incrementalize(&Plan, &IvmOptions) -> Result<Rewrite, _>` calls `classify` first, then builds ΔQ without recursion
- `src/ivm/keys.rs`: `unique_keys(&LogicalPlan)` and `output_key`
- `src/ivm/join_condition.rs`: `maintained_join_condition`, the null-safe keys and the residual of a maintained join
- `src/ivm/temporal.rs`: `temporal_filter(predicate, zone_offset_us)`, the visibility bounds of a filter over the clock
- `src/ivm/ordered.rs`: `total_order`, and which top-N shapes and as-of joins refresh incrementally
- `src/ivm/rebuild.rs`: `state_is_rebuildable`, the operators whose lost state the sources give again
- `src/ivm/arrangements.rs`: `arrangements(&IvmPlan)`, each arrangement of a ΔQ with an identity that is equal when two can be one
- `src/ivm/join_order.rs`: `order_joins(&Plan, &dyn Statistics)`, the inner-join order that keeps the least state, chosen once per view
- `src/ivm/cost.rs`: `refresh_cost`, the part of a view the changes reach against the threshold from which a recompute is cheaper
- `src/ivm/scalar.rs`: `scalar_joins`, an uncorrelated scalar subquery that always gives one row as a cross join
- `src/partition_advice.rs` the partition advisor core
- `tests/it/plan_stats.rs` one test per propagation rule
- `tests/it/rule_differential.rs` the per-rule differential
- `tests/it/rules.rs` per-rule snapshots; `tests/it/join_order.rs` ordering snapshots

## Extension points
- New rule: a module in `src/`, added to a batch in `src/lib.rs`, with snapshot cases in `tests/it/rules.rs` and a differential check through `tests/it/support/eval.rs`.

## Invariants
- Input and output are resolved plans with the same output attributes; the optimised plan is a fixed point.
- A rule returns its input `Arc` when it changes nothing (that is how a batch detects its fixed point) and
  rewrites a shared subtree once (`dag::Rewriter`), subquery plans included; never copy a shared subtree.
- Inferred join filters leave out an `isnotnull` on a side whose push path (single-input operators) reaches a body read twice that `ShareCte` could share: an `Arc` with several parents (carried through the pass's own rebuilds, `dag::rewrite_up_traced`) or a `Shift` body equal to another instance's; the join drops a null key anyway, and the copies stay equal (TPC-H q15's `revenue0`, the #598 regression). Literal comparisons still move.
- Inferred join filters keep `optimize` a fixed point: a side that already implies a candidate (`constraints::held`: through aliases, `cse_*` projections, `Shift`, positional unions, grouped aggregates, joins, row-preserving nodes; a literal `false`) gets nothing, and a side with nothing to add is returned as it is.
- Only deterministic predicates move; folding never changes what a query returns or raises (no overflow,
  no division, no time-zone-dependent cast; a raising call stays in the plan).
- `SUM(x + c)` of a narrow integral column becomes `SUM(x) + c * COUNT(x)` (`sum_rewrite.rs`, one pass after the
  rewrite batch) only where the type range proves no per-row overflow and `|x|, |c| <= 2^16`; floating point and
  decimals are never rewritten. Conditions and the one residual assumption (fewer than 2^46 rows per aggregate)
  are in the module docs; the executor differential test is `krishiv-exec` `tests/planner/sum_rewrite.rs`.
- `dependent_group_keys` (`dependent_keys.rs`) only reports which `GROUP BY` keys are deterministic built-in functions of bare column keys of the same aggregate (`x - 1` beside `x`); the logical plan is unchanged. Not over floating-point or collated-string columns (groups whose members differ), UDFs, or when no column key would stay. The physical planner leaves those keys out of the hash (`krishiv-exec` `planner/aggregate.rs`) and still computes on every input row each one that may raise, as Spark evaluates a grouping key; differential `krishiv-exec` `tests/planner/dependent_keys.rs`.
- Eager aggregation moves only calls whose result cannot depend on row order and whose arguments cannot raise (`eager.rs` module docs); it reads statistics only, runs after join ordering, and states each decision in `EXPLAIN VERBOSE`. The executor differential is `krishiv-exec` `tests/planner/eager_aggregate.rs`.
- Derived group keys move above an aggregate only when equal bare keys give equal values (deterministic built-ins over identity-equality key columns; never floats or collations) and the expression cannot raise (a column, a widening integer cast, or integer `+`/`-` proven in range from statistics under ANSI, never from a type's range nor from a `count`'s range, which rests on estimated rows: `AttrStats::range_estimated`); a derived column a call reads, or an output mixing a call and a moved key, keeps the aggregate as it is; the optimized plan stays a fixed point (`tests/it/derived_keys.rs`).
- A top-N moves below a projection only when every item is deterministic and cannot raise (it then runs on fewer rows) and each key is a strictly increasing, NULL-preserving function of one column.
- Late payload joins move an inner equi-join only above filters, projections and joins that do not read the dimension's columns and are deterministic, with at least one non-inner join on the path (join ordering never moves an inner join back across one: fixed point); exact for any key multiplicity (join commutation, no uniqueness assumed); the dimension must be `restrict::repeatable` (computed twice). Tests: `tests/it/late_payload.rs`.
- Payload above the aggregate never guesses uniqueness: the dimension's key is proven unique by the plan (an aggregate grouped by it, through filters, column projections, `Shift`s and joins on another unique key) or by a `Statistics::unique_keys` fact; every path expression, absorbed condition, call argument and `FILTER` runs on any row (`runs_on_any_row`), the calls are `count`/`min`/`max`, integer, decimal and floating-point `sum`/`avg` and the one-argument moments over numeric arguments (`stddev*`, `var*`, `skewness`, `kurtosis`; never `corr`/`covar_*`: `corr` raises over a constant column); a floating-point result's last bits may change with the fold order, as under any join reorder, so under `krishiv.deterministicOrder` (`GroupsBound::Product`) floating-point calls never move (the move can depend on a key count's timeout); each `sum`/`avg` buffer proven not to overflow (integer `avg`: its double sum exact, below 2^53) over all of `Path'(X)` (8x margin), since the aggregate now also sees the rows the join dropped. Residual assumption (module docs): the bound multiplies by the *estimated* rows (from statistics only, never a default count) with an 8x margin, as eager's rule 2; a true row count above 8x the estimate near the buffer limit could raise where Spark does not. Calls are matched by registry identity, never by name. Batch only: the session's batch planning is the only production caller. The moved join sits above an aggregate, which join ordering never looks through (fixed point); the new aggregate is tried again at once.
- Join ordering re-plans each inner-join tree (through deterministic filters and column selections) from
  `Statistics`; it never adds a cross product, places each conjunct at the lowest join that has its inputs
  (subquery conjuncts as filters), and restores column order only for positional consumers. Inputs are
  ordered canonically, so `optimize` stays a fixed point. An input's own conjuncts are estimated over one view in a canonical
  order (`narrow::conjunct_selectivities`), so a two-sided range keeps the fraction between its bounds (E5a).
- Column equalities `a = b` of one type between join-tree inputs form equivalence classes (`join_order.rs`
  `canonical_equalities`): inputs with columns of one class can join on it even when the query relates them only
  through a third input, and a join or an estimate takes only the equalities that connect columns of a class not
  already equal below it (`Graph::independent`), chosen canonically (a composite key's members first, its
  selectivity on one canonical member, then column-id order), so the plan does not depend on how the class was
  written.
- Restriction (`restrict.rs`): an aggregate joined on its group keys may be reduced by a semi join with the other
  side's key domain; the domain follows inner-join `o = y` equalities (same type, never through an outer join) to the
  subtree that scans fewest rows, so where join ordering puts the aggregate does not decide it. With statistics and
  `krishiv.optimizer.preservedSideSemiJoin` (on; `Options::preserved_side_semi_join`, perf lever K6; all restriction off: `Options::restrict_aggregates`) the walk also stops at
  the preserved input of a `LEFT`/`RIGHT OUTER` join holding the keys: a key-only semi join there when it keeps at most
  a quarter of that input and the outer join's other input is at least twice the rest (TPC-DS q40/q80); a side already
  holding a semi join on the keys (`reduced`, also through inner joins) gets none. Join ordering's loop orders again
  after `SemiAntiOrder` sorted a stack (a stack's estimate depends on its order). Tests `tests/it/preserved_side.rs`.
- Statistics propagation (`PlanStats`): a filter narrows `min`/`max` of the columns it reads and clears their null
  fraction when null-rejecting; `OR` takes the union of its branches' ranges, `NOT` and unknown predicates leave
  ranges alone, so a range only stays or widens (the proptest in `plan_stats.rs` holds it to that). An equality with
  a literal outside `[min, max]` estimates 0 rows and removes nothing. A join's keys take the smaller distinct count
  (inner: the ranges intersect, no nulls); an outer join's null-supplying side gains the unmatched fraction as nulls.
  `col = col` keeps `1 / max(NDV)` with an unknown count read as the rows (T166 note, section 2); `col = <scalar subquery>` (reading no column, deterministic) reads an unknown count as the rows too and leaves one value (study 26, E10: q15's `= (SELECT max(..))` over an aggregate output), and `col IN (..)` whose elements read no column, are deterministic and include a subquery leaves `k` values the same way (`k` counts a repeated literal once; a known count is clamped to `k` too); only `col = literal` over an unknown count takes the default selectivity. A count from `StatSource::Sampled` (P2-T164 U6: the session samples file columns an equality or `IN` reads before optimizing) is known like any other. Statistics never change results (rows); the error gates of eager aggregation and payload above the aggregate also read estimated rows and ranges, so with them statistics decide which plans may run a call, under the residual assumption stated there;
  `Options::stats_propagation` switches the propagation off for the differential tests.
- Per-rule and TPC-H plan snapshots live in `tests/it/snapshots/`; differential tests run optimised and
  unoptimised plans through the reference interpreter in `tests/it/support/eval.rs`.
- An as-of join (`PlanNode::AsOfJoin`): a filter above it moves into its left input when it reads only left columns (inner and left outer); its `ON` conjuncts reading only the right input move into the right input (both kinds), those reading only the left input into the left one for inner only (`pushdown.rs` `push_as_of_condition`, rule `PushDownAsOfCondition`); nothing reading the right side moves above or across it, nor a join or runtime filter (it would change which row is nearest); pruning keeps its condition and match columns, estimates give it the left rows.
- Never changes a user's explicit `repartition(n)`.
- Rules are plan-snapshot tested; IVM pass satisfies Σ incremental == query(Σ inputs).
- Security barriers (E14, design `P3-E14-security-barrier.md`): a pass says which kind it is. An optimization (`dag::rewrite_up`, `rewrite_up_traced`, `Rewriter::new`, and walks of its own: `join_order`, `share_cte`, `share_scan`, whose candidate walk marks everything under a barrier as read by a non-filter, so a scan read inside one is never shared) does not run inside a barrier unless it opts in (`rewrite_up_inside`, the `REWRITE_INSIDE` list, as long as `REWRITE` so a new rule must state its entry, guarded where it moves predicates; `PushDownAsOfCondition` has no guarded form and is `keep` inside); a lowering (`rewrite_up_lowering`: `collation_keys`, `ivm::total_order` and `ivm::scalar_joins`) runs inside with the same step. Predicate pushdown takes a conjunct into a barrier only when it is leakproof and a guarded trial brings it to rest in a `Filter` directly over a scan; guarded, every hand-off (`through`, `push_join`, `push_union`, `push_join_condition`, the `Filter` and `AsOfJoin` arms) checks `Guard::admit` on the rewritten form, and a new arm that moves a conjunct must too. `held` and the dynamic-pruning mark (`dpp.rs`) stop at a barrier and read its `query_filters` only, where pushdown notes every conjunct of the query that moves in (also one the policy holds already), never its input; `held` reads through a `CteRef` to a `ShareCte` definition; eager/payload/late-payload rules and restriction treat a barrier as an opaque leaf; pruning and estimates pass through. A new rule passes the planted-leak tests in `tests/it/barrier.rs`.
- `#![forbid(unsafe_code)]`.
- No `unwrap`/`expect`/`panic` in library code; errors carry a Spark error class + SQLSTATE.

## ADRs (in `../krishiv-internal/adr/`)
0012, 0017, 0020

## Tests
`cargo nextest run -p krishiv-optimizer --no-tests=pass` · `cargo clippy -p krishiv-optimizer --all-targets -- -D warnings`
