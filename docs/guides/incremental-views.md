---
description: "Which materialized view queries refresh incrementally, and why the others run in full (EXPLAIN INCREMENTAL)."
---

# Incremental materialized views

A materialized view refreshes incrementally when the work of a refresh grows with what changed, not with the size of
its sources. The result is the same as a full refresh of the same query.

`EXPLAIN INCREMENTAL` says which a query gets, before anything runs:

```sql
CREATE TEMPORARY VIEW nation AS SELECT * FROM VALUES
  (0, 'ALGERIA', 0), (1, 'ARGENTINA', 1), (5, 'ETHIOPIA', 0) AS t(n_nationkey, n_name, n_regionkey);

EXPLAIN INCREMENTAL
SELECT n_regionkey, count(*) AS n FROM nation GROUP BY n_regionkey;
```

This release answers `EXPLAIN INCREMENTAL` for a query or a `CREATE MATERIALIZED VIEW ... AS query`. Refreshing a
materialized view is not available yet.

## Keeping views across restarts

`krishiv server` keeps materialized view definitions and refresh history in memory, so they end with the
process. To keep them, name a SQLite catalog file at startup:

```bash
krishiv server --conf krishiv.materializedViews.catalog=/var/lib/krishiv/views.db
```

This needs a `krishiv` binary built with the `catalog-sql` and `delta` features. A file written by a newer
Krishiv version is refused.

## The INCREMENTAL clause

- `AUTO` (the default): incremental where it can be, a full refresh otherwise.
- `ALWAYS`: incremental or an error.
- `NEVER`: every refresh recomputes the whole result.

## What refreshes incrementally

- Scans, filters, projections, `UNION ALL`, `DISTINCT` and `explode`.
- Inner joins with an equality condition.
- `count`, `count_if`, `regr_count`, integer and DECIMAL `sum` and `try_sum`, and DECIMAL `avg`, with at most one
  `DISTINCT` argument set.

Some aggregates stay incremental but recompute the groups a change touches: a floating-point `sum` or `try_sum`,
`avg` of any type other than DECIMAL (integers included), `min`, `max`, the variance, standard deviation,
covariance, correlation, regression, `skewness` and `kurtosis` functions, and `first`, `last`, `any_value`, `collect_list`, `collect_set`,
`array_agg`, `listagg` and `string_agg` written without `WITHIN GROUP`. `EXPLAIN INCREMENTAL` lists these under
Operator Annotations.

`min_by`, `max_by`, percentiles, sketches, user-defined aggregates, and `listagg` or `string_agg` with
`WITHIN GROUP (ORDER BY ...)` are not incremental.

## Operators that need a full refresh

`EXPLAIN INCREMENTAL` prints these as `non_incremental_operator(operator)`.

<!-- begin generated: operators -->

| Operator | What it is | What to do |
|---|---|---|
| `temporal_filter` | a filter or join condition that reads the current time | filter on a stored column |
| `outer_join` | LEFT, RIGHT or FULL OUTER JOIN, or a correlated scalar subquery | if unmatched rows are not needed, use an inner join |
| `semi_join` | IN, EXISTS, INTERSECT or LEFT SEMI JOIN (semi join) | write an IN or EXISTS subquery as an inner join on a distinct key |
| `anti_join` | NOT IN, NOT EXISTS, EXCEPT or LEFT ANTI JOIN (anti join) | accept a full refresh |
| `non_equi_join` | a join with no equality condition | add an equality key |
| `cross_join` | CROSS JOIN, a join with no condition, or an uncorrelated scalar subquery | add a join key |
| `non_linear_aggregate` | an aggregate that cannot be kept incrementally, such as a percentile or a median | use an aggregate from the incremental list |
| `multi_distinct_aggregate` | several DISTINCT argument sets in one aggregate, or DISTINCT with FILTER | keep one distinct argument set per view |
| `limit` | LIMIT, OFFSET or TAIL with no ORDER BY | accept a full refresh |
| `sort_limit` | ORDER BY with LIMIT, OFFSET or TAIL (top-N) | accept a full refresh |
| `window` | a window function | accept a full refresh |
| `asof_join` | ASOF JOIN | accept a full refresh |
| `nearest_by_join` | NEAREST BY join | accept a full refresh |
| `recursive_cte` | a recursive CTE | accept a full refresh |
| `python_udtf` | a Python table function that is not deterministic, or that reads a TABLE argument or LATERAL columns, or mapInPandas, mapInArrow, applyInPandas or cogroup | accept a full refresh |
| `unroutable_key_type` | a group, join or DISTINCT key that is or contains a calendar interval, variant, geometry or geography, or of an unresolved type | key on a column of another type, or on a value taken out of it |
| `sample` | TABLESAMPLE | accept a full refresh |
| `table_function` | a table function | accept a full refresh |
| `collect_metrics` | a metrics collector (observe) | accept a full refresh |
| `metric_view` | a read of a metric view | accept a full refresh |
| `lateral_join` | a lateral join | accept a full refresh |
| `unknown_join` | a join type that cannot be analyzed here | accept a full refresh |
| `unresolved_join` | a join whose inputs could not be resolved | accept a full refresh |
| `unresolved_or_unknown_operator` | an operator that cannot be analyzed here | accept a full refresh |

<!-- end generated: operators -->

## Every reason for a full refresh

When several hold at once, the one listed first is reported first.

<!-- begin generated: reasons -->

| Id | Meaning | AUTO | ALWAYS | NEVER |
|---|---|---|---|---|
| `initial_refresh` | first refresh: the whole result is built once (not a fallback) | full refresh | full refresh | full refresh |
| `full_requested` | REFRESH ... FULL was requested | full refresh | full refresh | full refresh |
| `incremental_never` | the view is declared INCREMENTAL NEVER | does not arise | does not arise | full refresh |
| `non_incremental_operator(operator)` | the query has an operator with no incremental rule (see Operators that need a full refresh) | full refresh | refused at CREATE | full refresh |
| `non_deterministic_expression` | the query calls a function that is not deterministic outside the non-key columns of a view with a PRIMARY KEY, or one that could not be resolved | full refresh | refused at CREATE | full refresh |
| `time_dependent_projection` | the query reads the current time outside a filter or join condition | full refresh | refused at CREATE | full refresh |
| `definition_changed` | the view definition changed and was deployed with a full refresh | full refresh | full refresh | does not arise |
| `missing_operator_state` | the saved incremental state is missing or unreadable | full refresh | refresh fails | does not arise |
| `mv_table_history_expired` | commits after the recorded view version were cleaned up | full refresh | refresh fails | does not arise |
| `mv_table_modified_externally` | someone else wrote to the view's table | full refresh | refresh fails | does not arise |
| `source_schema_changed` | a source column the view reads changed type | full refresh | refresh fails | does not arise |
| `expired_source_snapshot` | a source version the last refresh read is no longer available | full refresh | refresh fails | does not arise |
| `late_retraction_full_refresh` | a source change retracted a row the view's state does not hold and krishiv.ivm.lateRetraction is full_refresh | full refresh | full refresh | does not arise |
| `cost_model_full` | the cost model estimated that a full recompute is cheaper | full refresh | does not arise | does not arise |

<!-- end generated: reasons -->

In a view with a `PRIMARY KEY`, columns outside the key may call non-deterministic functions. `rand(<seed>)` restarts
its sequence at every refresh, so its values can repeat between refreshes; use `rand()` without a seed, or `uuid()`,
when the values must differ.

## Checking a view for drift

A view's table should always hold the rows of its query. To verify it, set an interval:

```sql
SET krishiv.ivm.driftCheckInterval = 24h;
REFRESH MATERIALIZED VIEW daily_sales;
```

A refresh that finds nothing to do then also checks the view, when the last check is at least that old. The check runs
the query again at the source versions of the last refresh, compares the result with the view's table, and commits only
the rows that differ. It never makes the refresh fail. The checks run only when something calls `REFRESH`, so schedule
one if the view has no regular refresh. A check costs a full recompute; the default `0` turns the checks off.

The results are in `system.materialized_view_checks`. A drift is also logged as a warning (`krishiv::mv`).

| Outcome | Meaning |
|---|---|
| `clean` | the table holds the rows of the query |
| `drifted` | rows were missing or extra; `repaired_version` is the table version of the repair, null when it did not commit |
| `not_checked` | the view could not be compared, for the `reason` given: for example its query is not deterministic |
| `failed` | the check ended with an error, for example when a source version is no longer available |

A sum or average of `float` or `double` values can differ in its last digits from one run to the next, which shows as
drift. Use `decimal` in views that are checked.
