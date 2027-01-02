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

`EXPLAIN INCREMENTAL` takes a query or a `CREATE MATERIALIZED VIEW ... AS query`.

## Creating and refreshing a view

A materialized view is a Delta table in the warehouse that holds the rows of its query. The statement needs at least
one of the clauses `PRIMARY KEY`, `REFRESH MANUAL` and `INCREMENTAL`, and a build with Delta support:

<!-- no-run: needs a Delta table named sales -->
```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS daily_sales
  PRIMARY KEY (day)
  INCREMENTAL AUTO
  AS SELECT day, sum(amount) AS total FROM sales GROUP BY day;

REFRESH MATERIALIZED VIEW daily_sales;
```

- `CREATE` also runs the first refresh. If that refresh fails, the view stays, and `REFRESH MATERIALIZED VIEW` tries
  again.
- `REFRESH` does nothing when no source changed. `REFRESH MATERIALIZED VIEW daily_sales FULL` always computes every row
  again.
- A view keeps the Spark version, the SQL path, the time zone and the other settings that say what its query means, as
  they were at `CREATE`. Every refresh uses them, whatever the session that asks has set.
- A refresh applies only what changed when Krishiv is built with the `delta` and `streaming-state` features. The
  released packages do not have `streaming-state`: there every refresh that finds a change recomputes the whole view,
  and with `INCREMENTAL ALWAYS` it fails, so use `INCREMENTAL AUTO`.
- Updated and deleted source rows are followed only when the source table has Delta's change data feed turned on
  (`delta.enableChangeDataFeed`). Without it such a change recomputes the view, or fails with `INCREMENTAL ALWAYS`.
- The query may not read temporary views, temporary functions or session variables, or a table under a row filter or
  column mask.
- The same holds at each refresh: if a temporary view has taken the name of a table the query reads, the refresh fails.
- Rows are not checked to be unique on the `PRIMARY KEY`.
- A materialized view cannot be renamed. `DROP TABLE` on it, or `DROP SCHEMA .. CASCADE` on its schema, also deletes
  its definition and refresh history.
- Without one of these clauses the statement is Spark's own, which only runs inside a [pipeline](pipelines.md).

`CREATE OR REPLACE`, `USING iceberg`, a column list, `PARTITIONED BY`, `CLUSTER BY`, `LOCATION` and
`TBLPROPERTIES` are refused for now.

## Refreshing on a schedule

`krishiv server` refreshes a view with `REFRESH EVERY` by itself:

<!-- no-run: needs a Delta table named sales and a server -->
```sql
CREATE MATERIALIZED VIEW hourly_sales
  REFRESH EVERY '1 hour'
  AS SELECT day, sum(amount) AS total FROM sales GROUP BY day;
```

- The next refresh starts one interval after the start of the last one, also when that one failed or was a
  `REFRESH MATERIALIZED VIEW`. Refreshes missed while the server was down, or while one ran longer than the interval,
  are made up by a single one.
- The interval is at least `krishiv.ivm.minRefreshInterval`, one minute by default. Months are calendar months in UTC.
- A scheduled refresh runs as the owner of the view, with the owner's privileges at that moment. When it fails, the
  view keeps its rows, and it is tried again one interval later. Other views are not held up.
- At most four scheduled refreshes run at once.
- Of the servers that share one `krishiv.materializedViews.catalog` file, one at a time runs the schedule. When it
  stops, another goes on at once; when it crashes, about half a minute later.
- After a restart, tables of `spark_catalog` are unknown until they are created again. A view that reads one by name
  fails to refresh until then; one that reads by path or from an external catalog goes on.

The clause is refused where nothing would refresh the view:

- on a server with authentication, unless `krishiv.access.provider` is `external`: with role-based access the role
  comes with the owner's token, and a scheduled refresh has no token;
- on a server with `krishiv.ivm.sessionStatements.enabled=false`;
- in Krishiv as a library, unless the program calls `Session::start_view_schedule`.

There, use `REFRESH MANUAL` and run `REFRESH MATERIALIZED VIEW` from your own scheduler.

## Keeping views across restarts

View definitions and refresh history live in memory and end with the process, unless `krishiv server` is given a
SQLite catalog file to keep them in at startup:

```bash
krishiv server --conf krishiv.materializedViews.catalog=/var/lib/krishiv/views.db
```

The file keeps what `REFRESH MATERIALIZED VIEW` needs. The table name of a view, like that of every table in
`spark_catalog`, is forgotten when the server stops; the view's rows stay readable by path, for example
``SELECT * FROM delta.`/path/to/warehouse/daily_sales` ``.

This needs a `krishiv` binary built with the `catalog-sql` and `delta` features. A file written by a newer
Krishiv version is refused.

## Leaving views to pipelines

The operator of a server can refuse `CREATE MATERIALIZED VIEW`, `REFRESH MATERIALIZED VIEW` and
`CREATE STREAMING TABLE` in every session, whatever client it comes from:

```bash
krishiv server --conf krishiv.ivm.sessionStatements.enabled=false
```

A session cannot change this. [Pipelines](pipelines.md), queries over existing views and `DROP` keep working.

## The INCREMENTAL clause

- `AUTO` (the default): incremental where it can be, a full refresh otherwise.
- `ALWAYS`: incremental or an error.
- `NEVER`: every refresh recomputes the whole result.

## What refreshes incrementally

- Scans, filters, projections, `UNION ALL`, `DISTINCT` and `explode`.
- Inner and cross joins. With an equality condition a change looks up its matching rows; joins without one are
  described below.
- `LEFT`, `RIGHT` and `FULL OUTER`, `LEFT SEMI` and `LEFT ANTI` joins, `INTERSECT` and `EXCEPT`, and `IN`, `EXISTS`,
  `NOT IN` and `NOT EXISTS` subqueries that are planned as such joins. A row that gains its first match or loses its
  last one is updated in the result. Without an equality condition each changed row is compared with the whole other
  table, so keep one side small.
- Uncorrelated scalar subqueries that are an aggregate without `GROUP BY`, such as `(SELECT max(y) FROM u)`. When
  the subquery's value changes, every row of the outer query is compared again.
- `count`, `count_if`, `regr_count`, and `sum`, `try_sum`, `avg` and `try_avg`, also with one or several
  `DISTINCT` argument sets. A sum of FLOAT or DOUBLE is kept exactly and rounded once, so its last digits can differ
  from the query's own, which rounds at every row.

Other aggregates stay incremental but recompute the groups a change touches:

- `min`, `max`, `min_by`, `max_by`, `mode`, `median` and the percentile functions;
- the `approx_*` functions and `histogram_numeric`;
- the `bit_*` and `bool_*` folds, `every`, `some` and `any`;
- the variance, standard deviation, covariance, correlation, regression, `skewness` and `kurtosis` functions;
- `first`, `last`, `any_value`, `collect_list`, `collect_set`, `array_agg`, and `listagg` and `string_agg`, with or
  without `WITHIN GROUP`.

A window function recomputes the partitions a change touches. Without `PARTITION BY` that is every row of its input.
A `NEAREST BY` join is ranked by such a window; the join it reads must itself be one that refreshes incrementally.

`ORDER BY` with a literal `LIMIT` or `OFFSET` keeps the sorted rows and updates the ones in range. Rows that tie on the
`ORDER BY` columns are ordered by the remaining columns, so every refresh keeps the same rows. An `ASOF JOIN`
that looks backward (`>=` or `>`) on two values of one type updates the left rows whose match changed. One that looks
forward (`<=` or `<`) does so on strings, binary and booleans; on numbers, dates and times it needs a full refresh.
Right rows that tie on the compared value are ordered by the remaining columns of the right side: the last of them
matches looking backward, the first looking forward, in every refresh. Comparisons of columns are fine in `ON`; a
condition that can raise an error, such as one with arithmetic or a division, needs a full refresh.

An inner join without an equality, a cross join, and an uncorrelated scalar subquery over an aggregate without
`GROUP BY` keep both inputs. A change to one side reads every row of the other side, also with a range condition, and
the whole join runs in one task, so keep one side small.

A recursive CTE with `UNION ALL` keeps the rows of every round and updates the rounds a change reaches. Its recursive
term may filter, project and join the previous round with inner or cross joins. With a recursion limit, or with an
aggregate, an outer join or a subquery over the previous round, the view needs a full refresh.

`EXPLAIN INCREMENTAL` lists the recomputed groups and partitions under Operator Annotations.

Sketch aggregates and user-defined aggregates are not incremental.

## Operators that need a full refresh

`EXPLAIN INCREMENTAL` prints these as `non_incremental_operator(operator)`.

<!-- begin generated: operators -->

| Operator | What it is | What to do |
|---|---|---|
| `temporal_filter` | a filter or join condition that reads the current time | filter on a stored column |
| `outer_join` | a correlated scalar subquery that is not an aggregate without GROUP BY | aggregate the subquery, for example with max(...) |
| `semi_join` | an IN or EXISTS subquery that is not planned as a join, for example EXISTS with no column of the outer query | write the subquery as a LEFT SEMI JOIN |
| `anti_join` | a NOT IN or NOT EXISTS subquery that is not planned as a join, for example NOT EXISTS with no column of the outer query | write the subquery as a LEFT ANTI JOIN |
| `non_equi_join` | a join with no equality condition | add an equality key |
| `cross_join` | a scalar subquery that is not an aggregate without GROUP BY | aggregate the subquery, for example with max(...) |
| `non_linear_aggregate` | an aggregate with no incremental rule, such as a user-defined aggregate | use an aggregate from the incremental list |
| `multi_distinct_aggregate` | several DISTINCT argument sets in one aggregate (no longer reported) | accept a full refresh |
| `limit` | LIMIT, OFFSET or TAIL with no ORDER BY | accept a full refresh |
| `sort_limit` | ORDER BY with TAIL, with a LIMIT or OFFSET that is not a literal, or over a column without a total order | accept a full refresh |
| `window` | a window function (no longer reported) | accept a full refresh |
| `asof_join` | an as-of join that is nearest or within a tolerance, looks forward on numbers, dates, times or nested values, compares two types, has a condition besides its key equalities that may raise an error, or reads a right side with a column without a total order | accept a full refresh |
| `nearest_by_join` | NEAREST BY join (no longer reported) | accept a full refresh |
| `recursive_cte` | a recursive CTE with a limit, or whose recursive term reads the previous round other than row by row and through inner or cross joins | accept a full refresh |
| `python_udtf` | a Python table function that is not deterministic, or that reads a TABLE argument or LATERAL columns, or mapInPandas, mapInArrow, applyInPandas or cogroup | accept a full refresh |
| `unroutable_key_type` | a group, join or DISTINCT key that is or contains a calendar interval, variant, geometry or geography, or of an unresolved type | key on a column of another type, or on a value taken out of it |
| `sample` | TABLESAMPLE | accept a full refresh |
| `table_function` | a table function | accept a full refresh |
| `collect_metrics` | a metrics collector (observe) | accept a full refresh |
| `event_time_watermark` | an event-time watermark (withWatermark) | accept a full refresh |
| `stream_deduplicate` | dropDuplicates over a stream | accept a full refresh |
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
| `missing_operator_state` | the saved incremental state is missing or unreadable, or this version cannot maintain the view's query from changes | full refresh | refresh fails | does not arise |
| `mv_table_history_expired` | commits after the recorded view version were cleaned up | full refresh | refresh fails | does not arise |
| `mv_table_modified_externally` | someone else wrote to the view's table | full refresh | refresh fails | does not arise |
| `source_schema_changed` | a source column the view reads changed type | full refresh | refresh fails | does not arise |
| `expired_source_snapshot` | a source version the last refresh read is no longer available | full refresh | refresh fails | does not arise |
| `late_retraction_full_refresh` | a source change retracted a row the view's state does not hold and krishiv.ivm.lateRetraction is not error | full refresh | full refresh | does not arise |
| `incremental_plan_failed` | building the plan of the incremental refresh failed | full refresh | refresh fails | does not arise |
| `cost_model_full` | the cost model estimated that a full recompute is cheaper | full refresh | does not arise | does not arise |

<!-- end generated: reasons -->

An `INCREMENTAL AUTO` view is recomputed for `cost_model_full` when the changed rows would reach a large part of it:
by default 30 percent of the view, or 80 percent when its largest source did not change. The settings
`krishiv.ivm.recomputeThreshold.mixedPercent` and `krishiv.ivm.recomputeThreshold.dimensionPercent` move these
limits; at 100 the changes are always applied. When a source does not record how many rows it changed, the refresh
applies the changes. `INCREMENTAL ALWAYS` views are never recomputed for their cost.

The first refresh of an incremental view reads its sources in steps of `krishiv.ivm.snapshotBytesPerEpoch` bytes of data
files each (1 GiB by default; 0 reads them in one step). The view's table is written once, after the last step, so
readers never see a part of the view. When a refresh is interrupted, the next one goes on after the last finished step.

In a view with a `PRIMARY KEY`, columns outside the key may call non-deterministic functions. `rand(<seed>)` restarts
its sequence at every refresh, so its values can repeat between refreshes; use `rand()` without a seed, or `uuid()`,
when the values must differ.

## Views and `VACUUM`

A refresh reads what changed in a source table since the view's last refresh, so it needs the files of those versions.
`VACUUM` of a source table keeps them, also with `RETAIN 0 HOURS`, and deletes them in the first run after the view is
refreshed. A view that is never refreshed therefore keeps its sources' old files: refresh it or drop it.

`VACUUM` fails before it deletes anything when it cannot read the views. It sees only the views the session loads: a
`VACUUM` from another engine, or from a session without the view's catalog, does not keep these files. The next
refresh then has the reason `expired_source_snapshot`: a full refresh under `AUTO`, an error under `ALWAYS`.

## Checking a view for drift

A view's table should always hold the rows of its query. To verify it, set an interval:

<!-- no-run: needs the view daily_sales of the example above -->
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
