---
description: "Define a metric view once with CREATE VIEW ... WITH METRICS, then read its measures with measure() under any grouping."
---

# Metric views

A metric view stores a business metric next to the dimensions you group it by, so every query that reads the metric
gets the same definition. You define the view once and read each measure with `measure()`. This is Spark 4.2's
metric view syntax and is available when the session's Spark profile is 4.2 or later.

## Define a view

The definition is YAML between `$$` markers:

```sql
CREATE TABLE src (region STRING, n INT) USING parquet;
INSERT INTO src VALUES ('a', 1), ('a', 2), ('b', 5);

CREATE VIEW mv WITH METRICS LANGUAGE YAML AS $$
version: 0.1
source: src
dimensions:
  - name: region
    expr: region
measures:
  - name: total
    expr: sum(n)
$$;
```

`source` names the table or view the metric is computed from. Each dimension and measure has a `name` and an `expr`;
a measure's `expr` is an aggregate.

## Read a measure

Wrap each measure in `measure()` and group by the dimensions:

```sql
SELECT region, measure(total) FROM mv GROUP BY region ORDER BY region;
```

```text
region,measure(total)
a,3
b,5
```

A different grouping uses the same definition: `SELECT measure(total) FROM mv` returns 8.

## Limits

- A read of a metric view needs an aggregate. `SELECT * FROM mv` reads the stored schema (`region`, `total`) but
  does not run, as in Spark; group by the dimensions and use `measure()`. It fails with Spark's `INTERNAL_ERROR`
  (see [Spark internal errors, reproduced by class](../concepts/known-differences.md#spark-internal-errors-reproduced-by-class)).
- `measure()` takes a measure's name. A dimension or a projection's alias is not a measure and is refused.
- A measure that contains a subquery, a SQL user-defined function or any session function (a temporary SQL
  function, a Rust or Python UDF) is refused with `KRISHIV_UNSUPPORTED_FEATURE` when it is read. The view is
  created; only its read fails (Spark reads it).
- The reader needs the right to read the source table: a metric view does not run with its creator's rights.
- Releases before Spark 4.2 do not have the syntax. Under a 4.1 profile, `CREATE VIEW ... WITH METRICS` is a
  `PARSE_SYNTAX_ERROR`.
- A dimension is cast to its stored type when read. A source column that was widened after the view was created
  fails the read.

## Keep metric views in a declared catalog

A declared Iceberg REST catalog can keep metric views next to its tables when its service offers Krishiv's metric
view routes. Name the address of those routes in the declaration:

```text
krishiv.catalog.lake.option.metricViewsUrl = https://catalog.example.com/internal/compute/v1/w/main
```

The address must be `https` (`http` only on a loopback host), without a user name, query or fragment. Requests carry
the same credentials as the catalog's other requests. Then `CREATE [OR REPLACE] VIEW lake.db.mv ... WITH METRICS`,
a read of `lake.db.mv` and `DROP VIEW lake.db.mv` work as in the session catalog, with these differences:

- Names in the view's source are resolved where the view was created, not where it is read
  (see [known differences](../concepts/known-differences.md#metric-views-create-view--with-metrics-language-yaml)).
- The view is in a schema of one level.
- `ALTER VIEW ... AS` is refused with `KRISHIV_METRIC_VIEW_ALTER_AS`; use `CREATE OR REPLACE VIEW`.
- A view with more columns than the service keeps is refused with `KRISHIV_METRIC_VIEW_TOO_LARGE`.

Without the option, `CREATE VIEW` in the catalog is refused with `MISSING_CATALOG_ABILITY.VIEWS`.

See [`measure`](../reference/sql/functions/measure.md) in the function reference.
