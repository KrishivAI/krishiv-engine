---
description: "What works today when Grafana reads the Krishiv Data Engine over Apache Arrow Flight SQL: the plugin is archived, timestamps need a cast and some types give an empty panel."
---

# Grafana

**Grafana is not a supported client.** The only route tried is the
[Apache Arrow Flight SQL data source plugin](https://github.com/influxdata/grafana-flightsql-datasource)
(`influxdata-flightsql-datasource` 1.1.1). Its repository is archived, so its faults are not going to be fixed there.
This page says what happened with it, for those who want to use it anyway.

It was tried with Grafana 12.3.0 and the engine 0.3.2, through Grafana's HTTP API. Panels in a browser were not
checked.

## What Grafana connects to

Grafana connects to an engine's own Flight SQL server, on the Apache Spark Connect port (15002 by default), not to the
platform. The platform does not yet publish an outside address for the computes it starts. So this applies to an
engine that you run yourself, including one you registered with the platform as a compute.

Give the data source the engine's `host:port`, TLS and a token of that engine. The Grafana server must trust the
engine's certificate. Such a connection goes straight to the engine, so the engine's tokens govern access, not
the platform's grants and audit.

## What works

- Installing the plugin, the health check and the lists of SQL information and tables.
- Number, string, boolean and null columns, labelled time series and `window()` buckets.
- The macros `$__timeFrom`, `$__timeTo`, `$__timeRange`, `$__interval` and `$__timeGroup`.
- Engine errors are shown with their error class.

## What does not

| Case | What you see | Way round |
| --- | --- | --- |
| Any timestamp column | Times 1000 times too small: the chart sits in January 1970. The plugin reads nanoseconds; the engine sends microseconds. | Multiply in the select list, as below. |
| Decimal, date, array, map, struct, binary or untyped null columns, `TIME` columns, the plugin's Table format | An empty panel with no error | Cast a decimal to `double` and a date to `string`. |
| A decimal in a time series, or a table query that mixes types | "An error occurred within the plugin" (HTTP 500) | The same casts. |
| A query with no rows | No frames | None. |
| `$__dateBin`, `$__dateBinAlias` | `UNRESOLVED_ROUTINE`: Apache Spark SQL has no `date_bin` | Use `window()`. |

To put a date on the time axis, cast it to `timestamp` and then convert it like any other timestamp, as below. The
casts of a date were run on the engine, not in Grafana.

For a time series panel, the plugin needs a column named exactly `time`, and rows in ascending time order. It does not
sort them, so end the query with `ORDER BY time`.

### Timestamps

Convert only the column you select. Filter and group on the original column, because the converted value is a date far
in the future:

```sql
SELECT timestamp_micros(unix_micros(started_at) * 1000) AS time, job, CAST(cost AS double) AS cost
FROM runs
WHERE started_at > timestamp'2026-12-01 00:00:00'
ORDER BY time
```

### Window buckets and decimals

```sql
SELECT timestamp_micros(unix_micros(window.start) * 1000) AS time,
       sum(CAST(cost AS double)) AS cost
FROM runs
GROUP BY window(started_at, '1 hour')
ORDER BY time
```

Grafana is a trademark of Raintank, Inc. dba Grafana Labs. Krishiv is not affiliated with or endorsed by Grafana Labs.
