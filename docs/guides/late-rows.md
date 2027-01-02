---
description: "What a streaming query does with rows behind the watermark, rows dated too far ahead, and rows its source has lost."
---

# Late rows in streaming queries

A row is late when a stateful streaming operator reads it at or below the watermark: the state it belonged to may
already be closed. Every late row is counted per operator. `krishiv.stream.lateRows` decides what else happens to it.

> **Status:** these rules are in the streaming runtime (the `krishiv-stream` crate). Queries started from SQL, Python
> or Spark Connect do not write the side table yet.

| Value | What happens to a late row |
|---|---|
| `drop` | It is counted and dropped, as in Spark. |
| `side_output` | It is counted and written to the side table. |
| `auto` (default) | `side_output` for pipelines and incremental views, `drop` for Spark-API (`writeStream`) queries. |

## The side table

The side table is named `<target>__late` and sits beside the query's target. It holds the columns of the late input
rows, then three more:

| Column | Meaning |
|---|---|
| `_epoch` | The epoch that read the row. |
| `_operator` | The operator that found it late. |
| `_watermark_us` | The watermark it was late against, in microseconds. |

The target and the side table belong to the same checkpoint but are two table commits, so a reader can briefly see
one without the other. If the query stops between the two, the restart finishes the second without duplicates.

## Limits

The side table is only used when both of these hold:

- **Both sinks are exactly-once.** The console, memory, `foreach` and `foreachBatch` sinks and an at-least-once Kafka
  sink are not.
- **All late rows fit one table.** One side table holds one input schema. A query whose stateful operators read
  different columns, such as a join with different sides or a chain of different operators, has no side table.

When one of them does not hold, the setting decides:

- With `auto`, the query runs and falls back to `drop`. Late rows are still counted, but they are not kept.
- With `side_output` set explicitly, the query does not start. It fails with `KRISHIV_INVALID_CONFIG_VALUE`, and the
  message gives the reason.

To be sure that late rows are kept, set `side_output` rather than relying on `auto`.

## Where to see the counts

The counts are kept in the query's checkpoint. The `late_rows_dropped` column of `system.streams` exists but does not
show them yet: it stays 0.

## Rows too far in the future

One row with a wrong date, such as 2099, can move the watermark so far ahead that every normal row after it is late.
`krishiv.stream.futureRows.maxAhead` sets how far ahead of its epoch's recorded time an event time may be. It has no
default: without it there is no limit, as in Spark, and the action below has no effect.

`krishiv.stream.futureRows.action` decides what happens to a row past the limit:

| Value | The row | The watermark |
|---|---|---|
| `ignore` (default) | Stays in the query. | Does not count the row. |
| `cap` | Stays in the query. | Counts the row as if it were at the limit. |
| `side_output` | Is written to `<target>__future` instead. | Does not count the row. |

- With `ignore` and `cap`, a row dated 2099 still opens a 2099 window, and the state of that window stays. Use
  `side_output` to keep such rows out of the state.
- With `cap`, a limit larger than the watermark delay can close windows early.
- `<target>__future` holds the input's columns, then `_epoch`, `_watermark` and `_limit_us`.
- `side_output` needs an exactly-once sink and inputs that fit one table. Otherwise the query fails with
  `KRISHIV_INVALID_CONFIG_VALUE`; there is no fallback.
- In the continuous profile, `maxAhead` must be at least `krishiv.stream.maxEpochInterval`.
- Both settings can change at a restart. An epoch that the restart replays keeps the settings it first ran with; the
  epochs after it use the new ones.
- Both settings are fixed for a run when it starts.

> **Status:** streaming queries with a watermark use `ignore` and `cap`. `side_output` with a limit is refused at the
> start with `KRISHIV_INVALID_CONFIG_VALUE`, because no query writes a future-row table yet.

## Rows the source has lost

A source can delete data before the query reads it, for example when a topic's retention is short. By default the
query then stops with `KRISHIV_STREAM_SOURCE_DATA_LOSS`. The message names the split, the position the query wanted
and what is left. With `failOnDataLoss=false` the query goes on with a warning, and each gap is counted once per split
in the checkpoint. A gap whose size the source cannot tell is counted as unknown, not as zero.

> **Status:** the runtime has this rule. The Kafka and queue sources do not use it yet.

## Rows that cannot be parsed

Those are bad records, not late rows: see [Bad records](../io/index.md#bad-records).
