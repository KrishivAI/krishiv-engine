---
description: "What a streaming query does with rows behind the watermark: count them, drop them, or keep them in a side table."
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
