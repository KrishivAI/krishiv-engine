---
description: "Limit how long a streaming query keeps state that no watermark removes, and what that does to its results."
---

# A time-to-live for streaming state

Some streaming queries remember every key they have seen. `dropDuplicates("user_id")` keeps each `user_id` for ever, and
`groupBy("user_id").count()` keeps each group for ever. Spark has no limit for this. In Krishiv,
`krishiv.stream.stateTtl` sets one: a key that was not written for that long is forgotten.

```python
spark.conf.set("krishiv.stream.stateTtl", "24h")

query = (
    events.withWatermark("event_time", "10 minutes")
    .dropDuplicates(["user_id"])
    .select("user_id")
    .writeStream.format("console")
    .option("checkpointLocation", "/data/checkpoints/users")
    .start()
)
```

Without the setting, which is the default, a query keeps its state as Spark does.

## What changes in the results

**With a TTL, a result can differ from the same query run as a batch.** Forgotten state is gone, and rows already
written stay as they are.

| Operator | Kept for the TTL after | When a forgotten key comes again |
|---|---|---|
| `dropDuplicates`, `distinct` | The first row with the key. Later duplicates do not extend it. | The row passes again, as a new one. |
| `GROUP BY` in `update` mode | The last row of the group. Each new row extends it. | The group starts again from nothing: a count begins at 1. |

Choose a TTL longer than the longest gap after which the same key must still count as the same.

The setting has no effect where the state is already bounded:

- `dropDuplicatesWithinWatermark`, and `dropDuplicates` with the watermark column among its columns. The watermark
  removes their state.
- `GROUP BY` in `update` mode over a time window or over the watermark column. The watermark closes its groups.
- An aggregation without grouping columns. It keeps one row, and that row does not expire.

## The clock

`krishiv.stream.stateTtl.clock` says what the time is measured on:

| Value | A key's time | It expires when |
|---|---|---|
| `event` (default) | The newest event time of the rows that wrote it. For a row whose event time is NULL, the watermark. | The watermark passes that time plus the TTL. |
| `processing` | The recorded start time of the epoch that wrote it. | An epoch starts that much later. |

- `event` needs `withWatermark`, and the event-time column must still be there when the operator reads its rows. If a
  `select` before it drops the column, the query does not start.
- On the event clock nothing expires while the watermark stands still, for example when the source has no new rows.
- `processing` works without a watermark. It cannot be used with `krishiv.deterministicOrder`.
- On both clocks, an epoch that runs again after a failure forgets the same keys as the first time.

An expired key stops counting at once. Its storage is freed at a later checkpoint.

## Changing it between runs

Both settings are read when a query starts. From an existing checkpoint:

| Change | Result |
|---|---|
| Another duration | Allowed. Keys already stored keep the time they had until they are written again. |
| Turned on | Allowed. Keys stored without a TTL do not expire until they are written again. |
| Turned off | Allowed. Keys still stored are then kept for ever. |
| The other clock | Refused with `KRISHIV_STATE_TTL_CLOCK_CHANGED`. Keep the clock, or start with a new checkpoint location. |

Deduplication does not write a key again while it knows it. Keys stored before the TTL was turned on therefore stay for
ever; to limit those too, start with a new checkpoint location.

A Krishiv version without this setting cannot read a checkpoint that was written with it, also after it is turned off.

## When a query does not start

| Error | Reason |
|---|---|
| `KRISHIV_STATE_TTL_NEEDS_WATERMARK` | The event clock, and the query has no watermark. |
| `KRISHIV_STATE_TTL_COMPLETE_MODE` | `complete` mode writes every group each time, so none may be forgotten. |
| `KRISHIV_STATE_TTL_PROCESSING_NONDETERMINISTIC` | The processing clock with `krishiv.deterministicOrder` on. |
| `KRISHIV_UNSUPPORTED_FEATURE` | An operator whose state can grow for ever does not apply a TTL yet, or the event-time column does not reach the operator. The message names it. |
