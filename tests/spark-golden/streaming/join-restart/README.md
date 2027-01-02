# A stream-stream join restarted with another definition (0.4 row S3)

Status: **observed on a real Spark 4.2.0 run**, written whole by `tests/scripts/gen_streaming_join_restart_goldens.py`.
Run it with the command of [`../join/README.md`](../join/README.md) and this script's name. The definitions, steps and
cases are in the script; the first two steps run with `first`, the others with `second`, from the same checkpoint.

What the run shows:

- **These changes stop the query in its first batch**, with `STREAM_FAILED` whose message names
  `STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE`: inner to any outer join or to left semi, left outer to right or full outer,
  left semi to inner or left outer, an interval condition to a plain key condition, the left watermark removed, and an
  input column added or removed.
- Another number or type of key columns stops it with `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE`.
- **These changes run on the old state without an error**: left or full outer to inner, a wider or narrower interval, an
  added residual, another key column of the same type, a plain key condition to an interval, and the sides exchanged.

Why the first group stops: a side's stored value is its input columns and then `matched BooleanType true`, and Spark
compares it with the new plan's. Most of these changes alter only whether the side's time column may be NULL (`lt` or
`rt` goes from `false` to `true`, because the plan no longer filters its NULLs out). Left semi also drops `rv`, which
no longer reaches the join, and the added or removed column changes the columns themselves.

Limits: `control-inner-interval_long_key` fails in its first step, so it is no control. All values that meet under the
residual are equal, so `*-interval_residual` returns no row after the change and shows only that the query runs.
