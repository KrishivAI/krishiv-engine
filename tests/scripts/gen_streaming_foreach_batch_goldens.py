# SPDX-License-Identifier: Apache-2.0
"""Capture Spark streaming foreachBatch goldens (GOLD-S, 0.4 row S17) from a real Spark run.

Output: tests/spark-golden/streaming/foreach-batch/spark-<ver>.json. Usage (local mode, no server):
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
      tests/scripts/gen_streaming_foreach_batch_goldens.py --version 4.2.0
"""

from __future__ import annotations

from streaming_golden_lib import main

CASES: dict = {}


def case(fn):
    CASES[fn.__name__.replace("_", "-")] = fn
    return fn


def raises(_batch, _batch_id, _call):
    raise ValueError("boom")


@case
def always_raises(env):
    """A function that always raises: the calls of one run."""
    env.add_file([1])
    return env.run(on_batch=raises)


@case
def raises_in_both_runs(env):
    """A function that raises in the first run and again after the restart."""
    env.add_file([1])
    return {"runs": [env.run(on_batch=raises), env.run(on_batch=raises)]}


@case
def two_actions_same_rows(env):
    """A file is added between two actions on the same batch DataFrame."""
    env.add_file([1, 2])

    def twice(batch, _batch_id, call):
        if env.files == 1:
            env.add_file([3])
        call["second_action_rows"] = sorted(r[0] for r in batch.collect())
        call["count"] = batch.count()

    return env.run(on_batch=twice)


@case
def batch_is_not_streaming(env):
    """isStreaming of the DataFrame handed to the function."""
    env.add_file([1])
    return env.run(on_batch=lambda b, _i, call: call.update(isStreaming=b.isStreaming))


@case
def no_action_commits(env):
    """A function that runs no action on the batch, then a second run with no new data."""
    env.add_file([1])
    calls: list[int] = []

    def once():
        q = (
            env.stream()
            .writeStream.foreachBatch(lambda _b, i: calls.append(i))
            .option("checkpointLocation", env.ckpt)
            .trigger(availableNow=True)
            .start()
        )
        q.awaitTermination()
        seen = list(calls)
        calls.clear()
        return seen

    return {"runs": [once(), once()]}


@case
def raises_after_an_action(env):
    """A function that reads the batch, then raises; the restart sees the same batch id and rows."""
    env.add_file([1, 2])
    first = env.run(on_batch=raises)
    env.add_file([3])
    return {"runs": [first, env.run()]}


if __name__ == "__main__":
    main("foreach-batch", CASES)
