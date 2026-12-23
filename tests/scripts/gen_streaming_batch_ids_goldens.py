# SPDX-License-Identifier: Apache-2.0
"""Capture Spark streaming batch-id goldens (GOLD-S, 0.4 row S17) from a real Spark run.

Output: tests/spark-golden/streaming/batch-ids/spark-<ver>.json. Usage (local mode, no server):
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
      tests/scripts/gen_streaming_batch_ids_goldens.py --version 4.2.0
"""

from __future__ import annotations

from streaming_golden_lib import main

CASES: dict = {}


def case(fn):
    CASES[fn.__name__.replace("_", "-")] = fn
    return fn


def fail_on(batch_id):
    def hook(_batch, bid, _call):
        if bid == batch_id:
            raise RuntimeError("injected")

    return hook


@case
def empty_source(env):
    """AvailableNow over a directory with no files."""
    return env.run()


@case
def rerun_without_new_data(env):
    """One file, a run, a second run with no new data, then a new file and a third run."""
    env.add_file([1])
    runs = [env.run(), env.run()]
    env.add_file([2])
    return {"runs": [*runs, env.run()]}


@case
def once_without_new_data(env):
    """One file, trigger Once, then Once again with no new data."""
    env.add_file([1])
    return {"runs": [env.run(trigger={"once": True}), env.run(trigger={"once": True})]}


@case
def empty_file(env):
    """A new file with zero rows, then a file with one row."""
    env.add_file([])
    first = env.run()
    env.add_file([1])
    return {"runs": [first, env.run()]}


@case
def filter_removes_every_row(env):
    """New input whose rows are all removed by a filter."""
    env.add_file([1])
    return env.run(env.stream().where("v > 100"))


@case
def ids_continue_across_runs(env):
    """Three files split one per epoch, then two more in a later run."""
    for i in range(3):
        env.add_file([i])
    first = env.run(env.stream(maxFilesPerTrigger="1"))
    for i in range(3, 5):
        env.add_file([i])
    return {"runs": [first, env.run(env.stream(maxFilesPerTrigger="1"))]}


@case
def failed_first_batch_is_replayed(env):
    """Batch 0 fails; a file is added before the restart."""
    env.add_file([1])
    first = env.run(on_batch=fail_on(0))
    env.add_file([2])
    return {"runs": [first, env.run()]}


@case
def failed_middle_batch_is_replayed(env):
    """Batch 1 of 3 fails; the restart continues from the same checkpoint."""
    for i in range(3):
        env.add_file([i])
    first = env.run(env.stream(maxFilesPerTrigger="1"), on_batch=fail_on(1))
    return {"runs": [first, env.run(env.stream(maxFilesPerTrigger="1"))]}


if __name__ == "__main__":
    main("batch-ids", CASES)
