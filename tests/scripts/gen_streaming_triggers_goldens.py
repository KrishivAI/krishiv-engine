# SPDX-License-Identifier: Apache-2.0
"""Capture Spark streaming trigger goldens (GOLD-S, 0.4 row S17) from a real Spark run.

Output: tests/spark-golden/streaming/triggers/spark-<ver>.json. Usage (local mode, no server):
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' \
      tests/scripts/gen_streaming_triggers_goldens.py --version 4.2.0
"""

from __future__ import annotations

from streaming_golden_lib import main

CASES: dict = {}


def case(fn):
    CASES[fn.__name__.replace("_", "-")] = fn
    return fn


def five_files(env):
    for i in range(5):
        env.add_file([2 * i, 2 * i + 1])


@case
def available_now_no_limit(env):
    """Five files, AvailableNow, no read limit."""
    five_files(env)
    return env.run()


@case
def available_now_max_files_2(env):
    """Five files, AvailableNow, maxFilesPerTrigger = 2."""
    five_files(env)
    return env.run(env.stream(maxFilesPerTrigger="2"))


@case
def available_now_max_files_1(env):
    """Five files, AvailableNow, maxFilesPerTrigger = 1."""
    five_files(env)
    return env.run(env.stream(maxFilesPerTrigger="1"))


@case
def available_now_max_files_above_count(env):
    """Five files, AvailableNow, maxFilesPerTrigger = 9."""
    five_files(env)
    return env.run(env.stream(maxFilesPerTrigger="9"))


@case
def available_now_latest_first(env):
    """Five files, AvailableNow, maxFilesPerTrigger = 2, latestFirst = true."""
    five_files(env)
    return env.run(env.stream(maxFilesPerTrigger="2", latestFirst="true"))


@case
def once_ignores_max_files(env):
    """Five files, trigger Once, maxFilesPerTrigger = 2."""
    five_files(env)
    return env.run(env.stream(maxFilesPerTrigger="2"), trigger={"once": True})


@case
def once_then_once(env):
    """Trigger Once, then one more file and a second Once from the same checkpoint."""
    env.add_file([1])
    first = env.run(trigger={"once": True})
    env.add_file([2])
    return {"runs": [first, env.run(trigger={"once": True})]}


@case
def available_now_target_is_captured(env):
    """A file added while the first epoch of an AvailableNow run is executing, then a second run."""
    env.add_file([1])
    env.add_file([2])

    def add_late(_batch, _batch_id, _call):
        if env.files == 2:
            env.add_file([3])

    first = env.run(env.stream(maxFilesPerTrigger="1"), on_batch=add_late)
    return {"runs": [first, env.run(env.stream(maxFilesPerTrigger="1"))]}


@case
def max_files_changed_between_runs(env):
    """Four files read with maxFilesPerTrigger = 4, then four more read with maxFilesPerTrigger = 2."""
    for i in range(4):
        env.add_file([i])
    first = env.run(env.stream(maxFilesPerTrigger="4"))
    for i in range(4, 8):
        env.add_file([i])
    return {"runs": [first, env.run(env.stream(maxFilesPerTrigger="2"))]}


if __name__ == "__main__":
    main("triggers", CASES)
