# SPDX-License-Identifier: Apache-2.0
"""Capture goldens of stateful Python in Spark streaming (GOLD-S, G19): `transformWithStateInPandas` and
`applyInPandasWithState`.

Output: tests/spark-golden/streaming/stateful-python/spark-<ver>.json. Needs pandas, pyarrow, protobuf and grpc next to
PySpark (local mode, no server):
  env -u SPARK_HOME uv run --no-project --python 3.12 --with 'pyspark==4.2.0' --with 'pandas==3.1.1' \
      --with 'pyarrow==26.0.1' --with protobuf --with grpcio --with setuptools \
      tests/scripts/gen_streaming_stateful_python_goldens.py --version 4.2.0

The pandas and pyarrow versions are those of tests/udf-worker/requirements.txt, where the replay runs: before pandas 3 a
null text key of `applyInPandasWithState` is None, not nan.

Every case runs with one shuffle partition and one input file per batch, so `log` is the order in which Spark called the
user's code. Times are event times in milliseconds; a wall-clock value is never recorded.
"""

from __future__ import annotations

import json
import os
import re
import threading
import time

import pandas as pd
from pyspark.sql.streaming.stateful_processor import StatefulProcessor

from streaming_golden_lib import error_of, main, scrub

CASES: dict = {}
LIMIT_S = 120  # a query without a new batch for this long is recorded as one that hangs
DAY = 86_400_000
RAISED = re.compile(r"^(?:[\w.]*\.)?(\w+(?:Error|Exception)): (.*)$", re.MULTILINE)


def case(fn):
    CASES[fn.__name__.replace("_", "-")] = fn
    return fn


def add(env, *rows) -> None:
    """One input file: rows of (key, event time in ms, value). It is one batch of the query."""
    path = env.input / f"part-{env.files:04d}.json"
    tmp = env.work / f"tmp-{env.files:04d}"
    tmp.write_text("".join(json.dumps(dict(zip("ktv", r, strict=True))) + "\n" for r in rows))
    mtime = 1_700_000_000 + 10 * env.files
    os.utime(tmp, (mtime, mtime))
    tmp.rename(path)
    env.files += 1


def source(env, watermark: str | None = "0 seconds"):
    env.spark.conf.set("spark.sql.shuffle.partitions", "1")
    df = (
        env.spark.readStream.schema("k STRING, t LONG, v LONG")
        .option("maxFilesPerTrigger", 1)
        .json(str(env.input))
        .selectExpr("k", "timestamp_millis(t) AS ts", "v")
    )
    return df.withWatermark("ts", watermark) if watermark else df


def run(env, df, mode: str = "update", batches: int | None = None) -> dict:
    """Runs to the end of the input and returns the log rows of each batch in the order Spark produced them.

    With processing time Spark always has another batch to run, so such a query is stopped after `batches` batches."""
    calls: list[dict] = []
    enough = threading.Event()

    def sink(batch, batch_id):
        if enough.is_set():
            return
        calls.append({"batchId": batch_id, "log": [r[0] for r in batch.collect()]})
        if len(calls) == batches:
            enough.set()

    out: dict = {"calls": calls}
    query = None
    try:
        query = (
            df.writeStream.foreachBatch(sink)
            .outputMode(mode)
            .option("checkpointLocation", env.ckpt)
            .trigger(availableNow=True)
            .start()
        )
        done, deadline = 0, time.monotonic() + LIMIT_S
        while not enough.is_set() and not query.awaitTermination(0.2):
            if len(calls) > done:
                done, deadline = len(calls), time.monotonic() + LIMIT_S
            if time.monotonic() > deadline:
                out["hangs"] = True
                break
    except Exception as exc:
        out["error"] = failure(exc, env)
    finally:
        if query is not None:
            query.stop()
    return out


def collect(env, df) -> list | str:
    """The log rows of a batch query, or "hangs" when it still runs after the limit."""
    late = threading.Event()

    def cancel():
        late.set()
        env.spark.sparkContext.cancelAllJobs()

    timer = threading.Timer(LIMIT_S, cancel)
    timer.start()
    try:
        return [r[0] for r in df.collect()]
    except Exception:
        if late.is_set():
            return "hangs"
        raise
    finally:
        timer.cancel()


def failure(exc: BaseException, env) -> dict:
    """The error's fields, and the Python exceptions its text quotes from the worker."""
    seen = error_of(exc, str(env.work))
    raised = [f"{m[0]}: {scrub(m[1], str(env.work))}" for m in RAISED.findall(str(exc))]
    seen["raised"] = sorted(set(raised))
    seen.pop("parameters")
    return seen


def frame(lines) -> pd.DataFrame:
    return pd.DataFrame({"log": pd.Series(list(lines), dtype="object")})


def attempt(fn) -> str:
    """What a call gives: its value, or the class and condition of what it raises."""
    try:
        return repr(plain(fn()))
    except Exception as exc:
        get_condition = getattr(exc, "getCondition", None)
        condition = get_condition() if get_condition is not None else None
        return f"{type(exc).__name__}({condition or str(exc).splitlines()[0]})"


def plain(value):
    """Rows as tuples and iterators as lists, so that the text does not depend on a class's repr."""
    if value is None or isinstance(value, (str, bytes, bool)):
        return value
    if isinstance(value, tuple):
        return tuple(plain(v) for v in value)
    if hasattr(value, "__iter__"):
        return [plain(v) for v in value]
    return value.item() if hasattr(value, "item") else value


class Logged(StatefulProcessor):
    """A processor whose output is the log of its calls. A case overrides `data`, `timer` or `initial`."""

    def init(self, handle):
        self.h = handle
        self.state = handle.getValueState("s", "n LONG")

    def handleInputRows(self, key, rows, timerValues):
        values = [v for pdf in rows for v in pdf["v"].tolist()]
        out = [f"data {plain(key)} {sorted(values)} wm={timerValues.getCurrentWatermarkInMs()}"]
        self.data(key[0], sorted(values), timerValues, out.append)
        yield frame(out)

    def handleExpiredTimer(self, key, timerValues, expiredTimerInfo):
        at = expiredTimerInfo.getExpiryTimeInMs()
        out = [f"timer {plain(key)} {self.name_of(at)} wm={timerValues.getCurrentWatermarkInMs()}"]
        self.timer(key[0], at, timerValues, out.append)
        yield frame(out)

    def name_of(self, at):
        return at

    def data(self, key, values, times, log):
        pass

    def timer(self, key, at, times, log):
        pass

    def close(self):
        pass


def tws(
    env, processor, time_mode="EventTime", mode="Update", initial=None, watermark="0 seconds", batches=None
) -> dict:
    grouped = source(env, watermark).groupBy("k")
    df = grouped.transformWithStateInPandas(processor, "log STRING", mode, time_mode, initial)
    return run(env, df, mode.lower(), batches)


# --- transformWithState: state variables ---------------------------------------------------------------------------


@case
def tws_value_calls(env):
    """ValueState: every call, on a key without and with a value, and after a restart of the batch loop."""

    class P(Logged):
        def data(self, key, values, times, log):
            s = self.state
            log(f"exists={attempt(s.exists)} get={attempt(s.get)}")
            log(f"clear={attempt(s.clear)} exists={attempt(s.exists)}")
            log(f"update={attempt(lambda: s.update((values[0],)))} get={attempt(s.get)} exists={attempt(s.exists)}")
            log(f"update null={attempt(lambda: s.update((None,)))} get={attempt(s.get)} exists={attempt(s.exists)}")
            s.update((values[-1],))

    add(env, ("a", 1000, 1), ("b", 1000, 2))
    add(env, ("a", 2000, 3))
    return tws(env, P(), "None")


@case
def tws_list_calls(env):
    """ListState: put, append, clear, empty lists."""

    class P(Logged):
        def init(self, handle):
            super().init(handle)
            self.l = handle.getListState("l", "n LONG")

        def data(self, key, values, times, log):
            s = self.l
            log(f"exists={attempt(s.exists)} get={attempt(s.get)}")
            log(f"append={attempt(lambda: s.appendValue((1,)))} get={attempt(s.get)}")
            log(f"append list={attempt(lambda: s.appendList([(2,), (3,)]))} get={attempt(s.get)}")
            log(f"put={attempt(lambda: s.put([(9,), (8,)]))} get={attempt(s.get)}")
            log(f"clear={attempt(s.clear)} get={attempt(s.get)} exists={attempt(s.exists)}")
            s.appendValue((values[0],))

    add(env, ("a", 1000, 1))
    add(env, ("a", 2000, 2))
    return tws(env, P(), "None")


@case
def tws_list_empty(env):
    """An empty list given to `appendList` and to `put`. It ends Spark's state server: one query each."""

    class P(Logged):
        def __init__(self, call):
            self.call = call

        def init(self, handle):
            super().init(handle)
            self.l = handle.getListState("l", "n LONG")

        def data(self, key, values, times, log):
            getattr(self.l, self.call)([])

    add(env, ("a", 1000, 1))
    out = {}
    for call in ["appendList", "put"]:
        env.ckpt = str(env.work / f"ckpt-{call}")
        out[call] = tws(env, P(call), "None")
    return out


@case
def tws_map_calls(env):
    """MapState: every call, the order of its iterators, and a map emptied by removing its keys."""

    class P(Logged):
        def init(self, handle):
            super().init(handle)
            self.m = handle.getMapState("m", "mk STRING", "n LONG")

        def data(self, key, values, times, log):
            m = self.m
            log(f"exists={attempt(m.exists)} iterator={attempt(m.iterator)}")
            log(f"get={attempt(lambda: m.getValue(('x',)))} contains={attempt(lambda: m.containsKey(('x',)))}")
            log(f"remove absent={attempt(lambda: m.removeKey(('x',)))}")
            for name, n in [("b", 1), ("aaa", 2), ("", 3), ("c", 4), ("b", 5)]:
                m.updateValue((name,), (n,))
            log(f"iterator={attempt(m.iterator)}")
            log(f"keys={attempt(m.keys)} values={attempt(m.values)}")
            log(f"get={attempt(lambda: m.getValue(('b',)))} contains={attempt(lambda: m.containsKey(('b',)))}")
            for name in ["b", "aaa", "", "c"]:
                m.removeKey((name,))
            log(f"all removed: exists={attempt(m.exists)} keys={attempt(m.keys)}")
            m.updateValue(("z",), (values[0],))
            log(f"clear={attempt(m.clear)} exists={attempt(m.exists)}")
            m.updateValue(("kept",), (values[0],))

    add(env, ("a", 1000, 1))
    add(env, ("a", 2000, 2))
    return tws(env, P(), "None")


@case
def tws_state_of_other_keys(env):
    """State belongs to its key; the null key is a key."""

    class P(Logged):
        def data(self, key, values, times, log):
            log(f"get={attempt(self.state.get)}")
            self.state.update((values[0],))

    add(env, ("a", 1000, 1), (None, 1000, 2), ("b", 1000, 3))
    add(env, ("b", 2000, 4), (None, 2000, 5), ("a", 2000, 6))
    return tws(env, P(), "None")


@case
def tws_delete_if_exists(env):
    """deleteIfExists of a variable of the first run, by the init of a second run."""

    class First(Logged):
        def data(self, key, values, times, log):
            self.state.update((values[0],))

    class Second(Logged):
        def init(self, handle):
            handle.deleteIfExists("s")
            handle.deleteIfExists("never")
            self.h = handle
            self.state = handle.getValueState("s2", "n LONG")

        def data(self, key, values, times, log):
            log(f"get={attempt(self.state.get)}")

    add(env, ("a", 1000, 1))
    first = tws(env, First(), "None")
    add(env, ("a", 2000, 2))
    return {"runs": [first, tws(env, Second(), "None")]}


@case
def tws_restart_keeps_state(env):
    """A second run reads the state and the timers of the first."""

    class P(Logged):
        def data(self, key, values, times, log):
            log(f"get={attempt(self.state.get)} timers={attempt(self.h.listTimers)}")
            self.state.update((values[0],))
            self.h.registerTimer(50_000 + values[0])

    add(env, ("a", 1000, 1))
    first = tws(env, P())
    add(env, ("a", 2000, 2))
    return {"runs": [first, tws(env, P())]}


@case
def tws_restart_changes_a_variable(env):
    """A second run whose init defines the variable of the first differently, and one with another mode."""

    class P(Logged):
        def __init__(self, kind, *schemas):
            self.kind, self.schemas = kind, schemas

        def init(self, handle):
            self.h = handle
            self.state = getattr(handle, f"get{self.kind}State")("s", *self.schemas)

        def data(self, key, values, times, log):
            if self.kind == "Value":
                log(f"get={attempt(self.state.get)}")
                self.state.update((values[0],))
            elif self.kind == "List":
                log(f"get={attempt(self.state.get)}")
                self.state.put([(values[0],)])
            else:
                log(f"get={attempt(self.state.iterator)}")
                self.state.updateValue((values[0],), (values[0],))

    value, items = P("Value", "n LONG"), P("Map", "k LONG", "n LONG")
    cases = {
        "value to list": (value, P("List", "n LONG")),
        "value to map": (value, items),
        "map to value": (items, value),
        "value type": (value, P("Value", "n STRING")),
        "value field added": (value, P("Value", "n LONG, m LONG")),
        "value renamed": (value, P("Value", "m LONG")),
        "value to not null": (value, P("Value", "n LONG NOT NULL")),
        "value to nullable": (P("Value", "n LONG NOT NULL"), value),
        "map key type": (items, P("Map", "k STRING", "n LONG")),
        "map key renamed": (items, P("Map", "l LONG", "n LONG")),
        "map value type": (items, P("Map", "k LONG", "n STRING")),
        "time mode": (value, value, "EventTime", "Update"),
        "output mode": (value, value, "None", "Append"),
    }
    out = {}
    for n, (name, (before, after, *modes)) in enumerate(cases.items()):
        env.ckpt, env.input = str(env.work / f"ckpt-{n}"), env.work / f"input-{n}"
        env.input.mkdir()
        add(env, ("a", 1000, 1))
        first = tws(env, before, "None")
        add(env, ("a", 2000, 2))
        out[name] = {"runs": [first, tws(env, after, *(modes or ["None"]))]}
    return out


# --- transformWithState: timers ------------------------------------------------------------------------------------


@case
def tws_timer_calls(env):
    """registerTimer twice for one time, deleteTimer of a known and an unknown time, and the order of listTimers."""

    class P(Logged):
        def data(self, key, values, times, log):
            h = self.h
            for at in [30_000, 20_000, 20_000, 100_000, 9_000_000]:
                log(f"register {at}={attempt(lambda at=at: h.registerTimer(at))}")
            log(f"list={attempt(h.listTimers)}")
            log(f"delete={attempt(lambda: h.deleteTimer(30_000))} absent={attempt(lambda: h.deleteTimer(1))}")
            log(f"list={attempt(h.listTimers)}")

    add(env, ("a", 1000, 1))
    return tws(env, P())


@case
def tws_timer_at_the_watermark(env):
    """Timers one ms before, at and one ms after the watermark, and the batch in which each fires."""

    class P(Logged):
        def data(self, key, values, times, log):
            if key == "a":
                for at in [9_999, 10_000, 10_001]:
                    self.h.registerTimer(at)

    add(env, ("a", 1000, 1))
    add(env, ("b", 10_000, 1))
    add(env, ("b", 10_000, 2))
    add(env, ("b", 10_001, 3))
    return tws(env, P())


@case
def tws_order_of_data_and_timers(env):
    """Keys with data, keys with due timers and a key with both: the order of the calls of one batch."""

    class P(Logged):
        def data(self, key, values, times, log):
            if values == [1]:
                self.h.registerTimer({"a": 7000, "b": 5000, "c": 6000, "d": 5000}[key])

    add(env, ("d", 1000, 1), ("b", 1000, 1), ("a", 1000, 1), ("c", 1000, 1))
    add(env, ("z", 20_000, 2))
    add(env, ("c", 20_000, 2), ("a", 20_000, 2), ("e", 20_000, 2))
    return tws(env, P())


@case
def tws_timer_in_the_past(env):
    """A data call registers a timer already due: whether it fires in the same batch."""

    class P(Logged):
        def data(self, key, values, times, log):
            self.h.registerTimer(5)
            log(f"list={attempt(self.h.listTimers)}")

    add(env, ("a", 10_000, 1))
    add(env, ("a", 10_000, 2))
    return tws(env, P())


@case
def tws_timer_registered_while_firing(env):
    """A handler registers a timer that is already due, later or earlier than its own, and one not due."""

    class P(Logged):
        def data(self, key, values, times, log):
            if key == "a":
                self.h.registerTimer(2000)

        def timer(self, key, at, times, log):
            if at == 2000:
                for new in [1000, 3000, 90_000]:
                    self.h.registerTimer(new)
            log(f"list={attempt(self.h.listTimers)}")

    add(env, ("a", 1000, 1))
    add(env, ("b", 10_000, 1))
    add(env, ("b", 10_000, 2))
    add(env, ("b", 10_000, 3))
    return tws(env, P())


@case
def tws_timer_registered_again_while_firing(env):
    """A handler registers the very time it fires for."""

    class P(Logged):
        def data(self, key, values, times, log):
            if key == "a":
                self.h.registerTimer(2000)

        def timer(self, key, at, times, log):
            log(f"list before={attempt(self.h.listTimers)}")
            self.h.registerTimer(at)
            log(f"list after={attempt(self.h.listTimers)}")

    add(env, ("a", 1000, 1))
    add(env, ("b", 10_000, 1))
    add(env, ("b", 10_000, 2))
    add(env, ("b", 10_000, 3))
    return tws(env, P())


@case
def tws_timer_deleted_while_firing(env):
    """The handler of a key's first due timer deletes the key's second due timer."""

    class P(Logged):
        def data(self, key, values, times, log):
            if key == "a":
                self.h.registerTimer(2000)
                self.h.registerTimer(3000)

        def timer(self, key, at, times, log):
            if at == 2000:
                self.h.deleteTimer(3000)
            log(f"list={attempt(self.h.listTimers)}")

    add(env, ("a", 1000, 1))
    add(env, ("b", 10_000, 1))
    add(env, ("b", 10_000, 2))
    return tws(env, P())


@case
def tws_timer_deleted_by_data(env):
    """A data call deletes a timer that is due in the same batch."""

    class P(Logged):
        def data(self, key, values, times, log):
            if values == [1]:
                self.h.registerTimer(2000)
            else:
                self.h.deleteTimer(2000)
            log(f"list={attempt(self.h.listTimers)}")

    add(env, ("a", 10_000, 1))
    add(env, ("a", 10_000, 2))
    return tws(env, P())


@case
def tws_processing_time_timers(env):
    """Timers at the batch's processing time and one ms and one day after it. The log names them by distance."""

    class P(Logged):
        def init(self, handle):
            super().init(handle)
            self.base = handle.getValueState("base", "t LONG")

        def data(self, key, values, times, log):
            now = times.getCurrentProcessingTimeInMs()
            if key == "a":
                self.base.update((now,))
                self.h.registerTimer(now)
                self.h.registerTimer(now + 1)
                self.h.registerTimer(now + DAY)

        def handleExpiredTimer(self, key, timerValues, expiredTimerInfo):
            at = expiredTimerInfo.getExpiryTimeInMs()
            now = timerValues.getCurrentProcessingTimeInMs()
            base = self.base.get()[0]
            yield frame([f"timer {plain(key)} base+{at - base} due={at <= now} same batch={now == base}"])

    add(env, ("a", 1000, 1))
    add(env, ("b", 1000, 1))
    return tws(env, P(), "ProcessingTime", watermark=None, batches=4)


@case
def tws_ttl(env):
    """State that lives for 12 s, in batches 1 to 4 about 0, 7, 13 and 13 s after batch 1: the handler sleeps.
    Batch 0 only starts the worker, which takes seconds.

    A read does not extend a life and a write does; each list element and map entry has its own. Map entry 2 is removed
    and put back in batch 2: batch 3 still has it and batch 4 does not. Entry 3, written over in batch 2, stays."""

    class P(Logged):
        def init(self, handle):
            super().init(handle)
            self.kept = handle.getValueState("kept", "n LONG", 12_000)
            self.read = handle.getValueState("read", "n LONG", 12_000)
            self.items = handle.getListState("items", "n LONG", 12_000)
            self.map = handle.getMapState("map", "n LONG", "n LONG", 12_000)

        def data(self, key, values, times, log):
            if key == "start":
                return
            step = values[0]
            entries = sorted(self.map.iterator())
            log(f"kept={plain(self.kept.get())} read={plain(self.read.get())} items={plain(self.items.get())}")
            log(f"map={plain(entries)} has 2={self.map.containsKey((2,))}")
            if step == 0:
                self.read.update((0,))
                self.map.updateValue((1,), (0,))
                self.map.updateValue((2,), (0,))
                self.map.updateValue((3,), (0,))
            if step == 1:
                self.map.removeKey((2,))
                self.map.updateValue((2,), (1,))
                self.map.updateValue((3,), (1,))
            if step < 2:
                self.kept.update((step,))
                self.items.appendValue((step,))
            time.sleep((7, 6, 0, 0)[step])

    add(env, ("start", 1000, 0))
    for step in range(4):
        add(env, ("a", 1000, step))
    return tws(env, P(), "ProcessingTime", watermark=None, batches=5)


@case
def tws_late_rows(env):
    """Rows before, at and after the watermark, and a row with a null event time."""
    add(env, ("a", 10_000, 1))
    add(env, ("a", 9_999, 2), ("a", 10_000, 3), ("a", 10_001, 4), ("a", None, 5), ("late", 1, 6))
    add(env, ("a", 20_000, 7), ("a", 9_999, 8), ("a", 10_000, 9), ("a", 10_001, 10), ("a", None, 11), ("late", 1, 12))
    return tws(env, Logged())


@case
def tws_late_rows_without_time_mode(env):
    """The same rows with time mode None: whether the watermark drops anything."""
    add(env, ("a", 10_000, 1))
    add(env, ("a", 9_999, 2), ("a", 10_000, 3), ("a", 10_001, 4), ("a", None, 5), ("late", 1, 6))
    add(env, ("a", 20_000, 7), ("a", 9_999, 8), ("a", 10_000, 9), ("a", 10_001, 10), ("a", None, 11), ("late", 1, 12))
    return tws(env, Logged(), "None")


# --- transformWithState: initial state, output modes, input -----------------------------------------------------------


class Initial(Logged):
    """Stores and logs the initial state; the log line of a key without data shows up in its timer."""

    def init(self, handle):
        super().init(handle)
        self.seen = handle.getListState("seen", "line STRING")

    def handleInitialState(self, key, initialState, timerValues):
        rows = initialState.values.tolist() if hasattr(initialState, "values") else "?"
        self.seen.appendValue((f"initial {plain(key)} {plain(rows)} wm={timerValues.getCurrentWatermarkInMs()}",))
        self.state.update((initialState["n"].iloc[0],))
        self.h.registerTimer(5000)

    def data(self, key, values, times, log):
        log(f"get={attempt(self.state.get)} seen={attempt(self.seen.get)}")

    def timer(self, key, at, times, log):
        log(f"get={attempt(self.state.get)} seen={attempt(self.seen.get)}")


def initial_rows(env, *rows):
    return env.spark.createDataFrame(rows, "k STRING, n LONG").groupBy("k")


@case
def tws_initial_state(env):
    """Initial state for a key with data and a key without: its calls, then the later batches and a restart."""
    add(env, ("both", 1000, 1), ("data", 1000, 2))
    add(env, ("both", 10_000, 3))
    add(env, ("data", 10_000, 4))
    first = tws(env, Initial(), initial=initial_rows(env, ("both", 10), ("state", 20)))
    add(env, ("both", 11_000, 5))
    return {"runs": [first, tws(env, Initial(), initial=initial_rows(env, ("both", 10), ("state", 20)))]}


@case
def tws_initial_state_twice_for_a_key(env):
    """Two initial rows of one key."""
    add(env, ("a", 1000, 1))
    return tws(env, Initial(), initial=initial_rows(env, ("a", 10), ("a", 20)))


@case
def tws_output_modes(env):
    """The operator accepts each output mode; what the batches give."""
    add(env, ("a", 1000, 1))
    add(env, ("a", 2000, 2), ("b", 2000, 3))
    out = {}
    for mode in ["Append", "Update", "Complete"]:
        env.ckpt = str(env.work / f"ckpt-{mode}")
        out[mode] = tws(env, Logged(), "None", mode)
    return out


@case
def tws_input_not_read(env):
    """A handler that yields nothing and reads no rows, but writes state."""

    class P(Logged):
        def handleInputRows(self, key, rows, timerValues):
            before = self.state.get()
            self.state.update(((before[0] if before else 0) + 1,))
            if before:
                yield frame([f"get={plain(before)}"])

    add(env, ("a", 1000, 1), ("b", 1000, 1))
    add(env, ("a", 2000, 2))
    return tws(env, P(), "None")


@case
def tws_state_written_after_the_last_output(env):
    """State written after the last yield is kept."""

    class P(Logged):
        def handleInputRows(self, key, rows, timerValues):
            yield frame([f"get={attempt(self.state.get)}"])
            self.state.update((7,))

    add(env, ("a", 1000, 1))
    add(env, ("a", 2000, 2))
    return tws(env, P(), "None")


@case
def tws_batch_query(env):
    """A batch query: data, then every timer it registered."""

    class P(Logged):
        def __init__(self, timers):
            self.timers = timers

        def data(self, key, values, times, log):
            log(f"exists={attempt(self.state.exists)}")
            for at in self.timers:
                log(f"register={attempt(lambda at=at: self.h.registerTimer(at))}")

    df = env.spark.createDataFrame([("a", 1), ("b", 2), ("a", 3)], "k STRING, v LONG").coalesce(1)
    env.spark.conf.set("spark.sql.shuffle.partitions", "1")
    out = {}
    for time_mode, timers in {"None": [], "ProcessingTime": [1, 5000]}.items():
        try:
            got = df.groupBy("k").transformWithStateInPandas(P(timers), "log STRING", "Update", time_mode)
            out[time_mode] = collect(env, got)
        except Exception as exc:
            out[time_mode] = failure(exc, env)
    return out


# --- transformWithState: errors --------------------------------------------------------------------------------------


@case
def tws_errors_in_calls(env):
    """Wrong calls, each in its own query and not caught: an error can end Spark's state server, and the next call of a
    handler that caught it then waits for an answer that never comes."""

    class P(Logged):
        def __init__(self, in_init=None, in_data=None):
            self.in_init = in_init
            self.in_data = in_data

        def init(self, handle):
            super().init(handle)
            self.line = f"init={plain(self.in_init(handle))}" if self.in_init else "init"

        def data(self, key, values, times, log):
            log(self.line)
            if self.in_data:
                log(f"data={plain(self.in_data(self))}")

    add(env, ("a", 1000, 1))
    cases = {
        "same name": P(in_init=lambda h: h.getValueState("s", "n LONG") and None),
        "timer in init": P(in_init=lambda h: h.registerTimer(1)),
        "ttl": P(in_init=lambda h: h.getValueState("ttl", "n LONG", 1000) and None),
        "register": P(in_data=lambda p: p.h.registerTimer(1)),
        "delete": P(in_data=lambda p: p.h.deleteTimer(1)),
        "list": P(in_data=lambda p: list(p.h.listTimers())),
        "text for a long": P(in_data=lambda p: p.state.update(("x",))),
        "too wide": P(in_data=lambda p: p.state.update((1, 2))),
        "variable outside init": P(in_data=lambda p: p.h.getValueState("late", "n LONG") and None),
    }
    out = {}
    for n, (name, processor) in enumerate(cases.items()):
        env.ckpt = str(env.work / f"ckpt-{n}")
        out[name] = tws(env, processor, "None")
    return out


@case
def tws_user_code_raises(env):
    """An exception of the handler, of init and of a timer."""

    class InData(Logged):
        def data(self, key, values, times, log):
            raise ValueError("boom in data")

    class InInit(Logged):
        def init(self, handle):
            raise ValueError("boom in init")

    class InTimer(Logged):
        def data(self, key, values, times, log):
            self.h.registerTimer(1)

        def timer(self, key, at, times, log):
            raise ValueError("boom in timer")

    add(env, ("a", 1000, 1))
    out = {}
    for name, processor in [("data", InData()), ("init", InInit()), ("timer", InTimer())]:
        env.ckpt = str(env.work / f"ckpt-{name}")
        out[name] = tws(env, processor)
    return out


@case
def tws_event_time_without_watermark(env):
    """Time mode EventTime over a source without a watermark."""
    add(env, ("a", 1000, 1))
    return tws(env, Logged(), watermark=None)


@case
def tws_bad_arguments(env):
    """An unknown time mode and an unknown output mode."""
    add(env, ("a", 1000, 1))
    out = {}
    for name, args in [("time mode", ("Sometimes", "Update")), ("output mode", ("None", "Sometimes"))]:
        env.ckpt = str(env.work / f"ckpt-{name[0]}")
        try:
            out[name] = tws(env, Logged(), *args)
        except Exception as exc:
            out[name] = failure(exc, env)
    return out


# --- applyInPandasWithState ----------------------------------------------------------------------------------------


def group_state(env, fn, timeout="NoTimeout", mode="update", watermark="0 seconds", batches=None) -> dict:
    df = source(env, watermark).groupBy("k").applyInPandasWithState(fn, "log STRING", "n LONG", mode, timeout)
    return run(env, df, mode, batches)


def seen(state) -> str:
    return f"exists={state.exists} option={attempt(lambda: state.getOption)} timed out={state.hasTimedOut}"


def values_of(pdfs) -> list:
    return sorted(v for pdf in pdfs for v in pdf["v"].tolist())


@case
def group_state_calls(env):
    """update, remove and get of the state object, and what the next batch sees."""

    def fn(key, pdfs, state):
        values = values_of(pdfs)
        out = [f"data {plain(key)} {values} {seen(state)} get={attempt(lambda: state.get)}"]
        out.append(f"update={attempt(lambda: state.update((values[0],)))} {seen(state)}")
        if key[0] == "removed":
            out.append(f"remove={attempt(state.remove)} {seen(state)} get={attempt(lambda: state.get)}")
        yield frame(out)

    add(env, ("a", 1000, 1), ("removed", 1000, 2), (None, 1000, 3))
    add(env, ("a", 2000, 4), ("removed", 2000, 5), (None, 2000, 6))
    return group_state(env, fn)


@case
def group_state_timeout_at_the_watermark(env):
    """Timeouts one ms before, at and one ms after the watermark, and the batch in which each group times out."""

    def fn(key, pdfs, state):
        if state.hasTimedOut:
            yield frame([f"timeout {plain(key)} {seen(state)} wm={state.getCurrentWatermarkMs()}"])
            state.remove()
            return
        out = [f"data {plain(key)} {values_of(pdfs)} {seen(state)} wm={state.getCurrentWatermarkMs()}"]
        state.update((1,))
        if key[0] != "clock":
            state.setTimeoutTimestamp({"before": 9_999, "at": 10_000, "after": 10_001}[key[0]])
        yield frame(out)

    add(env, ("before", 1000, 1), ("at", 1000, 1), ("after", 1000, 1))
    add(env, ("clock", 10_000, 1))
    add(env, ("clock", 10_001, 2))
    add(env, ("clock", 10_002, 3))
    return group_state(env, fn, "EventTimeTimeout")


@case
def group_state_order_of_data_and_timeouts(env):
    """Groups with data and groups that time out in one batch; a due group whose data call changes nothing does too."""

    def fn(key, pdfs, state):
        what = "timeout" if state.hasTimedOut else "data"
        out = [f"{what} {plain(key)} {values_of(pdfs)} {seen(state)}"]
        if state.hasTimedOut:
            state.remove()
        elif state.getCurrentWatermarkMs() < 5000:
            state.update((1,))
            state.setTimeoutTimestamp(5000)
        yield frame(out)

    add(env, ("d", 1000, 1), ("b", 1000, 1), ("a", 1000, 1), ("c", 1000, 1))
    add(env, ("c", 20_000, 2), ("z", 20_000, 2))
    add(env, ("c", 20_000, 3), ("e", 20_000, 3))
    add(env, ("e", 20_000, 4))
    return group_state(env, fn, "EventTimeTimeout")


@case
def group_state_timeout_is_dropped_by_a_call(env):
    """A data call that sets no timeout: whether the old timeout stays."""

    def fn(key, pdfs, state):
        what = "timeout" if state.hasTimedOut else "data"
        out = [f"{what} {plain(key)} {values_of(pdfs)} {seen(state)} old={state.oldTimeoutTimestamp}"]
        if not state.exists:
            state.update((1,))
            if key[0] == "a":
                state.setTimeoutTimestamp(8000)
        yield frame(out)

    add(env, ("a", 1000, 1))
    add(env, ("a", 2000, 2))
    add(env, ("clock", 20_000, 3))
    add(env, ("clock", 20_000, 4))
    return group_state(env, fn, "EventTimeTimeout")


@case
def group_state_remove_with_a_timeout(env):
    """State removed, or never set, with a timeout set in the same call; and a timed-out call that keeps its state."""

    def fn(key, pdfs, state):
        what = "timeout" if state.hasTimedOut else "data"
        out = [f"{what} {plain(key)} {values_of(pdfs)} {seen(state)}"]
        if not state.hasTimedOut and key[0] != "clock":
            if key[0] != "never set":
                state.update((1,))
            if key[0] == "remove first":
                state.remove()
            out.append(f"set timeout={attempt(lambda: state.setTimeoutTimestamp(5000))}")
            if key[0] == "remove last":
                state.remove()
        yield frame(out)

    add(env, ("remove first", 1000, 1), ("remove last", 1000, 1), ("never set", 1000, 1), ("kept", 1000, 1))
    add(env, ("clock", 20_000, 2))
    add(env, ("clock", 20_000, 3))
    add(env, ("clock", 20_000, 4), ("kept", 20_000, 4))
    return group_state(env, fn, "EventTimeTimeout")


@case
def group_state_processing_time_timeout(env):
    """A duration of 1 ms and of one day, with a later batch at least 5 ms after the first."""

    def fn(key, pdfs, state):
        what = "timeout" if state.hasTimedOut else "data"
        out = [f"{what} {plain(key)} {values_of(pdfs)} {seen(state)}"]
        if what == "data" and key[0] in ("short", "long"):
            state.update((1,))
            state.setTimeoutDuration(1 if key[0] == "short" else DAY)
        yield frame(out)

    add(env, ("short", 1000, 1), ("long", 1000, 1))
    add(env, ("clock", 1000, 2))
    return group_state(env, fn, "ProcessingTimeTimeout", watermark=None, batches=4)


@case
def group_state_late_rows(env):
    """Rows before, at and after the watermark, with and without an event-time timeout."""

    def fn(key, pdfs, state):
        yield frame([f"data {plain(key)} {values_of(pdfs)}"])

    add(env, ("a", 10_000, 1))
    add(env, ("a", 9_999, 2), ("a", 10_000, 3), ("a", 10_001, 4), ("a", None, 5), ("late", 1, 6))
    add(env, ("a", 20_000, 7), ("a", 9_999, 8), ("a", 10_000, 9), ("a", 10_001, 10), ("a", None, 11), ("late", 1, 12))
    out = {}
    for timeout in ["NoTimeout", "EventTimeTimeout"]:
        env.ckpt = str(env.work / f"ckpt-{timeout}")
        out[timeout] = group_state(env, fn, timeout)
    return out


@case
def group_state_input_not_read(env):
    """A function that reads no input and yields nothing, but updates the state; and one that writes after a yield."""

    def fn(key, pdfs, state):
        if key[0] == "after":
            yield frame([seen(state)])
            state.update((7,))
        elif state.exists:
            yield frame([seen(state)])
        else:
            state.update((1,))

    add(env, ("a", 1000, 1), ("after", 1000, 1))
    add(env, ("a", 2000, 2), ("after", 2000, 2))
    return group_state(env, fn)


@case
def group_state_errors_in_calls(env):
    """Errors the function can catch, under each timeout setting."""

    def fn(key, pdfs, state):
        out = [
            f"get={attempt(lambda: state.get)}",
            f"update None={attempt(lambda: state.update(None))}",
            f"update list={attempt(lambda: state.update([1]))}",
            f"duration={attempt(lambda: state.setTimeoutDuration(1000))}",
            f"duration 0={attempt(lambda: state.setTimeoutDuration(0))}",
            f"duration text={attempt(lambda: state.setTimeoutDuration('1 second'))}",
            f"timestamp={attempt(lambda: state.setTimeoutTimestamp(99_000))}",
            f"timestamp 0={attempt(lambda: state.setTimeoutTimestamp(0))}",
            f"timestamp at the watermark={attempt(lambda: state.setTimeoutTimestamp(10_000))}",
            f"timestamp before the watermark={attempt(lambda: state.setTimeoutTimestamp(9_999))}",
            f"watermark={attempt(state.getCurrentWatermarkMs)}",
        ]
        state.remove()
        yield frame(out)

    add(env, ("a", 10_000, 1))
    add(env, ("a", 11_000, 2))
    out = {}
    for timeout in ["NoTimeout", "ProcessingTimeTimeout", "EventTimeTimeout"]:
        env.ckpt = str(env.work / f"ckpt-{timeout}")
        out[timeout] = group_state(env, fn, timeout, batches=2 if timeout == "ProcessingTimeTimeout" else None)
    return out


@case
def group_state_failures(env):
    """A raise, a state row of the wrong type and width, a wrong output, and arguments refused before the start."""

    def raises(key, pdfs, state):
        raise ValueError("boom")
        yield

    def wrong_type(key, pdfs, state):
        state.update(("x",))
        yield frame(["x"])

    def wrong_width(key, pdfs, state):
        state.update((1, 2))
        yield frame(["x"])

    def wrong_output(key, pdfs, state):
        yield "not a frame"

    def wrong_columns(key, pdfs, state):
        yield pd.DataFrame({"other": ["x"], "more": ["y"]})

    def fine(key, pdfs, state):
        yield frame(["x"])

    add(env, ("a", 1000, 1))
    out = {}
    cases = [(f, "NoTimeout", "update", "0 seconds") for f in [raises, wrong_type, wrong_width]]
    cases += [(f, "NoTimeout", "update", "0 seconds") for f in [wrong_output, wrong_columns]]
    for fn, timeout, mode, watermark in cases:
        env.ckpt = str(env.work / f"ckpt-{fn.__name__}")
        out[fn.__name__] = group_state(env, fn, timeout, mode, watermark)
    refused = [
        ("unknown timeout", "Sometimes", "update", "0 seconds"),
        ("complete mode", "NoTimeout", "complete", "0 seconds"),
        ("event time without a watermark", "EventTimeTimeout", "update", None),
    ]
    for name, timeout, mode, watermark in refused:
        env.ckpt = str(env.work / f"ckpt-{len(out)}")
        try:
            out[name] = group_state(env, fine, timeout, mode, watermark)
        except Exception as exc:
            out[name] = failure(exc, env)
    return out


@case
def group_state_batch_query(env):
    """A batch query over applyInPandasWithState."""

    def fn(key, pdfs, state):
        out = [f"data {plain(key)} {values_of(pdfs)} {seen(state)}"]
        state.update((1,))
        yield frame(out)

    env.spark.conf.set("spark.sql.shuffle.partitions", "1")
    df = env.spark.createDataFrame([("a", 1), ("b", 2), ("a", 3)], "k STRING, v LONG").coalesce(1)
    got = df.groupBy("k").applyInPandasWithState(fn, "log STRING", "n LONG", "append", "NoTimeout")
    return collect(env, got)


@case
def eval_types(env):
    """PySpark's numbers for the eval types of both APIs (they are on the Connect wire)."""
    from pyspark.util import PythonEvalType

    return {n: v for n, v in sorted(vars(PythonEvalType).items()) if "STATE" in n and isinstance(v, int)}


def settings(_version: str) -> dict:
    provider = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
    # Spark matches a regular expression over a failed worker's traceback; the default stack overflows on ours.
    return {"spark.sql.streaming.stateStore.providerClass": provider, "spark.driver.extraJavaOptions": "-Xss16m"}


if __name__ == "__main__":
    main("stateful-python", CASES, conf=settings)
