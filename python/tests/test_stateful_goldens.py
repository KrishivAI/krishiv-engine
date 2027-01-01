# SPDX-License-Identifier: Apache-2.0
"""The stateful Python cases recorded from Spark 4.2.0, run as streams of an embedded session.

The user code is that of ``tests/scripts/gen_streaming_stateful_python_goldens.py``. Spark read one file per batch;
here ``rate-micro-batch`` counts the rows and a lookup puts the file's rows in their place. Batches after the last
file are empty, where Spark ran one only when it had something to do.
"""

from __future__ import annotations

import importlib
import json
import pathlib
import sys
import threading
import time
from collections.abc import Iterator
from importlib.util import find_spec
from typing import Any

import pytest

import krishiv.sql.streaming.stateful_processor as stateful_processor
from krishiv import _native
from krishiv.sql.session import SparkSession

pytestmark = pytest.mark.skipif(find_spec("pandas") is None, reason="needs pandas")

TESTS = pathlib.Path(__file__).resolve().parents[2] / "tests"
GOLDEN = json.loads((TESTS / "spark-golden/streaming/stateful-python/spark-4.2.0.json").read_text())
WANTED = {case["id"]: case["observed"] for case in GOLDEN["cases"]}
NOT_RUN = {
    "tws-restart-keeps-state": "goes on from a checkpoint, which needs the durable state store",
    "tws-restart-changes-a-variable": "goes on from a checkpoint, which needs the durable state store",
    "tws-delete-if-exists": "goes on from a checkpoint, which needs the durable state store",
    "tws-initial-state": "goes on from a checkpoint, which needs the durable state store",
    "eval-types": "lists PySpark's own constants",
}
LIMIT_S = 60


@pytest.fixture(scope="module")
def generator() -> Iterator[Any]:
    """The generator, its processors derived from this package's class."""
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(TESTS / "scripts"))
        for name in ("pyspark", "pyspark.sql", "pyspark.sql.streaming"):
            patch.setitem(sys.modules, name, type(sys)(name))
        patch.setitem(sys.modules, "pyspark.sql.streaming.stateful_processor", stateful_processor)
        patch.delitem(sys.modules, "gen_streaming_stateful_python_goldens", raising=False)
        module = importlib.import_module("gen_streaming_stateful_python_goldens")
        patch.setattr(module, "source", _source)
        patch.setattr(module, "run", lambda *args, **kwargs: _run(module, *args, **kwargs))
        patch.setattr(module, "collect", lambda _env, df: [row[0] for row in df.collect()])
        yield module


def _source(env: Any, watermark: str | None = "0 seconds") -> Any:
    env.spark.conf.set("spark.sql.shuffle.partitions", "1")
    files = [[json.loads(line) for line in path.read_text().splitlines()] for path in sorted(env.input.iterdir())]
    width = max(map(len, files))
    rows = []
    for file in files:
        for row in [*file, *[None] * (width - len(file))]:
            if row is None:
                rows.append("named_struct('k', '', 't', 0L, 'v', 0L, 'real', false)")
                continue
            key = "cast(NULL AS string)" if row["k"] is None else f"'{row['k']}'"
            at = "cast(NULL AS bigint)" if row["t"] is None else f"{row['t']}L"
            rows.append(f"named_struct('k', {key}, 't', {at}, 'v', {row['v']}L, 'real', true)")
    ticks = env.spark.readStream.format("rate-micro-batch").option("rowsPerBatch", width)
    df = (
        ticks.option("numPartitions", 1)
        .load()
        .selectExpr(f"get(array({', '.join(rows)}), cast(value AS int)) AS r")
        .where("r.real")
        .selectExpr("r.k AS k", "timestamp_millis(r.t) AS ts", "r.v AS v")
    )
    return df.withWatermark("ts", watermark) if watermark else df


def _run(module: Any, env: Any, df: Any, mode: str = "update", batches: int | None = None) -> dict[str, Any]:
    """The generator's ``run``. Three batches after the last file show what the watermark still sets off."""
    count = batches or len(list(env.input.iterdir())) + 3
    calls: list[dict[str, Any]] = []
    enough = threading.Event()

    def sink(batch: Any, batch_id: int) -> None:
        if len(calls) < count:
            calls.append({"batchId": batch_id, "log": [row[0] for row in batch.collect()]})
        if len(calls) == count:
            enough.set()

    out: dict[str, Any] = {"calls": calls}
    query = None
    try:
        query = df.writeStream.foreachBatch(sink).outputMode(mode).start()
        deadline = time.monotonic() + LIMIT_S
        while not enough.is_set() and not query.awaitTermination(0.05):
            assert time.monotonic() < deadline, "the query still runs"
    except AssertionError:
        raise
    except Exception as exc:
        out["error"] = module.failure(exc, env)
    finally:
        if query is not None:
            query.stop()
    return out


def _in_order(log: list[Any]) -> list[Any]:
    """The groups that timed out in the order of their first lines: Spark takes them in the order of a hash map."""
    starts = [i for i, line in enumerate(log) if str(line).startswith("timeout (")]
    if not starts:
        return log
    groups = [log[a:b] for a, b in zip(starts, [*starts[1:], len(log)], strict=True)]
    return log[: starts[0]] + [line for group in sorted(groups, key=lambda g: g[0]) for line in group]


def _without_more(got: list[Any], want: list[Any]) -> list[Any]:
    """``got`` without the batches Spark did not run, if they are as they must be: empty, or the last batch's timeouts
    again, as a group that timed out and keeps its state times out in every batch."""
    last = _in_order(want[-1]["log"]) if want else []
    again = [line for line in last if line.startswith("timeout (")]
    more = [_in_order(call["log"]) for call in got[len(want) :]]
    return got[: len(want)] if all(log in ([], again) for log in more) else got


def _by_key(log: list[str]) -> dict[str, list[str]]:
    """The lines of each key in their order: a batch query has a task per partition, whatever
    ``spark.sql.shuffle.partitions`` says, so the order of the keys is open."""
    keys: dict[str, list[str]] = {}
    lines: list[str] = []
    for line in log:
        if line.startswith(("data (", "timer (")):
            lines = keys.setdefault(line.split(" ")[1], [])
        lines.append(line)
    return keys


def _differences(at: str, got: Any, want: Any) -> list[str]:
    """Where ``got`` is not what Spark gave. Of an error, the condition and what the user's code raised count."""
    if isinstance(want, dict) and isinstance(got, dict):
        if want.get("hangs"):  # Spark's `listTimers` without a time mode never answers. Here it lists nothing.
            return [] if "error" not in got and got["calls"][0]["log"][2] == "data=[]" else [f"{at}: {got}"]
        if "condition" in want:
            if "condition" not in got:
                return [f"{at}: no error but {got}"]
            # PySpark's own argument checks have no condition: here any error will do.
            same = want["condition"] in (None, got["condition"])
            out = [] if same else [f"{at}: {got['condition']} for {want['condition']}: {got['message']}"]
            # The JVM's exceptions have other names here; their messages are the same.
            jvm = ("PythonException: ", "IllegalArgumentException: ")
            for raised in want.get("raised", []):
                text = next((raised.removeprefix(c) for c in jvm if raised.startswith(c)), raised)
                if text not in got["message"] and not any(text in r for r in got["raised"]):
                    out.append(f"{at}: no `{text}` in {got}")
            return out
        if "calls" in want and "calls" in got:
            got = {**got, "calls": _without_more(got["calls"], want["calls"])}
        keys = sorted(want.keys() | got.keys())
        return [d for k in keys for d in _differences(f"{at}/{k}", got.get(k), want.get(k))]
    if isinstance(want, list) and isinstance(got, list) and len(want) == len(got):
        pairs = enumerate(zip(_in_order(got), _in_order(want), strict=True))
        return [d for n, (g, w) in pairs for d in _differences(f"{at}/{n}", g, w)]
    return [] if got == want else [f"{at}:\n   got {got}\n  want {want}"]


@pytest.mark.parametrize("case", WANTED)
def test_a_stateful_stream_gives_what_spark_gave(case: str, generator: Any, tmp_path: pathlib.Path) -> None:
    if case in NOT_RUN:
        pytest.skip(NOT_RUN[case])
    config = [("spark.sql.session.timeZone", "UTC")]
    env = sys.modules["streaming_golden_lib"].Env(SparkSession(_native.Session(config), config), tmp_path)
    try:
        got = json.loads(json.dumps(generator.CASES[case](env)))
    except Exception as exc:  # As the generator's own loop: an error of the case is its result.
        got = generator.failure(exc, env)
    want = WANTED[case]
    if case == "tws-batch-query":
        got, want = ({mode: _by_key(log) for mode, log in side.items()} for side in (got, want))
    differences = _differences(case, got, want)
    assert not differences, "\n".join(differences)
