# SPDX-License-Identifier: Apache-2.0
"""Cancelling a query whose Python UDF runs on its own thread pool (`arrow.concurrency.level`).

The cancel raises `KeyboardInterrupt` in the engine's UDF thread. On CPython 3.11, while that exception is
pending and a trace function is set (coverage, a debugger), other threads can spin without progressing. A UDF
thread blocked in a lock until one of those threads finishes never takes it, and the process hangs.
"""

from __future__ import annotations

import subprocess
import sys
import textwrap
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pytest

from krishiv._udf import worker

SCRIPT = textwrap.dedent(
    """
    import signal, sys, threading, time

    def trace(frame, event, arg):
        return trace

    sys.settrace(trace)
    threading.settrace(trace)

    import krishiv
    from krishiv.sql.functions import udf

    spark = krishiv.session()
    spark.conf.set("spark.sql.execution.pythonUDF.arrow.enabled", "true")
    spark.conf.set("spark.sql.execution.pythonUDF.arrow.concurrency.level", "4")
    spark.conf.set("spark.sql.legacy.execution.pythonUDF.pandas.conversion.enabled", sys.argv[1])

    entered = threading.Event()

    @udf
    def slow(x):
        entered.set()
        time.sleep(2)
        return str(x)

    def alarm(signum, frame):
        raise TimeoutError

    def cancel_once_in_the_udf():
        entered.wait()
        signal.setitimer(signal.ITIMER_REAL, 0.2)

    signal.signal(signal.SIGALRM, alarm)
    for _ in range(3):
        entered.clear()
        threading.Thread(target=cancel_once_in_the_udf, daemon=True).start()
        try:
            spark.range(1).select(slow("id")).collect()
        except TimeoutError:
            print("cancelled", flush=True)
        else:
            sys.exit("the alarm did not cancel the query")
    # The session and the UDF pool still work after the cancels.
    print(spark.range(2).select(udf(lambda x: x + 1, "long")("id").alias("y")).collect()[-1].y)
    """
)


@pytest.mark.skipif(sys.platform == "win32", reason="needs SIGALRM")
@pytest.mark.parametrize("legacy_pandas", ["false", "true"])
def test_cancel_with_udf_concurrency_under_a_trace_function_ends(legacy_pandas: str) -> None:
    done = subprocess.run(
        [sys.executable, "-c", SCRIPT, legacy_pandas], capture_output=True, text=True, timeout=60, check=False
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.split() == ["cancelled", "cancelled", "cancelled", "2"]


START_SCRIPT = textwrap.dedent(
    """
    import random, signal, sys, threading, time

    import krishiv
    from krishiv.sql.functions import udf

    spark = krishiv.session()

    entered = threading.Event()

    @udf
    def starts_threads(x):
        entered.set()
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            thread = threading.Thread(target=int)
            thread.start()
            thread.join()
            # Time outside `start`, where the interrupt may be raised.
            time.sleep(0.002)
        return str(x)

    def alarm(signum, frame):
        raise TimeoutError

    def in_udf():
        for frame in sys._current_frames().values():
            while frame is not None:
                if frame.f_code.co_name == "starts_threads":
                    return True
                frame = frame.f_back
        return False

    def cancel_once_in_the_udf():
        entered.wait()
        signal.setitimer(signal.ITIMER_REAL, 0.05 + random.random() * 0.1)

    signal.signal(signal.SIGALRM, alarm)
    for n in range(200):
        entered.clear()
        threading.Thread(target=cancel_once_in_the_udf, daemon=True).start()
        try:
            spark.range(1).select(starts_threads("id")).collect()
        except TimeoutError:
            pass
        else:
            sys.exit("the alarm did not cancel the query")
        # The cancelled call leaves the UDF well before its own 2 s end.
        deadline = time.monotonic() + 1
        while in_udf():
            if time.monotonic() > deadline:
                sys.exit(f"the call of cancel {n} did not end")
            time.sleep(0.01)
    print("ok")
    """
)


@pytest.mark.skipif(sys.platform == "win32", reason="needs SIGALRM")
def test_cancel_while_the_udf_starts_threads_ends_the_call() -> None:
    done = subprocess.run(
        [sys.executable, "-c", START_SCRIPT], capture_output=True, text=True, timeout=120, check=False
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.split() == ["ok"]


def test_cancel_during_submit_drops_the_queued_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    submit = ThreadPoolExecutor.submit
    submitted: list[int] = []
    ran: list[int] = []
    release = threading.Event()

    def interrupted_submit(pool: ThreadPoolExecutor, fn: Any, /, *args: Any) -> Any:
        if len(submitted) == 3:
            threading.Timer(0.2, release.set).start()
            raise KeyboardInterrupt
        submitted.append(args[0])
        return submit(pool, fn, *args)

    def row(x: int) -> None:
        release.wait(5)
        ran.append(x)

    monkeypatch.setattr(ThreadPoolExecutor, "submit", interrupted_submit)
    # `Timer.start` is not a submit: only the pool's calls are counted.
    with pytest.raises(KeyboardInterrupt):
        worker._map_on_pool(row, [(i,) for i in range(10)], 1)
    # Row 0 was running; rows 1 and 2 were queued and are dropped.
    assert ran == [0]
