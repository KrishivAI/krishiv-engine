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
import time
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
    stop = threading.Event()

    @udf
    def starts_threads(x):
        entered.set()
        # Runs until the main thread has seen the cancel; a cancel that never lands hangs the call, and the
        # subprocess timeout is the failure bound.
        while not stop.is_set():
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
    for round_number in range(100):
        print(f"round {round_number}", file=sys.stderr, flush=True)
        entered.clear()
        threading.Thread(target=cancel_once_in_the_udf, daemon=True).start()
        try:
            spark.range(1).select(starts_threads("id")).collect()
        except TimeoutError:
            pass
        else:
            sys.exit("the alarm did not cancel the query")
        # Let the cancelled UDF run out before the next round.
        stop.set()
        while in_udf():
            time.sleep(0.01)
        stop.clear()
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


SHIELD_SCRIPT = textwrap.dedent(
    """
    import threading

    import krishiv
    from krishiv.sql.functions import udf

    original = threading.Thread.start

    def start_one(x):
        thread = threading.Thread(target=int)
        thread.start()
        thread.join()
        return str(x)

    spark = krishiv.session()
    for _ in range(2):
        print(spark.range(1).select(udf(start_one)("id").alias("y")).collect()[0].y)
    # Wrapped once, and a thread no UDF call runs on starts as before.
    assert threading.Thread.start.__wrapped__ is original
    print(start_one("main"))
    """
)


def test_thread_start_is_wrapped_once_and_still_starts_threads() -> None:
    done = subprocess.run(
        [sys.executable, "-c", SHIELD_SCRIPT], capture_output=True, text=True, timeout=60, check=False
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.split() == ["0", "0", "main"]


SAVED_START_SCRIPT = textwrap.dedent(
    """
    import signal, sys, threading, time

    import krishiv
    from krishiv.sql.functions import udf

    # Taken before the first UDF call: it bypasses the wrapper of `Thread.start`.
    saved_start = threading.Thread.start
    if sys.argv[1] == "replaced":
        # Replaced by user code before the first UDF call: the shield then wraps this one.
        def replaced(self):
            saved_start(self)

        threading.Thread.start = replaced
    if sys.argv[1] == "sourceless":
        # A sourceless or zip loader leaves the code objects' file name unlike `__file__`.
        threading.__file__ += "c"

    # The interrupter reads the frames once per try (it looks the function up at its first one):
    # counting its reads shows that the cancel was tried while `start` waited.
    current_frames = sys._current_frames
    tries = []

    def counted_frames():
        tries.append(None)
        return current_frames()

    sys._current_frames = counted_frames

    spark = krishiv.session()

    entered = threading.Event()
    survived = threading.Event()

    class SlowStarted(threading.Event):
        # `start` waits on this: Python bytecode inside `start`, until the cancel was tried again.
        def wait(self, timeout=None):
            entered.set()
            # An interrupt raised by the first try lands in this loop; the bound only ends a failure.
            end = time.monotonic() + 30
            while len(tries) < 3 and time.monotonic() < end:
                time.sleep(0.01)
            if len(tries) >= 3:
                survived.set()
            return super().wait(timeout)

    @udf
    def starts_a_thread(x):
        thread = threading.Thread(target=int)
        thread._started = SlowStarted()
        saved_start(thread)
        # Only the cancel ends the call; the subprocess timeout is the failure bound.
        while True:
            time.sleep(0.01)

    def alarm(signum, frame):
        raise TimeoutError

    def in_udf():
        for frame in current_frames().values():
            while frame is not None:
                if frame.f_code.co_name == "starts_a_thread":
                    return True
                frame = frame.f_back
        return False

    def cancel_once_in_start():
        entered.wait()
        signal.setitimer(signal.ITIMER_REAL, 0.05)

    signal.signal(signal.SIGALRM, alarm)
    threading.Thread(target=cancel_once_in_start, daemon=True).start()
    try:
        spark.range(1).select(starts_a_thread("id")).collect()
    except TimeoutError:
        pass
    else:
        sys.exit("the alarm did not cancel the query")
    while in_udf():
        time.sleep(0.01)
    assert survived.is_set(), "interrupted inside the saved Thread.start"
    print("ok")
    """
)


@pytest.mark.skipif(sys.platform == "win32", reason="needs SIGALRM")
@pytest.mark.parametrize("thread_start", ["original", "replaced", "sourceless"])
def test_cancel_waits_for_a_saved_reference_to_thread_start(thread_start: str) -> None:
    done = subprocess.run(
        [sys.executable, "-c", SAVED_START_SCRIPT, thread_start],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    assert done.stdout.split() == ["ok"]


def test_cancel_during_submit_drops_the_queued_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    submit = ThreadPoolExecutor.submit
    submitted: list[int] = []
    ran: list[int] = []
    release = threading.Event()
    started = threading.Event()

    queued: list[Any] = []

    def release_when_cancelled() -> None:
        # The `finally` of `_map_on_pool` cancels the queued futures; the timeout only bounds a failure.
        deadline = time.monotonic() + 30
        while not all(f.cancelled() for f in queued) and time.monotonic() < deadline:
            time.sleep(0.005)
        release.set()

    def interrupted_submit(pool: ThreadPoolExecutor, fn: Any, /, *args: Any) -> Any:
        if len(submitted) == 3:
            # Row 0 must be running, or the `finally` cancels it with the queued rows.
            assert started.wait(5)
            # Row 0 is released only once the queued rows are cancelled (their futures are `queued`).
            threading.Thread(target=release_when_cancelled, daemon=True).start()
            raise KeyboardInterrupt
        submitted.append(args[0])
        future = submit(pool, fn, *args)
        if args[0] != 0:
            queued.append(future)
        return future

    def row(x: int) -> None:
        started.set()
        release.wait(60)
        ran.append(x)

    monkeypatch.setattr(ThreadPoolExecutor, "submit", interrupted_submit)
    # The releasing thread does not submit: only the pool's calls are counted.
    with pytest.raises(KeyboardInterrupt):
        worker._map_on_pool(row, [(i,) for i in range(10)], 1)
    # Row 0 was running; rows 1 and 2 were queued and are dropped.
    assert ran == [0]
