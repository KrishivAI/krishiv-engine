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

import pytest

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

    @udf
    def slow(x):
        time.sleep(2)
        return str(x)

    def alarm(signum, frame):
        raise TimeoutError

    signal.signal(signal.SIGALRM, alarm)
    for _ in range(3):
        signal.setitimer(signal.ITIMER_REAL, 0.5)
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
