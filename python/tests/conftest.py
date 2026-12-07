# SPDX-License-Identifier: Apache-2.0
"""Shared test setup."""

from __future__ import annotations

import gc
import os
import time

import pytest

# An unset session time zone is the machine's zone, so tests run in one zone on
# every machine (as `.cargo/config.toml` does for the Rust tests). `tzset` moves
# this interpreter's own conversions too; the engine reads the variable.
os.environ["TZ"] = "UTC"
if hasattr(time, "tzset"):  # Windows has no tzset; the engine reads TZ itself
    time.tzset()


@pytest.fixture(autouse=True)
def _collect_sessions_after_each_test():
    """Free the sessions a test left behind.

    A session and its frames form reference cycles, and each owns tokio runtimes with worker threads.
    Without a collection the threads pile up over a few thousand tests and the macOS runners fail with
    "OS can't spawn worker thread" (os error 35).
    """
    yield
    gc.collect()


#: UDF pool threads for every in-process test. The pool is process-wide and sized by the session that starts it, so
#: without this its size would be that of whichever test ran a UDF first: a test running several relation UDFs in one
#: operator (the window goldens run 3) would pass or fail by test order. Tests of a given pool size run it in a
#: child process (``test_python_relation_udfs._run_isolated``).
UDF_POOL_THREADS = "4"


@pytest.fixture(scope="session", autouse=True)
def _start_the_udf_pool() -> None:
    """Start the process's UDF pool with :data:`UDF_POOL_THREADS` threads before any test runs a UDF."""
    from krishiv import _native
    from krishiv.sql.functions import udf
    from krishiv.sql.session import SparkSession

    config = [("krishiv.python.udf.threads", UDF_POOL_THREADS)]
    spark = SparkSession(_native.Session(config), config)
    spark.range(1).select(udf(lambda v: v, "long")("id")).collect()
