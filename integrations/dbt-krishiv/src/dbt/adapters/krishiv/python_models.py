# SPDX-License-Identifier: Apache-2.0
"""Python models: the model's code runs in dbt's process, its DataFrames run on the server over Spark Connect."""

import os
import sys
import threading
import traceback
from collections.abc import Callable, Generator, Sequence
from contextlib import contextmanager
from typing import Any
from urllib.parse import quote

from dbt.adapters.base import PythonJobHelper
from dbt.adapters.events.logging import AdapterLogger
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.krishiv.connections import ANSI_MODE, KrishivCredentials, check_seconds
from dbt.adapters.krishiv.tags import query_tags

logger = AdapterLogger("Krishiv")

# After a timeout the model may start its next statement: interrupt again until its code ends.
INTERRUPT_EVERY_SECONDS = 1.0

_running: set[Any] = set()
_lock = threading.Lock()


def connect_url(credentials: KrishivCredentials) -> str:
    """The Spark Connect address: the same host and port as Flight SQL."""
    url = f"sc://{credentials.endpoint}/;use_ssl={str(credentials.tls).lower()}"
    if credentials.token:
        # PySpark's own `token` parameter forces TLS, also on this machine; any other one is sent as a header.
        # KrishivCredentials refuses a token without TLS to another machine.
        url += f";authorization={quote(f'Bearer {credentials.token}', safe='')}"
    return url


@contextmanager
def _main_with_a_file() -> Generator[None]:
    """Gives ``__main__`` a ``__file__`` while PySpark is imported.

    PySpark takes a main module with neither a file nor a spec for a doctest run, and then exits unless a full Spark is
    installed. dbt started from ``python -c`` looks like that too.
    """
    main = sys.modules["__main__"]
    if hasattr(main, "__file__") or getattr(main, "__spec__", None) is not None:
        yield
        return
    main.__file__ = "<dbt>"
    try:
        yield
    finally:
        del main.__file__


def open_session(credentials: KrishivCredentials) -> Any:
    """A new Spark Connect session, for one model."""
    try:
        with _main_with_a_file():
            from pyspark.sql.connect.session import SparkSession
    except ImportError as e:
        raise DbtRuntimeError(f"krishiv: Python models need `pip install 'dbt-krishiv[python]'`: {e}") from e
    # With the full `pyspark` package, `pyspark.sql.functions` builds Connect expressions only if this is set.
    os.environ.setdefault("SPARK_CONNECT_MODE_ENABLED", "1")
    spark = SparkSession.builder.remote(connect_url(credentials)).create()
    try:
        spark.conf.set(ANSI_MODE, "false")  # as on the connection of SQL models
        if credentials.catalog is not None:
            spark.catalog.setCurrentCatalog(credentials.catalog)
    except Exception:
        _stop(spark)
        raise
    return spark


def _stop(spark: Any) -> None:
    try:
        spark.stop()
    except Exception as e:
        logger.debug(f"krishiv: the session of a Python model did not close: {e}")


def cancel_all() -> None:
    """Interrupts the statements of every running Python model."""
    with _lock:
        sessions = list(_running)
    for spark in sessions:
        _interrupt(spark)


def _interrupt(spark: Any) -> None:
    try:
        spark.interruptAll()
    except Exception as e:
        logger.debug(f"krishiv: the interrupt of a Python model failed: {e}")


def write_table(spark: Any, df: Any, table: str, file_format: str, partition_by: Sequence[str] | str | None) -> None:
    """Writes what a model returned as ``table``, replacing it."""
    import pandas as pd
    from pyspark.sql import DataFrame

    if isinstance(df, pd.DataFrame):
        df = spark.createDataFrame(df)
    elif not isinstance(df, DataFrame) and hasattr(df, "to_spark"):  # pandas-on-Spark
        df = df.to_spark()
    if not isinstance(df, DataFrame):
        raise TypeError(f"a Python model returns a Spark or pandas DataFrame, not {type(df).__name__}")
    columns = [partition_by] if isinstance(partition_by, str) else list(partition_by or [])
    if file_format.lower() == "delta":
        # dbt-spark overwrites with `overwriteSchema`, which the server refuses; this is the replace of SQL models.
        writer = df.writeTo(table).using(file_format)
        if columns:
            writer = writer.partitionedBy(*columns)
        writer.createOrReplace()
    else:
        writer = df.write.mode("overwrite").format(file_format)
        if columns:
            writer = writer.partitionBy(*columns)
        writer.saveAsTable(table)


class ConnectJobHelper(PythonJobHelper):
    """Runs one compiled Python model in its own session."""

    def __init__(
        self,
        parsed_model: dict[str, Any],
        credential: KrishivCredentials,
        open_session: Callable[[KrishivCredentials], Any] = open_session,
    ) -> None:
        self.name = parsed_model["alias"]
        self.unique_id = parsed_model.get("unique_id")
        self.credentials = credential
        self.open_session = open_session
        timeout = parsed_model["config"].get("timeout", credential.query_timeout)
        check_seconds(timeout, "a model's `timeout`")
        self.timeout: float | None = timeout

    def submit(self, compiled_code: str) -> None:
        file = f"<Python model {self.name}>"
        spark = self.open_session(self.credentials)
        for tag in query_tags(self.unique_id, self.credentials.task):
            spark.addTag(tag)
        finished, timed_out = threading.Event(), threading.Event()

        def watch() -> None:
            if finished.wait(self.timeout):
                return
            timed_out.set()
            while not finished.is_set():
                _interrupt(spark)
                finished.wait(INTERRUPT_EVERY_SECONDS)

        watcher = threading.Thread(target=watch, daemon=True) if self.timeout else None
        with _lock:
            _running.add(spark)
        try:
            if watcher:
                watcher.start()
            namespace = {"__name__": "__dbt_model__", "spark": spark, "_krishiv_write_table": write_table}
            exec(compile(compiled_code, file, "exec"), namespace)
        # `sys.exit()` in a model too: it would end dbt's worker thread, and dbt would wait for the model for good.
        except (Exception, SystemExit) as e:
            if timed_out.is_set():
                raise DbtRuntimeError(f"Python model {self.name} exceeded timeout of {self.timeout} seconds") from e
            raise DbtRuntimeError(f"Python model {self.name} failed{_line(file)}: {type(e).__name__}: {e}") from e
        finally:
            finished.set()
            with _lock:
                _running.discard(spark)
            if watcher:
                watcher.join()
            _stop(spark)


def _line(file: str) -> str:
    """Where in the compiled model the current exception happened."""
    frames = traceback.extract_tb(sys.exc_info()[2])
    lines = [f.lineno for f in frames if f.filename == file]
    return f" at line {lines[-1]} of its compiled code" if lines else ""
