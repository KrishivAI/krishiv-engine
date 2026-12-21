"""Quixote (``quixote-engine`` on PyPI, imported as ``quixote``): a C++20 Arrow engine, SQL through a ``Session``.

Parquet tables are registered by path with no ``primary_key=``: Quixote can trust a declared key to drop group-by
keys (a promise, not a check), and this adapter declares none, so the run is the engine's behaviour without that rule.
Threads = the Runtime's CPU threads; memory = the runtime budget and the per-query budget (its default per-query
budget is a quarter of the runtime's, so it is set equal to give the engine what every other engine gets).
"""

from __future__ import annotations

import os
import time
from typing import Any

from .base import Dataset, Engine, Query, table_path
from .proc_mem import SelfTreeMeasure


class QuixoteEngine(SelfTreeMeasure, Engine):
    name = "quixote"

    def __init__(self, threads: int | None = None, memory_limit: str = "32g"):
        self.threads = threads or os.cpu_count() or 1
        self.memory_limit = memory_limit
        self._runtime: Any = None
        self._session: Any = None

    def version(self) -> str:
        from importlib.metadata import version

        return version("quixote-engine")

    def _limit(self) -> str:
        # Quixote reads KiB/MiB/GiB strings; the harness passes "<n>g".
        text = self.memory_limit.strip().lower().removesuffix("b")
        return f"{int(float(text[:-1]))}GiB" if text.endswith("g") else self.memory_limit

    def config(self) -> dict:
        return {
            "cpu_threads": self.threads,
            "runtime_memory_limit": self._limit(),
            "query_memory_limit": self._limit(),
            "primary_key_declared": False,
            "api": "Session.sql over registered Parquet paths",
        }

    def setup(self, dataset: Dataset) -> None:
        import quixote as qe

        self._runtime = qe.Runtime(
            cpu_threads=self.threads, io_threads=min(self.threads, 8), memory_limit=self._limit()
        )
        self._session = qe.Session(self._runtime, query_memory_limit=self._limit())
        for t in dataset.tables:
            self._session.register(t, table_path(dataset, t))

    def run(self, query: Query) -> list[tuple]:
        table = self._session.sql(query.sql).to_arrow()
        cols = [c.to_pylist() for c in table.columns]
        return list(zip(*cols, strict=True)) if cols else []

    def timed_run(self, query: Query) -> tuple[int, float]:
        self._pending = None  # a result nobody took is not kept alongside the next
        t0 = time.perf_counter()
        result = self._session.sql(query.sql).collect()
        secs = time.perf_counter() - t0
        self._pending = result
        return result.num_rows, secs

    def _as_arrow(self, pending):
        return pending.to_arrow()

    def cancel(self) -> None:
        if self._session is not None:
            self._session.cancel()

    def teardown(self) -> None:
        self._pending = None
        if self._session is not None:
            self._session.close()
        if self._runtime is not None:
            self._runtime.close()
