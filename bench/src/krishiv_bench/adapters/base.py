"""Engine adapter interface.

Lifecycle: ``setup(dataset)`` once -> ``run(query)`` many times -> ``teardown()``.
``run`` executes the query to completion and returns every result row (the harness
normalises and checksums them). Adapters report engine-side resource use via
``begin_measure()`` / ``end_measure()`` which bracket each timed run (not the timing itself).
"""

from __future__ import annotations

import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any


@dataclass
class Dataset:
    name: str  # "tpch", "tpcds", ...
    sf: float
    root: Path  # directory holding <table>.parquet files (host path)
    tables: list[str] = field(default_factory=list)


@dataclass
class Query:
    id: str  # "q01"
    sql: str
    suite: str
    # Checksum query for result sets too large to ship back (``h2o-*``): one row, the answer's row count first.
    check_sql: str | None = None


@dataclass(frozen=True)
class CpuReading:
    """CPU seconds an engine's process has used so far. ``process`` says which one: it differs once the engine runs in
    another process, whose count starts at 0 again."""

    seconds: float
    process: int


@dataclass
class Measure:
    peak_rss_bytes: int | None = None  # process RSS high-water during the run (VmHWM after clear_refs reset)
    baseline_rss_bytes: int | None = None  # process RSS just before the run
    cpu_seconds: float | None = None
    spill_bytes: int | None = None
    # I/O of the engine process (tree) during the run, from /proc/<pid>/io deltas; None when not measured
    rchar: int | None = None  # bytes requested by read syscalls, page-cache hits included
    read_bytes: int | None = None  # bytes fetched from the storage layer (0 for a fully cached run)
    syscr: int | None = None  # read syscalls
    write_bytes: int | None = None  # bytes sent to the storage layer (the engine's spill)


def check_query(query: Query) -> Query:
    """The query whose rows decide correctness: the checksum query when the question has one, else the question."""
    return Query(query.id, query.check_sql, query.suite) if query.check_sql else query


def result_rows(query: Query, rows: list[tuple]) -> int:
    """Row count of the question's answer given the rows of ``check_query(query)``."""
    return int(rows[0][0]) if query.check_sql else len(rows)


def table_path(dataset: Dataset, table: str) -> str:
    """Parquet source of ``table``: ``<root>/<table>.parquet``, or a glob over a directory of part files."""
    f = dataset.root / f"{table}.parquet"
    if f.is_file():
        return str(f)
    for d in (dataset.root / table, f):
        if d.is_dir():
            return str(d / "*.parquet")
    raise FileNotFoundError(f"no Parquet source for table {table!r} under {dataset.root}")


class Engine(ABC):
    name: str = "?"
    # Peak RSS (bytes) of the engine's process tree during the last ``timed_run``; ``None`` when not measured.
    last_peak_rss_bytes: int | None = None
    # User + system CPU seconds of the engine's process tree during the last ``timed_run``; ``None`` when not measured.
    last_cpu_seconds: float | None = None
    # Bytes the engine's process tree wrote to storage during the last ``timed_run`` (its spill); ``None`` when not
    # measured.
    last_write_bytes: int | None = None

    @abstractmethod
    def version(self) -> str: ...

    @abstractmethod
    def setup(self, dataset: Dataset) -> None:
        """Register the dataset's tables (as views over Parquet; no pre-loading, for parity)."""

    def warm_harness(self) -> None:
        """One-off work of the harness process that would otherwise land in the first harness-timed ``run``.

        The suite runner calls it before ``setup`` (so it is in neither ``setup_s`` nor a query time), and only when
        the harness's clock is asked for (``--no-timed-run``). Default: nothing.
        """
        return None

    @abstractmethod
    def run(self, query: Query) -> list[tuple]:
        """Execute to completion, return all rows."""

    def timed_run(self, query: Query) -> tuple[int, float]:
        """Execute to completion; return ``(row_count, seconds)`` measured around the execution only.

        Default: time ``run``. Adapters whose ``run`` converts rows in Python override this so that conversion is
        not part of the measurement.
        """
        t0 = time.perf_counter()
        rows = self.run(query)
        return len(rows), time.perf_counter() - t0

    def cpu_seconds_total(self) -> CpuReading | None:
        """User + system CPU seconds the engine's process has used so far, or ``None`` when it cannot be read.

        The interleaved harnesses read it right before and right after a timed run. It is one read of ``/proc``, with
        no sampler thread beside the run (``begin_measure`` has one).
        """
        return None

    # The full result of the last ``timed_run`` as an Arrow table (or something ``_as_arrow`` turns into one), kept
    # until ``result_checksum`` takes it. The conversion and the checksum happen outside the timed span.
    _pending: Any = None

    def _as_arrow(self, pending: Any) -> Any:
        return pending

    def result_checksum(self) -> dict | None:
        """Order-independent checksum of the full result of the last ``timed_run`` (see ``result_check``); ``None`` when
        that run kept no result. Releases the result."""
        pending, self._pending = self._pending, None
        if pending is None:
            return None
        from ..result_check import checksum

        return checksum(self._as_arrow(pending))

    def profile(self, query: Query) -> dict:
        """Execute once and return ``{"rows": n, "seconds": s, "phases": [{"name", "seconds"}, ...]}``.

        Engines without a profile raise ``NotImplementedError``.
        """
        raise NotImplementedError(f"{self.name} has no profile mode")

    def teardown(self) -> None:  # noqa: B027  # optional hook, default no-op  # pragma: no cover
        pass

    def cancel(self) -> None:  # noqa: B027  # optional hook, default no-op
        """Best-effort abort of the in-flight query (called from another thread on timeout)."""

    def release_result(self) -> None:
        """Drops the result the last ``timed_run`` kept, so it is in no later measurement window."""
        self._pending = None

    def mark(self, label: str) -> None:  # noqa: B027  # optional hook, default no-op
        """Runs an untimed marker statement naming the next run (session modes: pairs ``system.queries`` rows)."""

    def flush_query_log(self) -> None:  # noqa: B027  # optional hook, default no-op
        """Writes the engine's own statement timings gathered since the last flush (see ``query_log``)."""

    def begin_measure(self) -> None:  # noqa: B027  # optional hook, default no-op
        pass

    def end_measure(self) -> Measure:
        return Measure()

    def config(self) -> dict:
        """Engine configuration recorded in the result JSON."""
        return {}

    def build_info(self) -> dict[str, str]:
        """Build facts of the engine under test (e.g. ``{"allocator": "mimalloc"}``), recorded in the result JSON."""
        return {}
