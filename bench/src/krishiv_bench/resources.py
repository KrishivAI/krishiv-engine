"""Per-query resource fields for the result JSON, and the cold-cache (``--cold``) page-cache eviction."""

from __future__ import annotations

import contextlib
import os
import statistics
from pathlib import Path
from typing import Any

from .adapters import CpuReading, Measure


def _med(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def _max(xs):
    xs = [x for x in xs if x is not None]
    return max(xs) if xs else None


def resource_fields(meas: list[Measure], times: list[float]) -> dict:
    """Resource columns of one query's timed samples (``meas[i]`` was taken around the run that took ``times[i]``).

    Medians over the samples, except peak RSS and spill (maximum). ``avg_cores`` is the median of per-sample CPU
    seconds over wall seconds; ``read_size_mean_bytes`` is rchar over read syscalls of the medians. A quantity the
    engine did not report is ``None``, never 0.
    """
    cores = [m.cpu_seconds / t for m, t in zip(meas, times, strict=True) if m.cpu_seconds is not None and t > 0]
    rchar, syscr = _med([m.rchar for m in meas]), _med([m.syscr for m in meas])
    return {
        "peak_rss_bytes": _max([m.peak_rss_bytes for m in meas]),
        "baseline_rss_bytes": _max([m.baseline_rss_bytes for m in meas]),
        "cpu_seconds_median": _med([m.cpu_seconds for m in meas]),
        "avg_cores": statistics.median(cores) if cores else None,
        "spill_bytes": _max([m.spill_bytes for m in meas]),
        "read_bytes_median": _med([m.read_bytes for m in meas]),
        "rchar_median": rchar,
        "syscr_median": syscr,
        "read_size_mean_bytes": (rchar / syscr) if rchar is not None and syscr else None,
    }


# ``/proc`` counts CPU in ticks of 10 ms, so a ratio of two small sums says little: both sides need 20 ticks.
MIN_CPU_RATIO_S = 0.2


def cpu_spent(before: CpuReading | None, after: CpuReading | None) -> float | None:
    """CPU seconds between two ``Engine.cpu_seconds_total`` readings.

    ``None`` when either is missing, or when the engine's process was replaced in between: the second reading then
    holds the new process's start-up as well as the run.
    """
    if before is None or after is None or before.process != after.process:
        return None
    return max(0.0, after.seconds - before.seconds)


def cpu_pair_fields(a: str, b: str, cpus: dict[str, list[float | None]], num: str, den: str) -> dict[str, Any]:
    """CPU fields of an interleaved comparison of the sides ``a`` and ``b``.

    ``<side>_cpu_s`` are the samples, ``<side>_cpu_mean_s`` their mean: a single run of a short query is a few ticks,
    and their rounding averages out over the runs, which a median does not do. ``cpu_ratio`` is ``num`` / ``den``
    of the means, ``None`` below ``MIN_CPU_RATIO_S`` in total on either side. A side with a missing sample has neither.
    """
    out: dict[str, Any] = {}
    totals: dict[str, float | None] = {}
    for side in (a, b):
        known = [c for c in cpus[side] if c is not None]
        whole = bool(known) and len(known) == len(cpus[side])
        totals[side] = sum(known) if whole else None
        out[f"{side}_cpu_s"] = cpus[side]
        out[f"{side}_cpu_mean_s"] = statistics.fmean(known) if whole else None
    n, d = totals[num], totals[den]
    enough = n is not None and d is not None and min(n, d) >= MIN_CPU_RATIO_S
    out["cpu_ratio"] = out[f"{num}_cpu_mean_s"] / out[f"{den}_cpu_mean_s"] if enough else None
    return out


def cpu_summary(queries: dict[str, dict]) -> dict[str, Any]:
    """Geomean of the per-query ``cpu_ratio`` over the queries that have one, and how many do."""
    ratios = [e["cpu_ratio"] for e in queries.values() if e.get("cpu_ratio")]
    if not ratios:
        return {}
    return {"cpu_geomean": statistics.geometric_mean(ratios), "cpu_queries": len(ratios)}


def cpu_cell(seconds: float | None) -> str:
    """CPU milliseconds for a table; ``-`` when not measured."""
    return "-" if seconds is None else f"{seconds * 1000:.0f}"


def ratio_cell(ratio: float | None) -> str:
    return "-" if ratio is None else f"{ratio:.2f}"


def evict_page_cache(root: Path) -> dict:
    """Ask the kernel to drop the cached pages of every file under ``root`` (``POSIX_FADV_DONTNEED``; no root needed).

    ``root`` may also be one file (a link to it is followed).

    Returns ``{"files": n, "bytes": total size}`` of the files it advised. Dirty pages stay cached, so the files
    must have been written back (a generated dataset has been, long since). An unreadable file is skipped.
    """
    files = size = 0
    walk = [(str(root.parent), [], [root.name])] if root.is_file() else os.walk(root)
    for dirpath, _, names in walk:
        for name in names:
            path = Path(dirpath, name)
            with contextlib.suppress(OSError):
                fd = os.open(path, os.O_RDONLY)
                try:
                    os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
                    size += os.fstat(fd).st_size
                    files += 1
                finally:
                    os.close(fd)
    return {"files": files, "bytes": size}
