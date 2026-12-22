# SPDX-License-Identifier: Apache-2.0
"""PGO training run: every query of a suite once on an instrumented runner (`cargo xtask pgo train`).

The runner is built with `-Cprofile-generate`; it writes its counts (`LLVM_PROFILE_FILE`) when the process exits,
so a failed query restarts the runner instead of ending the run, and the counts of the queries before it are kept.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from .abba import discover_tables
from .adapters.base import Dataset
from .adapters.krishiv import KrishivEngine
from .paths import data_root, dataset_dir
from .runner import load_queries

THREADS, MEMORY_LIMIT, TIMEOUT_S = 12, "12g", 600


@dataclass
class TrainResult:
    """What one training pass ran: the queries that finished and the ones that failed (with the error's start)."""

    suite: str
    sf: int
    ok: int = 0
    failed: list[str] = field(default_factory=list)

    def line(self) -> str:
        """The summary line `cargo xtask pgo train` reads (`failed=0` means the pass counts)."""
        target = os.environ.get("KRISHIV_KERNEL_TARGET", "native")
        return f"TRAIN {self.suite} sf{self.sf} target={target} ok={self.ok} failed={len(self.failed)}"


def _engine(runner: str, ds: Dataset) -> KrishivEngine:
    k = KrishivEngine(threads=THREADS, memory_limit=MEMORY_LIMIT, binary=runner)
    k.timeout_s = TIMEOUT_S
    k.setup(ds)
    return k


def train_root(suite: str, sf: int) -> Path:
    """The data a pass reads: ClickBench is the `clickbench/` directory under $KRISHIV_DATA (no scale factor, as in
    `run`), the TPC suites their generated scale factor."""
    return data_root() / "clickbench" if suite == "clickbench" else dataset_dir(suite, sf)


def train(runner: str, suite: str, sf: int, engine=_engine) -> TrainResult:
    """Run every query of `suite` at scale `sf` once on `runner`; a failure restarts the runner and goes on."""
    root = train_root(suite, sf)
    if not discover_tables(root):
        raise SystemExit(f"no {suite} data at {root}")
    ds = Dataset(suite, sf, root, discover_tables(root))
    res = TrainResult(suite, sf)
    k = engine(runner, ds)
    for q in load_queries(suite, "krishiv"):
        try:
            k.timed_run(q)
            res.ok += 1
        except Exception as e:  # a failed query must not lose the profile of the others
            res.failed.append(f"{q.id}: {str(e)[:120]}")
            k.teardown()  # a fresh process; the instrumented runner writes its counts at exit
            k = engine(runner, ds)
    k.teardown()
    return res
