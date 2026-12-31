# SPDX-License-Identifier: Apache-2.0
"""One Trillion Row Challenge shape (``trc``): min/max/avg of ``measure`` per ``station``, ordered by station.

``gen`` writes a synthetic stand-in for the challenge's Parquet files (``station`` string, ``measure`` double; 413
stations, each with its own mean, normal noise of sd 10, clipped to [-99.9, 99.9], one decimal), in
``$KRISHIV_DATA/1trc/<rows>/part-NNNNN.parquet`` with 10 M rows each. The files are not the official ones (no
network); the schema, the station count and the query are the challenge's. ``run`` measures each engine in its own
worker (``ProcessEngine``): one cold run (the files are dropped from the page cache first), then warm runs, peak
RSS and CPU of the worker tree from /proc, and the answer compared with DuckDB's.

    krishiv-bench-trc gen --rows 10000000000
    krishiv-bench-trc run --rows 10000000000 --engines duckdb,krishiv,polars,datafusion,quixote,sail
"""

from __future__ import annotations

import argparse
import concurrent.futures as cf
import datetime as dt
import json
import math
import os
import shutil
import sys
import time
from pathlib import Path

from .adapters import Dataset, Query
from .adapters.process import EngineCrashed, EngineError, EngineTimeout, ProcessEngine
from .paths import data_root, results_dir
from .resources import evict_page_cache

STATIONS = 413
ROWS_PER_FILE = 10_000_000
SQL = (
    "SELECT station, MIN(measure) AS min_m, MAX(measure) AS max_m, AVG(measure) AS avg_m "
    "FROM measurements GROUP BY station ORDER BY station"
)


def data_dir(rows: int) -> Path:
    return data_root() / "1trc" / str(rows)


def station_names() -> list[str]:
    return [f"Station {i:03d} {'abcdefghijklmnopqrstuvwxyz'[i % 26]}{i * 7 % 1000}" for i in range(STATIONS)]


def _gen_file(args: tuple[str, int, int]) -> int:
    import numpy as np
    import pyarrow as pa
    import pyarrow.parquet as pq

    path, n, seed = args
    rng = np.random.default_rng(seed)
    means = np.random.default_rng(42).uniform(-10.0, 30.0, STATIONS)
    idx = rng.integers(0, STATIONS, n)
    vals = np.clip(np.round(rng.normal(means[idx], 10.0), 1), -99.9, 99.9)
    names = pa.array(station_names())
    table = pa.table({"station": names.take(pa.array(idx)), "measure": pa.array(vals)})
    tmp = path + ".tmp"
    pq.write_table(table, tmp, compression="snappy", row_group_size=1_000_000)
    os.replace(tmp, path)
    return n


def gen(rows: int, workers: int) -> Path:
    out = data_dir(rows)
    out.mkdir(parents=True, exist_ok=True)
    nfiles = math.ceil(rows / ROWS_PER_FILE)
    jobs = []
    for i in range(nfiles):
        p = out / f"part-{i:05d}.parquet"
        if not p.exists():
            jobs.append((str(p), min(ROWS_PER_FILE, rows - i * ROWS_PER_FILE), 1000 + i))
    t0 = time.time()
    with cf.ProcessPoolExecutor(workers) as ex:
        for done, _ in enumerate(ex.map(_gen_file, jobs), 1):
            if done % 50 == 0:
                print(f"gen {done}/{len(jobs)} files {time.time() - t0:.0f}s", flush=True)
    (out / "_DONE").write_text(f"{rows} rows, {nfiles} files\n")
    return out


def same_answer(ref: list[tuple], got: list[tuple]) -> str | None:
    """None when equal (min/max exact, avg within 1e-9 relative), else the first difference."""
    if len(ref) != len(got):
        return f"{len(got)} rows, expected {len(ref)}"
    for a, b in zip(sorted(ref), sorted(got), strict=True):
        if a[0] != b[0] or float(a[1]) != float(b[1]) or float(a[2]) != float(b[2]):
            return f"{a} vs {b}"
        if not math.isclose(float(a[3]), float(b[3]), rel_tol=1e-9, abs_tol=1e-9):
            return f"avg {a} vs {b}"
    return None


def run_engine(
    name: str, ds: Dataset, q: Query, threads: int, mem_gb: int, timeout_s: float, warm: int, cap_gb: int | None
) -> dict:
    ent: dict = {"engine": name, "status": "ok", "runs": []}
    eng = ProcessEngine(name, threads, mem_gb, timeout_s, cap_gb=cap_gb)
    rows: list[tuple] = []
    try:
        t0 = time.time()
        eng.setup(ds)
        ent["version"], ent["config"], ent["setup_s"] = eng.version(), eng.config(), time.time() - t0
        for i in range(1 + warm):
            cold = i == 0
            if cold:
                ent["evicted"] = evict_page_cache(ds.root)
            n, secs = eng.timed_run(q)
            checksum = eng.result_checksum()  # releases the result (Quixote refuses a new query while one is held)
            ent["runs"].append(
                {
                    "kind": "cold" if cold else "warm",
                    "seconds": secs,
                    "rows": n,
                    "peak_rss_bytes": eng.last_peak_rss_bytes,
                    "cpu_seconds": eng.last_cpu_seconds,
                    "write_bytes": eng.last_write_bytes,
                    "checksum": checksum,
                }
            )
            print(f"  {name} {'cold' if cold else 'warm'} {secs:.1f}s peak {eng.last_peak_rss_bytes}", flush=True)
        rows = eng.run(q)
    except EngineTimeout as e:
        ent["status"] = "timeout"
        ent["error"] = str(e)[:300]
    except (EngineError, EngineCrashed) as e:
        ent["status"] = "error"
        ent["error"] = str(e)[:300]
    finally:
        eng.kill()
    ent["answer_rows"] = rows
    return ent


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="krishiv-bench-trc")
    sub = ap.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("gen")
    g.add_argument("--rows", type=int, required=True)
    g.add_argument("--workers", type=int, default=6)
    r = sub.add_parser("run")
    r.add_argument("--rows", type=int, required=True)
    r.add_argument("--engines", default="duckdb,krishiv,polars,datafusion,quixote,sail")
    r.add_argument("--threads", type=int, default=12)
    r.add_argument("--memory-gb", type=int, default=20)
    r.add_argument("--timeout", type=float, default=3600.0)
    r.add_argument("--warm", type=int, default=2)
    r.add_argument("--cgroup-gb", type=int, default=28, help="MemoryMax of each engine worker's scope (0 = none)")
    a = ap.parse_args(argv)
    if a.cmd == "gen":
        print(gen(a.rows, a.workers))
        return 0
    root = data_dir(a.rows)
    if not (root / "_DONE").exists():
        print(f"no finished data under {root}; run gen first", file=sys.stderr)
        return 2
    ds = Dataset("trc", 0.0, root, ["measurements"])
    shutil.rmtree(root / "measurements", ignore_errors=True)
    link = root / "measurements"
    link.mkdir()
    for f in sorted(root.glob("part-*.parquet")):
        # Resolved: a relative data folder would otherwise give dangling links.
        (link / f.name).symlink_to(f.resolve())
    q = Query("trc", SQL, "trc")
    out = {"suite": "trc", "rows": a.rows, "date": dt.datetime.now().astimezone().isoformat(), "engines": {}}
    ref: list[tuple] | None = None
    names = a.engines.split(",")
    names.sort(key=lambda n: n != "duckdb")  # the reference first
    path = results_dir() / f"{dt.datetime.now(dt.UTC):%Y%m%dT%H%M%SZ}_trc_{a.rows}.json"
    path.parent.mkdir(parents=True, exist_ok=True)  # a fresh data root has no results/
    for name in names:
        print(f"== {name}", flush=True)
        ent = run_engine(name, ds, q, a.threads, a.memory_gb, a.timeout, a.warm, a.cgroup_gb or None)
        rows = ent.pop("answer_rows")
        if name == "duckdb" and ent["status"] == "ok":
            ref = rows
        elif ent["status"] == "ok":
            diff = same_answer(ref, rows) if ref is not None else "no reference answer"
            if diff:
                ent["status"], ent["error"] = "mismatch", diff[:300]
        out["engines"][name] = ent
        path.write_text(json.dumps(out, indent=1, default=str))
    print(path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
