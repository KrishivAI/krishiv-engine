# SPDX-License-Identifier: Apache-2.0
"""Runs one (engine, query) inside the container and prints one `RESULT {json}` line.

usage: inner.py <engine: krishiv|duckdb|polars> <query> <cap_bytes>

Reads /data (read-only), spills to /work, writes the result Parquet to /out/<query>.parquet. Measured here: wall time,
the container's peak resident memory (anon + shmem + file_mapped sampled from `memory.stat`; `memory.peak` too), the
peak bytes under /work (spill) and the child's exit code.
"""

import contextlib
import json
import os
import re
import subprocess
import sys
import threading
import time
from pathlib import Path

engine, query, cap = sys.argv[1], sys.argv[2], int(sys.argv[3])
here = Path(__file__).parent
out = f"/out/{query}.parquet"
work = Path("/work")
peak_spill = 0
peak_rss = 0
stop = False


def tree_bytes(p: Path) -> int:
    total = 0
    for root, _, files in os.walk(p):
        for f in files:
            with contextlib.suppress(OSError):
                total += os.path.getsize(os.path.join(root, f))
    return total


def rss_now() -> int:
    """Resident memory of the container without page cache: anonymous + shared + mapped file pages."""
    stat = dict(line.split() for line in cg("memory.stat").splitlines() if line.strip())
    return sum(int(stat.get(k, 0)) for k in ("anon", "shmem", "file_mapped"))


def watch():
    global peak_spill, peak_rss
    while not stop:
        peak_spill = max(peak_spill, tree_bytes(work))
        peak_rss = max(peak_rss, rss_now())
        time.sleep(0.05)


def cg(name: str) -> str:
    try:
        return Path("/sys/fs/cgroup", name).read_text()
    except OSError:
        return ""


def duckdb_run() -> None:
    import duckdb

    sql = (here / "queries" / f"{query}.sql").read_text().rstrip().rstrip(";")
    con = duckdb.connect()
    con.execute("SET temp_directory='/work/duckdb'")
    for name, path in tables(sql).items():
        con.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet('{path}')")
    con.execute(f"COPY ({sql}) TO '{out}' (FORMAT parquet)")


def tables(sql: str) -> dict[str, str]:
    """The views the query's text names (a table is registered only when the query reads it)."""
    t = {
        "taxi": "/data/taxi/yellow_tripdata_2024-*.parquet",
        "rides": "/data/rides.parquet",
        "payments": "/data/payments.parquet",
    }
    for n in ("customer", "orders", "lineitem"):
        t[n] = f"/data/tpch/{n}.parquet"
    return {n: p for n, p in t.items() if re.search(rf"\b{n}\b", sql)}


def krishiv_cmd() -> list[str]:
    sql = (here / "queries" / f"{query}.sql").read_text().rstrip().rstrip(";")
    stmt = f"INSERT OVERWRITE DIRECTORY '{out}' USING parquet {sql}"
    cmd = [
        "/opt/krishiv/krishiv",
        "sql",
        "-e",
        stmt,
        "--allow-heavy",
        "--timing",
        "--conf",
        f"krishiv.memory.limit={cap}",
        "--conf",
        "krishiv.spill.dir=/work/spill",
    ]
    for name, path in tables(sql).items():
        cmd += ["--table", f"{name}={path}"]
    return cmd


def polars_run() -> None:
    sys.path.insert(0, str(here))
    import polars_queries

    os.environ["POLARS_TEMP_DIR"] = "/work/polars"
    polars_queries.QUERIES[query](out)


if len(sys.argv) > 4 and sys.argv[4] == "child":  # the engine's own process: the parent measures it from outside
    {"duckdb": duckdb_run, "polars": polars_run}[engine]()
    sys.exit(0)

threading.Thread(target=watch, daemon=True).start()
t0 = time.monotonic()
if engine == "krishiv":
    rc = subprocess.run(krishiv_cmd()).returncode
else:
    rc = subprocess.run([sys.executable, __file__, engine, query, str(cap), "child"]).returncode
wall = time.monotonic() - t0
stop = True
events = dict(line.split() for line in cg("memory.events").splitlines() if line.strip())
result = {
    "engine": engine,
    "query": query,
    "cap": cap,
    "rc": rc,
    "wall_s": round(wall, 3),
    "rss_peak_bytes": peak_rss,
    "cgroup_peak_bytes": int((cg("memory.peak") or "0").strip() or 0),
    "spill_peak_bytes": peak_spill,
    "oom_kill": int(events.get("oom_kill", 0)),
    "out_exists": os.path.exists(out),
}
print("RESULT " + json.dumps(result), flush=True)
