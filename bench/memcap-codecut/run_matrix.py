# SPDX-License-Identifier: Apache-2.0
"""Host side: runs engine x query x cap x reps, each in its own Docker container, and writes one JSON file.

usage: run_matrix.py --root /data/krishiv/memcap --krishiv /path/to/krishiv [--engines ...] [--queries ...]
                     [--caps 6 4 3 2.5 2 1.5 1] [--reps 3] [--timeout 1200] [--out results.json]

Per run: `docker run --memory=<cap> --memory-swap=<cap>` (no swap), data mounted read-only, spill in /work and the
result Parquet in /out (both host folders under --root, emptied after the run). Recorded: wall time, the container's
peak resident memory (`peak_bytes`: anon + shmem + file_mapped sampled from the cgroup's `memory.stat`; the cgroup's
`memory.peak`, page cache included, is kept as `cgroup_peak_bytes`), peak spill bytes, and the state: finished |
killed | errored | timeout | wrong. A run is `finished` only when the engine exited 0, wrote its result, the log holds
no error line and the result matches DuckDB's at the largest cap (row count, integer sums and the sort's order
checksum exactly, floats within a relative 1e-9). Exit codes lie, so the log is read. The disk guard stops the matrix
when the filesystem of --root has less than 15 GB free.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).parent
QUERIES = ["q1_groupby", "q2_join", "q3_orderby", "q4_tpch_q18"]
ENGINES = ["krishiv", "duckdb", "polars"]
ERROR_LINES = re.compile(r"(error|traceback|panic|exception|out of memory|memoryerror|killed|aborted)", re.I)
MIN_FREE_GB = 15
GIB = 1 << 30


def free_gb(path: str) -> float:
    return shutil.disk_usage(path).free / GIB


def cap_bytes(cap: str) -> int:
    return int(float(cap) * GIB)


def run_one(args, engine: str, query: str, cap: str, rep: int, digest_ref: Path | None) -> dict:
    root = Path(args.root)
    if free_gb(str(root)) < MIN_FREE_GB:
        sys.exit(f"STOP: {root} has {free_gb(str(root)):.1f} GB free (< {MIN_FREE_GB} GB); tell engine-lead")
    work, out = root / "run" / "work", root / "run" / "out"
    for d in (work, out):
        shutil.rmtree(d, ignore_errors=True)
        d.mkdir(parents=True)
    name = f"memcap-{engine}-{query}-{cap}-{rep}-{int(time.time())}"
    cmd = [
        "docker",
        "run",
        "--rm",
        "--name",
        name,
        "--user",
        f"{os.getuid()}:{os.getgid()}",
        "-e",
        "HOME=/work",
        "--memory",
        f"{cap}g",
        "--memory-swap",
        f"{cap}g",
        "--cpus",
        str(args.cpus),
        "-v",
        f"{root}/data:/data:ro",
        "-v",
        f"{HERE}:/bench:ro",
        "-v",
        f"{work}:/work",
        "-v",
        f"{out}:/out",
        "-v",
        f"{Path(args.krishiv).parent}:/opt/krishiv:ro",
        args.image,
        "python",
        "/bench/inner.py",
        engine,
        query,
        str(int(cap_bytes(cap) * args.limit_fraction)),
    ]
    log = root / "logs" / f"{name}.log"
    log.parent.mkdir(exist_ok=True)
    timed_out = False
    code = -1
    try:
        with log.open("wb") as fh:  # `--rm`: Docker removes the container this run created when it exits
            code = subprocess.run(cmd, stdout=fh, stderr=subprocess.STDOUT, timeout=args.timeout).returncode
    except subprocess.TimeoutExpired:
        timed_out = True
        subprocess.run(["docker", "kill", name], capture_output=True)  # our own container, by name
    text = log.read_text(errors="replace")
    inner = next((json.loads(line[7:]) for line in text.splitlines() if line.startswith("RESULT ")), None)
    oom = bool(inner and inner["oom_kill"])  # the container's cgroup `memory.events` oom_kill count
    err_lines = [line for line in text.splitlines() if ERROR_LINES.search(line) and not line.startswith("RESULT ")]
    produced = (out / f"{query}.parquet").exists()
    if timed_out:
        state = "timeout"
    elif oom or code == 137 or (inner and (inner["oom_kill"] or inner["rc"] in (-9, 137))):
        state = "killed"
    elif inner is None or inner["rc"] != 0 or not produced or err_lines:
        state = "errored"
    else:
        state = "finished"
    check = None
    if state == "finished":
        check = verify(out / f"{query}.parquet", query, digest_ref)
        if check is not None and not check["match"]:
            state = "wrong"
    shutil.rmtree(work, ignore_errors=True)
    shutil.rmtree(out, ignore_errors=True)
    return {
        "engine": engine,
        "query": query,
        "cap_gb": cap,
        "rep": rep,
        "state": state,
        "docker_oom": oom,
        "exit": code,
        "wall_s": inner and inner["wall_s"],
        "peak_bytes": inner and inner["rss_peak_bytes"],
        "cgroup_peak_bytes": inner and inner["cgroup_peak_bytes"],
        "spill_peak_bytes": inner and inner["spill_peak_bytes"],
        "check": check,
        "log": str(log),
        "error_lines": err_lines[:5],
    }


def digest(parquet: Path, query: str) -> dict:
    """Row count, per-column sums (integer sums exact, the others compared with a tolerance) and, for the sort, an
    order checksum.

    Krishiv writes a directory of part files (`INSERT OVERWRITE DIRECTORY`), DuckDB and Polars one file. Rows are
    taken in file-name order, then in their order within the file: the sort's order checksum assumes an engine
    writes its sorted parts in name order."""
    import duckdb

    files = f"{parquet}/*.parquet" if parquet.is_dir() else str(parquet)
    con = duckdb.connect()
    con.execute(f"CREATE VIEW r AS SELECT * FROM read_parquet('{files}', filename = true, file_row_number = true)")

    def scalar(sql: str) -> float:
        row = con.execute(sql).fetchone()
        return float(row[0]) if row and row[0] is not None else 0.0

    def exact(sql: str) -> int:
        row = con.execute(sql).fetchone()
        return int(row[0]) if row and row[0] is not None else 0

    d: dict = {"rows": exact("SELECT count(*) FROM r")}
    for name, typ, *_ in con.execute("DESCRIBE r").fetchall():
        if name in ("filename", "file_row_number"):
            continue
        if re.fullmatch(r"(TINY|SMALL|BIG|U|HUGE|UTINY|USMALL|UBIG|UHUGE)?INT(EGER)?", typ):
            d[f"sum_{name.lower()}"] = exact(f'SELECT sum("{name}"::HUGEINT) FROM r')
        elif re.match(r"DECIMAL|DOUBLE|FLOAT", typ):
            d[f"sum_{name.lower()}"] = scalar(f'SELECT sum("{name}"::DOUBLE) FROM r')
        elif typ.startswith("TIMESTAMP") or typ == "DATE":
            d[f"sum_{name.lower()}"] = scalar(f'SELECT sum(epoch("{name}")) FROM r')
    if query == "q3_orderby":
        d["order"] = exact(
            "SELECT sum(trip_id::HUGEINT * (rn % 1000003)) FROM "
            "(SELECT trip_id, row_number() OVER (ORDER BY filename, file_row_number) AS rn FROM r)"
        )
    return d


def verify(parquet: Path, query: str, ref_path: Path | None) -> dict | None:
    got = digest(parquet, query)
    if ref_path is None:
        return {"match": True, "reference": True, "digest": got}
    ref = json.loads(ref_path.read_text())
    bad = [k for k in ref if k not in got or not close(ref[k], got[k])]
    return {"match": not bad, "differs": bad, "digest": got}


def close(a: float, b: float) -> bool:
    """Integers (row counts, integer sums, the order checksum) exactly; the others within a relative 1e-9."""
    if isinstance(a, int) and isinstance(b, int):
        return a == b
    return abs(a - b) <= 1e-9 * max(abs(a), abs(b), 1.0)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", default="/data/krishiv/memcap")
    ap.add_argument("--krishiv", required=True, help="the release `krishiv` binary")
    ap.add_argument("--image", default="memcap-bench")
    ap.add_argument("--engines", nargs="+", default=ENGINES)
    ap.add_argument("--queries", nargs="+", default=QUERIES)
    ap.add_argument("--caps", nargs="+", default=["6", "4", "3", "2.5", "2", "1.5", "1"])
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--timeout", type=int, default=1200)
    ap.add_argument("--cpus", type=int, default=8)
    ap.add_argument("--out", default=None)
    ap.add_argument("--limit-fraction", type=float, default=1.0, help="krishiv.memory.limit as a fraction of the cap")
    args = ap.parse_args()
    root = Path(args.root)
    out_path = Path(args.out or root / "results" / f"memcap_{int(time.time())}.json")
    out_path.parent.mkdir(parents=True, exist_ok=True)
    runs: list[dict] = []
    for query in args.queries:
        ref_path = root / "ref" / f"{query}.json"
        if not ref_path.exists():  # DuckDB's answer at the largest cap is the reference
            first = run_one(args, "duckdb", query, args.caps[0], 0, None)
            runs.append(first)
            if first["state"] != "finished":
                sys.exit(f"reference run of {query} did not finish: {first['state']}")
            ref_path.parent.mkdir(exist_ok=True)
            ref_path.write_text(json.dumps(first["check"]["digest"]))
        for cap in args.caps:
            for engine in args.engines:
                for rep in range(1, args.reps + 1):
                    r = run_one(args, engine, query, cap, rep, ref_path)
                    runs.append(r)
                    print(engine, query, cap, rep, r["state"], r["wall_s"], flush=True)
                    out_path.write_text(json.dumps({"runs": runs, "summary": summarize(runs)}, indent=1))
                    if r["state"] in ("killed", "timeout", "errored") and rep == 1:
                        break  # a cap that kills or fails the first run is reported as such; no more reps
    print("wrote", out_path)


def summarize(runs: list[dict]) -> list[dict]:
    cells: dict[tuple, list[dict]] = {}
    for r in runs:
        cells.setdefault((r["query"], r["engine"], r["cap_gb"]), []).append(r)
    rows = []
    for (q, e, c), rs in cells.items():
        ok = [r for r in rs if r["state"] == "finished"]
        states = sorted({r["state"] for r in rs})
        state = "finished" if len(ok) == len(rs) else "/".join(states)
        row = {"query": q, "engine": e, "cap_gb": c, "state": state, "runs": len(rs)}
        for key in ("wall_s", "peak_bytes", "cgroup_peak_bytes", "spill_peak_bytes"):
            row[key] = statistics.median(r[key] for r in ok) if ok else None
        rows.append(row)
    return rows


if __name__ == "__main__":
    main()
