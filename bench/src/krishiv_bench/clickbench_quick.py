# SPDX-License-Identifier: Apache-2.0
"""ClickBench under a small memory cap, the quick form: any entry directory's ``query`` script, one scope per try.

The public form of a small-memory ClickBench run is the board's c6a.large machine (2 vCPUs, 4 GiB) and below it
t3a.small (2 vCPUs, 2 GiB). The run that predicts the board is the board's own script in a guest of that shape. This
module is the form for iterating on one box without a guest: every try of every query is a new ``./query`` process
(SQL on stdin, the entry's own seconds as the last stderr line, as the board's driver calls it) inside

    systemd-run --user --scope -p MemoryMax=<cap> -p MemorySwapMax=0 -- taskset -c <cpus> <entry>/query

so the kernel kills the whole process tree above the cap and the engine sees two CPUs. No engine memory setting is
passed: the entry's defaults decide, as on the real machine.

What differs from the board, and is written into every result: the cap is a cgroup on a larger host (an engine that
sizes itself from physical memory, not from the cgroup, sees the host's), the page cache of the data file is charged to
the scope and reclaimed under pressure, and the first try follows a ``posix_fadvise(DONTNEED)`` eviction of the data
file, not ``drop_caches`` (label ``fadvise eviction``; the entry's Python and library files stay cached).

Per try: ``finished`` / ``killed`` / ``timeout`` / ``failed`` (the ``memcap`` suite's rules), the entry's seconds,
the process wall time, CPU seconds (user + system of the try's process tree, or the scope's own counter when
that is larger: a server that detached from the tree), the highest resident set of the scope,
the scope's ``memory.peak``, the peak size of ``--scratch`` (the engine's spill directory, when one is named) and a
digest of what the query printed. A query whose finished tries print different text under different caps is marked
``differs``: for an entry that prints its rows that is a wrong answer or an unordered ``LIMIT``; for one that prints a
row count only it is a wrong answer. Answers are not compared between engines here.

An entry with a server (the board's ``BENCH_RESTARTABLE``, which is ``yes`` unless the entry's ``benchmark.sh`` sets it
to ``no``: ``polars`` and every database with a daemon) answers ``./query`` from another process, so a scope around
``./query`` alone would cap the client and leave the engine uncapped. For such an entry the scope of a try holds the
whole cycle the board's driver runs before a cold query: ``./stop``, ``./start``, ``./check`` until it succeeds,
``./load`` when the entry keeps its data in memory (``BENCH_DURABLE=no``), then ``./query``, then ``./stop``. Every
try gets a new server, so the engine's own caches are empty in the later tries too and "hot" means the page cache
only; the seconds are the query's (the board adds the reload to the first try of a ``BENCH_DURABLE=no`` entry, this
form does not; the reload is in the process wall time). The startup probe is skipped for such an entry.

The startup probe runs ``SELECT 1`` through the same script (no cap, no CPU pinning) and reports the process wall
time and the entry's own seconds: their difference is what every one of the board's 129 timed tries pays before the
clock of the query starts counting in our favour or not at all.

    python -m krishiv_bench.clickbench_quick --entry <dir> [--caps 4g,2g] [--cpus 0-1] [--only 18,28,32-34]
        [--tries 3] [--timeout 600] [--scratch <spill dir>] [--probe 10] [--out <dir>]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import resource
import shutil
import statistics
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path

from .clickbench_answers import query_label
from .memcap import GIB, classify, find_cgroup, monitor, scope_command
from .resources import evict_page_cache
from .sizes import parse_size

PROBE_SQL = "SELECT 1"
DEFAULT_CAPS = "4g,2g"
DEFAULT_CPUS = "0-1"
COLD_LABEL = "fadvise eviction"

CHECK_TIMEOUT_S = 300  # the board's BENCH_CHECK_TIMEOUT default

Wrap = Callable[[int, str, list[str]], list[str]]

# One try of a server entry, run inside the scope: $1 = `load` or `keep`, $2 = seconds to wait for ./check.
# The query text is read first so that no other script of the entry can take it from stdin; the entry's seconds stay
# the last stderr line because everything but ./query is silenced, as in the board's driver.
SERVER_TRY = """sql=$(cat)
./stop >/dev/null 2>&1 </dev/null || true
./start >/dev/null 2>&1 </dev/null || true
deadline=$((SECONDS + $2))
until ./check >/dev/null 2>&1 </dev/null; do
  if [ "$SECONDS" -ge "$deadline" ]; then
    ./stop >/dev/null 2>&1 </dev/null || true
    echo "clickbench_quick: ./check did not succeed within $2 s" >&2
    exit 1
  fi
  sleep 0.2
done
if [ "$1" = load ] && ! ./load >/dev/null 2>&1 </dev/null; then
  ./stop >/dev/null 2>&1 </dev/null || true
  echo "clickbench_quick: ./load failed" >&2
  exit 1
fi
printf '%s\\n' "$sql" | ./query
status=$?
./stop >/dev/null 2>&1 </dev/null || true
exit $status
"""


def server_mode(entry: Path) -> str | None:
    """``None`` for an entry without a server, else ``load`` (data in memory, reloaded per start) or ``keep``.

    The board's rule, read from the entry's ``benchmark.sh``: ``BENCH_RESTARTABLE`` and ``BENCH_DURABLE`` are both
    ``yes`` unless set to ``no``. An entry directory without a ``benchmark.sh`` has no server.
    """
    try:
        text = (entry / "benchmark.sh").read_text(errors="replace")
    except OSError:
        return None

    def is_no(name: str) -> bool:
        return re.search(rf"^[^#\n]*\b{name}=[\"']?no\b", text, re.MULTILINE) is not None

    if is_no("BENCH_RESTARTABLE"):
        return None
    return "load" if is_no("BENCH_DURABLE") else "keep"


def try_argv(entry: Path, check_timeout_s: int = CHECK_TIMEOUT_S) -> list[str]:
    """What a try's scope runs: ``./query``, or for a server entry the stop, start, check, load, query, stop cycle."""
    mode = server_mode(entry)
    if mode is None:
        return [str(entry / "query")]
    return ["bash", "-c", SERVER_TRY, "clickbench-quick-try", mode, str(check_timeout_s)]


def capped_command(cap_bytes: int, cpus: str, argv: list[str]) -> list[str]:
    """``argv`` pinned to ``cpus`` inside a scope capped at ``cap_bytes`` with no swap."""
    return scope_command(cap_bytes, ["taskset", "-c", cpus, *argv])


def read_queries(path: Path) -> list[str]:
    """The board's ``queries.sql``: one query per line, empty lines skipped.

    Only an empty line is skipped, as the driver does (``[ -z "$query" ]``): a line of spaces takes a number there,
    so it takes one here too.
    """
    return [ln.strip() for ln in path.read_text().splitlines() if ln]


def parse_only(text: str | None, n: int) -> list[int]:
    """``"18,28,32-34"`` as indexes into ``n`` queries: the page's numbers (``Q0``..``Q42``), from 0."""
    if not text:
        return list(range(n))
    picked: list[int] = []
    for part in text.split(","):
        lo, _, hi = part.strip().lower().lstrip("q").partition("-")
        first, last = int(lo), int(hi.lstrip("q") or lo)
        if not 0 <= first <= last < n:
            raise ValueError(f"query range {part!r} is outside 0..{n - 1}")
        picked += [i for i in range(first, last + 1) if i not in picked]
    return picked


def reported_seconds(stderr: str) -> float | None:
    """The entry's own time: the last non-blank stderr line, when it is a number."""
    lines = [ln.strip() for ln in stderr.splitlines() if ln.strip()]
    try:
        value = float(lines[-1])
    except (IndexError, ValueError):
        return None
    return value if value >= 0 and value == value else None


def _child_cpu_seconds() -> float:
    usage = resource.getrusage(resource.RUSAGE_CHILDREN)
    return usage.ru_utime + usage.ru_stime


def run_try(
    entry: Path,
    sql: str,
    cap_bytes: int,
    cpus: str,
    timeout_s: float | None,
    work: Path,
    scratch: Path | None = None,
    wrap: Wrap = capped_command,
    locate: Callable = find_cgroup,
) -> dict:
    """One ``./query`` process (a server entry: one server and its query) under the cap.

    ``work`` keeps its stdout and stderr.
    """
    work.mkdir(parents=True, exist_ok=True)
    stdout_f, stderr_f = work / "stdout", work / "stderr"
    argv = wrap(cap_bytes, cpus, try_argv(entry))
    cpu0 = _child_cpu_seconds()
    with stdout_f.open("wb") as so, stderr_f.open("wb") as se:
        proc = subprocess.Popen(argv, stdin=subprocess.PIPE, stdout=so, stderr=se, cwd=entry)
        cgroup = locate(proc.pid)
        if proc.stdin is not None:
            try:
                proc.stdin.write((sql + "\n").encode())
                proc.stdin.close()
            except OSError:
                pass  # the process died before it read the query; its exit status says how
        obs = monitor(proc, cgroup, scratch, timeout_s)
    cpu_s = max(_child_cpu_seconds() - cpu0, obs.cpu_s)
    seconds = reported_seconds(stderr_f.read_text(errors="replace"))
    status = classify(obs, cap_bytes, seconds is not None)
    out = stdout_f.read_bytes()
    rec = {
        "status": status,
        "seconds": seconds if status == "finished" else None,
        "wall_s": round(obs.wall_s, 3),
        "cpu_s": round(cpu_s, 3),
        "peak_rss_bytes": obs.rss_peak_bytes,
        "peak_cgroup_bytes": obs.peak_bytes,
        "spill_bytes": obs.spill_peak_bytes,
        "returncode": obs.returncode,
        "oom_kills": obs.oom_kills,
        "scope_found": cgroup is not None,
        "stdout_sha256": hashlib.sha256(out).hexdigest(),
        "stdout_lines": out.count(b"\n"),
    }
    if status != "finished":
        tail = stderr_f.read_text(errors="replace").strip().splitlines()[-5:]
        rec["error"] = " | ".join(tail)[:500]
    return rec


def run_query(
    entry: Path,
    sql: str,
    cap_bytes: int,
    cpus: str,
    tries: int,
    timeout_s: float | None,
    work: Path,
    data: Path | None,
    scratch: Path | None = None,
    wrap: Wrap = capped_command,
    locate: Callable = find_cgroup,
    evict: Callable[[Path], dict] = evict_page_cache,
) -> list[dict]:
    """``tries`` processes of one query; the data file's cached pages are dropped before the first only."""
    out = []
    for t in range(tries):
        evicted = evict(data) if t == 0 and data is not None else None
        rec = run_try(entry, sql, cap_bytes, cpus, timeout_s, work / f"try{t + 1}", scratch, wrap, locate)
        rec["evicted_bytes"] = evicted["bytes"] if evicted else None
        out.append(rec)
    return out


def probe(entry: Path, n: int, work: Path) -> dict:
    """``SELECT 1`` ``n`` times through the entry's script, uncapped: process wall time and the entry's seconds."""
    if server_mode(entry) is not None:
        return {"sql": PROBE_SQL, "runs": 0, "failed": 0, "skipped": "the entry has a server"}
    walls, inner, failed = [], [], 0
    for i in range(n):
        work.mkdir(parents=True, exist_ok=True)
        t0 = time.monotonic()
        done = subprocess.run(
            [str(entry / "query")], input=(PROBE_SQL + "\n").encode(), capture_output=True, cwd=entry, check=False
        )
        wall = time.monotonic() - t0
        seconds = reported_seconds(done.stderr.decode(errors="replace"))
        if done.returncode != 0 or seconds is None:
            failed += 1
            (work / f"probe{i + 1}.stderr").write_bytes(done.stderr)
            continue
        walls.append(wall)
        inner.append(seconds)
    rec: dict = {"sql": PROBE_SQL, "runs": n, "failed": failed}
    if walls:
        # The first run pays the import of files not yet cached; the median of the rest is the steady figure.
        rec |= {
            "wall_first_s": round(walls[0], 4),
            "wall_median_s": round(statistics.median(walls[1:] or walls), 4),
            "wall_min_s": round(min(walls), 4),
            "query_median_s": round(statistics.median(inner[1:] or inner), 4),
            "outside_query_median_s": round(
                statistics.median([w - s for w, s in zip(walls[1:] or walls, inner[1:] or inner, strict=True)]), 4
            ),
        }
    return rec


# ---------------------------------------------------------------- summary
def cold_hot(tries: list[dict]) -> tuple[float | None, float | None]:
    """The board's two columns: try 1, and the smaller of the later tries (``None`` where none finished)."""
    cold = tries[0]["seconds"] if tries else None
    later = [t["seconds"] for t in tries[1:] if t["seconds"] is not None]
    return cold, (min(later) if later else None)


def query_status(tries: list[dict]) -> str:
    """``finished`` when every try did, else the first other status with its count (``killed 2/3``)."""
    bad = [t["status"] for t in tries if t["status"] != "finished"]
    return "finished" if not bad else f"{bad[0]} {len(bad)}/{len(tries)}"


def differing(legs: dict[str, dict[int, list[dict]]]) -> set[int]:
    """Queries whose finished tries printed different text, within a cap or between caps."""
    seen: dict[int, set[str]] = {}
    for per_query in legs.values():
        for q, tries in per_query.items():
            seen.setdefault(q, set()).update(t["stdout_sha256"] for t in tries if t["status"] == "finished")
    return {q for q, digests in seen.items() if len(digests) > 1}


def board_result(per_query: dict[int, list[dict]], n: int) -> list[list[float | None]]:
    """The ``result`` array of the board's JSON for the queries that ran (``null`` for a try without a time)."""
    return [[t["seconds"] for t in per_query[q]] for q in range(n) if q in per_query]


def _s(x: float | None) -> str:
    return "-" if x is None else f"{x:.3f}"


def _gib(x: int | None) -> str:
    return "-" if not x else f"{x / GIB:.2f}"


def _per_try(server: str | None) -> str:
    if server is None:
        return "a new process per try"
    return "a new server per try inside the scope" + (", loaded before the query" if server == "load" else "")


def render(rec: dict) -> str:
    """The run as Markdown: one table per cap, then the count of finished queries and the probe."""
    legs: dict[str, dict[int, list[dict]]] = {
        cap: {int(q): tries for q, tries in per.items()} for cap, per in rec["legs"].items()
    }
    diff = differing(legs)
    lines = [
        f"# ClickBench quick form: `{rec['entry']}`",
        "",
        f"CPUs `{rec['cpus']}`, {rec['tries']} tries per query, {_per_try(rec.get('server'))}, cold = {rec['cold']}. "
        "A cgroup on a larger host, not a machine of that size: see the module text of `clickbench_quick`.",
    ]
    for cap, per in legs.items():
        lines += [
            "",
            f"## Cap {cap}",
            "",
            "| query | cold s | hot s | status | peak resident GiB | scope peak GiB | spill GiB | CPU s (cold) |",
            "|---|---|---|---|---|---|---|---|",
        ]
        done = 0
        for q in sorted(per):
            tries = per[q]
            cold, hot = cold_hot(tries)
            status = query_status(tries)
            done += status == "finished" and q not in diff
            if q in diff and status == "finished":
                status = "differs"
            rss = max(t["peak_rss_bytes"] for t in tries)
            peak = max(t["peak_cgroup_bytes"] for t in tries)
            spills = [t["spill_bytes"] for t in tries if t["spill_bytes"] is not None]
            lines.append(
                f"| {query_label(q)} | {_s(cold)} | {_s(hot)} | {status} | {_gib(rss)} | {_gib(peak)} "
                f"| {_gib(max(spills)) if spills else '-'} | {_s(tries[0]['cpu_s'])} |"
            )
        lines += ["", f"Finished with one answer: **{done} of {len(per)}**."]
        if any(not t["scope_found"] for tries in per.values() for t in tries):
            lines.append("Some tries ran without a located scope: no memory figures for them, and a kill is a guess.")
    p = rec.get("probe")
    if p:
        lines += ["", "## Startup probe", ""]
        if "skipped" in p:
            lines.append(f"Skipped: {p['skipped']}.")
        elif "wall_median_s" in p:
            lines.append(
                f"`{p['sql']}` x {p['runs']}: process wall time median {p['wall_median_s']} s (first "
                f"{p['wall_first_s']} s, min {p['wall_min_s']} s), the entry's own seconds median "
                f"{p['query_median_s']} s, outside the query {p['outside_query_median_s']} s; {p['failed']} failed."
            )
        else:
            lines.append(f"`{p['sql']}` x {p['runs']}: every run failed.")
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------- command
def run(a: argparse.Namespace, wrap: Wrap = capped_command, locate: Callable = find_cgroup) -> dict:
    entry = Path(a.entry).resolve()
    queries = read_queries(Path(a.queries) if a.queries else entry / "queries.sql")
    picked = parse_only(a.only, len(queries))
    data = Path(a.data).resolve() if a.data else (entry / "hits.parquet").resolve()
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    stamp = time.strftime("%Y%m%dT%H%M%S")
    work = out / f"clickbench-quick-{stamp}"
    rec: dict = {
        "entry": str(entry),
        "started": stamp,
        "cpus": a.cpus,
        "tries": a.tries,
        "server": server_mode(entry),
        "timeout_s": a.timeout or None,
        "cold": COLD_LABEL if data.exists() else "none (no data file found to evict)",
        "data": str(data),
        "load_before": os.getloadavg()[0],
        "host_memory_bytes": os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"),
        "host_cpus": os.cpu_count(),
        "legs": {},
        "board_result": {},
    }
    path = out / f"clickbench-quick-{stamp}.json"
    if a.probe:
        rec["probe"] = probe(entry, a.probe, work / "probe")
    for cap in [c.strip() for c in a.caps.split(",") if c.strip()]:
        cap_bytes = parse_size(cap)
        per: dict[int, list[dict]] = {}
        for q in picked:
            per[q] = run_query(
                entry,
                queries[q],
                cap_bytes,
                a.cpus,
                a.tries,
                a.timeout or None,
                work / cap / query_label(q),
                data if data.exists() else None,
                Path(a.scratch) if a.scratch else None,
                wrap,
                locate,
            )
            print(f"{cap} {query_label(q)}: {query_status(per[q])} {cold_hot(per[q])}", file=sys.stderr, flush=True)
            rec["legs"][cap] = {str(k): v for k, v in per.items()}
            rec["board_result"][cap] = board_result(per, len(queries))
            path.write_text(json.dumps(rec, indent=1))  # after every query: a long run that dies keeps what it has
    rec["load_after"] = os.getloadavg()[0]
    path.write_text(json.dumps(rec, indent=1))
    path.with_suffix(".md").write_text(render(rec))
    rec["path"] = str(path)
    return rec


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="ClickBench under a small memory cap: one scope per try of ./query")
    ap.add_argument("--entry", required=True, help="an installed ClickBench entry directory (it has ./query)")
    ap.add_argument("--queries", help="one query per line (default <entry>/queries.sql)")
    ap.add_argument("--data", help="file or directory evicted before each first try (default <entry>/hits.parquet)")
    ap.add_argument("--caps", default=DEFAULT_CAPS, help=f"memory caps, run in this order (default {DEFAULT_CAPS})")
    ap.add_argument("--cpus", default=DEFAULT_CPUS, help=f"taskset CPU list (default {DEFAULT_CPUS})")
    ap.add_argument("--only", help="query numbers as on the page, from 0: 18,28,32-34 (default all)")
    ap.add_argument("--tries", type=int, default=3)
    ap.add_argument("--timeout", type=float, default=0, help="seconds per try; 0 = none, as the board")
    ap.add_argument("--scratch", help="the engine's spill directory, sampled for its peak size")
    ap.add_argument("--probe", type=int, default=10, help="SELECT 1 runs before the queries; 0 = skip")
    ap.add_argument("--out", default=".", help="directory for the JSON, the Markdown and the per-try output")
    a = ap.parse_args(argv)
    if not (Path(a.entry) / "query").is_file():
        ap.error(f"{a.entry} has no query script")
    if a.tries < 1:
        ap.error("--tries must be at least 1")
    for tool in ("systemd-run", "taskset"):
        if shutil.which(tool) is None:
            ap.error(f"{tool} is not installed")
    try:
        rec = run(a)
    except (OSError, ValueError) as e:
        ap.error(str(e))
    print(render(rec), end="")
    print(f"result: {rec['path']}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
