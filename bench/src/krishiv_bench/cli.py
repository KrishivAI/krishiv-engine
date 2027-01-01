from __future__ import annotations

import argparse
import contextlib
import io
import json
import os
import sys
from pathlib import Path

from . import h2o, memguard, micro, micro_data
from .adapters import ENGINES
from .paths import data_root
from .report import write_report
from .runner import run_suite

ABBA_DATASET = {
    "tpch": "tpch-duckdb",
    "tpcds": "tpcds",
    "clickbench": "clickbench",
    "dsb": "dsb@v1",
    "asof": "asof",
}


def _shares_spark(engine: str) -> contextlib.AbstractContextManager:
    """The bench lock for a command that measures the shared Spark container, which ``krishiv-connect-bench`` kills."""
    if engine != "spark-connect":
        return contextlib.nullcontext()
    from .abba import bench_lock

    return bench_lock()


def _add_memcap_args(p: argparse.ArgumentParser) -> None:
    p.add_argument("--rows", default="10m", help="memcap: sales rows, a whole number of millions (10m, 50m, 150m)")
    p.add_argument("--cap", default="4.5g", help="memcap: hard memory cap of the process tree (cgroup MemoryMax)")
    p.add_argument("--engine-memory", default="3g", help="memcap: the engine's own memory setting (3g, or 1g to spill)")


def _memcap_engines(ap: argparse.ArgumentParser, names: list[str]) -> list[str]:
    from .memcap import ENGINES as MEMCAP_ENGINES

    out = ["spark" if n == "spark-local" else n for n in names]
    bad = [n for n in out if n not in MEMCAP_ENGINES]
    if bad:
        ap.error(f"memcap engines are {', '.join(MEMCAP_ENGINES)} (got {', '.join(bad)})")
    return out


def _run_memcap(ap: argparse.ArgumentParser, a, engines: list[str]) -> None:
    from .memcap import resolve_queries, run_memcap

    try:
        qs = resolve_queries(a.queries.split(",")) if a.queries else None
        run_memcap(a.rows, a.cap, _memcap_engines(ap, engines), a.engine_memory, a.reps, qs, a.timeout or None)
    except (ValueError, FileNotFoundError) as e:
        ap.error(str(e))


RUNNER_HELP = "krishiv-bench-runner binary (wins over $KRISHIV_BENCH_RUNNER); for krishiv-connect, the `krishiv` binary"


def _set_runner(path: str | None) -> None:
    """Makes ``--runner`` win everywhere the adapter resolves the binary (worker processes inherit the env)."""
    if path:
        os.environ["KRISHIV_BENCH_RUNNER"] = path


def _run_micro(ap: argparse.ArgumentParser, a: argparse.Namespace) -> None:
    """``micro``: ``reproduce``'s interleaved method over the dataset of a size set, then the parity table."""
    from .reproduce import run_reproduce

    if isinstance(sys.stdout, io.TextIOWrapper):
        sys.stdout.reconfigure(line_buffering=True)  # progress shows while a long run goes on, also into a file
    size = "quick" if a.quick else a.size
    name = micro.dataset_name(size, a.micro_version)
    only = a.queries.split(",") if a.queries else None
    try:
        extra = micro.record_extra(data_root() / name, only)
    except SystemExit as e:
        ap.error(str(e))
    f = run_reproduce(
        micro.SUITE,
        micro_data.SIZES[size].rows / 1e6,  # the result file name's "sf": millions of fact rows
        name,
        a.engines.split(","),
        ("ours",),
        a.reps,
        only,
        a.threads,
        a.memory_gb,
        a.timeout,
        profile=True,
        record_extra=extra,
    )
    report = micro.write_report([f])
    print(f"parity report: {report}")
    failed = micro.failed_cases(json.loads(f.read_text()))
    if failed:
        sys.exit(f"{len(failed)} case/engine pair(s) failed the checksum comparison, errored or timed out: see {f}")


H2O_SUITES = list(h2o.SUITES)


def add_h2o_args(p: argparse.ArgumentParser) -> None:
    p.add_argument(
        "--size", choices=list(h2o.SIZES), help="db-benchmark data size (h2o-* suites): 1e7 / 1e8 / 1e9 rows"
    )
    p.add_argument("--h2o-version", default=h2o.h2o_data.GENERATOR_VERSION, help="generator version directory")
    p.add_argument("--na", type=int, default=0, help="h2o-*: percent of NAs in the dataset variant")
    p.add_argument("--sorted", action="store_true", help="h2o-*: the sorted dataset variant")
    p.add_argument("--k", type=int, default=h2o.DEFAULT_KEYS, help="h2o-groupby: number of id1/id2 groups (K)")


def h2o_target(ap: argparse.ArgumentParser, a: argparse.Namespace) -> tuple[Path, str, float]:
    """(directory, dataset path relative to $KRISHIV_DATA, size in GB) of an h2o-* run."""
    if not a.size:
        ap.error(f"--suite {a.suite} needs --size {{{','.join(h2o.SIZES)}}}")
    try:
        root = h2o.dataset_root(a.suite, a.size, a.h2o_version, a.k, a.na, a.sorted)
    except ValueError as e:
        ap.error(str(e))
    if getattr(a, "dataset", None):
        root = root.parent / a.dataset
    return root, str(root.relative_to(data_root())), h2o.SIZE_GB[a.size]


def add_reference_cache_args(p: argparse.ArgumentParser) -> None:
    p.add_argument(
        "--cold",
        action="store_true",
        help="drop the dataset from the page cache before every timed run (not comparable with warm results)",
    )
    p.add_argument(
        "--refresh-reference",
        action="store_true",
        help="run DuckDB again and replace its cached answers and timings (refcache/ under $KRISHIV_DATA)",
    )
    p.add_argument(
        "--no-reference-cache",
        action="store_true",
        help="neither read nor write the DuckDB reference cache",
    )


def _key_value(ap: argparse.ArgumentParser, text: str) -> tuple[str, str]:
    k, sep, v = text.partition("=")
    if not sep or not k:
        ap.error(f"--krishiv-conf takes KEY=VALUE (got {text!r})")
    return k, v


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(prog="krishiv-bench")
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run a suite on an engine, write JSON to $KRISHIV_DATA/results")
    r.add_argument("--engine", required=True, choices=[*ENGINES, "spark"])
    r.add_argument(
        "--suite",
        default="tpch",
        choices=["tpch", "tpch-nested", "tpcds", "clickbench", "dsb", "memcap", "asof", *H2O_SUITES],
    )
    add_h2o_args(r)
    r.add_argument("--sf", type=float, default=1)
    r.add_argument(
        "--dataset", help="dataset dir name under $KRISHIV_DATA (default per suite; tpch-dbgen = official-answer data)"
    )
    r.add_argument("--iterations", type=int, help="timed runs per query (default 5; 3 for h2o-* and memcap)")
    r.add_argument("--warmup", type=int, help="discarded warm-up runs per query (default 2; 1 for h2o-*)")
    r.add_argument("--queries", help="comma list, e.g. q01,q05")
    r.add_argument("--spark-remote", default="sc://127.0.0.1:15002")
    r.add_argument(
        "--spark-container",
        default="krishiv-bench-spark",
        help="docker container of the Spark Connect server (server-side memory/CPU); empty = a host server, e.g. Sail",
    )
    r.add_argument(
        "--spark-data-root",
        default="/data",
        help="where the server sees $KRISHIV_DATA (default /data, the container mount; empty = same paths as the host)",
    )
    r.add_argument("--duckdb-threads", type=int)
    r.add_argument("--duckdb-memory-limit", default="12GB")
    r.add_argument("--timeout", type=float, default=600, help="per-query timeout seconds (0 = none)")
    r.add_argument("--runner", help=RUNNER_HELP)
    r.add_argument(
        "--timed-run",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="time each run with the engine's Arrow `timed_run` (for krishiv: the runner's seconds), then one untimed "
        "run for the answer checks (the default); --no-timed-run puts the harness's clock around the row fetch, as "
        "results before this default did (not comparable with engine-timed results on short queries)",
    )
    r.add_argument(
        "--krishiv-conf",
        action="append",
        default=[],
        metavar="KEY=VALUE",
        help="engine setting for krishiv, krishiv-connect, krishiv-flightsql and krishiv-python (repeatable); for "
        "the server modes it goes to `krishiv server --conf`, for krishiv-python to the session builder",
    )
    r.add_argument(
        "--cold",
        action="store_true",
        help="evict the dataset from the page cache before every run (results are not comparable with warm runs)",
    )
    r.add_argument(
        "--min-mem-avail",
        type=float,
        default=memguard.DEFAULT_MIN_FRACTION,
        help="wait before each timed run until MemAvailable is this fraction of MemTotal, and mark runs that dip "
        "below it by more than the engine's own RSS growth 'invalid: memory reclaimed' (0 = off)",
    )
    r.add_argument(
        "--mem-retries",
        type=int,
        default=memguard.DEFAULT_RETRIES,
        help="times to retry a run marked invalid before the query fails",
    )
    _add_memcap_args(r)
    nc = sub.add_parser(
        "nested-check",
        help="nested TPC-H answers of an engine against DuckDB's flat TPC-H answers (Comet's nested layout)",
    )
    nc.add_argument("--engine", required=True, choices=[e for e in ENGINES if e != "duckdb"])
    nc.add_argument("--sf", type=float, default=1)
    nc.add_argument("--flat-dataset", default="tpch", help="flat dataset name under $KRISHIV_DATA (default tpch)")
    nc.add_argument("--queries", help="comma list, e.g. q01,q05")
    nc.add_argument("--runner", help=RUNNER_HELP)
    nc.add_argument("--spark-remote", default="sc://127.0.0.1:15002")
    nc.add_argument("--spark-container", default="krishiv-bench-spark", help="empty = a host server, e.g. Sail")
    nc.add_argument("--spark-data-root", default="/data", help="empty = same paths as the host")
    ab = sub.add_parser(
        "abba", help="interleaved ABBA Krishiv vs DuckDB (P2-T142); needs the dist-profile runner binary"
    )
    ab.add_argument("--suite", default="tpch", choices=["tpch", "tpcds", "clickbench", "asof"])
    ab.add_argument("--sf", type=float, default=10)
    ab.add_argument("--dataset", default=None, help="dataset dir under $KRISHIV_DATA (default per suite)")
    ab.add_argument("--reps", type=int, default=3, help="ABBA blocks per query (2 samples per engine each)")
    ab.add_argument("--queries", help="comma list, e.g. q01,q05")
    add_reference_cache_args(ab)
    ab.add_argument("--threads", type=int, default=8, help="threads for both engines")
    ab.add_argument("--memory-limit", default="12g", help="memory limit for both engines")
    ab.add_argument("--timeout", type=float, default=600, help="per-run timeout seconds")
    ab.add_argument("--runner", help=RUNNER_HELP)
    iv = sub.add_parser(
        "ivm", help="materialized view refreshes: from the changes against a recompute; needs a runner built with ivm"
    )
    iv.add_argument("--sf", type=float, default=1)
    iv.add_argument("--dataset", default="tpch", help="TPC-H dataset dir under $KRISHIV_DATA")
    iv.add_argument("--queries", help="comma list, e.g. q01,q05 (default: all 22)")
    iv.add_argument(
        "--rates",
        help="comma list, shares of the orders a step changes (default 0.0001,0.001,0.01,0.1; 0.001 with --churn)",
    )
    iv.add_argument("--reps", type=int, default=3, help="steps per rate")
    iv.add_argument("--churn", type=float, metavar="SECONDS", help="steps of the first rate for this long instead")
    iv.add_argument("--check-every", type=int, default=20, help="with --churn: compare the rows every N steps")
    iv.add_argument("--threads", type=int, default=8)
    iv.add_argument("--memory-limit", default="12g")
    iv.add_argument("--timeout", type=float, default=1800, help="per-statement timeout seconds (0 = none)")
    iv.add_argument("--runner", help=RUNNER_HELP)
    ed = sub.add_parser(
        "explain-diff",
        help="Krishiv's executed plan beside DuckDB's EXPLAIN ANALYZE: join order, unpushed filters, row blow-ups",
    )
    ed.add_argument("--suite", default="tpcds", choices=["tpch", "tpcds", "clickbench"])
    ed.add_argument("--sf", type=float, default=10)
    ed.add_argument("--dataset", default=None, help="dataset dir under $KRISHIV_DATA (default per suite)")
    ed.add_argument("--queries", help="comma list, e.g. q22,q39 (default with --base-runner: all)")
    ed.add_argument("--threads", type=int, default=8, help="threads for both engines")
    ed.add_argument("--memory-limit", default="12g", help="memory limit for both engines")
    ed.add_argument("--out", default=None, help="report directory (default $KRISHIV_DATA/results/explain-diff)")
    ed.add_argument("--timeout", type=float, default=600, help="per-query Krishiv timeout seconds (0 = none)")
    ed.add_argument("--runner", help=RUNNER_HELP)
    ed.add_argument(
        "--base-runner",
        help="compare the EXPLAIN plans of this build and --runner (clickbench only; no DuckDB, nothing runs)",
    )
    gd = sub.add_parser(
        "gapdiff",
        help="operator CPU by kind beside DuckDB, pipelines dominated by one driver, optional perf folded stacks",
    )
    gd.add_argument("--suite", default="tpch", choices=["tpch", "tpcds", "clickbench"])
    gd.add_argument("--sf", type=float, default=10)
    gd.add_argument("--dataset", default=None, help="dataset dir under $KRISHIV_DATA (default per suite)")
    which = gd.add_mutually_exclusive_group(required=True)
    which.add_argument("--query", help="one query, e.g. q18")
    which.add_argument("--all", action="store_true", help="every query of the suite: summary table + JSON")
    gd.add_argument("--threads", type=int, default=8, help="threads for both engines")
    gd.add_argument("--memory-limit", default="12g", help="memory limit for both engines")
    gd.add_argument("--out", default=None, help="result directory (default $KRISHIV_DATA/results/gapdiff/<ts>_...)")
    gd.add_argument("--timeout", type=float, default=600, help="per-query Krishiv timeout seconds (0 = none)")
    gd.add_argument("--busy-share", type=float, default=0.5, help="flag a pipeline whose busiest driver does more")
    gd.add_argument("--min-cpu-share", type=float, default=0.02, help="...if it has at least this share of the CPU")
    gd.add_argument(
        "--perf", action="store_true", help="also sample the Krishiv run under perf record -g (folded stacks)"
    )
    gd.add_argument("--perf-runs", type=int, default=1, help="warm runs sampled per query with --perf")
    gd.add_argument("--warmup", type=int, default=1, help="unprofiled runs of each engine before the profiled one")
    gd.add_argument("--runner", help=RUNNER_HELP)
    xb = sub.add_parser(
        "ab",
        help="build-vs-build A/B: two runner binaries, or one binary with two --conf sets, interleaved ABBA",
    )
    xb.add_argument("--suite", default="tpch", choices=["tpch", "tpcds", "clickbench", "dsb", *H2O_SUITES])
    add_h2o_args(xb)
    xb.add_argument("--sf", type=float, default=10)
    xb.add_argument("--dataset", default=None, help="dataset dir under $KRISHIV_DATA (default per suite)")
    xb.add_argument("--a-runner", required=True, metavar="PATH", help="runner binary of side A (the baseline)")
    xb.add_argument("--b-runner", required=True, metavar="PATH", help="runner binary of side B (ratio = B / A)")
    xb.add_argument("--a-conf", action="append", default=[], metavar="K=V", help="session setting for A (repeatable)")
    xb.add_argument("--b-conf", action="append", default=[], metavar="K=V", help="session setting for B (repeatable)")
    xb.add_argument("--a-sha", help="git SHA of A's build, recorded in the result (e.g. $(git rev-parse main))")
    xb.add_argument("--b-sha", help="git SHA of B's build, recorded in the result")
    xb.add_argument("--reps", type=int, default=3, help="ABBA blocks per query (2 samples per side each)")
    xb.add_argument("--queries", help="comma list, e.g. q01,q05")
    xb.add_argument("--threads", type=int, default=8, help="threads for both sides")
    xb.add_argument("--memory-limit", default="12g", help="memory limit for both sides")
    xb.add_argument("--timeout", type=float, default=600, help="per-run timeout seconds")
    jt = sub.add_parser(
        "join-trees",
        help="how each join enumerator plans every inner-join tree (EXPLAIN VERBOSE notes, planning time); P2-T113",
    )
    jt.add_argument("--suite", default="tpcds", choices=["tpch", "tpcds", "dsb"])
    jt.add_argument("--sf", type=float, default=10)
    jt.add_argument("--dataset", default=None, help="dataset dir under $KRISHIV_DATA (default per suite)")
    jt.add_argument("--queries", help="comma list, e.g. q01,q05")
    jt.add_argument(
        "--arm",
        action="append",
        default=[],
        metavar="NAME=K=V[,K=V]",
        help="session settings of one arm (repeatable; the first is the base); default dpsub, dpsub12, dpsub13, greedy",
    )
    jt.add_argument("--plan-reps", type=int, default=50, help="EXPLAIN runs per query and arm (planning time)")
    jt.add_argument("--threads", type=int, default=4)
    jt.add_argument("--memory-limit", default="8g")
    jt.add_argument("--out", default=None, help="result directory (default $KRISHIV_DATA/results)")
    jt.add_argument("--runner", help=RUNNER_HELP)
    lg = sub.add_parser(
        "ledger",
        help="gap ledger: Krishiv vs DuckDB wall time split into operator buckets (perf + DuckDB profile)",
    )
    lg.add_argument("--suite", default="tpch", choices=["tpch", "tpcds", "clickbench"])
    lg.add_argument("--sf", type=float, default=10)
    lg.add_argument("--dataset", default=None, help="dataset dir under $KRISHIV_DATA (default per suite)")
    lg.add_argument("--queries", help="comma list, e.g. q01,q05")
    lg.add_argument("--threads", type=int, default=12)
    lg.add_argument("--memory-limit", default="32g")
    lg.add_argument("--timeout", type=float, default=600, help="per-run timeout seconds")
    lg.add_argument("--previous", help="ledger JSON to diff against (default: the newest earlier one)")
    lg.add_argument("--runner", help=RUNNER_HELP + "; build it with frame pointers (see ledger.py)")
    rr = sub.add_parser(
        "reproduce",
        help="reference engines side by side: correctness vs DuckDB, then ours (interleaved) and/or theirs (best of N)",
    )
    rr.add_argument("--suite", default="tpch", choices=["tpch", "tpcds", "clickbench", "memcap", *H2O_SUITES])
    add_h2o_args(rr)
    rr.add_argument("--sf", type=float, default=10)
    rr.add_argument("--dataset", help="dataset dir under $KRISHIV_DATA (default per suite)")
    rr.add_argument(
        "--engines",
        help="comma list (default: krishiv,duckdb,polars,datafusion,sail,spark-local; clickhouse is opt-in)",
    )
    rr.add_argument("--methods", default="ours,theirs", help="comma list of: ours, theirs")
    rr.add_argument("--reps", type=int, default=3, help="interleaved blocks per query (2 samples per engine each)")
    rr.add_argument("--queries", help="comma list, e.g. q01,q05")
    add_reference_cache_args(rr)
    rr.add_argument("--threads", type=int, default=12)
    rr.add_argument("--memory-gb", type=int, default=32)
    rr.add_argument("--timeout", type=float, default=600, help="per-run timeout for the ours method (seconds)")
    rr.add_argument("--runs", type=int, help="hot runs per process for theirs (default: the published source's)")
    rr.add_argument("--their-timeout", type=float, help="per-run timeout for theirs (default: the source's)")
    rr.add_argument("--runner", help=RUNNER_HELP)
    rr.add_argument(
        "--sequential",
        action="store_true",
        help="ours method: one engine alive at a time per query (a fresh worker each), 2*reps samples per engine",
    )
    rr.add_argument(
        "--cgroup-gb", type=int, help="with --sequential: MemoryMax (GB, no swap) of each engine worker's cgroup scope"
    )
    rr.add_argument("--profile", action="store_true", help="also record Krishiv's per-phase wall times (ours method)")
    rr.add_argument(
        "--krishiv-reference",
        action="store_true",
        help="with --sequential: when DuckDB gives no answer, time Krishiv unverified and check the other engines "
        "against Krishiv's rows (e.g. TPC-H q18 at SF1000)",
    )
    _add_memcap_args(rr)
    rf = sub.add_parser(
        "remote-filter",
        help="selective scan over a FineWeb-Edu sample (per-engine time, peak RSS, pass/fail)",
    )
    rf.add_argument("--engines", help="comma list of engines (default: krishiv,duckdb,polars; duckdb,polars with --s3)")
    rf.add_argument("--mirror", type=Path, help="local mirror dir (default: $KRISHIV_DATA/remote-filter/sample-10BT)")
    rf.add_argument("--sources", help="JSON list of Parquet URLs for remote reads (default: the mirror's files)")
    rf.add_argument(
        "--memory-limit",
        action="append",
        default=None,
        help="cgroup MemoryMax of each engine process (e.g. 4g); repeatable. Default: an uncapped scope and a 4g one",
    )
    rf.add_argument(
        "--s3",
        action="store_true",
        help="serve the mirror from a throw-away versitygw container (docker run --rm) and read it over s3:// "
        "(all engines; Krishiv reads it through its --table URLs)",
    )
    rf.add_argument("--reps", type=int, default=5, help="timed repetitions per scope (after one validation pass)")
    rf.add_argument("--timeout", type=float, default=1800, help="per-engine timeout seconds (0 = none)")
    mc = sub.add_parser(
        "micro",
        help="operator microbenchmarks: Krishiv, DuckDB and Polars on the same single-operator queries (P2-T168)",
    )
    mc.add_argument("--size", choices=list(micro_data.SIZES), default="default", help="data size set")
    mc.add_argument("--quick", action="store_true", help="the CI smoke size set (same as --size quick)")
    mc.add_argument("--micro-version", default=micro_data.GENERATOR_VERSION, help="generator version directory")
    mc.add_argument("--engines", default=",".join(micro.DEFAULT_ENGINES), help="comma list; must include duckdb")
    mc.add_argument("--queries", help=f"comma list of case ids or families ({', '.join(micro.FAMILIES)})")
    mc.add_argument("--reps", type=int, default=2, help="interleaved blocks per case (2 samples per engine each)")
    mc.add_argument("--threads", type=int, default=12)
    mc.add_argument("--memory-gb", type=int, default=32)
    mc.add_argument("--timeout", type=float, default=300, help="per-run timeout seconds")
    mc.add_argument("--runner", help=RUNNER_HELP)
    rp = sub.add_parser("report", help="Markdown comparison of the newest result per engine")
    rp.add_argument("--suite", default="tpch")
    add_h2o_args(rp)
    rp.add_argument("--sf", type=float, default=1)
    rp.add_argument("--dataset")
    rp.add_argument("--rows", default="10m", help="memcap: sales rows of the results to report")
    rp.add_argument("--baseline", default="duckdb")
    rp.add_argument(
        "--ladder",
        action="store_true",
        help="scale ladder: flag queries whose ratio to duckdb grows >1.5x between consecutive scale factors "
        "(uses every result of --suite in the results dir, or the files given)",
    )
    rp.add_argument("files", nargs="*", type=Path, help="explicit result JSONs (default: newest per engine)")
    mn = sub.add_parser(
        "minimize", help="shrink a query that differs from the reference engine to a minimal query and data slice"
    )
    mn.add_argument("--suite", default="tpch", choices=["tpch", "tpcds", "clickbench"])
    mn.add_argument("--query", required=True, help="query id, e.g. q07")
    mn.add_argument("--sf", type=float, default=1)
    mn.add_argument("--dataset", help="dataset dir under $KRISHIV_DATA (default per suite)")
    mn.add_argument("--reference", default="duckdb", choices=["duckdb", "spark-connect"])
    mn.add_argument("--spark-remote", default="sc://127.0.0.1:15012", help="Spark Connect server (the oracle)")
    mn.add_argument("--seed-rows", type=int, default=2000, help="rows per table in the first slice")
    mn.add_argument("--max-runs", type=int, default=3000, help="engine comparisons before the shrink stops")
    mn.add_argument("--max-seconds", type=float, default=1500, help="time budget; the best case so far is written")
    mn.add_argument("--run-timeout", type=float, default=30, help="seconds per engine run of one candidate")
    mn.add_argument("--no-pin", action="store_true", help="accept any difference, not just the original kind")
    mn.add_argument("--full-data", action="store_true", help="shrink the query only, on the full data")
    mn.add_argument("--out", help="case directory (default $KRISHIV_DATA/minimized/<suite>_<query>)")
    mn.add_argument("--runner", help=RUNNER_HELP)
    bs = sub.add_parser("bisect", help="find the commit that broke a query (wrong rows, or a slowdown) by bisection")
    bs.add_argument("--suite", default="tpch", choices=["tpch", "tpcds", "clickbench"])
    bs.add_argument("--query", required=True, help="query id, e.g. q07")
    bs.add_argument("--good", required=True, help="a commit where the query is fine (exclusive)")
    bs.add_argument("--bad", required=True, help="a commit where the problem shows (inclusive)")
    mode = bs.add_mutually_exclusive_group()
    mode.add_argument(
        "--correctness",
        dest="mode",
        action="store_const",
        const="correctness",
        help="rows differ from DuckDB (default)",
    )
    mode.add_argument(
        "--time", dest="mode", action="store_const", const="time", help="paired A/B slowdown against --good"
    )
    bs.set_defaults(mode="correctness")
    bs.add_argument("--threshold", type=float, default=1.10, help="--time: B/A ratio that counts as a regression")
    bs.add_argument("--sf", type=float, default=10)
    bs.add_argument("--dataset", help="dataset dir under $KRISHIV_DATA (default per suite)")
    bs.add_argument("--reps", type=int, default=3, help="--time: ABBA blocks per probed commit")
    bs.add_argument("--threads", type=int, default=12)
    bs.add_argument("--memory-limit", default="24g")
    bs.add_argument("--timeout", type=float, default=600, help="per-run timeout seconds")
    fd = sub.add_parser("flamediff", help="differential flamegraph of one query on two runner builds (perf + inferno)")
    fd.add_argument("--suite", default="tpch", choices=["tpch", "tpcds", "clickbench"])
    fd.add_argument("--query", required=True, help="query id, e.g. q07")
    fd.add_argument("--a-runner", required=True, metavar="PATH", help="runner of side A (the baseline); frame pointers")
    fd.add_argument("--b-runner", required=True, metavar="PATH", help="runner of side B; frame pointers")
    fd.add_argument("--sf", type=float, default=10)
    fd.add_argument("--dataset", help="dataset dir under $KRISHIV_DATA (default per suite)")
    fd.add_argument("--runs", type=int, default=3, help="timed runs per side after one warm-up")
    fd.add_argument("--threads", type=int, default=12)
    fd.add_argument("--memory-limit", default="24g")
    fd.add_argument("--timeout", type=float, default=600, help="per-run timeout seconds")
    fd.add_argument("--out", help="output directory (default $KRISHIV_DATA/results/flamediff/<ts>_<suite>_<query>)")
    tr = sub.add_parser("trend", help="per-query Krishiv/DuckDB ratios over time, from the abba results on disk")
    tr.add_argument("--out", help="Markdown file (default $KRISHIV_DATA/results/trend.md)")
    tr.add_argument("--last", type=int, default=10, help="runs per suite shown")
    pg = sub.add_parser("pgo-train", help="PGO training: every query of a suite once on an instrumented runner")
    pg.add_argument("pgo_runner", help="runner built with -Cprofile-generate (cargo xtask pgo train)")
    pg.add_argument("pgo_suite", choices=["tpch", "tpcds", "clickbench"])
    pg.add_argument("--sf", type=int, default=1, help="TPC scale factor (ClickBench reads $KRISHIV_DATA/clickbench)")
    a = ap.parse_args(argv)
    _set_runner(getattr(a, "runner", None))
    if a.cmd == "pgo-train":
        from .pgo_train import train

        res = train(a.pgo_runner, a.pgo_suite, a.sf)
        print(res.line())
        for f in res.failed:
            print("  FAILED", f)
        return
    if a.cmd == "bisect":
        from .bisect import BisectError, run_bisect

        try:
            run_bisect(a.suite, a.query, a.good, a.bad, a.mode, a.sf, a.dataset, a.threads, a.memory_limit,
                       a.timeout, a.reps, a.threshold)  # fmt: skip
        except BisectError as e:
            sys.exit(f"bisect: {e}")
        return
    if a.cmd == "flamediff":
        from .flamediff import run_flamediff

        run_flamediff(a.suite, a.query, a.a_runner, a.b_runner, a.sf, a.dataset, a.runs, a.threads, a.memory_limit,
                      a.timeout, Path(a.out) if a.out else None)  # fmt: skip
        return
    if a.cmd == "trend":
        from .trend import run_trend

        run_trend(Path(a.out) if a.out else None, a.last)
        return
    if a.cmd == "minimize":
        from .minimize import run_minimize

        with _shares_spark(a.reference):
            run_minimize(
                a.suite,
                a.query,
                a.sf,
                a.dataset,
                a.reference,
                a.runner,
                a.seed_rows,
                a.max_runs,
                a.full_data,
                a.out,
                pin=not a.no_pin,
                max_seconds=a.max_seconds,
                run_timeout=a.run_timeout,
                spark_remote=a.spark_remote,
            )
        return
    if a.cmd == "micro":
        _run_micro(ap, a)
        return
    if a.cmd in ("reproduce", "ab") and h2o.is_h2o(a.suite):
        _, a.dataset, a.sf = h2o_target(ap, a)
    if a.cmd == "reproduce" and a.suite == "memcap":
        _run_memcap(ap, a, a.engines.split(",") if a.engines else ["krishiv", "duckdb", "polars", "spark"])
    elif a.cmd == "reproduce":
        from .reproduce import run_reproduce

        methods = tuple(m.strip() for m in a.methods.split(",") if m.strip())
        if not methods or set(methods) - {"ours", "theirs"}:
            ap.error(f"--methods must be a comma list of: ours, theirs (got {a.methods!r})")
        if a.cgroup_gb is not None and not a.sequential:
            ap.error("--cgroup-gb needs --sequential (the cgroup scope is one engine worker's)")
        if a.krishiv_reference and not a.sequential:
            ap.error("--krishiv-reference needs --sequential")
        run_reproduce(
            a.suite,
            a.sf,
            a.dataset,
            a.engines.split(",") if a.engines else None,
            methods,
            a.reps,
            a.queries.split(",") if a.queries else None,
            a.threads,
            a.memory_gb,
            a.timeout,
            a.runs,
            a.their_timeout,
            a.profile,
            sequential=a.sequential,
            cap_gb=a.cgroup_gb,
            reference_cache=not a.no_reference_cache,
            refresh_reference=a.refresh_reference,
            cold=a.cold,
            krishiv_reference=a.krishiv_reference,
        )
    elif a.cmd == "ledger":
        from .ledger import run_ledger

        run_ledger(
            a.suite,
            a.sf,
            a.dataset,
            a.queries.split(",") if a.queries else None,
            a.threads,
            a.memory_limit,
            a.timeout,
            a.runner,
            a.previous,
        )
    elif a.cmd == "abba":
        from .abba import run_abba

        run_abba(
            a.sf,
            a.dataset or ABBA_DATASET[a.suite],
            a.reps,
            a.queries.split(",") if a.queries else None,
            a.threads,
            a.memory_limit,
            a.timeout,
            a.suite,
            a.runner,
            reference_cache=not a.no_reference_cache,
            refresh_reference=a.refresh_reference,
            cold=a.cold,
        )
    elif a.cmd == "ivm":
        from .ivm import RATES, run_ivm

        run_ivm(
            a.sf,
            churn_s=a.churn,
            rates=[float(r) for r in a.rates.split(",")] if a.rates else ([0.001] if a.churn else RATES),
            reps=a.reps,
            only=a.queries.split(",") if a.queries else None,
            check_every=a.check_every,
            dataset=a.dataset,
            threads=a.threads,
            memory_limit=a.memory_limit,
            timeout_s=a.timeout,
            runner=a.runner,
        )
    elif a.cmd == "explain-diff" and a.base_runner is not None:
        from .explain_diff import compare_builds

        # An unset variable in a script must not select the other mode, which runs the queries and writes plans.
        if not a.base_runner or a.runner == "":
            ap.error("--base-runner and --runner take a binary path, not an empty value")
        if a.suite != "clickbench":
            ap.error("--base-runner needs --suite clickbench")
        compare_builds(
            a.dataset,
            a.queries.split(",") if a.queries else None,
            a.base_runner,
            a.runner,
            a.threads,
            a.memory_limit,
            Path(a.out) if a.out else None,
            a.timeout,
        )
    elif a.cmd == "explain-diff":
        from .explain_diff import run_explain_diff

        if not a.queries:
            ap.error("--queries is required without --base-runner")
        run_explain_diff(
            a.suite,
            a.sf,
            a.queries.split(","),
            a.dataset or ABBA_DATASET[a.suite],
            a.threads,
            a.memory_limit,
            a.runner,
            Path(a.out) if a.out else None,
            a.timeout,
        )
    elif a.cmd == "join-trees":
        from .join_trees import DEFAULT_ARMS, run_join_trees

        run_join_trees(
            a.suite,
            a.sf,
            a.dataset or ABBA_DATASET[a.suite],
            a.arm or DEFAULT_ARMS,
            a.runner,
            a.queries.split(",") if a.queries else None,
            a.plan_reps,
            a.threads,
            a.memory_limit,
            Path(a.out) if a.out else None,
        )
    elif a.cmd == "gapdiff":
        from .gapdiff import run_gapdiff

        run_gapdiff(
            a.suite,
            a.sf,
            None if a.all else [a.query],
            a.dataset or ABBA_DATASET[a.suite],
            a.threads,
            a.memory_limit,
            a.runner,
            Path(a.out) if a.out else None,
            a.timeout,
            a.min_cpu_share,
            a.busy_share,
            a.perf,
            a.perf_runs,
            a.warmup,
        )
    elif a.cmd == "ab":
        from .ab import parse_conf, run_ab

        try:
            a_conf, b_conf = parse_conf(a.a_conf), parse_conf(a.b_conf)
        except ValueError as e:
            ap.error(f"--a-conf/--b-conf: {e}")
        run_ab(
            a.sf,
            a.dataset or ABBA_DATASET[a.suite],
            a.a_runner,
            a.b_runner,
            a_conf,
            b_conf,
            a.reps,
            a.queries.split(",") if a.queries else None,
            a.threads,
            a.memory_limit,
            a.timeout,
            a.suite,
            a.a_sha,
            a.b_sha,
        )
    elif a.cmd == "run" and a.suite == "memcap":
        a.reps = a.iterations if a.iterations is not None else 3
        _run_memcap(ap, a, [a.engine])
    elif a.cmd == "remote-filter":
        from .remote_filter import default_mirror, run_remote_filter

        try:
            run_remote_filter(
                a.sources or str(a.mirror or default_mirror()),
                [
                    e.strip()
                    for e in (a.engines or ("duckdb,polars" if a.s3 else "krishiv,duckdb,polars")).split(",")
                    if e.strip()
                ],
                a.memory_limit or [None, "4g"],
                a.timeout or None,
                reps=a.reps,
                s3=a.s3,
            )
        except (ValueError, FileNotFoundError) as e:
            ap.error(str(e))
    elif a.cmd == "nested-check":
        from . import nested_tpch

        kw = {}
        if a.engine == "krishiv" and a.runner:
            kw["binary"] = a.runner
        if a.engine == "spark-connect":
            kw = {
                "remote": a.spark_remote,
                "container": a.spark_container or None,
                "container_data_root": a.spark_data_root or None,
            }
        queries = a.queries.split(",") if a.queries else None
        with _shares_spark(a.engine):
            bad = nested_tpch.check(a.engine, a.sf, queries, flat_dataset=a.flat_dataset, engine_kwargs=kw)
        if bad:
            sys.exit("nested answers differ from the flat TPC-H answers:\n" + "\n".join(bad))
        print("every nested answer equals the flat TPC-H answer")
    elif a.cmd == "run":
        if a.engine == "spark":
            ap.error("--engine spark is a memcap engine; use spark-connect or spark-local elsewhere")
        is_h2o = h2o.is_h2o(a.suite)
        iterations = a.iterations or (3 if is_h2o else 5)
        warmup = a.warmup if a.warmup is not None else (1 if is_h2o else 2)
        kw = {}
        if a.engine == "spark-connect":
            kw["remote"] = a.spark_remote
            kw["container"] = a.spark_container or None
            kw["container_data_root"] = a.spark_data_root or None
        if a.engine == "krishiv":
            kw["threads"] = a.duckdb_threads
        if a.engine in ("krishiv-connect", "krishiv-flightsql") and a.runner:
            kw["binary"] = a.runner  # the `krishiv` binary (it runs `krishiv server`)
        if a.engine in ("krishiv", "krishiv-connect", "krishiv-flightsql", "krishiv-python") and a.krishiv_conf:
            kw["conf"] = [_key_value(ap, c) for c in a.krishiv_conf]
        if a.engine in ("krishiv-connect", "krishiv-flightsql", "krishiv-python") and a.duckdb_threads:
            from .adapters.session_modes import usable_cores

            # No config key sets a session's compute threads: it uses every core the process may run on.
            if a.duckdb_threads != usable_cores():
                ap.error(
                    f"--duckdb-threads {a.duckdb_threads}: {a.engine} uses every core this process may run on "
                    f"({usable_cores()}); set the CPU affinity (taskset) instead"
                )
        if a.engine == "duckdb":
            kw["memory_limit"] = a.duckdb_memory_limit
            if a.duckdb_threads:
                kw["threads"] = a.duckdb_threads
        if is_h2o:
            root, _, gb = h2o_target(ap, a)
            with _shares_spark(a.engine):
                f, failed = h2o.run_h2o(
                    a.engine,
                    a.suite,
                    root,
                    gb,
                    iterations,
                    warmup,
                    a.queries.split(",") if a.queries else None,
                    kw,
                    a.timeout or None,
                    a.cold,
                )
            print(f"result: {f}")
            if failed:
                sys.exit(f"{failed} question(s) failed the answer-checksum comparison or errored: see {f}")
            return
        with _shares_spark(a.engine):
            f = run_suite(
                a.engine,
                a.suite,
                a.sf,
                iterations,
                warmup,
                a.queries.split(",") if a.queries else None,
                kw,
                a.timeout or None,
                a.dataset,
                a.cold,
                min_mem_avail=a.min_mem_avail or None,
                mem_retries=a.mem_retries,
                timed_run=a.timed_run,
            )
        print(f"result: {f}")
    elif a.suite == "micro":
        print(f"report: {micro.write_report(a.files or None)}")
    elif a.suite == "memcap":
        from .memcap import write_memcap_report

        print(f"report: {write_memcap_report(a.rows)}")
    elif a.ladder:
        from .ladder import write_ladder

        print(f"ladder: {write_ladder(a.suite, a.files or None, a.dataset)}")
    else:
        if h2o.is_h2o(a.suite):
            root, _, a.sf = h2o_target(ap, a)
            a.dataset = a.dataset or root.name  # the variant (K, NA %, sorted) is part of the dataset name
        print(f"report: {write_report(a.suite, a.sf, a.baseline, a.files or None, a.dataset)}")


if __name__ == "__main__":
    main()
