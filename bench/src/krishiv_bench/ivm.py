# SPDX-License-Identifier: Apache-2.0
"""Refresh cost of materialized views: from the changes of the sources against a full recompute, on one build.

Every TPC-H query becomes two views over the same Delta tables. A step changes ``orders`` and ``lineitem`` as TPC-H's
refresh functions do (RF1 inserts a share of the orders with their lines, RF2 deletes the same share), then one view is
refreshed from the changes and the other recomputed, in alternating order, and both must hold the same rows.

* ``run_cost``: steps of 0.01%, 0.1%, 1% and 10%. The gates (plan P4b): at 0.1% a refresh takes at most 5% of the
  recompute, and from 0.1% to 10% its time grows at most twice as fast as the change.
* ``run_churn``: steps of one size for a given time; the views are compared every ``check_every`` steps. The gates: no
  row differs, and neither the slow refreshes nor the saved state grow.

Krishiv deletes only whole partitions of a table with a change feed, so ``batch`` partitions both tables: batch 0 is
never deleted, and every other batch is what one step deletes. The deletes and inserts are not in the timings.
The cost rule is off (its two thresholds at 100%), or the larger steps would time a recompute twice.
"""

from __future__ import annotations

import datetime as dt
import json
import re
import shutil
import statistics
import tempfile
import time
from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from pathlib import Path
from typing import Any

from .abba import bench_lock, discover_tables, loadavg, wait_idle
from .adapters.base import Dataset, Query
from .adapters.krishiv import KrishivEngine, RunnerCrashed, RunnerError
from .paths import data_root, dataset_dir, fmt_sf, results_dir
from .runner import git_info, load_queries, machine_info, percentile

RATES = (0.0001, 0.001, 0.01, 0.1)
GATE_RATE = 0.001
MAX_SHARE = 0.05
MAX_GROWTH = 2.0
# Churn: the last quarter of the run against the second; the first is warm-up.
MAX_P99_GROWTH = 1.5
MAX_STATE_GROWTH = 1.25
# The orders are spread over this many slots by a hash of their key; a step takes a run of slots.
SLOTS = 1_000_000
CHANGED = {"orders": "o_orderkey", "lineitem": "l_orderkey"}
CONF = [
    ("krishiv.ivm.recomputeThreshold.mixedPercent", "100"),
    ("krishiv.ivm.recomputeThreshold.dimensionPercent", "100"),
]
SOURCE = "src_"
# A view's columns are a Delta table's, whose names hold no parentheses: q18's sum has no name of its own.
UNNAMED = re.compile(r"(,\s*sum\(l_quantity\))(\s+from\b)", re.IGNORECASE)


# The reason of a refresh that had nothing to do: no row the view reads changed.
UNCHANGED = "no_source_change"


def _recomputed(runs: Iterable[dict]) -> Counter:
    """How many refreshes were full ones, by reason."""
    return Counter(r["reason"] for r in runs if r["reason"] not in ("", UNCHANGED))


def batch_ranges(rates: Sequence[float]) -> list[tuple[int, int]]:
    """The slots ``[lo, hi)`` of batches 1, 2, ...: one per step, without an overlap."""
    ranges, lo = [], 0
    for rate in rates:
        hi = lo + max(1, round(rate * SLOTS))
        ranges.append((lo, hi))
        lo = hi
    if lo > SLOTS:
        raise ValueError(f"the steps delete {lo / SLOTS:.0%} of the orders: use fewer or smaller steps")
    return ranges


def _slot(key: str) -> str:
    return f"pmod(hash({key}), {SLOTS})"


def create_table_sql(table: str, ranges: Sequence[tuple[int, int]]) -> str:
    """The Delta copy of a source file; a changed table also gets its batches."""
    props = "TBLPROPERTIES (delta.enableChangeDataFeed = true)"
    key = CHANGED.get(table)
    if key is None:
        return f"CREATE TABLE {table} USING delta {props} AS SELECT * FROM {SOURCE}{table}"
    slot = _slot(key)
    whens = " ".join(f"WHEN {slot} >= {lo} AND {slot} < {hi} THEN {n}" for n, (lo, hi) in enumerate(ranges, 1))
    return (
        f"CREATE TABLE {table} USING delta PARTITIONED BY (batch) {props} AS "
        f"SELECT *, CASE {whens} ELSE 0 END AS batch FROM {SOURCE}{table}"
    )


def insert_sql(table: str, columns: Sequence[str], slots: tuple[int, int], batch: int, shift: int) -> str:
    """Inserts copies of the source rows in ``slots`` as ``batch``, with order keys moved up by ``shift``."""
    key = CHANGED[table]
    lo, hi = slots
    values = ", ".join(f"{key} + {shift}" if c == key else c for c in columns)
    return (
        f"INSERT INTO {table} SELECT {values}, {batch} FROM {SOURCE}{table} "
        f"WHERE {_slot(key)} >= {lo} AND {_slot(key)} < {hi}"
    )


def view_sql(sql: str) -> str:
    """A query as the text of a view: no semicolon, and a name for every column."""
    return UNNAMED.sub(r"\1 AS sum_quantity\2", sql.strip().rstrip(";"))


def cost_gates(steps: Sequence[dict[str, Any]], views: Sequence[str]) -> dict[str, dict[str, Any]]:
    """Per view: median seconds of each rate, the share of a recompute at ``GATE_RATE``, the largest growth between two
    rates from there on (1 is linear) and whether both gates hold. ``None`` where a rate was not run."""
    out = {}
    for view in views:
        runs = [(s["rate"], s["views"][view]) for s in steps]
        recomputed = _recomputed(r for _, r in runs)
        changes, full = {}, {}
        for rate in sorted({rate for rate, _ in runs}):
            at = [r for other, r in runs if other == rate]
            changes[rate] = statistics.median(r["changes_s"] for r in at)
            full[rate] = statistics.median(r["full_s"] for r in at)
        share = changes[GATE_RATE] / full[GATE_RATE] if GATE_RATE in changes else None
        gated = [rate for rate in changes if rate >= GATE_RATE]
        growth = max(
            (changes[b] / changes[a] / (b / a) for i, a in enumerate(gated) for b in gated[i + 1 :]), default=None
        )
        equal = all(r["equal"] for _, r in runs)
        out[view] = {
            "changes_s": changes,
            "full_s": full,
            "share": share,
            "growth": growth,
            "recomputed": dict(recomputed),
            "equal": equal,
            "pass": equal
            and not recomputed
            and share is not None
            and share <= MAX_SHARE
            and growth is not None
            and growth <= MAX_GROWTH,
        }
    return out


def churn_gates(steps: Sequence[dict[str, Any]], views: Sequence[str]) -> dict[str, Any]:
    """The last quarter of a churn run against its second: p99 refresh time per view and the bytes of saved state."""
    quarter = len(steps) // 4
    if quarter == 0:
        raise ValueError("a churn run needs at least four steps")
    early, late = steps[quarter : 2 * quarter], steps[-quarter:]
    out: dict[str, Any] = {"steps": len(steps), "views": {}}
    for view in views:
        before, after = (percentile([s["views"][view]["changes_s"] for s in part], 99) for part in (early, late))
        runs = [s["views"][view] for s in steps]
        recomputed = _recomputed(runs)
        equal = all(r["equal"] for r in runs if r["equal"] is not None)
        checks = sum(r["equal"] is not None for r in runs)
        out["views"][view] = {
            "p99_early_s": before,
            "p99_late_s": after,
            "recomputed": dict(recomputed),
            "checks": checks,
            "equal": equal,
            "pass": equal and checks > 0 and not recomputed and after <= before * MAX_P99_GROWTH,
        }
    before, after = (statistics.median(s["state_bytes"] for s in part) for part in (early, late))
    out["state_early_bytes"], out["state_late_bytes"] = before, after
    out["state_pass"] = 0 < after <= before * MAX_STATE_GROWTH
    out["pass"] = out["state_pass"] and all(v["pass"] for v in out["views"].values())
    return out


def tree_bytes(root: Path) -> int:
    """The bytes of the files below ``root``; a file that goes away meanwhile counts nothing."""
    total = 0
    for path in root.rglob("*"):
        try:
            if path.is_file():
                total += path.stat().st_size
        except FileNotFoundError:
            continue
    return total


class Views:
    """The sources, and two views of each query, in one runner process."""

    def __init__(self, engine: KrishivEngine, root: Path, tables: list[str], warehouse: Path, queries: list[Query]):
        import pyarrow.compute as pc
        import pyarrow.parquet as pq

        self.engine, self.tables, self.warehouse, self.queries = engine, tables, warehouse, queries
        self.views: list[str] = []
        self.refused: dict[str, str] = {}
        self.columns = {t: pq.ParquetFile(root / f"{t}.parquet").schema_arrow.names for t in CHANGED}
        keys = pq.read_table(root / "orders.parquet", columns=["o_orderkey"]).column(0)
        self.shift = pc.call_function("max", [keys]).as_py()

    def sql(self, name: str, sql: str) -> float:
        return self.engine.timed_run(Query(name, sql, "ivm"))[1]

    def rows(self, name: str, sql: str) -> list[tuple]:
        return self.engine.run(Query(name, sql, "ivm"))

    def create(self, ranges: Sequence[tuple[int, int]]) -> dict[str, float]:
        """Makes the tables and the views; the seconds of each view's first refresh."""
        for table in self.tables:
            self.sql(f"create_{table}", create_table_sql(table, ranges))
        first = {}
        for q in self.queries:
            text = view_sql(q.sql)
            try:
                for kind in ("changes", "full"):
                    name = f"{q.id}_{kind}"
                    first[name] = self.sql(name, f"CREATE MATERIALIZED VIEW {name} INCREMENTAL AUTO AS {text}")
            except RunnerError as e:
                self.refused[q.id] = str(e)
                print(f"{q.id}: no view: {e}")
            else:
                self.views.append(q.id)
        return first

    def change(self, delete: int, insert: int, slots: tuple[int, int]) -> None:
        """Deletes batch ``delete`` and inserts copies of ``slots`` as batch ``insert``."""
        for table in CHANGED:
            self.sql(f"delete_{table}", f"DELETE FROM {table} WHERE batch = {delete}")
            self.sql(f"insert_{table}", insert_sql(table, self.columns[table], slots, insert, insert * self.shift))

    def reason(self, view: str) -> str:
        """Why the newest refresh of ``view`` was a full one; empty when it was from the changes."""
        rows = self.rows(
            "reason",
            # concat: a system table's bare text column comes back as Utf8 under a Utf8View schema, which the
            # runner cannot write.
            f"SELECT concat(reason, '') FROM system.mv_refreshes WHERE mv_name LIKE '%`{view}`' "
            "ORDER BY started_at DESC LIMIT 1",
        )
        if not rows:
            raise RuntimeError(f"{view} has no refresh in system.mv_refreshes")
        return rows[0][0] or ""

    def refresh(self, view: str, full: bool) -> float:
        kind = "full" if full else "changes"
        return self.sql("refresh", f"REFRESH MATERIALIZED VIEW {view}_{kind}{' FULL' if full else ''}")

    def equal(self, view: str) -> bool:
        """Whether both views hold the same rows, as often."""
        changes, full = (Counter(self.rows("rows", f"SELECT * FROM {view}_{kind}")) for kind in ("changes", "full"))
        return changes == full

    def measure(self, full_first: bool, check: bool) -> dict[str, dict[str, Any]]:
        """Refreshes every view from the changes and, with ``check``, recomputes its twin and compares them."""
        out = {}
        for view in self.views:
            seconds: dict[bool, float] = {}
            for full in (True, False) if full_first else (False, True):
                if check or not full:
                    seconds[full] = self.refresh(view, full)
            out[view] = {
                "changes_s": seconds[False],
                "full_s": seconds.get(True),
                "reason": self.reason(f"{view}_changes"),
                "equal": self.equal(view) if check else None,
            }
        return out


def _steps(views: Views, rates: Sequence[float], ranges: Sequence[tuple[int, int]]) -> Iterator[dict[str, Any]]:
    for n, (rate, slots) in enumerate(zip(rates, ranges, strict=True), 1):
        views.change(n, len(ranges) + n, slots)
        yield {"rate": rate, "views": views.measure(full_first=n % 2 == 0, check=True)}


def _churn_steps(
    views: Views, rate: float, ranges: Sequence[tuple[int, int]], seconds: float, check_every: int
) -> Iterator[dict[str, Any]]:
    """Steps until ``seconds`` have passed. Each deletes the oldest batch, so the tables keep their size."""
    end = time.monotonic() + seconds
    n = 0
    while time.monotonic() < end:
        n += 1
        views.change(n, len(ranges) + n, ranges[(n - 1) % len(ranges)])
        step = {"rate": rate, "views": views.measure(full_first=False, check=n % check_every == 0)}
        yield {**step, "state_bytes": state_bytes(views.warehouse, views.views)}


def state_bytes(warehouse: Path, queries: Sequence[str]) -> int:
    """The bytes of the saved operator state of the views of `queries` refreshed from the changes.

    The recomputed twins do not count: each recompute starts a new state and the replaced one stays for 14 days.
    Nor does a view whose twin was refused: no step refreshes it.
    """
    names = {f"{q}_changes" for q in queries}
    views = (d for d in warehouse.rglob("*_changes") if d.is_dir() and d.name in names)
    return sum(tree_bytes(d) for view in views for d in view.rglob("state") if d.is_dir())


def _ms(seconds: float) -> str:
    return f"{seconds * 1000:,.0f}"


def markdown(record: dict[str, Any]) -> str:
    """The result as Markdown tables."""
    lines = [
        f"TPC-H sf{fmt_sf(record['dataset']['scale_factor'])}, {record['kind']}, load at start "
        f"{record['load_at_start']:.1f}",
        "",
    ]
    gates = record["gates"]
    if record["kind"] == "ivm-cost":
        rates = sorted({s["rate"] for s in record["steps"]})
        head = [f"{r:.2%}, ms" for r in rates]
        lines += [
            f"| view | {' | '.join(head)} | recompute, ms | share at {GATE_RATE:.1%} | growth | result |",
            "|---|" + "---:|" * (len(rates) + 3) + "---|",
        ]
        for view, g in gates.items():
            share = "-" if g["share"] is None else f"{g['share']:.1%}"
            growth = "-" if g["growth"] is None else f"{g['growth']:.2f}"
            full = statistics.median(g["full_s"].values())
            times = " | ".join(_ms(g["changes_s"][r]) for r in rates)
            lines.append(f"| {view} | {times} | {_ms(full)} | {share} | {growth} | {_verdict(g)} |")
    else:
        lines += ["| view | p99 early, ms | p99 late, ms | checks | result |", "|---|---:|---:|---:|---|"]
        lines += [
            f"| {v} | {_ms(g['p99_early_s'])} | {_ms(g['p99_late_s'])} | {g['checks']} | {_verdict(g)} |"
            for v, g in gates["views"].items()
        ]
        lines += [
            "",
            f"Saved state: {gates['state_early_bytes']:,.0f} to {gates['state_late_bytes']:,.0f} bytes, "
            f"{'pass' if gates['state_pass'] else 'FAIL'}; {gates['steps']} steps.",
        ]
    lines += [f"\nNo view of {q}: {why}" for q, why in record["refused"].items()]
    return "\n".join(lines)


def _verdict(gate: dict[str, Any]) -> str:
    if not gate["equal"]:
        return "FAIL: rows differ"
    if gate["recomputed"]:
        return "FAIL: recomputed, " + ", ".join(gate["recomputed"])
    if "share" in gate and gate["share"] is None:
        return f"not judged: no step at {GATE_RATE:.1%}"
    return "pass" if gate["pass"] else "FAIL"


def run_ivm(
    sf: float,
    *,
    churn_s: float | None = None,
    rates: Sequence[float] = RATES,
    reps: int = 3,
    only: list[str] | None = None,
    check_every: int = 20,
    dataset: str = "tpch",
    threads: int = 8,
    memory_limit: str = "12g",
    timeout_s: float = 1800,
    runner: str | None = None,
) -> Path:
    """Runs the cost steps, or with ``churn_s`` a churn run of that many seconds at ``rates[0]``; writes the result."""
    root = dataset_dir(dataset, sf)
    tables = discover_tables(root)
    if not tables:
        raise SystemExit(f"no dataset at {root}")
    churn = churn_s is not None
    planned = [rates[0]] * 8 if churn else [rate for _ in range(reps) for rate in rates]
    ranges = batch_ranges(planned)
    queries = load_queries("tpch", "krishiv", only)
    started = dt.datetime.now(dt.UTC)
    (data_root() / "tmp").mkdir(parents=True, exist_ok=True)
    warehouse = Path(tempfile.mkdtemp(prefix="ivm-bench-", dir=data_root() / "tmp"))
    engine = KrishivEngine(
        threads=threads,
        memory_limit=memory_limit.lower(),
        binary=runner,
        conf=[*CONF, ("spark.sql.warehouse.dir", str(warehouse))],
        tables={f"{SOURCE}{t}": [str(root / f"{t}.parquet")] for t in tables},
    )
    engine.timeout_s = timeout_s or None
    try:
        with bench_lock() as waited:
            wait_idle()
            record: dict[str, Any] = {
                "schema": 1,
                "kind": "ivm-churn" if churn else "ivm-cost",
                "started_utc": started.isoformat(),
                "machine": machine_info(),
                "git": git_info(),
                "dataset": {"name": dataset, "scale_factor": sf, "path": str(root), "tables": tables},
                "bench_lock_wait_s": waited,
                "load_at_start": loadavg(),
                "stopped": None,
            }
            engine.setup(Dataset(dataset, sf, root, tables))
            record["engine"] = {"version": engine.version(), "config": engine.config()}
            views = Views(engine, root, tables, warehouse, queries)
            record["first_refresh_s"] = views.create(ranges)
            steps = (
                _churn_steps(views, rates[0], ranges, churn_s, check_every)
                if churn_s is not None
                else _steps(views, planned, ranges)
            )
            done: list[dict[str, Any]] = []
            record["steps"], record["refused"] = done, views.refused
            try:
                for step in steps:
                    done.append(step)
                    print(f"step {len(done)}: {step['rate']:.2%}, load {loadavg():.1f}", flush=True)
            except (RunnerError, RunnerCrashed) as e:
                record["stopped"] = str(e)
            record["load_at_end"] = loadavg()
    finally:
        engine.teardown()
        shutil.rmtree(warehouse, ignore_errors=True)
    record["finished_utc"] = dt.datetime.now(dt.UTC).isoformat()
    out = results_dir()
    out.mkdir(parents=True, exist_ok=True)
    f = out / f"{started.strftime('%Y%m%dT%H%M%SZ')}_{record['kind']}_sf{fmt_sf(sf)}.json"
    if record["stopped"] is None:
        record["gates"] = churn_gates(done, views.views) if churn else cost_gates(done, views.views)
    f.write_text(json.dumps(record, indent=2))
    if record["stopped"] is not None:
        raise SystemExit(f"stopped at step {len(done) + 1}: {record['stopped']} (steps so far: {f})")
    print(markdown(record))
    print(f"result: {f}")
    return f
