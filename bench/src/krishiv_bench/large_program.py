# SPDX-License-Identifier: Apache-2.0
"""LARGE-PROGRAM: how planning time and memory grow with the size of a SQL program.

The generator is deterministic for a seed. A program has ``views // 10`` tables (at least 10) and ``views`` views in
chains: each view joins the view before it in its chain with 1 to 7 tables (fan-in 2 to 8), and a chain is 10 to 50
views deep. Only one input of a view is another view, so the plan of a view grows linearly with its depth; two view
inputs would expand exponentially, because a temporary view is inlined where it is used.

``large-program measure`` runs each size step in its own process, so that the peak resident memory belongs to that
step, and times three phases through the embedded ``krishiv`` package: creating the tables, creating the views
(parse and analysis) and ``EXPLAIN`` of the last view of every chain (parse, analysis and optimize). Parse alone is
not visible from SQL and is not timed apart. ``large-program dbt`` writes the same program as a dbt project.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import math
import random
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from .abba import bench_lock

DEFAULT_STEPS = (100, 1_000, 10_000)
MIN_DEPTH, MAX_DEPTH = 10, 50
MAX_JOINED_TABLES = 7
# A log-log slope above this is reported as faster than linear; the margin absorbs timer and allocator noise.
SUPERLINEAR_SLOPE = 1.15
# As in Spark, SQL ``EXPLAIN`` does not raise when planning fails: it returns this text (krishiv-session, explain.rs).
PLANNING_ERROR = "Error occurred during query planning"


@dataclass(frozen=True)
class View:
    name: str
    parent: str | None
    tables: tuple[str, ...]
    depth: int


@dataclass(frozen=True)
class Program:
    tables: tuple[str, ...]
    views: tuple[View, ...]

    def chain_ends(self) -> list[View]:
        parents = {v.parent for v in self.views}
        return [v for v in self.views if v.name not in parents]


def generate(views: int, seed: int = 1) -> Program:
    """The program of ``views`` views for ``seed``."""
    if views < 1:
        raise ValueError(f"views must be at least 1 (got {views})")
    rng = random.Random(seed)
    tables = tuple(f"t{i:05d}" for i in range(max(10, views // 10)))
    out: list[View] = []
    parent: str | None = None
    depth = target = 0
    for i in range(views):
        if depth >= target:
            parent, depth, target = None, 0, rng.randint(MIN_DEPTH, MAX_DEPTH)
        depth += 1
        # The first view of a chain has no parent view, so it takes one more table to keep a fan-in of at least 2.
        count = rng.randint(1, MAX_JOINED_TABLES) + (parent is None)
        view = View(f"v{i:06d}", parent, tuple(rng.sample(tables, min(count, len(tables)))), depth)
        out.append(view)
        parent = view.name
    return Program(tables, tuple(out))


def table_sql(table: str) -> str:
    return f"CREATE TABLE {table} (k BIGINT, m BIGINT) USING parquet"


def select_sql(view: View, ref=lambda name: name, source=lambda name: name) -> str:
    """The query of a view; ``ref`` and ``source`` spell the name of a parent view and of a table."""
    inputs = ([ref(view.parent)] if view.parent else []) + [source(t) for t in view.tables]
    joins = "".join(f"\n  JOIN {name} AS j{i} ON j0.k = j{i}.k" for i, name in enumerate(inputs[1:], 1))
    total = " + ".join(f"j{i}.m" for i in range(len(inputs)))
    return f"SELECT j0.k, {total} AS m\nFROM {inputs[0]} AS j0{joins}"


def view_sql(view: View) -> str:
    return f"CREATE TEMPORARY VIEW {view.name} AS\n{select_sql(view)}"


def write_dbt_project(program: Program, out: Path) -> None:
    """Write ``program`` as a dbt project: one model per view, the tables as sources, one macro.

    ``out`` must be new or empty: another program's models would join this one, and a file there may be the user's.
    """
    if out.exists() and any(out.iterdir()):
        raise SystemExit(f"{out} is not empty: remove it or name another folder")
    (out / "models").mkdir(parents=True, exist_ok=True)
    (out / "macros").mkdir(exist_ok=True)
    (out / "dbt_project.yml").write_text(
        "name: large_program\nversion: '1.0'\nprofile: large_program\nmodel-paths: ['models']\n"
        "macro-paths: ['macros']\nmodels:\n  large_program:\n    +materialized: view\n"
    )
    tables = "".join(f"      - name: {t}\n" for t in program.tables)
    (out / "models" / "sources.yml").write_text(
        f"version: 2\nsources:\n  - name: raw\n    schema: default\n    tables:\n{tables}"
    )
    (out / "macros" / "from_raw.sql").write_text(
        "{% macro from_raw(table) %}{{ source('raw', table) }}{% endmacro %}\n"
    )
    for view in program.views:
        sql = select_sql(
            view,
            ref=lambda name: f"{{{{ ref('{name}') }}}}",
            source=lambda name: f"{{{{ from_raw('{name}') }}}}",
        )
        (out / "models" / f"{view.name}.sql").write_text(sql + "\n")


def peak_rss_bytes() -> int | None:
    """This process's peak resident set (``VmHWM``); ``None`` where ``/proc`` does not exist."""
    try:
        status = Path("/proc/self/status").read_text()
    except OSError:
        return None
    for line in status.splitlines():
        if line.startswith("VmHWM:"):
            return int(line.split()[1]) * 1024
    return None


def _check_explain(statement: str, rows: list) -> None:
    """Refuse the result of an ``EXPLAIN`` that has no plan: its time would count as a good measurement."""
    text = "\n".join(str(row[0]) for row in rows)
    if not text.strip() or PLANNING_ERROR in text:
        raise RuntimeError(f"{statement} returned no plan: {text[:2000] or 'empty result'}")


def measure_step(spark, program: Program) -> dict:
    """Time the three phases of ``program`` on a fresh session."""

    def timed(statements: list[str], check: Callable[[str, list], None] | None = None) -> dict:
        t0 = time.perf_counter()
        for statement in statements:
            rows = spark.sql(statement).collect()
            if check:
                check(statement, rows)
        # The peak is cumulative: it includes the phases before this one.
        return {"seconds": time.perf_counter() - t0, "statements": len(statements), "peak_rss": peak_rss_bytes()}

    ends = program.chain_ends()
    return {
        "views": len(program.views),
        "tables": len(program.tables),
        "max_depth": max(v.depth for v in program.views),
        "phases": {
            "create_tables": timed([table_sql(t) for t in program.tables]),
            "create_views": timed([view_sql(v) for v in program.views]),
            "explain": timed([f"EXPLAIN SELECT * FROM {v.name}" for v in ends], _check_explain),
        },
    }


def slope(sizes: list[float], values: list[float]) -> float | None:
    """Least-squares slope of ``log(value)`` over ``log(size)``; 1 is linear growth."""
    points = [(math.log(s), math.log(v)) for s, v in zip(sizes, values, strict=True) if s > 0 and v > 0]
    if len({x for x, _ in points}) < 2:
        return None
    mx = sum(x for x, _ in points) / len(points)
    my = sum(y for _, y in points) / len(points)
    return sum((x - mx) * (y - my) for x, y in points) / sum((x - mx) ** 2 for x, _ in points)


def growth(steps: list[dict]) -> dict:
    """The slope of every phase over the size steps, and the phases that grow faster than linear."""
    if not steps:
        return {"slopes": {}, "superlinear": []}
    sizes = [s["views"] for s in steps]
    slopes = {name: slope(sizes, [s["phases"][name]["seconds"] for s in steps]) for name in steps[0]["phases"]}
    return {"slopes": slopes, "superlinear": sorted(n for n, k in slopes.items() if k and k > SUPERLINEAR_SLOPE)}


def _run_step(views: int, seed: int, timeout: float) -> dict:
    """Measure one size in a child process, in its own empty directory (the warehouse goes there)."""
    cmd = [sys.executable, "-m", "krishiv_bench.large_program", "step", "--views", str(views), "--seed", str(seed)]
    with tempfile.TemporaryDirectory(prefix="large-program-") as work:
        done = subprocess.run(cmd, cwd=work, capture_output=True, text=True, timeout=timeout or None, check=False)
    if done.returncode != 0:
        raise RuntimeError(f"step of {views} views failed (exit {done.returncode}):\n{done.stderr[-2000:]}")
    return json.loads(done.stdout.splitlines()[-1])


def main(argv=None) -> None:
    ap = argparse.ArgumentParser(prog="large-program")
    sub = ap.add_subparsers(dest="cmd", required=True)
    measure = sub.add_parser("measure", help="time and peak memory per size step, as JSON")
    measure.add_argument("--steps", default=",".join(map(str, DEFAULT_STEPS)), help="comma list of view counts")
    measure.add_argument("--timeout", type=float, default=3600, help="seconds per step (0 = none)")
    measure.add_argument("--out", type=Path, help="write the JSON here (default: standard output)")
    step = sub.add_parser("step", help="one size step in this process (used by measure)")
    step.add_argument("--views", type=int, required=True)
    dbt = sub.add_parser("dbt", help="write the program as a dbt project")
    dbt.add_argument("--views", type=int, default=1_000)
    dbt.add_argument("out", type=Path)
    for p in (measure, step, dbt):
        p.add_argument("--seed", type=int, default=1)
    a = ap.parse_args(argv)

    if a.cmd == "dbt":
        write_dbt_project(generate(a.views, a.seed), a.out)
    elif a.cmd == "step":
        from krishiv import SparkSession  # ty: ignore[unresolved-import]  # the wheel under test, not a bench dep

        print(json.dumps(measure_step(SparkSession.builder.getOrCreate(), generate(a.views, a.seed))))
    else:
        # One lock for all sizes, so that no other benchmark runs between them. The lock reports on standard output,
        # which is for the JSON here.
        with contextlib.redirect_stdout(sys.stderr), bench_lock():
            steps = [_run_step(int(n), a.seed, a.timeout) for n in a.steps.split(",")]
        text = json.dumps({"seed": a.seed, "steps": steps, "growth": growth(steps)}, indent=2)
        if a.out:
            a.out.write_text(text + "\n")
        else:
            print(text)


if __name__ == "__main__":
    main()
