# SPDX-License-Identifier: Apache-2.0
"""A same-box db-benchmark run as tables: every solution of one launcher checkout, side by side.

``bench/dbbench/samebox.sh`` runs the benchmark's own launcher for several solutions on one machine under one memory
cap and one ``MACHINE_TYPE``. This module reads what that run left in the checkout and prints, per data set:

* per question the first-run and second-run seconds of each solution (the benchmark ranks by the first run), ``*``
  where the solution worked on disk, and a word where it has no time (``timeout``, ``killed``, ``exit N``,
  ``no finish``, ``absent``);
* per solution: questions finished, the sum of its first-run seconds, the highest ``mem_gb`` it logged, the script's
  wall time against the launcher's time limit, and the seconds of the script that are outside the questions
  (wall minus every ``time_sec`` and ``chk_time_sec`` of the run: interpreter and session start, the CSV load and
  any re-save, printing). That last number is the load-only timing: at 1e9 rows the load and the questions share
  the launcher's 60 minutes;
* the ratio of Krishiv's first-run sum to each base solution's, over the questions both finished;
* calibration: each solution's first-run sum here over its published sum for the same ``MACHINE_TYPE`` (the
  checkout's own ``time.csv`` as cloned, which the dry run keeps as ``time.published.csv``). Factors that are about
  equal across solutions mean this box ranks them as the published machine does.

    python -m krishiv_bench.dbbench_samebox --checkout <work>/db-benchmark [--machine-type c6id.4xlarge]

A ``time.csv`` and ``logs.csv`` grow with every launcher run; for each solution, task and data set only the newest
run (the batch with the latest timestamp) is read. Answers are not compared here: ``dbbench_report --check`` does
that, and a question whose answer differs must be struck from these tables by hand.
"""

from __future__ import annotations

import argparse
import csv
from dataclasses import dataclass, field
from pathlib import Path

from .dbbench_report import OURS
from .dbbench_solution import QUESTION_TEXT

# Exit codes the launcher logs for a script: R's ``system(timeout=)`` gives 124, a SIGKILL (the container's memory
# limit) shows as 137 through the shell.
RET_WORDS = {"0": "ok", "124": "timeout", "137": "killed"}
# ``_control/timeout.csv`` of the benchmark at the dry run's pinned commit, minutes by input rows (groupby and join).
DEFAULT_LIMIT_MIN = {"1e7": 10.0, "1e8": 30.0, "1e9": 60.0}

# The columns of the launcher's logs.csv (``_launcher/launcher.R``, ``log_run``).
LOG_COLUMNS = (
    "nodename",
    "batch",
    "solution",
    "version",
    "git",
    "task",
    "data",
    "timestamp",
    "action",
    "stderr",
    "ret",
    "machine_type",
)

Group = tuple[str, str, str]  # (solution, task, data)


@dataclass
class Cell:
    """One solution's rows for one question: seconds of run 1 and run 2, the logged memory, the on-disk flag."""

    run1: float | None = None
    run2: float | None = None
    mem_gb: float | None = None
    on_disk: bool = False


@dataclass
class Timed:
    """What ``time.csv`` holds for one solution, task and data set in its newest batch."""

    batch: str
    seconds: float = 0.0  # every time_sec and chk_time_sec of the batch
    cells: dict[str, Cell] = field(default_factory=dict)  # by question


@dataclass
class Script:
    """One script run in the launcher's ``logs.csv``: wall seconds and exit code, ``None`` without a finish row."""

    batch: str
    start: float
    wall_s: float | None = None
    ret: str | None = None

    def word(self) -> str:
        """``ok``, ``timeout``, ``killed``, ``exit N``, or ``no finish`` when the launcher itself died."""
        if self.ret is None:
            return "no finish"
        return RET_WORDS.get(self.ret, f"exit {self.ret}")


def _float(text: str | None) -> float | None:
    try:
        return float(text) if text not in (None, "", "NA") else None
    except ValueError:
        return None


def read_timed(path: Path, machine_type: str | None = None) -> dict[Group, Timed]:
    """The newest batch of every solution, task and data set in a ``time.csv``.

    ``machine_type`` keeps only rows logged for that machine (older rows of the published file have none and are
    dropped then). The newest batch is the one that holds the row with the latest ``timestamp``.
    """
    stamps: dict[Group, tuple[float, str]] = {}
    rows = []
    with path.open(newline="") as f:
        for row in csv.DictReader(f):
            if machine_type is not None and row.get("machine_type") != machine_type:
                continue
            group = (row["solution"], row["task"], row["data"])
            stamp = _float(row.get("timestamp")) or 0.0
            if group not in stamps or stamp >= stamps[group][0]:
                stamps[group] = (stamp, row.get("batch", ""))
            rows.append((group, row))
    out: dict[Group, Timed] = {}
    for group, row in rows:
        batch = stamps[group][1]
        if row.get("batch", "") != batch:
            continue
        timed = out.setdefault(group, Timed(batch))
        seconds = _float(row.get("time_sec"))
        timed.seconds += (seconds or 0.0) + (_float(row.get("chk_time_sec")) or 0.0)
        cell = timed.cells.setdefault(row["question"], Cell())
        if row.get("run") == "1":
            cell.run1 = seconds
        elif row.get("run") == "2":
            cell.run2 = seconds
        mem = _float(row.get("mem_gb"))
        if mem is not None:
            cell.mem_gb = max(cell.mem_gb or 0.0, mem)
        cell.on_disk = cell.on_disk or row.get("on_disk", "").upper() == "TRUE"
    return out


def read_scripts(path: Path) -> dict[Group, Script]:
    """The newest ``start`` of every solution, task and data set in a ``logs.csv``, with its ``finish`` if any."""
    out: dict[Group, Script] = {}
    with path.open(newline="") as f:
        # A logs.csv the launcher started itself has no header line; the columns are fixed.
        named = f.readline().startswith(LOG_COLUMNS[0] + ",")
        f.seek(0)
        for row in csv.DictReader(f, fieldnames=None if named else LOG_COLUMNS):
            group = (row["solution"], row["task"], row["data"])
            stamp = _float(row.get("timestamp")) or 0.0
            if row.get("action") == "start":
                if group not in out or stamp >= out[group].start:
                    out[group] = Script(row.get("batch", ""), stamp)
            elif row.get("action") == "finish":
                script = out.get(group)
                if script is not None and script.batch == row.get("batch", "") and stamp >= script.start:
                    script.wall_s = stamp - script.start
                    script.ret = (row.get("ret") or "").strip() or None
    return out


def read_limits(path: Path) -> dict[tuple[str, str], float]:
    """``_control/timeout.csv``: ``(task, in_rows) -> minutes``."""
    with path.open(newline="") as f:
        return {(r["task"], r["in_rows"]): float(r["minutes"]) for r in csv.DictReader(f)}


def in_rows(data: str) -> str:
    """The row count in a data set's name: ``G1_1e8_1e2_0_0`` -> ``1e8``."""
    parts = data.split("_")
    return parts[1] if len(parts) > 1 else ""


def first_run_sum(a: Timed | None, b: Timed | None = None) -> tuple[float, int] | None:
    """Sum of ``a``'s first-run seconds and the number of questions, over the questions ``b`` also finished.

    ``None`` when there is no such question. A question counts as finished when both of its runs have a time.
    """
    if a is None:
        return None
    done = [q for q, c in a.cells.items() if c.run1 is not None and c.run2 is not None]
    if b is not None:
        done = [q for q in done if q in b.cells and b.cells[q].run1 is not None and b.cells[q].run2 is not None]
    if not done:
        return None
    return sum(a.cells[q].run1 or 0.0 for q in done), len(done)


def _cell(cell: Cell | None, script: Script | None) -> str:
    if cell is None or cell.run1 is None:
        if script is None:
            return "absent"
        return "absent" if script.word() == "ok" else script.word()
    second = "-" if cell.run2 is None else f"{cell.run2:.2f}"
    return f"{cell.run1:.2f} / {second}" + ("*" if cell.on_disk else "")


def _num(x: float | None, digits: int = 1) -> str:
    return "" if x is None else f"{x:.{digits}f}"


def _table(head: list[str], rows: list[list[str]]) -> list[str]:
    lines = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    return lines + ["| " + " | ".join(r) + " |" for r in rows]


def render(
    ours: dict[Group, Timed],
    scripts: dict[Group, Script],
    published: dict[Group, Timed],
    limits: dict[tuple[str, str], float] | None = None,
    bases: tuple[str, ...] = ("duckdb", "polars"),
    data: str | None = None,
) -> str:
    """The Markdown report: one section per task and data set (see the module doc)."""
    sets = sorted({g[1:] for g in (*ours, *scripts) if data is None or g[2] == data})
    if not sets:
        return "No rows.\n"
    out: list[str] = []
    for task, d in sets:
        solutions = sorted({g[0] for g in (*ours, *scripts) if g[1:] == (task, d)})
        questions = list(QUESTION_TEXT.get(task, []))
        for s in solutions:
            questions += [q for q in ours.get((s, task, d), Timed("")).cells if q not in questions]
        limit = (limits or {}).get((task, in_rows(d)), DEFAULT_LIMIT_MIN.get(in_rows(d)))
        out += [f"## {task} {d}", "", "First run / second run, seconds. `*` = on disk.", ""]
        rows = []
        for q in questions:
            row = [q]
            for s in solutions:
                timed = ours.get((s, task, d))
                row.append(_cell(timed.cells.get(q) if timed else None, scripts.get((s, task, d))))
            rows.append(row)
        out += _table(["question", *solutions], rows)

        mine = ours.get((OURS, task, d))
        head = ["solution", "finished", "first-run sum s", "max mem_gb", "script s", "limit s", "outside questions s"]
        head += ["exit", *[f"{OURS} / {b}" for b in bases], "published sum s", "here / published"]
        rows = []
        for s in solutions:
            timed, script = ours.get((s, task, d)), scripts.get((s, task, d))
            total = first_run_sum(timed)
            mems = [c.mem_gb for c in timed.cells.values() if c.mem_gb is not None] if timed else []
            same_run = timed is not None and script is not None and script.batch == timed.batch
            outside = script.wall_s - timed.seconds if same_run and script and timed and script.wall_s else None
            row = [
                s,
                f"{total[1] if total else 0} of {len(questions)}",
                _num(total[0] if total else None, 2),
                _num(max(mems) if mems else None, 2),
                _num(script.wall_s if script else None),
                _num(limit * 60 if limit else None, 0),
                _num(outside),
                script.word() if script else "",
            ]
            for b in bases:
                a, c = first_run_sum(mine, ours.get((b, task, d))), first_run_sum(ours.get((b, task, d)), mine)
                row.append(f"{a[0] / c[0]:.2f} ({a[1]})" if s == OURS and a and c and c[0] > 0 else "")
            theirs = published.get((s, task, d))
            here = first_run_sum(timed, theirs) if theirs else None
            there = first_run_sum(theirs, timed) if timed else None
            row.append(_num(there[0] if there else None, 2))
            row.append(f"{here[0] / there[0]:.2f} ({here[1]})" if here and there and there[0] > 0 else "")
            rows.append(row)
        out += ["", *_table(head, rows), ""]
    out.append(
        "Sums are over the questions with both runs timed; a ratio or factor is over the questions both sides "
        "finished, their count in brackets. `outside questions` = script wall time minus every question and check "
        "time (start, CSV load, re-save, printing). Answers are not checked here (`dbbench_report --check`).\n"
    )
    return "\n".join(out)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="a same-box db-benchmark run as tables")
    ap.add_argument("--checkout", type=Path, required=True, help="the db-benchmark checkout the launcher ran in")
    ap.add_argument("--machine-type", default="c6id.4xlarge", help="the MACHINE_TYPE of the run and of the baseline")
    ap.add_argument("--published", type=Path, help="published time.csv (default: <checkout>/time.published.csv)")
    ap.add_argument("--base", action="append", help="a solution to give Krishiv's ratio to (default duckdb, polars)")
    ap.add_argument("--data", help="one data set, e.g. G1_1e8_1e2_0_0")
    args = ap.parse_args(argv)
    published_csv = args.published or args.checkout / "time.published.csv"
    limits_csv = args.checkout / "_control" / "timeout.csv"
    print(
        render(
            read_timed(args.checkout / "time.csv", args.machine_type),
            read_scripts(args.checkout / "logs.csv"),
            read_timed(published_csv, args.machine_type) if published_csv.exists() else {},
            read_limits(limits_csv) if limits_csv.exists() else None,
            tuple(args.base or ("duckdb", "polars")),
            args.data,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
