# SPDX-License-Identifier: Apache-2.0
"""A same-box ClickBench run as tables: several entry directories of one checkout, side by side.

``bench/scripts/clickbench_samebox.sh`` runs the board's own ``benchmark.sh`` of each entry directory, one after the
other on one machine, and keeps what each printed in ``<out>/<entry>.log``. The board's driver
(``lib/benchmark-common.sh``) prints one ``[t1,t2,t3],`` line per query (``null`` for a try without a time) and the
lines ``Load time:``, ``Data size:``, ``Startup time:``, ``Concurrent QPS:`` and ``Concurrent error ratio:``; it
writes no JSON. This module reads those logs and prints:

* per query the cold seconds (try 1, which follows the driver's cache drop) and the hot seconds (the smaller of
  tries 2 and 3, and none unless both finished: the board's rule) of each entry;
* per entry: queries with a cold and with a hot time, the two sums over the queries every entry finished, load
  time, data size and startup time;
* the ratio of each entry to the base entry, cold and hot: the geometric mean over the queries both finished of
  ``(0.01 + t) / (0.01 + t_base)``;
* the board's summary number among the entries of this run, cold and hot, computed as its page does: the baseline
  of a query is the best time of any entry, a query without a time counts as twice the larger of 300 s and the
  entry's slowest query, and the number is the geometric mean of ``(0.01 + t) / (0.01 + baseline)``. With five
  entries the baseline is not the page's (which takes the best of every listed system), so the number ranks the
  entries of this run and is not the number the page would show;
* calibration: each entry's times here against its newest published file for one machine
  (``<entry>/results/<date>/<machine>.json``), as the same shifted geometric mean. Factors that are about equal
  across entries mean this box ranks them as the published machine does;
* with ``--answers``, CPU seconds per query, cold and hot, and their ratio to the base entry, when the script left
  ``<out>/answers/<entry>/cpu.tsv``: the busy time of the whole machine around one ``./query``, so client and
  server both count. They come from that pass, not from the driver's runs the wall times come from;
* with ``--answers``, each entry's kept answers against the base entry's, query by query: values where both
  entries print every row, row counts otherwise (``krishiv_bench.clickbench_answers`` has the readers, the
  verdict words and what a comparison cannot see).

It also writes ``<out>/<entry>.json`` in the board's result form (the entry's ``template.json`` plus ``date``,
``machine``, ``load_time``, ``data_size``, ``result`` and the two concurrency fields).

    python -m krishiv_bench.clickbench_samebox --checkout <ClickBench> --out <dir> --machine <label> \
        [--entries duckdb-parquet,polars,datafusion,spark,krishiv] [--base duckdb-parquet] \
        [--published-machine c6a.4xlarge] [--answers]
"""

from __future__ import annotations

import argparse
import datetime
import json
import math
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path

from krishiv_bench import clickbench_answers

# The constants of the board's page (``index.html``: ``constant_time_add``, ``missing_result_penalty``,
# ``missing_result_time``).
SHIFT = 0.01
MISSING_PENALTY = 2.0
MISSING_SECONDS = 300.0

# The kernel counts CPU in ticks of 10 ms and the rest of the machine adds a little: a ratio needs this much on both
# sides (``resources.MIN_CPU_RATIO_S``; this module imports only the standard library, so it is repeated here).
MIN_CPU_S = 0.2
# The most of a reading that may be the machine's own background (busy cores at idle x elapsed seconds) for a ratio.
MAX_BACKGROUND = 0.1

DEFAULT_ENTRIES = "duckdb-parquet,polars,datafusion,spark,krishiv"
METRICS = ("cold", "hot")

_RESULT = re.compile(r"^\[(.*)\],?$")
_FIELDS = {
    "Load time": "load_time",
    "Data size": "data_size",
    "Startup time": "startup_time",
    "Concurrent QPS": "concurrent_qps",
    "Concurrent error ratio": "concurrent_error_ratio",
}

Tries = list[float | None]


@dataclass
class Run:
    """What one entry's ``benchmark.sh`` printed."""

    result: list[Tries] = field(default_factory=list)
    values: dict[str, float | None] = field(default_factory=dict)


@dataclass
class Cpu:
    """One entry's answers pass: CPU and elapsed seconds ``[cold, hot]`` by query, and the machine's busy cores at
    idle."""

    queries: dict[int, Tries] = field(default_factory=dict)
    elapsed: dict[int, Tries] = field(default_factory=dict)
    idle_cores: float | None = None

    def seconds(self, metric: str, q: int) -> float | None:
        """The CPU seconds of query ``q`` for ``cold`` or ``hot``."""
        tries = self.queries.get(q)
        return None if tries is None else tries[METRICS.index(metric)]

    def background(self, metric: str, q: int) -> float | None:
        """The part of the reading that is the machine's background; ``None`` when it cannot be told."""
        cpu, elapsed = self.seconds(metric, q), self.elapsed.get(q, [None, None])[METRICS.index(metric)]
        if cpu is None or elapsed is None or self.idle_cores is None:
            return None
        idle = self.idle_cores * elapsed
        return idle / cpu if cpu > 0 else math.inf if idle > 0 else 0.0

    def clean(self, metric: str, q: int) -> bool:
        """Whether the background is known and at most ``MAX_BACKGROUND`` of the reading."""
        share = self.background(metric, q)
        return share is not None and share <= MAX_BACKGROUND


def parse_cpu(text: str) -> Cpu:
    """``cpu.tsv``: ``qNN <cold CPU> <hot CPU> <cold elapsed> <hot elapsed>`` lines (``-`` for a failed run), and
    ``idle <busy seconds> <seconds>``."""
    cpu = Cpu()
    for line in text.splitlines():
        parts = line.split("\t")
        values = [_value(part) for part in parts[1:]]
        if parts[0] == "idle" and len(values) == 2:
            busy, seconds = values
            cpu.idle_cores = busy / seconds if busy is not None and seconds else None
        elif parts[0][:1] == "q" and parts[0][1:].isdigit() and len(values) == 4:
            q = int(parts[0][1:])
            cpu.queries[q], cpu.elapsed[q] = values[:2], values[2:]
        elif parts[0][:1] == "q" and parts[0][1:].isdigit() and len(values) == 2:
            # Before the elapsed columns a line was ``qNN <cold> <hot>``: without them no reading can be told clean,
            # so every ratio would be missing with no word why.
            msg = f"{parts[0]}: cpu.tsv has the old three-column form (no elapsed seconds); run the answers pass again"
            raise ValueError(msg)
    return cpu


def cpu_ratio(ours: Cpu, base: Cpu | None, metric: str, n: int) -> tuple[float | None, int]:
    """Geometric mean of ``ours / base`` over the queries with ``MIN_CPU_S`` and a ``clean`` reading on both sides, and
    how many those are. The counters are the whole machine's: on a box with background work the entry that takes longer
    would otherwise look worse in CPU than it is."""
    logs = []
    if base is None:
        return None, 0
    for q in range(n):
        a, b = ours.seconds(metric, q), base.seconds(metric, q)
        enough = a is not None and b is not None and min(a, b) >= MIN_CPU_S
        if enough and ours.clean(metric, q) and base.clean(metric, q):
            logs.append(math.log(a / b))
    return (math.exp(sum(logs) / len(logs)) if logs else None), len(logs)


def cpu_lines(cpus: dict[str, Cpu], base: str, n: int) -> list[str]:
    """The CPU section: per entry the sums and the ratio to ``base``, then every query."""
    names = list(cpus)
    common = {m: [q for q in range(n) if all(cpus[x].seconds(m, q) is not None for x in names)] for m in METRICS}
    rows = []
    for name in names:
        cells = [name]
        for m in METRICS:
            cells.append(_s(sum(cpus[name].seconds(m, q) or 0.0 for q in common[m]) if common[m] else None, 2))
        for m in METRICS:
            value, used = cpu_ratio(cpus[name], cpus.get(base), m, n)
            cells += [_s(value), str(used)]
        rows.append([*cells, _s(cpus[name].idle_cores, 2)])
    head = ["entry", "cold CPU sum (s)", "hot CPU sum (s)", f"cold / {base}", "queries", f"hot / {base}", "queries"]
    lines = ["## CPU time", "", *_table([*head, "busy cores at idle"], rows), ""]
    lines.append(
        "Busy time of the whole machine (user + system) around one `./query`, client start included. Not the driver's "
        "runs: a separate pass, cold = after a page-cache drop with the server left running, hot = the run right "
        f"after it. Sums are over the queries every entry here finished (cold {len(common['cold'])}, hot "
        f"{len(common['hot'])}); a ratio is the geometric mean over the queries with {MIN_CPU_S:g} s or more on both "
        "sides. `busy cores at idle` was measured with the entry started and no query running; it is in the numbers. "
        f"A reading marked `*` is more than {MAX_BACKGROUND:.0%} background (busy cores at idle x its elapsed "
        "seconds), or its background is unknown: that query has no ratio."
    )

    def cell(name: str, m: str, q: int) -> str:
        seconds = cpus[name].seconds(m, q)
        return _s(seconds, 2) + ("" if seconds is None or cpus[name].clean(m, q) else "*")

    lines += ["", "### CPU per query (cold / hot seconds)", ""]
    rows = [
        [clickbench_answers.query_label(q)] + [f"{cell(x, 'cold', q)} / {cell(x, 'hot', q)}" for x in names]
        for q in range(n)
    ]
    return [*lines, *_table(["query", *names], rows), ""]


def _value(text: str) -> float | None:
    try:
        x = float(text)
    except ValueError:
        return None
    return x if math.isfinite(x) else None


def parse_log(text: str) -> Run:
    """The query lines and the named lines of a driver log; any other line is skipped."""
    run = Run()
    for raw in text.splitlines():
        line = raw.strip()
        m = _RESULT.match(line)
        if m:
            run.result.append([_value(part.strip()) for part in m.group(1).split(",")])
            continue
        name, sep, rest = line.partition(":")
        if sep and name in _FIELDS:
            run.values[_FIELDS[name]] = _value(rest.strip())
    return run


def select(tries: Tries | None, metric: str) -> float | None:
    """The board's ``selectRun``: cold is try 1; hot is the smaller of tries 2 and 3 when both have a time."""
    if not tries:
        return None
    if metric == "cold":
        return tries[0]
    if len(tries) < 3:
        return None
    second, third = tries[1], tries[2]
    return None if second is None or third is None else min(second, third)


def column(result: list[Tries], metric: str, n: int) -> list[float | None]:
    """One metric for queries ``0..n``; a query the log does not have is ``None``."""
    return [select(result[q], metric) if q < len(result) else None for q in range(n)]


def shifted_geomean(pairs: list[tuple[float, float]]) -> float | None:
    """Geometric mean of ``(0.01 + a) / (0.01 + b)`` over the pairs; ``None`` without a pair."""
    if not pairs:
        return None
    return math.exp(sum(math.log((SHIFT + a) / (SHIFT + b)) for a, b in pairs) / len(pairs))


def ratio(ours: list[float | None], base: list[float | None]) -> tuple[float | None, int]:
    """Shifted geometric mean of ``ours / base`` over the queries both finished, and how many those are."""
    pairs = [(a, b) for a, b in zip(ours, base, strict=True) if a is not None and b is not None]
    return shifted_geomean(pairs), len(pairs)


def board_summary(columns: dict[str, list[float | None]]) -> dict[str, float | None]:
    """The page's relative time of each entry among ``columns`` (one metric).

    A query no entry finished is left out, as on the page. An entry's missing query counts as
    ``2 * max(300, its slowest query)``.
    """
    names = list(columns)
    n = max((len(c) for c in columns.values()), default=0)
    best: list[float | None] = []
    for q in range(n):
        times = [t for name in names if (t := columns[name][q]) is not None]
        best.append(min(times) if times else None)
    out: dict[str, float | None] = {}
    for name in names:
        col = columns[name]
        fallback = MISSING_PENALTY * max([MISSING_SECONDS, *[t for t in col if t is not None]])
        pairs = []
        for q in range(n):
            b, t = best[q], col[q]
            if b is not None:
                pairs.append((fallback if t is None else t, b))
        out[name] = shifted_geomean(pairs)
    return out


def published_file(entry: Path, machine: str) -> Path | None:
    """The newest ``results/<date>/<machine>.json`` of an entry directory (``results/<machine>.json`` as a fallback)."""
    dated = sorted(p for p in (entry / "results").glob(f"*/{machine}.json") if p.parent.name.isdigit())
    if dated:
        return dated[-1]
    flat = entry / "results" / f"{machine}.json"
    return flat if flat.is_file() else None


def board_json(template: dict, run: Run, machine: str, date: str) -> dict:
    """The entry's result file in the board's form."""
    rec = dict(template)
    size = run.values.get("data_size")
    rec.update(
        {
            "date": date,
            "machine": machine,
            "cluster_size": 1,
            "load_time": run.values.get("load_time"),
            "data_size": None if size is None else int(size),  # bytes: the published files have an integer
            "result": run.result,
            "concurrent_qps": run.values.get("concurrent_qps"),
            "concurrent_error_ratio": run.values.get("concurrent_error_ratio"),
        }
    )
    return rec


def _s(x: float | None, digits: int = 3) -> str:
    return "-" if x is None else f"{x:.{digits}f}"


def _table(head: list[str], rows: list[list[str]]) -> list[str]:
    lines = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    return lines + ["| " + " | ".join(r) + " |" for r in rows]


def render(
    runs: dict[str, Run],
    base: str,
    machine: str,
    published: dict[str, tuple[str, list[Tries]]] | None = None,
    answers: dict[str, list[str]] | None = None,
    cpus: dict[str, Cpu] | None = None,
) -> str:
    """The Markdown report of one same-box run."""
    names = list(runs)
    n = max((len(r.result) for r in runs.values()), default=0)
    cols = {m: {name: column(runs[name].result, m, n) for name in names} for m in METRICS}
    lines = [f"# ClickBench on one box: {machine}", ""]
    lines.append(f"Entries in run order: {', '.join(names)}. Base: {base}. Queries: {n}.")
    short = [name for name in names if len(runs[name].result) != n]
    if short:
        lines.append("Fewer query lines than the longest log: " + ", ".join(short) + ".")
    lines.append("")

    common = {m: [q for q in range(n) if all(cols[m][name][q] is not None for name in names)] for m in METRICS}
    summary = {m: board_summary(cols[m]) for m in METRICS}
    lines.append("## Per entry")
    lines.append("")
    head = ["entry", "cold done", "hot done", "cold sum (s)", "hot sum (s)", "load (s)", "data (GB)", "startup (s)"]
    rows = []
    for name in names:
        size = runs[name].values.get("data_size")
        rows.append(
            [
                name,
                f"{sum(t is not None for t in cols['cold'][name])}/{n}",
                f"{sum(t is not None for t in cols['hot'][name])}/{n}",
                _s(sum(cols["cold"][name][q] or 0.0 for q in common["cold"]), 2),
                _s(sum(cols["hot"][name][q] or 0.0 for q in common["hot"]), 2),
                _s(runs[name].values.get("load_time"), 1),
                _s(None if size is None else size / 1e9, 2),
                _s(runs[name].values.get("startup_time")),
            ]
        )
    lines += _table(head, rows)
    lines.append("")
    lines.append(
        f"Sums are over the queries every entry finished (cold {len(common['cold'])}, hot {len(common['hot'])})."
    )
    lines.append("")

    lines.append("## Ratios")
    lines.append("")
    head = ["entry", f"cold / {base}", "queries", f"hot / {base}", "queries", "summary cold", "summary hot"]
    rows = []
    for name in names:
        cells = [name]
        for m in METRICS:
            value, used = ratio(cols[m][name], cols[m][base]) if base in runs else (None, 0)
            cells += [_s(value), str(used)]
        rows.append([*cells, _s(summary["cold"][name], 2), _s(summary["hot"][name], 2)])
    lines += _table(head, rows)
    lines.append("")
    lines.append(
        "A ratio is the geometric mean of (0.01 + t) / (0.01 + t of the base) over the queries both finished. "
        "The summary is the page's formula among these entries only (best entry per query = 1; a query without a "
        "time counts as twice the larger of 300 s and the entry's slowest query)."
    )
    lines.append("")

    if published:
        lines.append("## Calibration against the published files")
        lines.append("")
        head = ["entry", "published file", "cold here / published", "queries", "hot here / published", "queries"]
        rows = []
        for name in names:
            if name not in published:
                rows.append([name, "none", "-", "0", "-", "0"])
                continue
            label, result = published[name]
            cells = [name, label]
            for m in METRICS:
                value, used = ratio(cols[m][name], column(result, m, n))
                cells += [_s(value), str(used)]
            rows.append(cells)
        lines += _table(head, rows)
        lines.append("")

    lines.append("## Per query (cold / hot seconds)")
    lines.append("")
    rows = []
    for q in range(n):
        times = [f"{_s(cols['cold'][name][q])} / {_s(cols['hot'][name][q])}" for name in names]
        rows.append([clickbench_answers.query_label(q), *times])
    lines += _table(["query", *names], rows)
    lines.append("")

    if cpus:
        lines += cpu_lines(cpus, base, n)

    if answers is not None:
        lines.append(f"## Answers (each entry against {base})")
        lines.append("")
        if not answers:
            lines.append("No other entry to compare.")
        else:
            others = list(answers)
            words = ["same", "rows", "differs", "row counts differ", "partial", "unread", "no file"]
            tally = []
            for name in others:
                kinds = ["row counts differ" if v.startswith("rows ") else "no file" if v == "-" else v
                         for v in answers[name]]  # fmt: skip
                tally.append([name] + [str(kinds.count(w)) for w in words])
            lines += _table(["entry", *words], tally)
            lines.append("")
            odd = [
                [clickbench_answers.query_label(q)] + [answers[name][q] for name in others]
                for q in range(n)
                if any(answers[name][q] not in ("same", "rows") for name in others)
            ]
            if odd:
                lines += _table(["query", *others], odd)
            else:
                lines.append(f"No query of the {n} differs from {base} in what could be compared.")
        lines.append("")
        lines.append(
            "`same`: every row printed by both, equal values. `rows`: equal row counts, values not printed in full "
            "by one of the two. `differs`: read the two files (ties under `LIMIT` differ rightly). `rows N/M`: "
            "row counts differ. `partial`: a count is not printed. `unread`: not in a known form."
        )
        lines.append("")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="a same-box ClickBench run as tables")
    ap.add_argument("--checkout", type=Path, required=True, help="the ClickBench checkout the entries ran in")
    ap.add_argument("--out", type=Path, required=True, help="directory with <entry>.log; the JSONs are written here")
    ap.add_argument("--machine", required=True, help="label of this box for the JSONs and the title")
    ap.add_argument("--entries", default=DEFAULT_ENTRIES, help="entry directories in run order, comma separated")
    ap.add_argument("--base", default="duckdb-parquet", help="entry the ratios are taken against")
    ap.add_argument("--published-machine", help="machine label of the published files to calibrate against")
    ap.add_argument(
        "--answers", action="store_true", help="compare <out>/answers/<entry>/qNN.txt with the base entry's values"
    )
    ap.add_argument("--date", default=datetime.date.today().isoformat(), help="date for the JSONs")
    a = ap.parse_args(argv)

    runs: dict[str, Run] = {}
    published: dict[str, tuple[str, list[Tries]]] = {}
    cpus: dict[str, Cpu] = {}
    missing = []
    for name in [e for e in a.entries.split(",") if e]:
        log = a.out / f"{name}.log"
        if not log.is_file():
            missing.append(name)
            continue
        runs[name] = parse_log(log.read_text(errors="replace"))
        cpu_file = a.out / "answers" / name / "cpu.tsv"
        if a.answers and cpu_file.is_file():
            try:
                cpus[name] = parse_cpu(cpu_file.read_text())
            except ValueError as e:
                print(f"{cpu_file}: {e}", file=sys.stderr)
                return 2
        template = a.checkout / name / "template.json"
        base_fields = json.loads(template.read_text()) if template.is_file() else {"system": name}
        record = board_json(base_fields, runs[name], a.machine, a.date)
        (a.out / f"{name}.json").write_text(json.dumps(record, indent=2) + "\n")
        if a.published_machine:
            path = published_file(a.checkout / name, a.published_machine)
            if path is not None:
                published[name] = (str(path.relative_to(a.checkout / name)), json.loads(path.read_text())["result"])
    if not runs:
        print(f"no <entry>.log in {a.out}")
        return 2
    n = max(len(r.result) for r in runs.values())
    answers = clickbench_answers.compare(a.out, list(runs), a.base, n) if a.answers and a.base in runs else None
    print(render(runs, a.base, a.machine, published if a.published_machine else None, answers, cpus))
    if missing:
        print("No log (not run): " + ", ".join(missing) + ".")
    failed = bool(missing) or any(t is None for r in runs.values() for tries in r.result for t in tries)
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
