"""Markdown comparison report from result JSONs."""

from __future__ import annotations

import json
import math
import statistics
from pathlib import Path

from . import compare
from .paths import fmt_sf, results_dir
from .resources import MIN_CPU_RATIO_S, cpu_cell


def latest_results(suite: str, sf: float, dataset: str | None = None, directory: Path | None = None) -> dict[str, dict]:
    """Newest result JSON per engine for (suite, sf)."""
    best: dict[str, tuple[str, dict]] = {}
    for f in sorted((directory or results_dir()).glob("*.json")):
        r = json.loads(f.read_text())
        if r.get("suite") != suite or float(r["dataset"]["scale_factor"]) != float(sf):
            continue
        if dataset and r["dataset"]["name"] != dataset:
            continue
        if "engine" not in r:
            # An `abba` or `reproduce` result (several engines), not a run.
            continue
        best[r["engine"]["name"]] = (f.name, r)
    return {k: v[1] | {"_file": v[0]} for k, v in best.items()}


def _ms(x):
    return "-" if x is None else f"{x * 1000:,.1f}"


def _gb(x):
    return "n/a" if x is None else f"{x / 2**30:.2f}"


def cache_mode_lines(results: dict[str, dict]) -> list[str]:
    """The cache mode of each result, with a warning when cold (``--cold``) and warm results are mixed."""
    modes = {e: ("cold" if r.get("cold", {}).get("enabled") else "warm") for e, r in results.items()}
    lines = ["- Page cache: " + ", ".join(f"{e} {m}" for e, m in modes.items())]
    if len(set(modes.values())) > 1:
        lines += ["", "**Warning: cold and warm results are mixed; their ratios are not comparable.**", ""]
    return lines


def clock_lines(results: dict[str, dict]) -> list[str]:
    """The clock of each result: the engine's own timed call (``run``'s default) or the harness's clock around the
    row fetch (``--no-timed-run``, and every result from before the record had the key). An h2o result is
    engine-timed with or without the key: that suite has only ever timed ``timed_run``. Warns on a mix."""
    from . import h2o

    def engine_timed(r: dict) -> bool:
        return bool(r.get("timed_run", h2o.is_h2o(r.get("suite", ""))))

    clocks = {e: ("engine" if engine_timed(r) else "harness") for e, r in results.items()}
    lines = ["- Clock: " + ", ".join(f"{e} {c}" for e, c in clocks.items())]
    if len(set(clocks.values())) > 1:
        lines += [
            "",
            "**Warning: engine-timed and harness-timed results are mixed; a harness-timed result includes the row "
            "fetch, so their ratios are not comparable on short queries.**",
            "",
        ]
    return lines


def invalid_sample_lines(results: dict[str, dict], qids) -> list[str]:
    """A section listing timed runs discarded because the host reclaimed memory (``--min-mem-avail``); empty if none."""
    rows = []
    for e, r in results.items():
        for q in qids:
            inv = r["queries"].get(q, {}).get("invalid_samples") or []
            if inv:
                low = min(i["min_mem_avail_bytes"] for i in inv)
                grown = max(i.get("engine_growth_bytes", 0) for i in inv)  # older results have no such field
                rows.append(
                    f"| {q} | {e} | {len(inv)} | {_gb(low)} | {_gb(grown)} | {_gb(inv[0]['threshold_bytes'])} |"
                )
    if not rows:
        return []
    return [
        "## Invalid samples",
        "",
        "Runs discarded and retried because host MemAvailable, with the engine's own RSS growth added back, fell "
        "below the threshold during the run (`invalid: memory reclaimed`).",
        "",
        "| query | engine | invalid runs | lowest MemAvailable GB | engine growth GB | threshold GB |",
        "|---|---|---|---|---|---|",
        *rows,
        "",
    ]


def cpu_table(results: dict[str, dict], engines: list[str], baseline: str, qids: list[str]) -> list[str]:
    """CPU seconds of every query next to the latency table: median per engine, and the ratio to ``baseline``.

    A query has a ratio when both engines measured at least ``MIN_CPU_RATIO_S``; nothing at all was measured: no table.
    """

    def cpu(engine: str, q: str) -> float | None:
        return results[engine]["queries"].get(q, {}).get("cpu_seconds_median")

    if all(cpu(e, q) is None for e in engines for q in qids):
        return []
    others = [e for e in engines if e != baseline]
    ratios: dict[str, list[float]] = {e: [] for e in others}
    rows = []
    for q in qids:
        base = cpu(baseline, q)
        cells = []
        for e in others:
            x = cpu(e, q)
            r = x / base if x is not None and base is not None and min(x, base) >= MIN_CPU_RATIO_S else None
            if r is not None:
                ratios[e].append(r)
            cells.append("-" if r is None else f"{r:.2f}x")
        rows.append(f"| {q} | " + " | ".join([*(cpu_cell(cpu(e, q)) for e in engines), *cells]) + " |")
    foot = [f"**{statistics.geometric_mean(ratios[e]):.2f}x** ({len(ratios[e])})" if ratios[e] else "-" for e in others]
    return [
        "## Per-query CPU time (ms)",
        "",
        "User + system CPU milliseconds of the engine's process, median over the timed runs. Counted in ticks of 10 ms: a "
        f"ratio needs {MIN_CPU_RATIO_S * 1000:.0f} ms on both sides.",
        "",
        "| Query | " + " | ".join([*engines, *(f"{e} / {baseline}" for e in others)]) + " |",
        "|---" + "|---:" * (len(engines) + len(others)) + "|",
        *rows,
        "| **geomean (queries)** | " + " | ".join(["" for _ in engines] + foot) + " |",
        "",
    ]


def render(results: dict[str, dict], baseline: str | None = None) -> str:
    engines = list(results)
    if not engines:
        raise SystemExit("no results to report")
    baseline = baseline if baseline in results else engines[0]
    first = results[baseline]
    qids = sorted({q for r in results.values() for q in r["queries"]})
    L = [f"# Krishiv benchmark report: {first['dataset']['name']} SF{fmt_sf(first['dataset']['scale_factor'])}", ""]
    L += ["## Environment", ""]
    m = first["machine"]
    L += [
        f"- Machine: {m['cpu_model']}, {m['cores_logical']} logical cores, {m['ram_bytes'] / 2**30:.0f} GiB RAM, {m['os']}",
        f"- Git: krishiv-engine `{(first['git']['commit'] or '?')[:12]}` ({first['git']['branch']}, dirty={first['git']['dirty']})",
        f"- Dataset: {first['dataset']['name']} SF{fmt_sf(first['dataset']['scale_factor'])}, generator `{first['dataset'].get('generator')}`, manifest sha256 `{(first['dataset'].get('manifest_sha256') or 'n/a')[:16]}`",
        f"- Iterations: {first['iterations']} timed + {first['warmup']} discarded warm-up runs per query; p99 is nearest-rank (== max for < 100 samples)",
        "- Absolute numbers from a shared laptop are for relative A/B only (see krishiv-benchmark skill).",
        *cache_mode_lines(results),
        *clock_lines(results),
        "",
    ]
    L += ["| Engine | Version | Commit (dirty) | Result file | Config |", "|---|---|---|---|---|"]
    for e in engines:
        r = results[e]
        L.append(
            f"| {e} | {r['engine']['version']} | `{(r['git']['commit'] or '?')[:10]}` ({r['git']['dirty']}) | `{r['_file']}` | `{json.dumps(r['engine']['config'])}` |"
        )
    L += ["", "## Per-query p50 latency (ms)", ""]
    hdr = (
        "| Query | "
        + " | ".join(f"{e} p50 | {e} p99" for e in engines)
        + " | "
        + " | ".join(f"{e} / {baseline}" for e in engines if e != baseline)
        + " |"
    )
    L += [hdr, "|" + "---|" * (1 + 2 * len(engines) + len(engines) - 1)]
    totals = {e: 0.0 for e in engines}
    ratios = {e: [] for e in engines if e != baseline}
    all_ok = {e: True for e in engines}
    for q in qids:
        cells, rat = [], []
        for e in engines:
            d = results[e]["queries"].get(q, {})
            if "p50_s" in d:
                totals[e] += d["p50_s"]
                cells += [_ms(d["p50_s"]), _ms(d["p99_s"])]
            else:
                all_ok[e] = False
                cells += ["ERR" if "error" in d else "-", "-"]
        b = results[baseline]["queries"].get(q, {}).get("p50_s")
        for e in engines:
            if e == baseline:
                continue
            x = results[e]["queries"].get(q, {}).get("p50_s")
            if b and x:
                ratios[e].append(x / b)
                rat.append(f"{x / b:.2f}x")
            else:
                rat.append("-")
        L.append(f"| {q} | " + " | ".join(cells) + " | " + " | ".join(rat) + " |")
    L.append(
        "| **sum p50** | "
        + " | ".join(f"**{_ms(totals[e])}** | " for e in engines)
        + " | ".join(
            [""]
            + [
                f"**geomean {math.exp(sum(map(math.log, ratios[e])) / len(ratios[e])):.2f}x**" if ratios[e] else "-"
                for e in engines
                if e != baseline
            ]
        )
        + " |"
    )
    L += [
        "",
        f"Ratios are engine / `{baseline}` (>1 = slower than `{baseline}`). Sum covers queries that succeeded for that engine"
        + (
            "; **some engines have failed/missing queries, sums are not comparable**."
            if not all(all_ok.values())
            else "."
        ),
        "",
    ]

    L += cpu_table(results, engines, baseline, qids)
    L += [
        "## Resource use",
        "",
        "Peak RSS = process RSS high-water during the query (VmHWM, reset via `clear_refs` before each run; same method for both "
        "engines, probes outside the timed region). DuckDB's value is the whole harness process (Python + pyarrow baseline in "
        "the baseline column). Spark's is the JVM: it keeps its committed heap between queries, so the value is cumulative and "
        "order-dependent, not an isolated per-query footprint. CPU-s is not strictly comparable (DuckDB includes Python row conversion).",
        "",
        "Storage read = bytes fetched from the storage layer (`/proc/<pid>/io` read_bytes; 0 when the run came from the "
        "page cache); rchar = bytes asked of read syscalls, cache hits included. Avg cores = CPU seconds / wall seconds. "
        "n/a = the engine's process could not be measured.",
        "",
        "| Engine | max peak RSS GiB | max baseline RSS GiB | mean of per-query median CPU-s | mean avg cores "
        "| max storage read GiB | max rchar GiB | mean read size KiB | spill |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for e in engines:
        qs = [d for d in results[e]["queries"].values() if "p50_s" in d]
        rss = [d["peak_rss_bytes"] for d in qs if d.get("peak_rss_bytes")]
        base = [d["baseline_rss_bytes"] for d in qs if d.get("baseline_rss_bytes")]
        cpu = [d["cpu_seconds_median"] for d in qs if d.get("cpu_seconds_median") is not None]
        sp = [d["spill_bytes"] for d in qs if d.get("spill_bytes") is not None]
        cores = [d["avg_cores"] for d in qs if d.get("avg_cores") is not None]
        rb = [d["read_bytes_median"] for d in qs if d.get("read_bytes_median") is not None]
        rc = [d["rchar_median"] for d in qs if d.get("rchar_median") is not None]
        rs = [d["read_size_mean_bytes"] for d in qs if d.get("read_size_mean_bytes") is not None]
        L.append(
            f"| {e} | {_gb(max(rss) if rss else None)} | {_gb(max(base) if base else None)} | "
            f"{('%.2f' % (sum(cpu) / len(cpu))) if cpu else 'n/a'} | {('%.1f' % (sum(cores) / len(cores))) if cores else 'n/a'} | "
            f"{_gb(max(rb) if rb else None)} | {_gb(max(rc) if rc else None)} | "
            f"{('%.0f' % (sum(rs) / len(rs) / 1024)) if rs else 'n/a'} | {_gb(max(sp)) if sp else 'n/a (not collected)'} |"
        )
    L.append("")

    L += invalid_sample_lines(results, qids)
    L += [
        "## Correctness",
        "",
        "Two independent checks, using type-aware comparison (`compare.py`): integers/strings/dates exact; DECIMAL compared at the "
        "smaller declared scale; DECIMAL vs double within half a unit of the decimal scale; double vs double rel 1e-6. "
        "(1) each engine's result is validated at run time against the official TPC-H answer sets (DuckDB `tpch_answers()`), "
        "(2) engines are compared against each other from the stored full result rows. Row order is checked for queries with a "
        "top-level ORDER BY.",
        "",
    ]
    bad, skipped = [], []
    rows_by_engine = {}
    for e in engines:
        rf = results[e].get("rows_file")
        path = results_dir() / rf if rf else None
        rows_by_engine[e] = compare.load_rows(path) if path and path.exists() else {}
    n_checked = 0
    for q in qids:
        per = {e: results[e]["queries"].get(q, {}) for e in engines}
        for e, d in per.items():
            if "error" in d:
                bad.append(f"- `{q}` **{e}**: error `{d['error']}`")
            elif d.get("answer_check", {}).get("status") == "fail":
                bad.append(f"- `{q}` **{e}**: official-answer check failed: {d['answer_check']['detail']}")
            elif d.get("answer_check", {}).get("status") != "pass":
                skipped.append(
                    f"- `{q}` **{e}**: official-answer check not performed ({d.get('answer_check', {}).get('detail', 'n/a')})"
                )
        ok = [e for e, d in per.items() if "rows_returned" in d]
        for i, e1 in enumerate(ok):
            for e2 in ok[i + 1 :]:
                r1, r2 = rows_by_engine[e1].get(q), rows_by_engine[e2].get(q)
                if r1 is None or r2 is None:
                    skipped.append(f"- `{q}` **{e1} vs {e2}**: cross-engine comparison skipped (rows not stored)")
                    continue
                n_checked += 1
                res = compare.compare_rows(
                    r1,
                    r2,
                    per[e1].get("has_order_by", False),
                    sort_keys=per[e1].get("sort_keys"),
                    limit=per[e1].get("limit"),
                    offset=per[e1].get("has_offset", False),
                )
                if not res.ok:
                    bad.append(f"- `{q}` **{e1} vs {e2}**: {res.message}")
                elif res.status != "ok":
                    skipped.append(f"- `{q}` **{e1} vs {e2}**: {res.message}")
    if bad:
        L += ["**Mismatches / failures:**", "", *bad, ""]
    if skipped:
        L += ["**Checks skipped (NOT verified):**", "", *skipped, ""]
    if not bad and not skipped:
        L.append(
            f"All {len(qids)} queries pass the official-answer check on every engine and {n_checked} pairwise cross-engine comparisons agree "
            "(full result sets, nothing skipped)."
        )
    return "\n".join(L) + "\n"


def write_report(
    suite: str, sf: float, baseline: str | None = None, files: list[Path] | None = None, dataset: str | None = None
) -> Path:
    from . import h2o

    if h2o.is_h2o(suite):
        return h2o.write_report(suite, sf, baseline, files, dataset)
    if files:
        res = {}
        for f in files:
            r = json.loads(Path(f).read_text())
            res[r["engine"]["name"]] = r | {"_file": Path(f).name}
    else:
        res = latest_results(suite, sf, dataset)
    md = render(res, baseline)
    out = results_dir() / f"report_{dataset or suite}_sf{fmt_sf(sf)}.md"
    out.write_text(md)
    return out
