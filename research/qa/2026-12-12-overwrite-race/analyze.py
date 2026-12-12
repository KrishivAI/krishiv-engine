#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Scenario table from race.py's jsonl (Krishiv reads) and spark_read.sh's jsonl (Spark reads).
A read passes when it is exactly one consistent outcome: no run-0 rows left from before, no duplicates
(rows == distinct ids per run), each run complete (20000 rows), and the runs present are an allowed set."""
import json, sys, re, collections
ROWS = 20000
sys.path.insert(0, __import__("os").path.dirname(__import__("os").path.abspath(__file__)))
from race import SCENARIOS, SEED_ROWS

def parse(s):
    if s in ("empty",) or s.startswith("READ err") or s.startswith("error"): return None
    s = s.removeprefix("READ ").strip()
    out = {}
    for m in re.finditer(r"run(\d+)=(\d+)rows/(\d+)distinct", s): out[int(m[1])] = (int(m[2]), int(m[3]))
    return out
def verdict(sc, s, writers):
    """The state must be explained by the writers that returned ok: no duplicates, every run complete,
    a successful overwrite's rows present and nothing from before it, a failed writer's rows absent
    (unless its run id is also a successful writer's, as in a retry)."""
    r = parse(s)
    if r is None: return "FAIL unreadable " + s[:30]
    seeded, specs = SCENARIOS[sc]
    ok = [(spec[0], spec[3]) for spec, w in zip(specs, writers) if " ok" in w]
    ok_runs = {run for run, _ in ok}
    if any(n != d for n, d in r.values()): return "FAIL duplicates"
    for run, (n, d) in r.items():
        if n != (SEED_ROWS if run == 0 else ROWS): return f"FAIL run{run} has {n} rows"
    overwritten = any(m == "overwrite" for _, m in ok)
    if 0 in r and (overwritten or not seeded): return "FAIL stale run0 after a successful overwrite"
    if 0 not in r and seeded and not overwritten: return "FAIL seed rows lost with no overwrite"
    ow_runs = {run for run, m in ok if m == "overwrite"}
    if len(ow_runs & set(r)) > 1: return "FAIL rows of two overwrites mixed: runs " + ",".join(map(str, sorted(ow_runs & set(r))))
    extra = set(r) - ok_runs - {0}
    if extra: return "FAIL rows of a failed writer: runs " + ",".join(map(str, sorted(extra)))
    for run, mode in ok:
        later = sum(m == "overwrite" for _, m in ok) > 1
        if mode == "overwrite" and run not in r and not later: return f"FAIL successful overwrite's run{run} missing"
        if mode == "append" and run not in r and not overwritten: return f"FAIL successful append's run{run} missing"
    return "pass"
def orphans(root):
    """parquet files in the directory that the log does not list as live (a failed writer's files)"""
    import os
    live, ents = set(), sorted(f for f in os.listdir(os.path.join(root, "_krishiv_log")) if f.endswith(".json")) if os.path.isdir(os.path.join(root, "_krishiv_log")) else []
    for f in ents:
        txt = open(os.path.join(root, "_krishiv_log", f)).read()
        e = json.loads(txt)
        live -= set(e.get("remove", [])); live |= {a["path"] for a in e.get("add", [])}
    return sum(1 for n in os.listdir(root) if n.endswith(".parquet") and n not in live) if os.path.isdir(root) else None

def main(kj, sj, dirs=None):
    spark = {}
    if sj:
        for l in open(sj):
            r = json.loads(l); spark[r["dir"]] = r["spark"]
    tab = collections.defaultdict(lambda: collections.Counter())
    detail = collections.defaultdict(collections.Counter)
    for f in kj:
        for l in open(f):
            r = json.loads(l)
            k = (r["store"], r["scenario"], r["protocol"])
            tab[k]["runs"] += 1
            tab[k]["writer_err"] += sum("err" in w for w in r["writers"])
            tab[k]["both_ok"] += all(" ok" in w for w in r["writers"])
            v = verdict(r["scenario"], r["krishiv_read"], r["writers"])
            tab[k]["krishiv_pass"] += v == "pass"
            if v != "pass": detail[k]["K:" + v + " " + r["krishiv_read"]] += 1
            if dirs and r["protocol"] != "NONE":
                o = orphans(f"{dirs}/{r['store']}/{r['scenario']}/{r['protocol']}/{r['iter']:02d}")
                tab[k]["orph_dirs"] += bool(o); tab[k]["orph_files"] += o or 0
            d = f"{r['store']}/{r['scenario']}/{r['protocol']}/{r['iter']:02d}"
            if d in spark:
                sv = verdict(r["scenario"], spark[d], r["writers"]); tab[k]["spark_runs"] += 1
                tab[k]["spark_pass"] += sv == "pass"
                if sv != "pass": detail[k]["S:" + sv + " " + spark[d]] += 1
    print("| store | scenario | protocol | runs | Krishiv pass | writer errors (CONCURRENT_COMMIT) | both writers ok | dirs with orphan files (files) | Spark pass |")
    print("|---|---|---|---|---|---|---|---|---|")
    for k in sorted(tab):
        t = tab[k]
        sp = f"{t['spark_pass']}/{t['spark_runs']}" if t["spark_runs"] else "n/a"
        print(f"| {k[0]} | {k[1]} | {k[2]} | {t['runs']} | {t['krishiv_pass']}/{t['runs']} | {t['writer_err']} | {t['both_ok']} | {t['orph_dirs']} ({t['orph_files']}) | {sp} |")
    print()
    for k in sorted(detail):
        for d, n in detail[k].most_common(4): print(f"{k}: {n}x {d}")
if __name__ == "__main__":
    a = sys.argv[1:]; main([x for x in a if x.endswith("local.jsonl") or x.endswith("s3.jsonl")], next((x for x in a if "spark" in x), None), next((x for x in a if x.endswith("/dirs") or x == "dirs"), None))
