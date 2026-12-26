#!/usr/bin/env python3
"""Exhaustive Spark 4.2 ground truth for casts from sources of 16 bits or fewer (CAST-EXACT step 2).

Every value of BOOLEAN, TINYINT and SMALLINT is cast to every target that `cast-matrix.json` says analysis
accepts, under ANSI on, ANSI off and TRY_CAST (and both time zones for TIMESTAMP and VARIANT targets). The
fixture holds, per (source, target, mode, zone), a SHA-256 over each chunk of 4,096 consecutive values
(`value|rendered result` lines, `\\N` for NULL) instead of the rows. Under ANSI on, the values that raise are
listed as inclusive ranges with the error Spark raises at both ends, and are left out of the digests.
NULL input is covered by `cast-matrix.json`.

Usage (from repo root, against a Spark 4.2.0 Connect server):

    uv run --no-project --python 3.12 --with 'pyspark-client==4.2.0' python tests/scripts/gen_cast_exhaustive.py \\
        --remote sc://127.0.0.1:15012 > tests/fixtures/spark-4.2.0/cast-exhaustive.json
"""

import argparse
import hashlib
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from gen_cast_matrix import MODES, ZONES, error_dict, mode_conf, render, session

MATRIX = Path(__file__).resolve().parent.parent / "fixtures/spark-4.2.0/cast-matrix.json"
RANGES = {"boolean": (0, 2), "tinyint": (-128, 128), "smallint": (-32768, 32768)}
CHUNK = 4096


def query(mode, src, tgt, lo, hi, excluded=()):
    where = "".join(f" AND NOT (id BETWEEN {a} AND {b})" for a, b in excluded)
    expr = f"CAST(id AS {src})"
    return f"SELECT id, {render(mode, expr, tgt)} AS v FROM range({lo}, {hi}) WHERE true{where}"


def rows(s, sql):
    return sorted((r[0], r[1]) for r in s.sql(sql).collect())


def ranges(values):
    out = []
    for v in values:
        if out and out[-1][1] == v - 1:
            out[-1][1] = v
        else:
            out.append([v, v])
    return out


def raised(s, sql):
    try:
        s.sql(sql).collect()
    except Exception as e:
        return error_dict(e)
    raise SystemExit(f"expected an error: {sql}")


def digests(data, lo):
    chunks = {}
    for i, v in data:
        chunks.setdefault((i - lo) // CHUNK, []).append(f"{i}|{chr(92) + 'N' if v is None else v}\n")
    return {str(k): hashlib.sha256("".join(lines).encode()).hexdigest() for k, lines in sorted(chunks.items())}


def unit(remote, src, tgt, mode, tz):
    lo, hi = RANGES[src]
    s = session(remote, mode_conf(mode, tz))
    try:
        out = {}
        excluded = []
        if mode == "ansi_on":
            nulls = [i for i, v in rows(s, query("try_cast", src, tgt, lo, hi)) if v is None]
            excluded = ranges(nulls)
            if excluded:
                out["errors"] = [
                    {
                        "range": [a, b],
                        "at_lo": raised(s, query(mode, src, tgt, a, a + 1)),
                        "at_hi": raised(s, query(mode, src, tgt, b, b + 1)),
                    }
                    for a, b in excluded
                ]
        data = rows(s, query(mode, src, tgt, lo, hi, excluded))
        out["digests"] = digests(data, lo)
        return out
    finally:
        s.stop()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--remote", required=True)
    ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()
    analysis = json.loads(MATRIX.read_text())["analysis"]
    units = []
    for mode in MODES:
        for pair, verdict in sorted(analysis[mode].items()):
            src, tgt = pair.split(" -> ")
            if src not in RANGES or "ok" not in verdict:
                continue
            zoned = "timestamp" in tgt or tgt == "variant"
            units += [(src, tgt, mode, tz) for tz in (ZONES if zoned else ZONES[:1])]
    print(f"{len(units)} units", file=sys.stderr)
    cases = {}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for (src, tgt, mode, tz), result in zip(units, pool.map(lambda u: unit(args.remote, *u), units), strict=True):
            cases.setdefault(f"{src} -> {tgt}", {}).setdefault(mode, {})[tz] = result
    json.dump(
        {"spark_version": "4.2.0", "generator": "tests/scripts/gen_cast_exhaustive.py", "chunk": CHUNK, "cases": cases},
        sys.stdout,
        sort_keys=True,
        indent=1,
    )
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
