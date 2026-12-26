#!/usr/bin/env python3
"""Spark 4.2 ground truth for casts from integral and boolean sources (CAST-EXACT steps 2 and 3).

Every value of BOOLEAN, TINYINT and SMALLINT, and for INT and BIGINT the boundary values (powers of 2 and 10,
the limits of each target, each with its neighbours) plus seeded random ones, is cast to every target that
`cast-matrix.json` says analysis accepts, under ANSI on, ANSI off and TRY_CAST (and both time zones for
TIMESTAMP and VARIANT targets). The fixture holds, per (source, target, mode, zone), a SHA-256 over each chunk
of consecutive source values (`value|rendered result` lines, `\\N` for NULL) instead of the rows. Values that
raise are listed as inclusive ranges (no other source value lies inside one) with the error Spark raises at
both ends, and are left out of the digests. NULL input is covered by `cast-matrix.json`.

Usage (from repo root, against a Spark 4.2.0 Connect server):

    uv run --no-project --python 3.12 --with 'pyspark-client==4.2.0' python tests/scripts/gen_cast_exhaustive.py \\
        --remote sc://127.0.0.1:15012 > tests/fixtures/spark-4.2.0/cast-exhaustive.json
"""

import argparse
import hashlib
import json
import random
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from gen_cast_matrix import MODES, ZONES, error_dict, mode_conf, render, session

MATRIX = Path(__file__).resolve().parent.parent / "fixtures/spark-4.2.0/cast-matrix.json"
RANGES = {"boolean": (0, 2), "tinyint": (-128, 128), "smallint": (-32768, 32768)}
CHUNK = 4096
LIST_CHUNK = 256
BITS = {"int": 32, "bigint": 64}
RANDOM_VALUES = 1000


def listed_values(src):
    """Boundary and seeded random values of an INT or BIGINT source, sorted."""
    top = 1 << (BITS[src] - 1)
    edges = [1 << k for k in range(64)] + [10**k for k in range(19)]
    # Largest magnitudes that fit an interval in months or microseconds, per unit.
    edges += [(2**31) // 12] + [(2**63) // (1_000_000 * u) for u in (1, 60, 3600, 86400)]
    edges += [1 << 7, 1 << 15, 1 << 31]
    values = {sign * (e + d) for e in edges for d in (-1, 0, 1) for sign in (-1, 1)}
    rng = random.Random(f"cast-exact {src}")
    for _ in range(RANDOM_VALUES):
        bits = rng.randrange(1, BITS[src])
        values.add(rng.randrange(-(1 << bits), 1 << bits))
    values |= {-top, -top + 1, top - 1}
    return sorted(v for v in values if -top <= v < top)


SOURCES = {src: list(range(*r)) for src, r in RANGES.items()} | {src: listed_values(src) for src in BITS}


def query(mode, src, tgt, values, excluded=()):
    if src in RANGES:
        source = f"range({values[0]}, {values[-1] + 1})"
    else:
        rows_ = ", ".join(f"({v})" for v in values)
        source = f"(SELECT CAST(col1 AS BIGINT) AS id FROM VALUES {rows_})"
    where = "".join(f" AND NOT (id BETWEEN {a} AND {b})" for a, b in excluded)
    return f"SELECT id, {render(mode, f'CAST(id AS {src})', tgt)} AS v FROM {source} WHERE true{where}"


def rows(s, sql):
    return sorted((r[0], r[1]) for r in s.sql(sql).collect())


def ranges(raising, values):
    """Runs of neighbouring source values, as [lowest, highest]."""
    at = {v: i for i, v in enumerate(values)}
    out = []
    for v in sorted(raising):
        if out and at[out[-1][1]] == at[v] - 1:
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


def raisers(s, mode, src, tgt, values):
    """The values whose cast raises, found by bisection."""
    try:
        s.sql(query(mode, src, tgt, values)).collect()
        return []
    except Exception as e:
        error_dict(e)  # re-raises anything that is not an answer from Spark
    if len(values) == 1:
        return list(values)
    mid = len(values) // 2
    return raisers(s, mode, src, tgt, values[:mid]) + raisers(s, mode, src, tgt, values[mid:])


def digests(data, values, size):
    at = {v: i for i, v in enumerate(values)}
    chunks = {}
    for i, v in data:
        chunks.setdefault(at[i] // size, []).append(f"{i}|{chr(92) + 'N' if v is None else v}\n")
    return {str(k): hashlib.sha256("".join(lines).encode()).hexdigest() for k, lines in sorted(chunks.items())}


def unit(remote, src, tgt, mode, tz):
    values = SOURCES[src]
    s = session(remote, mode_conf(mode, tz))
    try:
        out = {}
        raising = set()
        if mode == "ansi_on":
            # Where TRY_CAST runs, its NULLs are exactly the values that raise under ANSI.
            try:
                raising = {i for i, v in rows(s, query("try_cast", src, tgt, values)) if v is None}
            except Exception as e:
                error_dict(e)
        excluded = ranges(raising, values)
        try:
            data = rows(s, query(mode, src, tgt, values, excluded))
        except Exception as e:
            error_dict(e)
            raising |= set(raisers(s, mode, src, tgt, [v for v in values if v not in raising]))
            excluded = ranges(raising, values)
            data = rows(s, query(mode, src, tgt, values, excluded))
        if excluded:
            out["errors"] = [
                {
                    "range": [a, b],
                    "at_lo": raised(s, query(mode, src, tgt, [a])),
                    "at_hi": raised(s, query(mode, src, tgt, [b])),
                }
                for a, b in excluded
            ]
        out["digests"] = digests(data, values, CHUNK if src in RANGES else LIST_CHUNK)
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
            if src not in SOURCES or "ok" not in verdict:
                continue
            zoned = "timestamp" in tgt or tgt == "variant"
            units += [(src, tgt, mode, tz) for tz in (ZONES if zoned else ZONES[:1])]
    print(f"{len(units)} units", file=sys.stderr)
    cases = {}
    with ThreadPoolExecutor(max_workers=args.workers) as pool:
        for (src, tgt, mode, tz), result in zip(units, pool.map(lambda u: unit(args.remote, *u), units), strict=True):
            cases.setdefault(f"{src} -> {tgt}", {}).setdefault(mode, {})[tz] = result
    json.dump(
        {
            "spark_version": "4.2.0",
            "generator": "tests/scripts/gen_cast_exhaustive.py",
            "chunk": CHUNK,
            "list_chunk": LIST_CHUNK,
            "values": {src: SOURCES[src] for src in BITS},
            "cases": cases,
        },
        sys.stdout,
        sort_keys=True,
        separators=(",", ":"),
    )
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
