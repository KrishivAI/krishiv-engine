#!/usr/bin/env python3
"""Spark 4.2 ground truth for casts from boolean and numeric sources (CAST-EXACT steps 2 to 4).

Every value of BOOLEAN, TINYINT and SMALLINT, and for INT and BIGINT the boundary values (powers of 2 and 10,
the limits of each target, each with its neighbours) plus seeded random ones, and for FLOAT, DOUBLE and the
DECIMAL types special values, limits, rounding ties and seeded random ones (written as strings, with the
position in the list as `id`), is cast to every target that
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
import struct
import sys
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal, localcontext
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


FLOATING = {"float": ("<f", "<I", 32), "double": ("<d", "<Q", 64)}
DECIMALS = {f"decimal({p},{s})": (p, s) for p, s in [(5, 2), (18, 6), (38, 0), (38, 10), (38, 38)]}
RANDOM_FRACTIONAL = 300
SPECIALS = ["NaN", "Infinity", "-Infinity"]
# Magnitudes at which some target changes: integral and DECIMAL limits, TIMESTAMP's second range, and ties.
LIMITS = [0, 1, 10, 1 << 7, 1 << 15, 1 << 31, 1 << 63, 1 << 64, 10**10, 10**12, 10**28, 10**38]
SMALL = ["0.000001", "0.005", "0.015", "0.025", "0.05", "0.1", "0.5", "0.99", "0.995", "999.99", "999.995"]
SECONDS = ["9223372036854.775807", "62135596800", "253402300799.999999", "1700000000.123456"]


def edge_magnitudes():
    with localcontext() as c:
        c.prec = 100
        out = [Decimal(v) for v in SMALL + SECONDS]
        for limit in LIMITS:
            out += [Decimal(limit) + Decimal(d) for d in ("-1", "-0.5", "0", "0.5", "1")]
        out += [Decimal(v) for v in ("1.5", "2.5", "126.5", "127.5", "0.0000005", "1.0000015")]
        return [v for v in out if v >= 0]


def floating_values(src):
    """FLOAT or DOUBLE values as strings: specials, the type's limits, the edges and seeded random ones."""
    pack, unpack, bits = FLOATING[src]

    def of_bits(b):
        return struct.unpack(pack, struct.pack(unpack, b))[0]

    mantissa = 23 if bits == 32 else 52
    inf = ((1 << (bits - 1 - mantissa)) - 1) << mantissa
    # Smallest and largest subnormal, smallest normal, largest finite.
    positive = [of_bits(b) for b in (1, (1 << mantissa) - 1, 1 << mantissa, inf - 1)]
    out = [*SPECIALS, "0.0", "-0.0"]
    out += [repr(sign * v) for v in positive for sign in (1, -1)]
    out += [f"{sign}{v:f}" for v in edge_magnitudes() for sign in ("", "-")]
    rng = random.Random(f"cast-exact {src}")
    for i in range(RANDOM_FRACTIONAL):
        if i % 2:
            v = of_bits(rng.getrandbits(bits))
        else:
            v = rng.uniform(-1, 1) * 10.0 ** rng.randrange(-8, 20)
            v = struct.unpack(pack, struct.pack(pack, v))[0]
        if v == v and abs(v) != float("inf"):
            out.append(repr(v))
    return list(dict.fromkeys(out))


def decimal_values(src):
    """DECIMAL values as strings: the type's limits, the edges that fit and seeded random ones."""
    p, s = DECIMALS[src]
    with localcontext() as c:
        c.prec = 100
        ulp = Decimal(1).scaleb(-s)
        top = (10**p - 1) * ulp
        magnitudes = [Decimal(0), ulp, top, top - ulp]
        magnitudes += [v.quantize(ulp) for v in edge_magnitudes() if v <= top]
        out = [sign * v for v in magnitudes for sign in (1, -1) if v <= top]
        rng = random.Random(f"cast-exact {src}")
        for _ in range(RANDOM_FRACTIONAL):
            unscaled = rng.randrange(10 ** rng.randrange(1, p + 1))
            out.append(rng.choice((1, -1)) * unscaled * ulp)
        return list(dict.fromkeys(f"{v.quantize(ulp):f}" for v in out))


LITERALS = {src: floating_values(src) for src in FLOATING} | {src: decimal_values(src) for src in DECIMALS}
SOURCES = (
    {src: list(range(*r)) for src, r in RANGES.items()}
    | {src: listed_values(src) for src in BITS}
    | {src: list(range(len(v))) for src, v in LITERALS.items()}
)


def query(mode, src, tgt, values, excluded=()):
    operand = "id"
    if src in RANGES:
        source = f"range({values[0]}, {values[-1] + 1})"
    elif src in LITERALS:
        operand = "s"
        rows_ = ", ".join(f"({i}, '{LITERALS[src][i]}')" for i in values)
        source = f"(SELECT CAST(col1 AS BIGINT) AS id, col2 AS s FROM VALUES {rows_})"
    else:
        rows_ = ", ".join(f"({v})" for v in values)
        source = f"(SELECT CAST(col1 AS BIGINT) AS id FROM VALUES {rows_})"
    where = "".join(f" AND NOT (id BETWEEN {a} AND {b})" for a, b in excluded)
    return f"SELECT id, {render(mode, f'CAST({operand} AS {src})', tgt)} AS v FROM {source} WHERE true{where}"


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
            if src in LITERALS:
                # Except NaN and the infinities, which some targets answer with NULL: ask for each.
                for i in [i for i in raising if LITERALS[src][i] in SPECIALS]:
                    if not raisers(s, mode, src, tgt, [i]):
                        raising.remove(i)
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
            "values": {src: SOURCES[src] for src in BITS} | LITERALS,
            "cases": cases,
        },
        sys.stdout,
        sort_keys=True,
        separators=(",", ":"),
    )
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
