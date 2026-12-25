#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Write the math-function input set: little-endian u64 bit patterns of doubles, one file.

    uv run --no-project --with numpy python gen_inputs.py --n 5000000 --out inputs.bin

The set is deterministic (seed 20261221): every special value, a ladder of powers of two and
their neighbours, huge angles, then uniform random bit patterns, uniform values in [-8, 8] and
[-1, 1], and log-uniform magnitudes. NaN payloads are kept as drawn (Spark's answer is compared
as a bit pattern after NaN canonicalisation by the comparer, not here).
"""

import argparse
import math
import pathlib
import struct

import numpy as np

SPECIAL = [
    0.0,
    -0.0,
    1.0,
    -1.0,
    0.5,
    -0.5,
    2.0,
    math.pi,
    math.pi / 2,
    math.e,
    math.inf,
    -math.inf,
    math.nan,
    5e-324,
    -5e-324,
    2.2250738585072014e-308,
    1.7976931348623157e308,
    -1.7976931348623157e308,
    709.782712893384,
    709.7827128933841,
    -745.1332191019411,
    1e22,
    1e23,
    1e300,
    1.0e-300,
    710.0,
    700.0,
    20.0,
    36.04,
    37.5,
    0.1,
    1e-10,
]


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=5_000_000)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    rng = np.random.default_rng(20261221)
    fixed = list(SPECIAL)
    for e in range(-1074, 1024):
        v = math.ldexp(1.0, e)
        for d in (v, math.nextafter(v, 0.0), math.nextafter(v, math.inf)):
            fixed += [d, -d]
    for k in range(0, 2000):  # huge angles: multiples of pi/2 and their neighbours
        v = k * math.pi / 2 * 2 ** (k % 60)
        fixed += [v, -v, math.nextafter(v, math.inf)]
    fixed_bits = np.frombuffer(struct.pack(f"<{len(fixed)}d", *fixed), dtype="<u8")
    rest = a.n - len(fixed_bits)
    q = rest // 4
    raw = rng.integers(0, 2**64, size=q, dtype=np.uint64)
    u8 = rng.uniform(-8, 8, size=q).view(np.uint64)
    u1 = rng.uniform(-1, 1, size=q).view(np.uint64)
    mag = (rng.choice([-1.0, 1.0], size=rest - 3 * q) * np.exp(rng.uniform(-745, 710, size=rest - 3 * q))).view(
        np.uint64
    )
    out = np.concatenate([fixed_bits, raw, u8, u1, mag]).astype("<u8")
    out.tofile(a.out)
    # Pairs for the binary functions: every special value against every other, then each input
    # against another input chosen by a seeded permutation.
    special = np.frombuffer(struct.pack(f"<{len(SPECIAL)}d", *SPECIAL), dtype="<u8")
    x = np.concatenate([np.repeat(special, len(special)), out])
    y = np.concatenate([np.tile(special, len(special)), rng.permutation(out)])
    pairs = pathlib.Path(a.out).with_name("pairs.bin")
    np.stack([x, y], axis=1).astype("<u8").tofile(pairs)
    print(f"{len(out)} inputs -> {a.out}, {len(x)} pairs -> {pairs}")


if __name__ == "__main__":
    main()
