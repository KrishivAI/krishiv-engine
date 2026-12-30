# SPDX-License-Identifier: Apache-2.0
"""ORC files of large, well compressed rows, written by pyarrow's ORC writer (Apache ORC C++).

The reader picks a batch's rows from the bytes it measured; these rows decode to far more
than they store, or turn from short to long within a stripe. The test lowers the reader's
batch limit so these small files cross it (review of #1450 at 2b3592bf9, finding 1).

Run from the bench environment (it has pyarrow)::

    bench/.venv/bin/python tests/scripts/gen_orc_large_rows.py tests/fixtures/orc/large-rows
"""

import json
import sys


def blob(seed: int, size: int = 8_000) -> str:
    """A string of `size` characters that compresses well and differs per seed."""
    rec = json.dumps({"id": seed, "name": f"customer-{seed}", "tags": ["a", "b", "c"], "note": "x" * 40})
    return (rec * (size // len(rec) + 1))[:size]


def main(out: str) -> None:
    import pyarrow as pa
    import pyarrow.orc as orc

    # A dictionary of three long strings.
    vals = [blob(i) for i in range(3)]
    t = pa.table({"s": pa.array([vals[i % 3] for i in range(300)], pa.string())})
    orc.write_table(t, f"{out}/dict.orc", compression="zlib", dictionary_key_size_threshold=1.0)
    # Distinct long strings, stored directly.
    t = pa.table({"s": pa.array([blob(i) for i in range(300)], pa.string())})
    orc.write_table(t, f"{out}/direct.orc", compression="zlib", dictionary_key_size_threshold=0.0)
    # Lists of 1,000 bigints, a run each.
    t = pa.table({"l": pa.array([list(range(i, i + 1_000)) for i in range(300)], pa.list_(pa.int64()))})
    orc.write_table(t, f"{out}/list.orc", compression="zlib")
    # 1,024 short rows, then 300 long ones in the same stripe.
    t = pa.table({"s": pa.array(["short"] * 1024 + [blob(i) for i in range(300)], pa.string())})
    orc.write_table(t, f"{out}/skew.orc", compression="zlib", dictionary_key_size_threshold=0.0)
    # Four turns of 300 short rows then 60 long ones in one stripe: a cut learned at the first
    # turn holds for the rest of the stripe (review of #1450 at d53ccab35, finding 2).
    turns = [v for t in range(4) for v in ["short"] * 300 + [blob(t * 60 + i) for i in range(60)]]
    t = pa.table({"s": pa.array(turns, pa.string())})
    orc.write_table(t, f"{out}/turns.orc", compression="zlib", dictionary_key_size_threshold=0.0)
    # One row of 64,000 characters.
    t = pa.table({"s": pa.array([blob(0, 64_000)], pa.string())})
    orc.write_table(t, f"{out}/one-row.orc", compression="zlib", dictionary_key_size_threshold=0.0)


if __name__ == "__main__":
    main(sys.argv[1])
